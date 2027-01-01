// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#[cfg(windows)]
use crate::disk::ConditionalFileUpdate;
use crate::disk::error::DiskError;
use crate::disk::error::Result;
use crate::disk::error_conv::to_file_error;
use futures::TryStreamExt;
use parking_lot::{Condvar, Mutex};
use rustfs_utils::path::SLASH_SEPARATOR;
use slab::Slab;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    path::{Component, Path, PathBuf},
    sync::{Arc, LazyLock, Weak},
    time::{Duration, Instant},
};
use tokio::fs;
use tokio::sync::{
    Mutex as AsyncMutex, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedSemaphorePermit, RwLock, Semaphore, SemaphorePermit, oneshot,
};
use tracing::warn;

/// Fixed-cardinality diagnostics, disabled by the existing detailed PUT gate.
pub(in crate::disk) struct StageTimer {
    stage: &'static str,
    started_at: Option<Instant>,
}

impl StageTimer {
    pub(in crate::disk) fn new(enabled: bool, stage: &'static str) -> Self {
        Self {
            stage,
            started_at: enabled.then(rustfs_io_metrics::put_stage_timer).flatten(),
        }
    }
}

impl Drop for StageTimer {
    fn drop(&mut self) {
        rustfs_io_metrics::record_put_object_stage_duration_from(self.stage, self.started_at);
    }
}

pub(super) const MACOS_PATH_LIMIT: usize = 1016;

/// Check path length according to OS limits.
pub fn check_path_length(path_name: &str) -> Result<()> {
    if cfg!(target_os = "macos") && path_name.len() > MACOS_PATH_LIMIT {
        return Err(DiskError::FileNameTooLong);
    }

    // Disallow more than 1024 characters on windows, there
    // are no known name_max limits on Windows.
    if cfg!(target_os = "windows") && path_name.len() > 1024 {
        return Err(DiskError::FileNameTooLong);
    }

    // On Unix we reject paths if they are just '.', '..' or '/'
    let invalid_paths = [".", "..", "/"];
    if invalid_paths.contains(&path_name) {
        return Err(DiskError::FileAccessDenied);
    }

    if path_name.len() <= 255 {
        return Ok(());
    }

    // Check each path segment length is > 255 on all Unix
    // platforms, look for this value as NAME_MAX in
    // /usr/include/linux/limits.h
    let mut count = 0usize;
    for c in path_name.chars() {
        match c {
            '/' => count = 0,
            '\\' if cfg!(target_os = "windows") => count = 0, // Reset
            _ => {
                count += 1;
                if count > 255 {
                    return Err(DiskError::FileNameTooLong);
                }
            }
        }
    }

    // Success.
    Ok(())
}

/// Test-only recorder of every directory passed to [`fsync_dir_std`].
///
/// Durability regressions are invisible to ordinary behavior tests (the data
/// is on disk either way), so unit tests assert directly on which directories
/// were fsynced. Paths are recorded globally; tests must match on paths under
/// their own unique tempdir to stay robust against parallel test execution.
#[cfg(test)]
pub(crate) mod fsync_dir_recorder {
    use std::collections::HashMap;
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    type Hook = Box<dyn FnOnce() + Send>;

    static RECORDED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());
    static LIMITED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());
    static GROUPED: Mutex<Vec<(PathBuf, usize)>> = Mutex::new(Vec::new());
    #[cfg(unix)]
    static BEFORE_LIMITED: std::sync::LazyLock<Mutex<HashMap<PathBuf, Hook>>> =
        std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));
    static BEFORE_GROUP_BATCH: std::sync::LazyLock<Mutex<HashMap<PathBuf, Hook>>> =
        std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));
    static AFTER_GROUP_ENQUEUE: std::sync::LazyLock<Mutex<HashMap<PathBuf, Hook>>> =
        std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));
    static BEFORE_GROUPED: std::sync::LazyLock<Mutex<HashMap<PathBuf, Hook>>> =
        std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));
    static GROUPED_FAILURES: std::sync::LazyLock<Mutex<HashMap<PathBuf, io::ErrorKind>>> =
        std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

    fn record_path(paths: &Mutex<Vec<PathBuf>>, path: &Path, description: &str) {
        let mut paths = paths.lock().expect(description);
        paths.push(path.to_path_buf());
        if let Ok(canonical) = path.canonicalize()
            && canonical != path
        {
            paths.push(canonical);
        }
    }

    fn contains_path(paths: &[PathBuf], path: &Path) -> bool {
        let canonical = path.canonicalize().ok();
        paths
            .iter()
            .any(|recorded| recorded == path || canonical.as_ref().is_some_and(|canonical| recorded == canonical))
    }

    fn remove_path_keyed<T>(entries: &Mutex<HashMap<PathBuf, T>>, dir: &Path, description: &str) -> Option<T> {
        let mut entries = entries.lock().expect(description);
        if let Some(value) = entries.remove(dir) {
            return Some(value);
        }
        let canonical = dir.canonicalize().ok();
        let matching_key = entries
            .keys()
            .find(|registered| {
                registered.as_path() == dir
                    || canonical.as_ref().is_some_and(|canonical| *registered == canonical)
                    || registered.canonicalize().ok().is_some_and(|registered_canonical| {
                        registered_canonical == dir || canonical.as_ref() == Some(&registered_canonical)
                    })
            })
            .cloned();
        matching_key.and_then(|key| entries.remove(&key))
    }

    fn remove_hook(hooks: &Mutex<HashMap<PathBuf, Hook>>, dir: &Path, description: &str) -> Option<Hook> {
        remove_path_keyed(hooks, dir, description)
    }

    pub(crate) fn record(dir: &Path) {
        record_path(&RECORDED, dir, "fsync dir recorder");
    }

    pub(crate) fn was_fsynced(dir: &Path) -> bool {
        contains_path(&RECORDED.lock().expect("fsync dir recorder poisoned"), dir)
    }

    #[cfg(unix)]
    pub(crate) fn count_at(dir: &Path) -> usize {
        let canonical = dir.canonicalize().expect("sync count directory must exist");
        RECORDED
            .lock()
            .expect("fsync dir recorder poisoned")
            .iter()
            .filter(|recorded| **recorded == canonical)
            .count()
    }

    #[cfg(unix)]
    pub(crate) fn count_under(dir: &Path) -> usize {
        // Each invocation records its canonical path once, including when the
        // syscall used a procfs mount-lease alias or a symlinked temporary root.
        let canonical = dir.canonicalize().expect("sync count root must exist");
        RECORDED
            .lock()
            .expect("fsync dir recorder poisoned")
            .iter()
            .filter(|recorded| recorded.starts_with(&canonical))
            .count()
    }

    pub(crate) fn set_failure(dir: &Path, kind: io::ErrorKind) {
        super::dir_fsync_failures::set(dir, kind);
    }

    pub(crate) fn take_failure(dir: &Path) -> Option<io::ErrorKind> {
        super::dir_fsync_failures::take(dir)
    }

    #[cfg(unix)]
    pub(crate) fn record_limited(dir: &Path) {
        record_path(&LIMITED, dir, "limited fsync dir recorder");
        let hook = remove_hook(&BEFORE_LIMITED, dir, "limited fsync hook poisoned");
        if let Some(hook) = hook {
            let _pause = super::enter_blocking_test_hook();
            hook();
        }
    }

    pub(crate) fn was_limited(dir: &Path) -> bool {
        contains_path(&LIMITED.lock().expect("limited fsync dir recorder poisoned"), dir)
    }

    #[cfg(unix)]
    pub(crate) fn set_before_limited(dir: &Path, hook: impl FnOnce() + Send + 'static) {
        BEFORE_LIMITED
            .lock()
            .expect("limited fsync hook poisoned")
            .insert(dir.to_path_buf(), Box::new(hook));
    }

    pub(crate) fn record_grouped(dir: &Path, batch_len: usize) {
        let mut grouped = GROUPED.lock().expect("grouped fsync dir recorder poisoned");
        grouped.push((dir.to_path_buf(), batch_len));
        if let Ok(canonical) = dir.canonicalize()
            && canonical != dir
        {
            grouped.push((canonical, batch_len));
        }
        drop(grouped);
        let hook = remove_hook(&BEFORE_GROUPED, dir, "grouped fsync hook poisoned");
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(crate) fn run_before_group_batch(dir: &Path) {
        let hook = remove_hook(&BEFORE_GROUP_BATCH, dir, "grouped fsync batch hook poisoned");
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(crate) fn set_before_group_batch(dir: &Path, hook: impl FnOnce() + Send + 'static) {
        BEFORE_GROUP_BATCH
            .lock()
            .expect("grouped fsync batch hook poisoned")
            .insert(dir.to_path_buf(), Box::new(hook));
    }

    pub(crate) fn run_after_group_enqueue(dir: &Path) {
        let hook = remove_hook(&AFTER_GROUP_ENQUEUE, dir, "grouped fsync enqueue hook poisoned");
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(crate) fn set_after_group_enqueue(dir: &Path, hook: impl FnOnce() + Send + 'static) {
        AFTER_GROUP_ENQUEUE
            .lock()
            .expect("grouped fsync enqueue hook poisoned")
            .insert(dir.to_path_buf(), Box::new(hook));
    }

    pub(crate) fn grouped_batch_sizes(dir: &Path) -> Vec<usize> {
        let grouped = GROUPED.lock().expect("grouped fsync dir recorder poisoned");
        let canonical = dir.canonicalize().ok();
        grouped
            .iter()
            .filter_map(|(recorded, batch_len)| {
                (recorded == dir || canonical.as_ref().is_some_and(|canonical| recorded == canonical)).then_some(*batch_len)
            })
            .collect()
    }

    pub(crate) fn set_before_grouped(dir: &Path, hook: impl FnOnce() + Send + 'static) {
        BEFORE_GROUPED
            .lock()
            .expect("grouped fsync hook poisoned")
            .insert(dir.to_path_buf(), Box::new(hook));
    }

    pub(crate) fn set_grouped_failure(dir: &Path, kind: io::ErrorKind) {
        GROUPED_FAILURES
            .lock()
            .expect("grouped fsync failure hook poisoned")
            .insert(dir.to_path_buf(), kind);
    }

    #[cfg(unix)]
    pub(crate) fn take_grouped_failure(dir: &Path) -> Option<io::ErrorKind> {
        remove_path_keyed(&GROUPED_FAILURES, dir, "grouped fsync failure hook poisoned")
    }
}

#[cfg(any(test, all(feature = "test-util", unix)))]
mod dir_fsync_failures {
    use super::*;

    static FAILURES: LazyLock<Mutex<HashMap<PathBuf, io::ErrorKind>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

    #[cfg(target_os = "linux")]
    pub(super) fn has_any() -> bool {
        !FAILURES.lock().is_empty()
    }

    pub(super) fn set(dir: &Path, kind: io::ErrorKind) {
        FAILURES.lock().insert(dir.to_path_buf(), kind);
    }

    pub(super) fn take(dir: &Path) -> Option<io::ErrorKind> {
        let mut failures = FAILURES.lock();
        if failures.is_empty() {
            return None;
        }
        if let Some(kind) = failures.remove(dir) {
            return Some(kind);
        }
        let canonical = dir.canonicalize().ok();
        let matching_key = failures
            .keys()
            .find(|registered| {
                registered.as_path() == dir
                    || canonical.as_ref().is_some_and(|canonical| *registered == canonical)
                    || registered.canonicalize().ok().is_some_and(|registered_canonical| {
                        registered_canonical == dir || canonical.as_ref() == Some(&registered_canonical)
                    })
            })
            .cloned();
        matching_key.and_then(|key| failures.remove(&key))
    }
}

#[cfg(all(test, unix))]
pub(in crate::disk) fn fail_next_dir_fsync_for_test(path: &Path, kind: io::ErrorKind) {
    dir_fsync_failures::set(path, kind);
}

/// Inject one error at the real directory-fsync boundary for a local path.
#[cfg(all(feature = "test-util", unix))]
pub fn set_local_dir_fsync_failure(disk: &crate::disk::Disk, volume: &str, path: &str, kind: io::ErrorKind) -> Result<()> {
    let path = disk
        .get_object_path_for_io_if_local(volume, path)
        .ok_or(DiskError::DiskNotFound)??;
    dir_fsync_failures::set(&path, kind);
    Ok(())
}

#[cfg(all(target_os = "linux", any(test, feature = "test-util")))]
pub(crate) fn has_dir_fsync_test_failures() -> bool {
    dir_fsync_failures::has_any()
}

/// Pause a real native filesystem operation inside its physical executor.
#[cfg(any(all(test, not(windows)), feature = "test-util"))]
pub(crate) mod prepared_publication_test_hooks {
    use super::*;

    #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
    pub enum Stage {
        #[cfg(not(windows))]
        PreparedRename,
        #[cfg(not(windows))]
        Rename,
        Remove,
        /// Pause an accepted native read/open before its original syscall.
        #[cfg(not(windows))]
        NativeReadOpen,
        /// Pause the dedicated snapshot descriptor open used by prefix replay.
        #[cfg(all(any(test, feature = "test-util"), not(windows)))]
        SnapshotReadOpen,
        #[cfg(all(test, not(windows)))]
        ListingReadDir,
        #[cfg(not(windows))]
        MetadataReadAfterOpen,
        #[cfg(not(windows))]
        MetadataReadAfterRead,
        #[cfg(all(test, not(windows)))]
        Rollback,
        #[cfg(all(test, not(windows)))]
        NativeCreateOpen,
        #[cfg(all(test, not(windows)))]
        DirFsync,
        #[cfg(all(test, not(windows)))]
        CreateDirectory,
        #[cfg(all(test, not(windows)))]
        NativeRootIdentity,
        #[cfg(all(test, target_os = "linux"))]
        DirectWriteOpen,
        #[cfg(all(test, target_os = "linux"))]
        BeforeDataUsageLayout,
    }

    type Hook = Box<dyn FnOnce() + Send>;
    type Key = (Stage, PathBuf);
    static BEFORE_PUBLICATION: LazyLock<Mutex<HashMap<Key, Hook>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(crate) struct Guard(Key);

    impl Drop for Guard {
        fn drop(&mut self) {
            BEFORE_PUBLICATION.lock().remove(&self.0);
        }
    }

    #[cfg(all(test, not(windows)))]
    pub(crate) fn install(path: &Path, hook: impl FnOnce() + Send + 'static) -> Guard {
        install_at(Stage::PreparedRename, path, hook)
    }

    pub(crate) fn install_at(stage: Stage, path: &Path, hook: impl FnOnce() + Send + 'static) -> Guard {
        let key = (stage, path.to_path_buf());
        assert!(BEFORE_PUBLICATION.lock().insert(key.clone(), Box::new(hook)).is_none());
        Guard(key)
    }

    pub(crate) fn run(stage: Stage, path: &Path) {
        let hook = BEFORE_PUBLICATION.lock().remove(&(stage, path.to_path_buf()));
        if let Some(hook) = hook {
            let _pause = super::enter_blocking_test_hook();
            hook();
        }
    }

    #[cfg(not(windows))]
    pub(crate) fn has_any_hooks() -> bool {
        let before_publication = !BEFORE_PUBLICATION.lock().is_empty();
        #[cfg(test)]
        {
            before_publication || !RENAME_DESTINATIONS.lock().is_empty() || !HARDLINK_DESTINATIONS.lock().is_empty()
        }
        #[cfg(not(test))]
        {
            before_publication
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn has_rename_hooks(source: &Path, destination: &Path) -> bool {
        let before_publication = {
            let guard = BEFORE_PUBLICATION.lock();
            !guard.is_empty()
                && (guard.contains_key(&(Stage::Rename, source.to_path_buf()))
                    || guard.contains_key(&(Stage::Rename, destination.to_path_buf())))
        };
        #[cfg(test)]
        {
            before_publication || RENAME_DESTINATIONS.lock().contains_key(source)
        }
        #[cfg(not(test))]
        {
            before_publication
        }
    }

    #[cfg(all(test, not(windows)))]
    type RenameDestinationHook = Box<dyn FnOnce(&Path) + Send>;
    #[cfg(all(test, not(windows)))]
    static RENAME_DESTINATIONS: LazyLock<Mutex<HashMap<PathBuf, RenameDestinationHook>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    #[cfg(all(test, not(windows)))]
    pub(crate) struct RenameDestinationGuard(PathBuf);

    #[cfg(all(test, not(windows)))]
    impl Drop for RenameDestinationGuard {
        fn drop(&mut self) {
            RENAME_DESTINATIONS.lock().remove(&self.0);
        }
    }

    #[cfg(all(test, not(windows)))]
    pub(crate) fn observe_rename_destination(source: &Path, hook: impl FnOnce(&Path) + Send + 'static) -> RenameDestinationGuard {
        assert!(
            RENAME_DESTINATIONS
                .lock()
                .insert(source.to_path_buf(), Box::new(hook))
                .is_none()
        );
        RenameDestinationGuard(source.to_path_buf())
    }

    #[cfg(all(test, not(windows)))]
    static HARDLINK_DESTINATIONS: LazyLock<Mutex<HashMap<PathBuf, RenameDestinationHook>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    #[cfg(all(test, not(windows)))]
    pub(crate) struct HardlinkDestinationGuard(PathBuf);
    #[cfg(all(test, not(windows)))]
    impl Drop for HardlinkDestinationGuard {
        fn drop(&mut self) {
            HARDLINK_DESTINATIONS.lock().remove(&self.0);
        }
    }
    #[cfg(all(test, not(windows)))]
    pub(crate) fn observe_hardlink_destination(
        source: &Path,
        hook: impl FnOnce(&Path) + Send + 'static,
    ) -> HardlinkDestinationGuard {
        assert!(
            HARDLINK_DESTINATIONS
                .lock()
                .insert(source.to_path_buf(), Box::new(hook))
                .is_none()
        );
        HardlinkDestinationGuard(source.to_path_buf())
    }
    #[cfg(all(test, not(windows)))]
    pub(super) fn run_hardlink_destination(source: &Path, destination: &Path) {
        let hook = HARDLINK_DESTINATIONS.lock().remove(source);
        if let Some(hook) = hook {
            hook(destination);
        }
    }

    #[cfg(all(test, not(windows)))]
    pub(crate) async fn drain_namespace_key(path: &Path) {
        drop(super::acquire_namespace_mutation_lease(path).await);
    }

    #[cfg(all(test, not(windows)))]
    pub(super) fn run_rename_destination(source: &Path, destination: &Path) {
        let hook = RENAME_DESTINATIONS.lock().remove(source);
        if let Some(hook) = hook {
            hook(destination);
        }
    }
}

/// Controlled application-test pause at an existing physical executor boundary.
#[cfg(feature = "test-util")]
pub struct LocalPublicationPause {
    _hook: prepared_publication_test_hooks::Guard,
    entered: oneshot::Receiver<()>,
    _release: std::sync::mpsc::Sender<()>,
}

#[cfg(feature = "test-util")]
pub use prepared_publication_test_hooks::Stage as LocalPublicationStage;

#[cfg(feature = "test-util")]
impl LocalPublicationPause {
    pub fn install(disk: &crate::disk::Disk, volume: &str, path: &str, stage: LocalPublicationStage) -> Result<Self> {
        let path = disk
            .get_object_path_for_io_if_local(volume, path)
            .ok_or(DiskError::DiskNotFound)??;
        let (entered_tx, entered) = oneshot::channel();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let hook = prepared_publication_test_hooks::install_at(stage, &path, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        Ok(Self {
            _hook: hook,
            entered,
            _release: release,
        })
    }

    pub async fn entered(&mut self) -> std::result::Result<(), oneshot::error::RecvError> {
        (&mut self.entered).await
    }
}

#[cfg(all(test, windows))]
pub(crate) mod windows_rename_test_hooks {
    use super::*;

    type Hook = Box<dyn FnOnce() + Send>;

    static BEFORE_SOURCE_WRITE: LazyLock<Mutex<HashMap<PathBuf, Hook>>> = LazyLock::new(|| Mutex::new(HashMap::new()));
    static BEFORE_PUBLICATION: LazyLock<Mutex<HashMap<PathBuf, Hook>>> = LazyLock::new(|| Mutex::new(HashMap::new()));
    static BEFORE_RENAME_RETRY: LazyLock<Mutex<HashMap<PathBuf, Hook>>> = LazyLock::new(|| Mutex::new(HashMap::new()));
    static GUARD_GENERATIONS: LazyLock<Mutex<HashMap<PathBuf, Vec<u64>>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(crate) fn install_before_source_write(path: &Path, hook: impl FnOnce() + Send + 'static) {
        BEFORE_SOURCE_WRITE.lock().insert(path.to_path_buf(), Box::new(hook));
    }

    pub(crate) fn run_before_source_write(path: &Path) {
        if let Some(hook) = BEFORE_SOURCE_WRITE.lock().remove(path) {
            let _pause = super::enter_blocking_test_hook();
            hook();
        }
    }

    pub(crate) fn install_before_publication(path: &Path, hook: impl FnOnce() + Send + 'static) {
        BEFORE_PUBLICATION.lock().insert(path.to_path_buf(), Box::new(hook));
    }

    pub(crate) fn run_before_publication(path: &Path) {
        if let Some(hook) = BEFORE_PUBLICATION.lock().remove(path) {
            let _pause = super::enter_blocking_test_hook();
            hook();
        }
    }

    pub(crate) fn install_before_rename_retry(path: &Path, hook: impl FnOnce() + Send + 'static) {
        BEFORE_RENAME_RETRY.lock().insert(path.to_path_buf(), Box::new(hook));
    }

    pub(crate) fn run_before_rename_retry(path: &Path) {
        if let Some(hook) = BEFORE_RENAME_RETRY.lock().remove(path) {
            let _pause = super::enter_blocking_test_hook();
            hook();
        }
    }

    pub(crate) fn observe_guard_generations(path: &Path) {
        GUARD_GENERATIONS.lock().insert(path.to_path_buf(), Vec::new());
    }

    pub(crate) fn record_guard_generation(path: &Path, generation: u64) {
        if let Some(generations) = GUARD_GENERATIONS.lock().get_mut(path) {
            generations.push(generation);
        }
    }

    pub(crate) fn take_guard_generations(path: &Path) -> Vec<u64> {
        GUARD_GENERATIONS.lock().remove(path).unwrap_or_default()
    }
}

/// Test-only hooks into the destination-parent walk of rename preparation.
///
/// Pruning and Windows sharing races live between syscalls inside
/// [`mkdir_all_below_existing_base_std`], so only an injection at that exact
/// point reproduces it deterministically. Hooks are keyed by the absolute path
/// of the component just opened and queued per path: a retrying preparation
/// visits the same component again, so a test models a pruner that keeps
/// walking upward by queueing one hook per visit.
#[cfg(all(test, any(unix, windows)))]
pub(crate) mod prepare_rename_test_hooks {
    use super::*;

    type Hook = Box<dyn FnOnce() + Send>;

    static AFTER_COMPONENT_OPENED: LazyLock<Mutex<HashMap<PathBuf, VecDeque<Hook>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(crate) fn queue_after_component_opened(path: &Path, hook: impl FnOnce() + Send + 'static) {
        AFTER_COMPONENT_OPENED
            .lock()
            .entry(path.to_path_buf())
            .or_default()
            .push_back(Box::new(hook));
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn has_hooks() -> bool {
        AFTER_COMPONENT_OPENED.lock().values().any(|q| !q.is_empty())
    }

    pub(crate) fn run_after_component_opened(path: &Path) {
        let hook = AFTER_COMPONENT_OPENED.lock().get_mut(path).and_then(VecDeque::pop_front);
        if let Some(hook) = hook {
            let _pause = super::enter_blocking_test_hook();
            hook();
        }
    }

    /// Hooks keyed by a directory component name, run before a Windows
    /// directory pin retries a transient sharing conflict on it.
    #[cfg(windows)]
    static BEFORE_COMPONENT_RETRY: LazyLock<Mutex<HashMap<std::ffi::OsString, Hook>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    #[cfg(windows)]
    pub(crate) fn install_before_component_retry(component: &std::ffi::OsStr, hook: impl FnOnce() + Send + 'static) {
        BEFORE_COMPONENT_RETRY.lock().insert(component.to_os_string(), Box::new(hook));
    }

    #[cfg(windows)]
    pub(crate) fn run_before_component_retry(component: &std::ffi::OsStr) {
        let hook = BEFORE_COMPONENT_RETRY.lock().remove(component);
        if let Some(hook) = hook {
            let _pause = super::enter_blocking_test_hook();
            hook();
        }
    }
}

/// Fsync a directory so recently created or renamed entries survive power loss.
/// No-op on non-Unix platforms where directories cannot be opened for syncing.
pub fn fsync_dir_std(dir: impl AsRef<Path>) -> io::Result<()> {
    fsync_directory_handle_std(dir.as_ref(), None)
}

pub(crate) fn fsync_directory_handle_std(dir: &Path, opened: Option<&std::fs::File>) -> io::Result<()> {
    #[cfg(all(test, not(windows)))]
    prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::DirFsync, dir);
    #[cfg(test)]
    {
        fsync_dir_recorder::record(dir);
    }
    #[cfg(any(test, all(feature = "test-util", unix)))]
    {
        if let Some(kind) = dir_fsync_failures::take(dir) {
            return Err(io::Error::from(kind));
        }
    }
    #[cfg(unix)]
    {
        let _sync = StageTimer::new(true, "disk_directory_open_fsync");
        match opened {
            Some(file) => file.sync_all()?,
            None => std::fs::File::open(dir)?.sync_all()?,
        }
    }
    #[cfg(not(unix))]
    let _ = (dir, opened);
    Ok(())
}

/// Fsync every directory in a pinned directory guard from the deepest component
/// up to the existing base, making each newly created child entry durable.
#[cfg(unix)]
pub(crate) fn fsync_directory_guard_std(guard: &ExistingBaseDirectoryGuard, dir_path: &Path, base_dir: &Path) -> io::Result<()> {
    use std::os::fd::AsFd;
    let relative = existing_base_directory_suffix(dir_path, base_dir)?;
    let mut paths = Vec::with_capacity(guard.len());
    let mut current = base_dir.to_path_buf();
    paths.push(current.clone());
    for component in relative.components() {
        match component {
            Component::Normal(component) => {
                current.push(component);
                paths.push(current.clone());
            }
            Component::CurDir => {}
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid directory guard path")),
        }
    }
    if guard.len() != paths.len() {
        return Err(io::Error::other("directory guard path mismatch"));
    }
    for (directory, path) in guard.iter().zip(paths.iter()).rev() {
        let opened = std::fs::File::from(directory.as_fd().try_clone_to_owned()?);
        fsync_directory_handle_std(path, Some(&opened))?;
    }
    Ok(())
}

/// Open an existing file to read it and flush it. Windows flushes only a
/// handle with write access, so the file is opened read-write there; other
/// platforms keep the read-only open that `sync_all` already accepts.
pub(crate) fn open_file_for_sync_std(path: &Path) -> io::Result<std::fs::File> {
    #[cfg(windows)]
    return std::fs::OpenOptions::new().read(true).write(true).open(path);
    #[cfg(not(windows))]
    std::fs::File::open(path)
}

/// Async wrapper around [`fsync_dir_std`]; runs the blocking Unix fsync off the runtime.
pub async fn fsync_dir(dir: impl AsRef<Path>) -> io::Result<()> {
    fsync_dir_with_owner(dir.as_ref(), None).await
}

const ENV_DST_DIR_FSYNC_GROUP_COMMIT_ENABLE: &str = "RUSTFS_EXPERIMENTAL_DST_DIR_FSYNC_GROUP_COMMIT_ENABLE";
const DEFAULT_DST_DIR_FSYNC_GROUP_COMMIT_ENABLE: bool = false;
const ENV_FILE_FDATASYNC_GROUP_COMMIT_ENABLE: &str = "RUSTFS_EXPERIMENTAL_FILE_FDATASYNC_GROUP_COMMIT_ENABLE";
const DEFAULT_FILE_FDATASYNC_GROUP_COMMIT_ENABLE: bool = false;
const ENV_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS: &str = "RUSTFS_EXPERIMENTAL_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS";
const DEFAULT_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS: u64 = 0;
const MAX_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS: u64 = 1_000;
const ENV_FILE_FDATASYNC_GROUP_COMMIT_FOLLOWER_TIMEOUT_MICROS: &str =
    "RUSTFS_EXPERIMENTAL_FILE_FDATASYNC_GROUP_COMMIT_FOLLOWER_TIMEOUT_MICROS";
const MAX_FILE_FDATASYNC_GROUP_COMMIT_FOLLOWER_TIMEOUT_MICROS: u64 = 1_000;
static FILE_FDATASYNC_GROUP_COMMIT_FOLLOWER_TIMEOUT: LazyLock<Duration> = LazyLock::new(|| {
    file_fdatasync_group_commit_follower_timeout_duration(rustfs_utils::get_env_u64(
        ENV_FILE_FDATASYNC_GROUP_COMMIT_FOLLOWER_TIMEOUT_MICROS,
        0,
    ))
});
#[cfg(not(test))]
const MAX_DST_DIR_FSYNC_GROUPS: usize = 1024;
#[cfg(test)]
const MAX_DST_DIR_FSYNC_GROUPS: usize = 4;
#[cfg(not(test))]
const MAX_DST_DIR_FSYNC_WAITERS: usize = 8192;
#[cfg(test)]
const MAX_DST_DIR_FSYNC_WAITERS: usize = 8;
#[cfg(not(test))]
const MAX_FILE_FDATASYNC_GROUPS: usize = 1024;
#[cfg(test)]
const MAX_FILE_FDATASYNC_GROUPS: usize = 4;
#[cfg(not(test))]
const MAX_FILE_FDATASYNC_WAITERS: usize = 8192;
#[cfg(test)]
const MAX_FILE_FDATASYNC_WAITERS: usize = 8;
#[cfg(not(test))]
const MAX_FILE_FDATASYNC_BATCH_FILES: usize = 1024;
#[cfg(test)]
const MAX_FILE_FDATASYNC_BATCH_FILES: usize = 8;
static DST_DIR_FSYNC_GROUP_COMMIT_ENABLED: LazyLock<bool> = LazyLock::new(|| {
    rustfs_utils::get_env_bool(ENV_DST_DIR_FSYNC_GROUP_COMMIT_ENABLE, DEFAULT_DST_DIR_FSYNC_GROUP_COMMIT_ENABLE)
});
static FILE_FDATASYNC_GROUP_COMMIT_ENABLED: LazyLock<bool> = LazyLock::new(|| {
    rustfs_utils::get_env_bool(ENV_FILE_FDATASYNC_GROUP_COMMIT_ENABLE, DEFAULT_FILE_FDATASYNC_GROUP_COMMIT_ENABLE)
});
fn file_fdatasync_group_commit_follower_timeout_duration(timeout_micros: u64) -> Duration {
    Duration::from_micros(timeout_micros.min(MAX_FILE_FDATASYNC_GROUP_COMMIT_FOLLOWER_TIMEOUT_MICROS))
}

fn file_fdatasync_group_commit_wait_duration(wait_micros: u64) -> Duration {
    Duration::from_micros(wait_micros.min(MAX_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS))
}

static FILE_FDATASYNC_GROUP_COMMIT_WAIT: LazyLock<Duration> = LazyLock::new(|| {
    file_fdatasync_group_commit_wait_duration(rustfs_utils::get_env_u64(
        ENV_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS,
        DEFAULT_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS,
    ))
});

#[cfg(test)]
mod dst_dir_fsync_group_commit_override {
    use std::sync::{Mutex, MutexGuard, PoisonError, RwLock};

    static OVERRIDE: RwLock<Option<bool>> = RwLock::new(None);
    static SERIAL: Mutex<()> = Mutex::new(());

    pub(crate) fn get() -> Option<bool> {
        *OVERRIDE.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) struct OverrideGuard {
        _serial: MutexGuard<'static, ()>,
    }

    impl Drop for OverrideGuard {
        fn drop(&mut self) {
            *OVERRIDE.write().unwrap_or_else(PoisonError::into_inner) = None;
        }
    }

    pub(crate) fn set(enabled: bool) -> OverrideGuard {
        let serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
        *OVERRIDE.write().unwrap_or_else(PoisonError::into_inner) = Some(enabled);
        OverrideGuard { _serial: serial }
    }
}

#[cfg(test)]
pub(crate) fn set_dst_dir_fsync_group_commit_for_test(enabled: bool) -> dst_dir_fsync_group_commit_override::OverrideGuard {
    dst_dir_fsync_group_commit_override::set(enabled)
}

pub(crate) fn dst_dir_fsync_group_commit_enabled() -> bool {
    #[cfg(test)]
    if let Some(enabled) = dst_dir_fsync_group_commit_override::get() {
        return enabled;
    }

    *DST_DIR_FSYNC_GROUP_COMMIT_ENABLED
}

#[cfg(test)]
mod file_fdatasync_group_commit_override {
    use std::sync::{Mutex, MutexGuard, PoisonError, RwLock};

    static OVERRIDE: RwLock<Option<bool>> = RwLock::new(None);
    static WAIT_OVERRIDE_MICROS: RwLock<Option<u64>> = RwLock::new(None);
    static FOLLOWER_TIMEOUT_OVERRIDE_MICROS: RwLock<Option<u64>> = RwLock::new(None);
    static SERIAL: Mutex<()> = Mutex::new(());

    pub(crate) fn get() -> Option<bool> {
        *OVERRIDE.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) struct OverrideGuard {
        _serial: MutexGuard<'static, ()>,
    }

    impl Drop for OverrideGuard {
        fn drop(&mut self) {
            *OVERRIDE.write().unwrap_or_else(PoisonError::into_inner) = None;
            *WAIT_OVERRIDE_MICROS.write().unwrap_or_else(PoisonError::into_inner) = None;
            *FOLLOWER_TIMEOUT_OVERRIDE_MICROS
                .write()
                .unwrap_or_else(PoisonError::into_inner) = None;
        }
    }

    pub(crate) fn set(enabled: bool) -> OverrideGuard {
        let serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
        *OVERRIDE.write().unwrap_or_else(PoisonError::into_inner) = Some(enabled);
        OverrideGuard { _serial: serial }
    }

    pub(crate) fn set_wait_micros(wait_micros: u64) {
        *WAIT_OVERRIDE_MICROS.write().unwrap_or_else(PoisonError::into_inner) = Some(wait_micros);
    }

    pub(crate) fn wait_micros() -> Option<u64> {
        *WAIT_OVERRIDE_MICROS.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn set_follower_timeout_micros(timeout_micros: u64) {
        *FOLLOWER_TIMEOUT_OVERRIDE_MICROS
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(timeout_micros);
    }

    pub(crate) fn follower_timeout_micros() -> Option<u64> {
        *FOLLOWER_TIMEOUT_OVERRIDE_MICROS
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
pub(crate) fn set_file_fdatasync_group_commit_for_test(enabled: bool) -> file_fdatasync_group_commit_override::OverrideGuard {
    file_fdatasync_group_commit_override::set(enabled)
}

#[cfg(test)]
fn set_file_fdatasync_group_commit_wait_for_test(wait_micros: u64) {
    file_fdatasync_group_commit_override::set_wait_micros(wait_micros);
}

pub(crate) fn file_fdatasync_group_commit_enabled() -> bool {
    #[cfg(test)]
    if let Some(enabled) = file_fdatasync_group_commit_override::get() {
        return enabled;
    }

    *FILE_FDATASYNC_GROUP_COMMIT_ENABLED
}

fn file_fdatasync_group_commit_wait() -> Duration {
    #[cfg(test)]
    if let Some(wait_micros) = file_fdatasync_group_commit_override::wait_micros() {
        return file_fdatasync_group_commit_wait_duration(wait_micros);
    }

    *FILE_FDATASYNC_GROUP_COMMIT_WAIT
}

fn file_fdatasync_group_commit_follower_timeout() -> Duration {
    #[cfg(test)]
    if let Some(timeout_micros) = file_fdatasync_group_commit_override::follower_timeout_micros() {
        return file_fdatasync_group_commit_follower_timeout_duration(timeout_micros);
    }
    *FILE_FDATASYNC_GROUP_COMMIT_FOLLOWER_TIMEOUT
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct DstDirFsyncGroupKey {
    canonical_path: PathBuf,
    // A batch must execute in the same resource class as its producers.
    isolated: bool,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

impl DstDirFsyncGroupKey {
    fn from_metadata(canonical_path: PathBuf, metadata: std::fs::Metadata) -> io::Result<Self> {
        if !metadata.is_dir() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "dst dir fsync group key must be a directory"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(Self {
                canonical_path,
                isolated: FSYNC_ON_CURRENT_RUNTIME.get(),
                dev: metadata.dev(),
                ino: metadata.ino(),
            })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {
                canonical_path,
                isolated: FSYNC_ON_CURRENT_RUNTIME.get(),
            })
        }
    }
}

struct OpenedDstDirFsyncGroup {
    key: DstDirFsyncGroupKey,
    #[cfg(any(test, not(unix)))]
    dir: PathBuf,
    #[cfg(unix)]
    dir_file: Arc<std::fs::File>,
}

impl OpenedDstDirFsyncGroup {
    fn open(dir: &Path) -> io::Result<Self> {
        let canonical_path = dir.canonicalize()?;
        #[cfg(unix)]
        {
            let file = std::fs::File::open(&canonical_path)?;
            let key = DstDirFsyncGroupKey::from_metadata(canonical_path, file.metadata()?)?;
            #[cfg(test)]
            let dir = key.canonical_path.clone();
            Ok(Self {
                key,
                #[cfg(test)]
                dir,
                dir_file: Arc::new(file),
            })
        }
        #[cfg(not(unix))]
        {
            let metadata = std::fs::metadata(&canonical_path)?;
            let key = DstDirFsyncGroupKey::from_metadata(canonical_path, metadata)?;
            let dir = key.canonical_path.clone();
            Ok(Self { key, dir })
        }
    }

    #[cfg(target_os = "linux")]
    fn from_file(dir: &Path, file: Arc<std::fs::File>) -> io::Result<Self> {
        let key = DstDirFsyncGroupKey::from_metadata(dir.canonicalize()?, file.metadata()?)?;
        Ok(Self {
            #[cfg(test)]
            dir: key.canonical_path.clone(),
            key,
            dir_file: file,
        })
    }
}

struct DstDirFsyncWaiter {
    owner: DstDirFsyncOwner,
    enqueued_at: Option<std::time::Instant>,
    result_tx: oneshot::Sender<SharedDstDirFsyncResult>,
}

#[derive(Default)]
struct DstDirFsyncOwner {
    _namespace: Option<Arc<dyn Send + Sync>>,
    _resource: Option<super::io_admission::ResourceIoUnit>,
    disk_permit: Option<Arc<OwnedSemaphorePermit>>,
}

#[derive(Clone)]
struct SharedDstDirFsyncError {
    kind: io::ErrorKind,
    message: Arc<str>,
}

impl SharedDstDirFsyncError {
    fn from_error(err: io::Error) -> Self {
        Self {
            kind: err.kind(),
            message: Arc::from(err.to_string()),
        }
    }

    fn into_error(self) -> io::Error {
        io::Error::new(self.kind, self.message.to_string())
    }
}

type SharedDstDirFsyncResult = std::result::Result<(), SharedDstDirFsyncError>;

struct DstDirFsyncGroup {
    key: DstDirFsyncGroupKey,
    #[cfg(any(test, not(unix)))]
    dir: PathBuf,
    #[cfg(unix)]
    dir_file: Arc<std::fs::File>,
    inner: Mutex<DstDirFsyncGroupInner>,
}

#[derive(Default)]
struct DstDirFsyncGroupInner {
    worker_running: bool,
    pending: VecDeque<DstDirFsyncWaiter>,
}

#[derive(Default)]
struct DstDirFsyncGroupCommit {
    inner: Mutex<DstDirFsyncGroupCommitInner>,
}

#[derive(Default)]
struct DstDirFsyncGroupCommitInner {
    groups: HashMap<DstDirFsyncGroupKey, Arc<DstDirFsyncGroup>>,
    total_waiters: usize,
}

static DST_DIR_FSYNC_GROUP_COMMIT: LazyLock<DstDirFsyncGroupCommit> = LazyLock::new(DstDirFsyncGroupCommit::default);

impl DstDirFsyncGroupCommit {
    // Lock order: registry first, then per-group state. No path may hold a
    // group lock while acquiring the registry lock.
    fn enqueue_opened(
        &self,
        opened: OpenedDstDirFsyncGroup,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        admission: Option<&FileSyncAdmission>,
    ) -> io::Result<(oneshot::Receiver<SharedDstDirFsyncResult>, Option<Arc<DstDirFsyncGroup>>)> {
        let (result_tx, result_rx) = oneshot::channel();
        let mut registry = self.inner.lock();
        if registry.total_waiters >= MAX_DST_DIR_FSYNC_WAITERS {
            drop(registry);
            rustfs_io_metrics::record_put_rename_dst_dir_fsync_group_enqueue("waiter_limit");
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "dst dir fsync group commit waiter limit reached",
            ));
        }
        let group = if let Some(group) = registry.groups.get(&opened.key) {
            group.clone()
        } else {
            if registry.groups.len() >= MAX_DST_DIR_FSYNC_GROUPS {
                drop(registry);
                rustfs_io_metrics::record_put_rename_dst_dir_fsync_group_enqueue("group_limit");
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "dst dir fsync group commit active group limit reached",
                ));
            }
            let group = Arc::new(DstDirFsyncGroup {
                key: opened.key.clone(),
                #[cfg(any(test, not(unix)))]
                dir: opened.dir,
                #[cfg(unix)]
                dir_file: opened.dir_file,
                inner: Mutex::new(DstDirFsyncGroupInner::default()),
            });
            registry.groups.insert(opened.key, group.clone());
            group
        };
        let mut group_state = group.inner.lock();
        group_state.pending.push_back(DstDirFsyncWaiter {
            result_tx,
            enqueued_at: rustfs_io_metrics::put_stage_timer(),
            owner: DstDirFsyncOwner {
                _namespace: namespace_owner,
                _resource: super::io_admission::current_resource_unit(),
                disk_permit: admission.map(|admission| Arc::clone(&admission.disk_permit)),
            },
        });
        let start_worker = !group_state.worker_running;
        if start_worker {
            group_state.worker_running = true;
        }
        registry.total_waiters += 1;
        drop(group_state);
        drop(registry);
        rustfs_io_metrics::record_put_rename_dst_dir_fsync_group_enqueue("accepted");
        #[cfg(test)]
        fsync_dir_recorder::run_after_group_enqueue(&group.dir);

        Ok((result_rx, start_worker.then_some(group)))
    }

    fn complete_batch(&self, count: usize) {
        let mut registry = self.inner.lock();
        registry.total_waiters = registry.total_waiters.saturating_sub(count);
    }

    fn remove_idle_group(&self, group: &Arc<DstDirFsyncGroup>) {
        let mut registry = self.inner.lock();
        let group_state = group.inner.lock();
        if !group_state.worker_running
            && group_state.pending.is_empty()
            && registry
                .groups
                .get(&group.key)
                .is_some_and(|registered| Arc::ptr_eq(registered, group))
        {
            registry.groups.remove(&group.key);
        }
    }

    #[cfg(test)]
    fn counts_for_test(&self) -> (usize, usize) {
        let registry = self.inner.lock();
        (registry.groups.len(), registry.total_waiters)
    }

    #[cfg(test)]
    fn clear_for_test(&self) {
        let mut registry = self.inner.lock();
        registry.groups.clear();
        registry.total_waiters = 0;
    }

    #[cfg(test)]
    fn enqueue_for_test(
        &self,
        dir: &Path,
    ) -> io::Result<(oneshot::Receiver<SharedDstDirFsyncResult>, Option<Arc<DstDirFsyncGroup>>)> {
        self.enqueue_opened(OpenedDstDirFsyncGroup::open(dir)?, None, None)
    }
}

#[cfg(unix)]
async fn fsync_open_dst_dir_group(group: &DstDirFsyncGroup, namespace_owners: Vec<DstDirFsyncOwner>) -> io::Result<()> {
    #[cfg(test)]
    let dir = group.dir.clone();
    let dir_file = group.dir_file.clone();
    fsync_spawn_blocking(move || {
        // The batch worker may be cancelled while this syscall is still running.
        let _namespace_owners = namespace_owners;
        #[cfg(all(test, not(windows)))]
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::DirFsync, &dir);
        #[cfg(test)]
        {
            if let Some(kind) = fsync_dir_recorder::take_grouped_failure(&dir) {
                return Err(io::Error::new(kind, "injected grouped dst dir fsync failure"));
            }
            fsync_dir_recorder::record(&dir);
        }
        let result = dir_file.sync_all();
        rustfs_io_metrics::record_put_rename_dst_dir_fsync_group_physical_sync(result.is_ok());
        result
    })
    .await
    .map_err(|err| io::Error::other(format!("blocking dst dir group fsync failed: {err}")))?
}

#[cfg(not(unix))]
async fn fsync_open_dst_dir_group(group: &DstDirFsyncGroup, namespace_owners: Vec<DstDirFsyncOwner>) -> io::Result<()> {
    let _namespace_owners = namespace_owners;
    fsync_dir(&group.dir).await
}

struct DstDirFsyncWorkerGuard {
    group: Arc<DstDirFsyncGroup>,
    in_flight: usize,
    armed: bool,
}

impl Drop for DstDirFsyncWorkerGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // Cancellation must release queued owners, but the physical batch keeps
        // its own owners until its blocking syscall returns.
        let pending = {
            let mut registry = DST_DIR_FSYNC_GROUP_COMMIT.inner.lock();
            let mut group_state = self.group.inner.lock();
            let pending = std::mem::take(&mut group_state.pending);
            group_state.worker_running = false;
            if registry
                .groups
                .get(&self.group.key)
                .is_some_and(|group| Arc::ptr_eq(group, &self.group))
            {
                registry.total_waiters = registry.total_waiters.saturating_sub(pending.len() + self.in_flight);
                registry.groups.remove(&self.group.key);
            }
            pending
        };
        // Lease and channel destructors must run outside the registry locks.
        drop(pending);
    }
}

fn run_dst_dir_fsync_group_worker(
    group: Arc<DstDirFsyncGroup>,
    global_permits: &Semaphore,
) -> impl std::future::Future<Output = ()> + '_ {
    // Capture before spawning: shutdown may drop the future without polling it.
    let worker_guard = DstDirFsyncWorkerGuard {
        group: group.clone(),
        in_flight: 0,
        armed: true,
    };
    async move {
        let mut worker_guard = worker_guard;
        loop {
            #[cfg(test)]
            fsync_dir_recorder::run_before_group_batch(&group.dir);
            tokio::task::yield_now().await;
            let (mut batch, drained_at) = {
                let mut group_state = group.inner.lock();
                let drained_at = rustfs_io_metrics::put_stage_timer();
                (group_state.pending.drain(..).collect::<Vec<_>>(), drained_at)
            };
            if batch.is_empty() {
                let mut group_state = group.inner.lock();
                worker_guard.armed = false;
                group_state.worker_running = false;
                drop(group_state);
                DST_DIR_FSYNC_GROUP_COMMIT.remove_idle_group(&group);
                return;
            }
            worker_guard.in_flight = batch.len();
            rustfs_io_metrics::record_put_rename_dst_dir_fsync_group_batch(batch.len());
            if let Some(drained_at) = drained_at {
                for waiter in &batch {
                    if let Some(enqueued_at) = waiter.enqueued_at {
                        rustfs_io_metrics::record_put_rename_dst_dir_fsync_group_queue_wait(
                            drained_at.saturating_duration_since(enqueued_at),
                        );
                    }
                }
            }

            #[cfg(test)]
            fsync_dir_recorder::record_grouped(&group.dir, batch.len());
            let owners: Vec<_> = batch
                .iter_mut()
                .filter_map(|waiter| {
                    let owner = std::mem::take(&mut waiter.owner);
                    (owner._namespace.is_some() || owner._resource.is_some() || owner.disk_permit.is_some()).then_some(owner)
                })
                .collect();
            let result = async {
                // The waiters already hold their disk admission. Reserve one global slot
                // per physical sync, keeping it with the worker so shutdown can release it.
                let _global_permit = if owners.iter().any(|owner| owner.disk_permit.is_some()) {
                    Some(acquire_global_file_sync_permit(global_permits).await?)
                } else {
                    None
                };
                fsync_open_dst_dir_group(&group, owners).await
            }
            .await
            .map_err(SharedDstDirFsyncError::from_error);
            let batch_len = batch.len();
            DST_DIR_FSYNC_GROUP_COMMIT.complete_batch(batch_len);
            worker_guard.in_flight = 0;

            let should_stop = {
                let mut group_state = group.inner.lock();
                if group_state.pending.is_empty() {
                    worker_guard.armed = false;
                    group_state.worker_running = false;
                    true
                } else {
                    false
                }
            };
            if should_stop {
                DST_DIR_FSYNC_GROUP_COMMIT.remove_idle_group(&group);
            }
            for waiter in batch {
                let _ = waiter.result_tx.send(result.clone());
            }
            if should_stop {
                return;
            }
        }
    }
}

#[cfg(any(test, not(target_os = "linux")))]
async fn fsync_dst_dir_group_commit_with_enabled(
    dir: impl AsRef<Path>,
    enabled: bool,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<()> {
    fsync_dst_dir_group_commit_opened(dir.as_ref(), enabled, namespace_owner, None, None).await
}

async fn fsync_dst_dir_group_commit_opened(
    dir: &Path,
    enabled: bool,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
    opened: Option<Arc<std::fs::File>>,
    admission: Option<&FileSyncAdmission>,
) -> io::Result<()> {
    if !enabled {
        if let Some(file) = opened {
            let dir = dir.to_path_buf();
            return fsync_spawn_blocking(move || {
                let _owner = namespace_owner;
                fsync_directory_handle_std(&dir, Some(&file))
            })
            .await?;
        }
        return fsync_dir_with_owner(dir, namespace_owner).await;
    }

    let dir = dir.to_path_buf();
    let opened = super::io_admission::spawn_blocking_with_disk_io_permit(None, move || {
        #[cfg(target_os = "linux")]
        if let Some(file) = opened {
            return OpenedDstDirFsyncGroup::from_file(&dir, file);
        }
        #[cfg(not(target_os = "linux"))]
        let _ = opened;
        OpenedDstDirFsyncGroup::open(&dir)
    })
    .await
    .map_err(|err| io::Error::other(format!("blocking dst dir group open failed: {err}")))??;
    let (result_rx, worker) = DST_DIR_FSYNC_GROUP_COMMIT.enqueue_opened(opened, namespace_owner, admission)?;
    if let Some(group) = worker {
        tokio::spawn(run_dst_dir_fsync_group_worker(group, &FILE_SYNC_PERMITS));
    }

    match result_rx.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(err.into_error()),
        Err(_) => Err(io::Error::other("dst dir fsync group worker dropped the waiter")),
    }
}

pub(crate) fn fsync_commit_directory_limited_std(dir: &Path, guard: &RenameCommitGuard) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        if dir != guard.directories.destination_path {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "sync directory does not match commit guard"));
        }
        let file = &guard
            .directories
            .destination
            .get()
            .ok_or_else(|| io::Error::other("commit directory was not published"))?
            .file;
        #[cfg(test)]
        fsync_dir_recorder::record_limited(dir);
        fsync_directory_handle_std(dir, Some(file))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = guard;
        fsync_dir_limited_std(dir)
    }
}

pub(crate) fn fsync_dir_limited_std(dir: &Path) -> io::Result<()> {
    #[cfg(all(test, unix))]
    fsync_dir_recorder::record_limited(dir);
    fsync_dir_std(dir)
}

pub(crate) fn fsync_commit_ancestor_directory_limited_std(
    dir: &Path,
    base_dir: &Path,
    step_from_destination: usize,
    guard: &RenameCommitGuard,
) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    if base_dir == guard.directories.destination_base
        && guard.directories.destination_path.ancestors().nth(1 + step_from_destination) == Some(dir)
        && let Some(ancestors) = guard.directories.destination_ancestors.get()
        && let Some(idx) = ancestors.len().checked_sub(1 + step_from_destination)
        && let Some(file) = ancestors.get(idx)
    {
        #[cfg(test)]
        fsync_dir_recorder::record_limited(dir);
        return fsync_directory_handle_std(dir, Some(file));
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (base_dir, step_from_destination, guard);
    fsync_dir_limited_std(dir)
}

/// Reuse the published directory without bypassing group commit or sync admission.
pub(crate) async fn fsync_commit_directory(
    dir: &Path,
    guard: &RenameCommitGuard,
    lease: Arc<NamespaceMutationLease>,
    admission: Option<&FileSyncAdmission>,
) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        if dir != guard.directories.destination_path {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "sync directory does not match commit guard"));
        }
        let file = guard
            .directories
            .destination
            .get()
            .ok_or_else(|| io::Error::other("commit directory was not published"))?
            .file
            .clone();
        let grouped = dst_dir_fsync_group_commit_enabled();
        if !grouped && let Some(admission) = admission {
            let dir = dir.to_path_buf();
            return run_blocking_namespace_file_sync_operation(lease, admission, move || {
                #[cfg(test)]
                fsync_dir_recorder::record_limited(&dir);
                fsync_directory_handle_std(&dir, Some(&file))
            })
            .await;
        }
        fsync_dst_dir_group_commit_opened(dir, grouped, Some(lease), Some(file), admission).await
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = guard;
        match admission {
            Some(admission) => fsync_dst_dir_group_commit_or_namespace_file_sync_limit(dir, lease, admission).await,
            None => fsync_dst_dir_group_commit(dir, Some(lease)).await,
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn fsync_dst_dir_group_commit(
    dir: impl AsRef<Path>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<()> {
    fsync_dst_dir_group_commit_with_enabled(dir, dst_dir_fsync_group_commit_enabled(), namespace_owner).await
}

#[cfg(not(target_os = "linux"))]
pub(crate) async fn fsync_dst_dir_group_commit_or_namespace_file_sync_limit(
    dir: impl AsRef<Path>,
    lease: Arc<NamespaceMutationLease>,
    admission: &FileSyncAdmission,
) -> io::Result<()> {
    if dst_dir_fsync_group_commit_enabled() {
        fsync_dst_dir_group_commit_opened(dir.as_ref(), true, Some(lease), None, Some(admission)).await
    } else {
        fsync_dir_with_namespace_file_sync_limit(dir, lease, admission).await
    }
}

#[cfg(test)]
pub(crate) async fn fsync_dst_dir_group_commit_for_test(dir: impl AsRef<Path>, enabled: bool) -> io::Result<()> {
    fsync_dst_dir_group_commit_with_enabled(dir, enabled, None).await
}

#[cfg(test)]
pub(crate) fn dst_dir_fsync_group_commit_counts_for_test() -> (usize, usize) {
    DST_DIR_FSYNC_GROUP_COMMIT.counts_for_test()
}

#[cfg(test)]
fn clear_dst_dir_fsync_group_commit_for_test() {
    DST_DIR_FSYNC_GROUP_COMMIT.clear_for_test();
}

type FileFdatasyncGroupKey = (usize, bool);

struct FileFdatasyncWaiter {
    id: u64,
    files: Vec<PathBuf>,
    resource_unit: Option<super::io_admission::ResourceIoUnit>,
    enqueued_at: Option<Instant>,
    wait_role: &'static str,
    result_tx: oneshot::Sender<SharedFileFdatasyncResult>,
}

struct FileFdatasyncEnqueued {
    result_rx: oneshot::Receiver<SharedFileFdatasyncResult>,
    worker: Option<Arc<FileFdatasyncGroup>>,
    follower: Option<FileFdatasyncFollower>,
}

struct FileFdatasyncFollower {
    group: Arc<FileFdatasyncGroup>,
    id: u64,
    slot: usize,
}

#[derive(Clone)]
struct SharedFileFdatasyncError {
    kind: io::ErrorKind,
    message: Arc<str>,
}

impl SharedFileFdatasyncError {
    fn from_error(err: io::Error) -> Self {
        Self {
            kind: err.kind(),
            message: Arc::from(err.to_string()),
        }
    }

    fn into_error(self) -> io::Error {
        io::Error::new(self.kind, self.message.to_string())
    }
}

type SharedFileFdatasyncResult = std::result::Result<(), SharedFileFdatasyncError>;

struct FileFdatasyncGroup {
    key: FileFdatasyncGroupKey,
    disk_permits: Weak<Semaphore>,
    inner: Mutex<FileFdatasyncGroupInner>,
}

#[derive(Default)]
struct FileFdatasyncGroupInner {
    worker_running: bool,
    next_waiter_id: u64,
    pending_files: usize,
    pending: Slab<FileFdatasyncWaiter>,
}

#[derive(Default)]
struct FileFdatasyncGroupCommit {
    inner: Mutex<FileFdatasyncGroupCommitInner>,
}

#[derive(Default)]
struct FileFdatasyncGroupCommitInner {
    groups: HashMap<FileFdatasyncGroupKey, Arc<FileFdatasyncGroup>>,
    total_waiters: usize,
    total_files: usize,
}

static FILE_FDATASYNC_GROUP_COMMIT: LazyLock<FileFdatasyncGroupCommit> = LazyLock::new(FileFdatasyncGroupCommit::default);

impl FileFdatasyncGroupCommit {
    // Lock order: registry first, then per-group state. No path may hold a
    // group lock while acquiring the registry lock.
    fn enqueue(
        &self,
        disk_permits: Arc<Semaphore>,
        files: Vec<PathBuf>,
        track_follower: bool,
    ) -> io::Result<FileFdatasyncEnqueued> {
        if files.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "file fdatasync group commit needs at least one file",
            ));
        }
        let (result_tx, result_rx) = oneshot::channel();
        let key = (Arc::as_ptr(&disk_permits) as usize, FSYNC_ON_CURRENT_RUNTIME.get());
        let mut registry = self.inner.lock();
        // A retired limiter can still have queued or native work. Its worker
        // owns the registry entry and returns that budget on completion/cancel.
        if registry.total_waiters >= MAX_FILE_FDATASYNC_WAITERS {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "file fdatasync group commit waiter limit reached",
            ));
        }
        if registry.total_files.saturating_add(files.len()) > MAX_FILE_FDATASYNC_BATCH_FILES {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "file fdatasync group commit file limit reached",
            ));
        }
        let group = if let Some(group) = registry.groups.get(&key) {
            group.clone()
        } else {
            if registry.groups.len() >= MAX_FILE_FDATASYNC_GROUPS {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "file fdatasync group commit active group limit reached",
                ));
            }
            let group = Arc::new(FileFdatasyncGroup {
                key,
                disk_permits: Arc::downgrade(&disk_permits),
                inner: Mutex::new(FileFdatasyncGroupInner::default()),
            });
            registry.groups.insert(key, group.clone());
            group
        };
        let file_count = files.len();
        let mut group_state = group.inner.lock();
        let id = group_state.next_waiter_id;
        group_state.next_waiter_id = id
            .checked_add(1)
            .ok_or_else(|| io::Error::new(io::ErrorKind::WouldBlock, "file fdatasync group waiter identity exhausted"))?;
        let start_worker = !group_state.worker_running;
        let wait_role = if start_worker {
            rustfs_io_metrics::PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_LEADER
        } else {
            rustfs_io_metrics::PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_FOLLOWER
        };
        let slot = group_state.pending.insert(FileFdatasyncWaiter {
            id,
            files,
            resource_unit: super::io_admission::current_resource_unit(),
            enqueued_at: rustfs_io_metrics::put_stage_timer(),
            wait_role,
            result_tx,
        });
        group_state.pending_files += file_count;
        if start_worker {
            group_state.worker_running = true;
        }
        rustfs_io_metrics::record_put_rename_fdatasync_group_outstanding(
            rustfs_io_metrics::PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_ENQUEUE_WAITERS,
            group_state.pending.len(),
        );
        rustfs_io_metrics::record_put_rename_fdatasync_group_outstanding(
            rustfs_io_metrics::PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_ENQUEUE_FILES,
            group_state.pending_files,
        );
        registry.total_waiters += 1;
        registry.total_files += file_count;
        drop(group_state);
        drop(registry);
        let follower = (!start_worker && track_follower).then(|| FileFdatasyncFollower {
            group: group.clone(),
            id,
            slot,
        });
        Ok(FileFdatasyncEnqueued {
            result_rx,
            worker: start_worker.then_some(group),
            follower,
        })
    }

    fn take_queued_follower(&self, follower: &FileFdatasyncFollower) -> Option<FileFdatasyncWaiter> {
        // Match enqueue's registry -> group order. Draining the queue and
        // detaching a follower are mutually exclusive ownership transfers.
        let mut registry = self.inner.lock();
        if !registry
            .groups
            .get(&follower.group.key)
            .is_some_and(|group| Arc::ptr_eq(group, &follower.group))
        {
            return None;
        }
        let mut state = follower.group.inner.lock();
        // A drained slab can reuse a slot while its old native batch is still
        // running. The monotonic identity rejects stale follower tickets.
        if state.pending.get(follower.slot)?.id != follower.id {
            return None;
        }
        let waiter = state.pending.try_remove(follower.slot)?;
        state.pending_files -= waiter.files.len();
        registry.total_waiters -= 1;
        registry.total_files -= waiter.files.len();
        Some(waiter)
    }

    fn complete_batch(&self, waiters: usize, files: usize) {
        let mut registry = self.inner.lock();
        registry.total_waiters = registry.total_waiters.saturating_sub(waiters);
        registry.total_files = registry.total_files.saturating_sub(files);
    }

    fn remove_idle_group(&self, group: &Arc<FileFdatasyncGroup>) {
        let mut registry = self.inner.lock();
        let group_state = group.inner.lock();
        if !group_state.worker_running
            && group_state.pending.is_empty()
            && registry
                .groups
                .get(&group.key)
                .is_some_and(|registered| Arc::ptr_eq(registered, group))
        {
            registry.groups.remove(&group.key);
        }
    }

    #[cfg(test)]
    fn counts_for_test(&self) -> (usize, usize, usize) {
        let registry = self.inner.lock();
        (registry.groups.len(), registry.total_waiters, registry.total_files)
    }

    #[cfg(test)]
    fn clear_for_test(&self) {
        let mut registry = self.inner.lock();
        registry.groups.clear();
        registry.total_waiters = 0;
        registry.total_files = 0;
    }
}

struct FileFdatasyncWorkerGuard {
    group: Arc<FileFdatasyncGroup>,
    in_flight_waiters: usize,
    in_flight_files: usize,
    armed: bool,
}

impl FileFdatasyncWorkerGuard {
    fn claim_batch(&mut self) -> Option<Vec<FileFdatasyncWaiter>> {
        let mut state = self.group.inner.lock();
        if state.pending.is_empty() {
            // Publish idleness while still excluding enqueue. A successor can
            // then claim worker ownership before this worker removes the group.
            state.worker_running = false;
            self.armed = false;
            return None;
        }
        self.in_flight_waiters = state.pending.len();
        self.in_flight_files = std::mem::take(&mut state.pending_files);
        Some(state.pending.drain().collect())
    }

    fn complete_batch(&mut self) -> bool {
        FILE_FDATASYNC_GROUP_COMMIT.complete_batch(self.in_flight_waiters, self.in_flight_files);
        self.in_flight_waiters = 0;
        self.in_flight_files = 0;
        let mut state = self.group.inner.lock();
        if !state.pending.is_empty() {
            return false;
        }
        state.worker_running = false;
        self.armed = false;
        true
    }
}

impl Drop for FileFdatasyncWorkerGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let pending = {
            // Same registry -> group order as enqueue and normal completion.
            let mut registry = FILE_FDATASYNC_GROUP_COMMIT.inner.lock();
            let mut state = self.group.inner.lock();
            let pending = std::mem::take(&mut state.pending);
            let pending_files = std::mem::take(&mut state.pending_files);
            state.worker_running = false;
            if registry
                .groups
                .get(&self.group.key)
                .is_some_and(|group| Arc::ptr_eq(group, &self.group))
            {
                registry.total_waiters = registry.total_waiters.saturating_sub(pending.len() + self.in_flight_waiters);
                registry.total_files = registry.total_files.saturating_sub(pending_files + self.in_flight_files);
                registry.groups.remove(&self.group.key);
            }
            pending
        };
        // Queued work never reached the disk; native work retains its own units.
        // Destructors and notification wakeups run outside the registry locks.
        drop(pending);
    }
}

fn run_file_fdatasync_group_worker(group: Arc<FileFdatasyncGroup>) -> impl std::future::Future<Output = ()> {
    // Capture before spawning so even an unpolled worker releases its queue.
    let worker_guard = FileFdatasyncWorkerGuard {
        group: group.clone(),
        in_flight_waiters: 0,
        in_flight_files: 0,
        armed: true,
    };
    async move {
        let mut worker_guard = worker_guard;
        loop {
            #[cfg(test)]
            file_sync_probe::run_before_group_batch();
            tokio::task::yield_now().await;
            let wait = file_fdatasync_group_commit_wait();
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
            let Some(mut batch) = worker_guard.claim_batch() else {
                #[cfg(test)]
                file_sync_probe::run_after_empty_group_batch();
                FILE_FDATASYNC_GROUP_COMMIT.remove_idle_group(&group);
                return;
            };
            let batch_file_count = worker_guard.in_flight_files;
            rustfs_io_metrics::record_put_rename_fdatasync_group_outstanding(
                rustfs_io_metrics::PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_BATCH_WAITERS,
                batch.len(),
            );
            rustfs_io_metrics::record_put_rename_fdatasync_group_outstanding(
                rustfs_io_metrics::PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_BATCH_FILES,
                batch_file_count,
            );
            for waiter in &batch {
                if let Some(enqueued_at) = waiter.enqueued_at {
                    rustfs_io_metrics::record_put_rename_fdatasync_group_wait(
                        waiter.wait_role,
                        enqueued_at.elapsed().as_secs_f64() * 1000.0,
                    );
                }
            }
            // Move each producer's existing path buffer and unit into the physical
            // batch. No path cloning or separate resource-owner allocation is needed.
            let mut batch_files: Vec<_> = batch
                .iter_mut()
                .map(|waiter| (std::mem::take(&mut waiter.files), waiter.resource_unit.take(), Ok(())))
                .collect();
            #[cfg(test)]
            file_sync_probe::record_group_batch(batch_file_count);
            rustfs_io_metrics::record_put_rename_fdatasync_batch(
                rustfs_io_metrics::PUT_RENAME_FDATASYNC_BATCH_MODE_GROUPED,
                batch_file_count,
            );
            let result = if let Some(disk_permits) = group.disk_permits.upgrade() {
                run_file_sync_blocking(disk_permits, move || {
                    for (files, _resource_unit, result) in &mut batch_files {
                        // Missing sources are request-local. Other errors keep
                        // the existing fail-fast contract for a failing disk.
                        match sync_files(files) {
                            Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err),
                            request_result => *result = request_result,
                        }
                    }
                    Ok(batch_files)
                })
                .await
            } else {
                Err(io::Error::other("file fdatasync group commit limiter dropped"))
            };
            let should_stop = worker_guard.complete_batch();
            if should_stop {
                FILE_FDATASYNC_GROUP_COMMIT.remove_idle_group(&group);
            }
            match result {
                Ok(results) => {
                    for (waiter, (_files, _resource_unit, result)) in batch.into_iter().zip(results) {
                        let _ = waiter.result_tx.send(result.map_err(SharedFileFdatasyncError::from_error));
                    }
                }
                Err(err) => {
                    let err = SharedFileFdatasyncError::from_error(err);
                    for waiter in batch {
                        let _ = waiter.result_tx.send(Err(err.clone()));
                    }
                }
            }
            if should_stop {
                return;
            }
        }
    }
}

async fn sync_files_group_commit(files: Vec<PathBuf>, disk_permits: Arc<Semaphore>) -> io::Result<()> {
    let timeout = file_fdatasync_group_commit_follower_timeout();
    let FileFdatasyncEnqueued {
        mut result_rx,
        worker,
        follower,
    } = FILE_FDATASYNC_GROUP_COMMIT.enqueue(disk_permits.clone(), files, !timeout.is_zero())?;
    if let Some(group) = worker {
        tokio::spawn(run_file_fdatasync_group_worker(group));
    }

    let result = if let Some(follower) = follower
        && !timeout.is_zero()
    {
        match tokio::time::timeout(timeout, &mut result_rx).await {
            Ok(result) => result,
            Err(_) => {
                if let Some(waiter) = FILE_FDATASYNC_GROUP_COMMIT.take_queued_follower(&follower) {
                    if let Some(enqueued_at) = waiter.enqueued_at {
                        rustfs_io_metrics::record_put_rename_fdatasync_group_wait(
                            rustfs_io_metrics::PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_FOLLOWER_TIMEOUT,
                            enqueued_at.elapsed().as_secs_f64() * 1000.0,
                        );
                    }
                    return run_file_sync_blocking(disk_permits, move || {
                        let _resource_unit = waiter.resource_unit;
                        sync_files(&waiter.files)
                    })
                    .await;
                }
                // A claimed batch owns the paths until its native sync completes.
                // Waiting here prevents publication from invalidating its source paths.
                result_rx.await
            }
        }
    } else {
        result_rx.await
    };

    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(err.into_error()),
        Err(_) => Err(io::Error::other("file fdatasync group worker dropped the waiter")),
    }
}

#[cfg(test)]
pub(crate) fn file_fdatasync_group_commit_counts_for_test() -> (usize, usize, usize) {
    FILE_FDATASYNC_GROUP_COMMIT.counts_for_test()
}

#[cfg(test)]
fn clear_file_fdatasync_group_commit_for_test() {
    FILE_FDATASYNC_GROUP_COMMIT.clear_for_test();
}

// Small object directories are cheaper to flush in one blocking task. Multipart
// directories fan out only once enough files can amortize per-task scheduling.
pub(crate) const PARALLEL_FILE_SYNC_THRESHOLD: usize = 16;
pub(crate) const MAX_PARALLEL_FILE_SYNCS: usize = 16;
// Scale aggregate fan-out for wider nodes while reserving at least half of the
// configured Tokio blocking pool for unrelated filesystem work.
const MIN_GLOBAL_FILE_SYNCS: usize = 64;
const MAX_GLOBAL_FILE_SYNCS: usize = 512;
#[cfg(test)]
const TEST_GLOBAL_FILE_SYNCS: usize = 64;

const PATH_LOCK_SHARDS: usize = 64;
const PATH_LOCK_INITIAL_GC_THRESHOLD: usize = 64;

#[cfg(unix)]
#[derive(Clone, Copy, Default)]
struct Xxh3SliceHasher(u64);

#[cfg(unix)]
impl std::hash::Hasher for Xxh3SliceHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        self.0 = xxhash_rust::xxh3::xxh3_64(bytes);
    }

    #[inline]
    fn write_usize(&mut self, _i: usize) {}

    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

#[cfg(unix)]
type Xxh3SliceBuildHasher = std::hash::BuildHasherDefault<Xxh3SliceHasher>;

#[cfg(unix)]
#[inline]
fn is_canonical_unix_key_bytes(bytes: &[u8]) -> bool {
    if bytes.starts_with(b"./") {
        return !bytes[1..].windows(2).any(|w| w == b"//") && !bytes[1..].windows(3).any(|w| w == b"/./");
    }
    const SLASH_MASK: u64 = 0x2f2f_2f2f_2f2f_2f2f;
    const LOW_BITS: u64 = 0x0101_0101_0101_0101;
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;

    let mut i = 0usize;
    let len = bytes.len();
    let mut prev_s = 0u64;
    while i + 8 <= len {
        let mut buf = [0u8; 8];
        buf.copy_from_slice(&bytes[i..i + 8]);
        let w = u64::from_le_bytes(buf);
        let x = w ^ SLASH_MASK;
        let s = (x.wrapping_sub(LOW_BITS)) & !x & HIGH_BITS;
        let s_prev1 = (s << 8) | (prev_s >> 56);
        let s_prev2 = (s << 16) | (prev_s >> 48);
        if (s & (s_prev1 | s_prev2)) != 0 {
            let start = i.saturating_sub(2);
            let window = &bytes[start..i + 8];
            if window.windows(2).any(|pair| pair == b"//") || window.windows(3).any(|triple| triple == b"/./") {
                return false;
            }
        }
        prev_s = s;
        i += 8;
    }
    let tail_start = i.saturating_sub(2);
    let tail = &bytes[tail_start..];
    !tail.windows(2).any(|pair| pair == b"//") && !tail.windows(3).any(|triple| triple == b"/./")
}

#[cfg(unix)]
#[cold]
fn canonical_unix_path_key_slow(path: &Path) -> std::borrow::Cow<'static, [u8]> {
    use std::os::unix::ffi::OsStrExt;
    let mut out = Vec::with_capacity(path.as_os_str().len());
    for comp in path.components() {
        match comp {
            Component::RootDir => {
                out.clear();
                out.push(b'/');
            }
            Component::CurDir => {
                if out.is_empty() {
                    out.push(b'.');
                }
            }
            Component::ParentDir => {
                if out.len() > 1 || (out.len() == 1 && out[0] != b'/') {
                    out.push(b'/');
                }
                out.extend_from_slice(b"..");
            }
            Component::Normal(part) => {
                if out.len() > 1 || (out.len() == 1 && out[0] != b'/') {
                    out.push(b'/');
                }
                out.extend_from_slice(part.as_bytes());
            }
            Component::Prefix(_) => {}
        }
    }
    std::borrow::Cow::Owned(out)
}

#[cfg(unix)]
#[inline]
fn canonical_unix_path_key(path: &Path) -> std::borrow::Cow<'_, [u8]> {
    use std::os::unix::ffi::OsStrExt;
    let mut bytes = path.as_os_str().as_bytes();
    while bytes.len() > 1 {
        if bytes[bytes.len() - 1] == b'/' {
            bytes = &bytes[..bytes.len() - 1];
        } else if bytes.len() >= 2 && bytes[bytes.len() - 2] == b'/' && bytes[bytes.len() - 1] == b'.' {
            bytes = if bytes.len() == 2 { b"/" } else { &bytes[..bytes.len() - 2] };
        } else {
            break;
        }
    }
    if is_canonical_unix_key_bytes(bytes) {
        return std::borrow::Cow::Borrowed(bytes);
    }
    canonical_unix_path_key_slow(path)
}

#[cfg(unix)]
#[inline]
fn unix_canonical_key_starts_with(path_key: &[u8], root_key: &[u8]) -> bool {
    if root_key.is_empty() {
        return true;
    }
    if root_key == b"/" {
        return path_key.starts_with(b"/");
    }
    path_key.starts_with(root_key) && (path_key.len() == root_key.len() || path_key.get(root_key.len()) == Some(&b'/'))
}

struct PathLockShard<L> {
    #[cfg(unix)]
    entries: HashMap<Box<[u8]>, Weak<L>, Xxh3SliceBuildHasher>,
    #[cfg(not(unix))]
    entries: HashMap<PathBuf, Weak<L>>,
    next_gc_threshold: usize,
}

impl<L> Default for PathLockShard<L> {
    fn default() -> Self {
        Self {
            entries: HashMap::default(),
            next_gc_threshold: PATH_LOCK_INITIAL_GC_THRESHOLD,
        }
    }
}

struct ShardedPathLockRegistry<L> {
    shards: [Mutex<PathLockShard<L>>; PATH_LOCK_SHARDS],
}

impl<L> ShardedPathLockRegistry<L> {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(PathLockShard::default())),
        }
    }

    #[cfg(unix)]
    #[inline]
    fn get_or_create_by_key(&self, key: &[u8], init: impl FnOnce() -> L) -> Arc<L> {
        let hash = xxhash_rust::xxh3::xxh3_64(key);
        let shard_idx = ((hash >> 32) as usize) & (PATH_LOCK_SHARDS - 1);
        let mut shard = self.shards[shard_idx].lock();
        if let Some(existing) = shard.entries.get(key).and_then(Weak::upgrade) {
            return existing;
        }
        let created = Arc::new(init());
        let weak = Arc::downgrade(&created);
        if let Some(slot) = shard.entries.get_mut(key) {
            *slot = weak;
            return created;
        }
        if shard.entries.len() >= shard.next_gc_threshold {
            shard.entries.retain(|_, entry| entry.strong_count() > 0);
            shard.next_gc_threshold = shard
                .entries
                .len()
                .saturating_add(1)
                .saturating_mul(2)
                .max(PATH_LOCK_INITIAL_GC_THRESHOLD);
        }
        shard.entries.insert(key.into(), weak);
        created
    }

    #[inline]
    fn get_or_create(&self, path: &Path, init: impl FnOnce() -> L) -> Arc<L> {
        #[cfg(unix)]
        {
            let key = canonical_unix_path_key(path);
            self.get_or_create_by_key(key.as_ref(), init)
        }
        #[cfg(not(unix))]
        {
            use std::hash::{Hash, Hasher};
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            path.hash(&mut hasher);
            let shard_idx = ((hasher.finish() >> 32) as usize) & (PATH_LOCK_SHARDS - 1);
            let mut shard = self.shards[shard_idx].lock();
            if let Some(existing) = shard.entries.get(path).and_then(Weak::upgrade) {
                return existing;
            }
            let created = Arc::new(init());
            let weak = Arc::downgrade(&created);
            if let Some(slot) = shard.entries.get_mut(path) {
                *slot = weak;
                return created;
            }
            if shard.entries.len() >= shard.next_gc_threshold {
                shard.entries.retain(|_, entry| entry.strong_count() > 0);
                shard.next_gc_threshold = shard
                    .entries
                    .len()
                    .saturating_add(1)
                    .saturating_mul(2)
                    .max(PATH_LOCK_INITIAL_GC_THRESHOLD);
            }
            shard.entries.insert(path.to_path_buf(), weak);
            created
        }
    }
}

#[cfg(unix)]
type PathCacheShardMap<V> = HashMap<Box<[u8]>, V, Xxh3SliceBuildHasher>;
#[cfg(not(unix))]
type PathCacheShardMap<V> = HashMap<PathBuf, V>;

pub(crate) struct ShardedPathCache<V> {
    shards: [Mutex<PathCacheShardMap<V>>; PATH_LOCK_SHARDS],
    max_entries_per_shard: usize,
}

impl<V> ShardedPathCache<V> {
    pub(crate) fn new(max_entries_per_shard: usize) -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(HashMap::default())),
            max_entries_per_shard: max_entries_per_shard.max(1),
        }
    }

    #[cfg(unix)]
    #[inline]
    fn shard_index(key: &[u8]) -> usize {
        let hash = xxhash_rust::xxh3::xxh3_64(key);
        ((hash >> 32) as usize) & (PATH_LOCK_SHARDS - 1)
    }

    #[cfg(not(unix))]
    #[inline]
    fn shard_index(path: &Path) -> usize {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        path.hash(&mut hasher);
        ((hasher.finish() >> 32) as usize) & (PATH_LOCK_SHARDS - 1)
    }

    #[inline]
    pub(crate) fn insert(&self, path: &Path, value: V) {
        #[cfg(unix)]
        {
            let key = canonical_unix_path_key(path);
            let shard_idx = Self::shard_index(key.as_ref());
            let mut shard = self.shards[shard_idx].lock();
            if let Some(slot) = shard.get_mut(key.as_ref()) {
                *slot = value;
                return;
            }
            if shard.len() >= self.max_entries_per_shard
                && let Some(evict_key) = shard.keys().next().cloned()
            {
                shard.remove(&evict_key);
            }
            shard.insert(key.into_owned().into_boxed_slice(), value);
        }
        #[cfg(not(unix))]
        {
            let shard_idx = Self::shard_index(path);
            let mut shard = self.shards[shard_idx].lock();
            if let Some(slot) = shard.get_mut(path) {
                *slot = value;
                return;
            }
            if shard.len() >= self.max_entries_per_shard
                && let Some(evict_key) = shard.keys().next().cloned()
            {
                shard.remove(&evict_key);
            }
            shard.insert(path.to_path_buf(), value);
        }
    }

    #[inline]
    pub(crate) fn remove(&self, path: &Path) -> Option<V> {
        #[cfg(unix)]
        {
            let key = canonical_unix_path_key(path);
            let shard_idx = Self::shard_index(key.as_ref());
            self.shards[shard_idx].lock().remove(key.as_ref())
        }
        #[cfg(not(unix))]
        {
            let shard_idx = Self::shard_index(path);
            self.shards[shard_idx].lock().remove(path)
        }
    }

    /// Runs `f` while holding the target shard mutex. `f` must not block, perform I/O, or re-enter `self`.
    #[inline]
    pub(crate) fn with_get<R>(&self, path: &Path, f: impl FnOnce(&V) -> R) -> Option<R> {
        #[cfg(unix)]
        {
            let key = canonical_unix_path_key(path);
            let shard_idx = Self::shard_index(key.as_ref());
            let shard = self.shards[shard_idx].lock();
            shard.get(key.as_ref()).map(f)
        }
        #[cfg(not(unix))]
        {
            let shard_idx = Self::shard_index(path);
            let shard = self.shards[shard_idx].lock();
            shard.get(path).map(f)
        }
    }

    /// Runs `f` while holding the target shard mutex. `f` must not block, perform I/O, or re-enter `self`.
    #[inline]
    pub(crate) fn with_get_mut<R>(&self, path: &Path, f: impl FnOnce(&mut V) -> R) -> Option<R> {
        #[cfg(unix)]
        {
            let key = canonical_unix_path_key(path);
            let shard_idx = Self::shard_index(key.as_ref());
            let mut shard = self.shards[shard_idx].lock();
            shard.get_mut(key.as_ref()).map(f)
        }
        #[cfg(not(unix))]
        {
            let shard_idx = Self::shard_index(path);
            let mut shard = self.shards[shard_idx].lock();
            shard.get_mut(path).map(f)
        }
    }

    /// Runs `should_remove` while holding the target shard mutex. `should_remove` must not block, perform I/O, or re-enter `self`.
    #[inline]
    pub(crate) fn remove_if_mut(&self, path: &Path, should_remove: impl FnOnce(&mut V) -> bool) {
        #[cfg(unix)]
        {
            let key = canonical_unix_path_key(path);
            let shard_idx = Self::shard_index(key.as_ref());
            let mut shard = self.shards[shard_idx].lock();
            if let Some(entry) = shard.get_mut(key.as_ref())
                && should_remove(entry)
            {
                shard.remove(key.as_ref());
            }
        }
        #[cfg(not(unix))]
        {
            let shard_idx = Self::shard_index(path);
            let mut shard = self.shards[shard_idx].lock();
            if let Some(entry) = shard.get_mut(path)
                && should_remove(entry)
            {
                shard.remove(path);
            }
        }
    }

    pub(crate) fn retain_outside_prefix(&self, prefix: &Path) {
        #[cfg(unix)]
        {
            let prefix_key = canonical_unix_path_key(prefix);
            let prefix_bytes = prefix_key.as_ref();
            for shard in &self.shards {
                shard
                    .lock()
                    .retain(|key, _| !unix_canonical_key_starts_with(key, prefix_bytes));
            }
        }
        #[cfg(not(unix))]
        {
            for shard in &self.shards {
                shard.lock().retain(|key, _| !key.starts_with(prefix));
            }
        }
    }
}

static FILE_SYNC_PERMITS: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(global_file_sync_limit()));
static DISK_FILE_SYNC_LIMITERS: LazyLock<ShardedPathLockRegistry<Semaphore>> = LazyLock::new(ShardedPathLockRegistry::new);

/// Dedicated tokio runtime for fsync/fdatasync blocking operations. When
/// configured with >1 threads, isolates device-bound fsync from the main
/// blocking pool so reads (pread/stat/open) are not starved. `None` means
/// fall back to the main runtime (zero behavior change).
static FSYNC_RUNTIME: LazyLock<Option<tokio::runtime::Runtime>> = LazyLock::new(|| {
    let threads =
        rustfs_utils::get_env_usize(rustfs_config::ENV_FSYNC_BLOCKING_THREADS, rustfs_config::DEFAULT_FSYNC_BLOCKING_THREADS);
    if threads <= 1 {
        return None;
    }
    let workers = crate::runtime::detect_worker_parallelism().get().min(8);
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .worker_threads(workers)
        .max_blocking_threads(threads)
        .thread_name("rustfs-fsync")
        .thread_stack_size(512 * 1024)
        .enable_all();
    match builder.build() {
        Ok(rt) => {
            tracing::info!(threads, "fsync dedicated blocking pool enabled");
            Some(rt)
        }
        Err(err) => {
            tracing::warn!(%err, "failed to build fsync runtime, falling back to main pool");
            None
        }
    }
});

thread_local! {
    static FSYNC_ON_CURRENT_RUNTIME: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Called only when starting threads belonging to an isolated I/O runtime.
/// Async and blocking threads use the same runtime's blocking budget for fsync.
pub(crate) fn use_current_runtime_for_fsync() {
    FSYNC_ON_CURRENT_RUNTIME.set(true);
}

pub(super) fn is_isolated_io_thread() -> bool {
    FSYNC_ON_CURRENT_RUNTIME.get()
}

fn fsync_spawn_worker<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> tokio::task::JoinHandle<T> {
    if FSYNC_ON_CURRENT_RUNTIME.get() {
        return tokio::task::spawn_blocking(f);
    }
    match FSYNC_RUNTIME.as_ref() {
        Some(rt) => rt.spawn_blocking(f),
        None => tokio::task::spawn_blocking(f),
    }
}

/// Spawn a blocking task on the fsync-dedicated runtime if configured,
/// otherwise fall back to the main tokio blocking pool.
fn fsync_spawn_blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> tokio::task::JoinHandle<T> {
    let resource_unit = super::io_admission::current_resource_unit();
    fsync_spawn_worker(move || {
        let _resource_unit = resource_unit;
        f()
    })
}
static DISK_VOLUME_MUTATION_LOCKS: LazyLock<ShardedPathLockRegistry<RwLock<()>>> = LazyLock::new(ShardedPathLockRegistry::new);

#[cfg(windows)]
type NativeRootIdentity = (u64, [u8; 16]);
#[cfg(not(windows))]
type NativeRootIdentity = (u64, u64);

// Publication history outlives disk handles, cleanup, and metadata snapshots.
// Reusing a pathname or descriptor for another physical root is not new proof.
#[derive(Debug, Default)]
struct NativePublicationHistory {
    roots: HashMap<NativeRootIdentity, NativeRootHistory>,
    aliases: HashMap<PathBuf, HashSet<NativeRootIdentity>>,
    #[cfg(target_os = "linux")]
    live_proc_roots: HashMap<PathBuf, (NativeRootIdentity, Weak<std::fs::File>)>,
}

#[derive(Debug, Default)]
struct NativeRootHistory {
    unknown: bool,
    started: HashSet<String>,
}

#[derive(Debug, Default)]
struct NativePublicationFastSnapshot {
    aliases: HashSet<PathBuf>,
    #[cfg(target_os = "linux")]
    pinned_proc_aliases: HashMap<PathBuf, (Weak<std::fs::File>, bool, HashSet<String>)>,
}

impl NativePublicationFastSnapshot {
    fn from_history(history: &NativePublicationHistory) -> Self {
        let aliases: HashSet<PathBuf> = history.aliases.keys().cloned().collect();
        #[cfg(target_os = "linux")]
        let pinned_proc_aliases = history
            .live_proc_roots
            .iter()
            .filter_map(|(alias, (live_identity, weak))| {
                if weak.strong_count() == 0 {
                    return None;
                }
                let unique = history
                    .aliases
                    .get(alias)
                    .is_some_and(|ids| ids.len() == 1 && ids.contains(live_identity));
                if !unique {
                    return None;
                }
                let root = history.roots.get(live_identity)?;
                Some((alias.clone(), (weak.clone(), root.unknown, root.started.clone())))
            })
            .collect();
        Self {
            aliases,
            #[cfg(target_os = "linux")]
            pinned_proc_aliases,
        }
    }

    fn is_noop_for(&self, path: &Path) -> bool {
        if self.aliases.is_empty() {
            return true;
        }
        for alias in path.ancestors() {
            if !self.aliases.contains(alias) {
                continue;
            }
            #[cfg(target_os = "linux")]
            if let Some((weak, unknown, started)) = self.pinned_proc_aliases.get(alias)
                && weak.strong_count() > 0
            {
                if *unknown {
                    continue;
                }
                let Ok(relative) = path.strip_prefix(alias) else {
                    continue;
                };
                let mut components = relative.components().filter(|part| !matches!(part, Component::CurDir));
                let Some(first) = components.next() else {
                    continue;
                };
                let bucket = match first {
                    Component::Normal(bucket) if components.all(|part| matches!(part, Component::Normal(_))) => bucket.to_str(),
                    _ => None,
                };
                if let Some(bucket) = bucket
                    && started.contains(bucket)
                {
                    continue;
                }
            }
            return false;
        }
        true
    }
}

static NATIVE_PUBLICATION_HISTORY: LazyLock<Mutex<NativePublicationHistory>> =
    LazyLock::new(|| Mutex::new(NativePublicationHistory::default()));

static NATIVE_PUBLICATION_SNAPSHOT: LazyLock<arc_swap::ArcSwap<NativePublicationFastSnapshot>> =
    LazyLock::new(|| arc_swap::ArcSwap::from_pointee(NativePublicationFastSnapshot::default()));

fn refresh_native_publication_snapshot(history: &NativePublicationHistory) {
    NATIVE_PUBLICATION_SNAPSHOT.store(Arc::new(NativePublicationFastSnapshot::from_history(history)));
}

#[derive(Clone, Debug)]
pub(crate) struct NativePublicationRegistration {
    identity: NativeRootIdentity,
    root: PathBuf,
    io_root: PathBuf,
}

/// Opaque, process-local observation. Unsupported disks cannot construct it.
#[derive(Clone, Debug)]
pub struct NativeBucketCreationWitness {
    registration: NativePublicationRegistration,
    backend: Arc<dyn super::local::LocalIoBackend>,
    bucket: String,
    disk_id: uuid::Uuid,
}

fn native_root_identity(path: &Path) -> Option<NativeRootIdentity> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        #[cfg(test)]
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::NativeRootIdentity, path);
        let metadata = std::fs::metadata(path).ok()?;
        metadata.is_dir().then(|| (metadata.dev(), metadata.ino()))
    }
    #[cfg(windows)]
    {
        // Resolve and validate the same directory anchor used for publication;
        // keep its volume and complete 128-bit file ID in the history key.
        let (_, directory) = open_windows_publication_root(path).ok()?;
        windows_file_identity(directory.handle.as_ref()).ok()
    }
    #[cfg(all(not(unix), not(windows)))]
    {
        let _ = path;
        None
    }
}

pub(crate) fn register_native_publication_root(root: &Path, io_root: &Path) -> Option<NativePublicationRegistration> {
    let identity = native_root_identity(root)?;
    if native_root_identity(io_root) != Some(identity) {
        return None;
    }
    let mut history = NATIVE_PUBLICATION_HISTORY.lock();
    history.roots.entry(identity).or_default();
    for alias in [root, io_root] {
        let alias: PathBuf = alias.components().collect();
        let previous = history.aliases.entry(alias).or_default();
        let collisions: Vec<_> = previous.iter().copied().filter(|old| *old != identity).collect();
        previous.insert(identity);
        if !collisions.is_empty() {
            history.roots.get_mut(&identity)?.unknown = true;
            for old in collisions {
                history.roots.get_mut(&old)?.unknown = true;
            }
        }
    }
    refresh_native_publication_snapshot(&history);
    Some(NativePublicationRegistration {
        identity,
        root: root.to_path_buf(),
        io_root: io_root.to_path_buf(),
    })
}

/// Record before queueing filesystem work. Cancellation never removes Started.
pub(crate) fn record_native_publication(path: &Path) {
    if NATIVE_PUBLICATION_SNAPSHOT.load().is_noop_for(path) {
        return;
    }
    let aliases: Vec<_> = {
        #[cfg(target_os = "linux")]
        let mut history = NATIVE_PUBLICATION_HISTORY.lock();
        #[cfg(not(target_os = "linux"))]
        let history = NATIVE_PUBLICATION_HISTORY.lock();
        #[cfg(target_os = "linux")]
        let mut mutated = false;
        let mut unpinned = Vec::new();
        for alias in path.ancestors() {
            if !history.aliases.contains_key(alias) {
                continue;
            }
            #[cfg(target_os = "linux")]
            if let Some((live_identity, weak)) = history.live_proc_roots.get(alias) {
                if weak.strong_count() > 0 {
                    let live_identity = *live_identity;
                    if history
                        .aliases
                        .get(alias)
                        .is_some_and(|ids| ids.len() == 1 && ids.contains(&live_identity))
                    {
                        let Ok(relative) = path.strip_prefix(alias) else {
                            continue;
                        };
                        let mut components = relative.components().filter(|part| !matches!(part, Component::CurDir));
                        let Some(first) = components.next() else {
                            continue;
                        };
                        let bucket = match first {
                            Component::Normal(bucket) if components.all(|part| matches!(part, Component::Normal(_))) => {
                                bucket.to_str()
                            }
                            _ => None,
                        };
                        let root = history.roots.entry(live_identity).or_default();
                        match bucket {
                            Some(bucket) => {
                                if !root.started.contains(bucket) {
                                    root.started.insert(bucket.to_owned());
                                    mutated = true;
                                }
                            }
                            None => {
                                if !root.unknown {
                                    root.unknown = true;
                                    mutated = true;
                                }
                            }
                        }
                        continue;
                    }
                } else {
                    history.live_proc_roots.remove(alias);
                    mutated = true;
                }
            }
            unpinned.push(alias.to_path_buf());
        }
        #[cfg(target_os = "linux")]
        if mutated {
            refresh_native_publication_snapshot(&history);
        }
        unpinned
    };
    if aliases.is_empty() {
        return;
    }
    // Physical lookups must never hold the process-wide publication mutex.
    let observations: Vec<_> = aliases
        .into_iter()
        .filter_map(|alias| {
            let relative = path.strip_prefix(&alias).ok()?;
            let mut components = relative.components().filter(|part| !matches!(part, Component::CurDir));
            let first = components.next()?;
            let bucket = match first {
                Component::Normal(bucket) if components.all(|part| matches!(part, Component::Normal(_))) => {
                    bucket.to_str().map(str::to_owned)
                }
                _ => None,
            };
            let physical = native_root_identity(&alias);
            Some((alias, physical, bucket))
        })
        .collect();
    let mut history = NATIVE_PUBLICATION_HISTORY.lock();
    let mut mutated = false;
    for (alias, physical, bucket) in observations {
        // Aliases only accumulate identities. Include registration concurrent
        // with the stat, rather than using a stale captured identity list.
        let identities = history.aliases.get(&alias).cloned().unwrap_or_default();
        if physical.is_none() || identities.iter().any(|identity| Some(*identity) != physical) {
            for identity in identities {
                let root = history.roots.entry(identity).or_default();
                if !root.unknown {
                    root.unknown = true;
                    mutated = true;
                }
            }
            if let Some(identity) = physical {
                let root = history.roots.entry(identity).or_default();
                if !root.unknown {
                    root.unknown = true;
                    mutated = true;
                }
            }
        } else if let Some(identity) = physical {
            let root = history.roots.entry(identity).or_default();
            match bucket {
                Some(bucket) => {
                    if root.started.insert(bucket) {
                        mutated = true;
                    }
                }
                None => {
                    if !root.unknown {
                        root.unknown = true;
                        mutated = true;
                    }
                }
            }
        }
    }
    if mutated {
        refresh_native_publication_snapshot(&history);
    }
}

impl NativePublicationRegistration {
    pub(crate) fn invalidate(&self) {
        let mut history = NATIVE_PUBLICATION_HISTORY.lock();
        if let Some(root) = history.roots.get_mut(&self.identity)
            && !root.unknown
        {
            root.unknown = true;
            refresh_native_publication_snapshot(&history);
        }
    }

    pub(crate) fn witness(
        &self,
        bucket: &str,
        disk_id: uuid::Uuid,
        backend: Arc<dyn super::local::LocalIoBackend>,
    ) -> Option<NativeBucketCreationWitness> {
        if disk_id.is_nil()
            || !matches!(Path::new(bucket).components().next(), Some(Component::Normal(_)))
            || Path::new(bucket).components().count() != 1
        {
            return None;
        }
        let witness = NativeBucketCreationWitness {
            registration: self.clone(),
            backend,
            bucket: bucket.to_owned(),
            disk_id,
        };
        validate_native_creation_witnesses(std::slice::from_ref(&witness)).then_some(witness)
    }
}

impl NativeBucketCreationWitness {
    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.registration.identity == other.registration.identity
            && Arc::ptr_eq(&self.backend, &other.backend)
            && self.disk_id == other.disk_id
            && self.bucket == other.bucket
    }

    fn physical_root_is_current(&self) -> bool {
        let root = native_root_identity(&self.registration.root);
        let io_root = native_root_identity(&self.registration.io_root);
        if root == Some(self.registration.identity) && io_root == Some(self.registration.identity) {
            return true;
        }
        let mut history = NATIVE_PUBLICATION_HISTORY.lock();
        history.roots.entry(self.registration.identity).or_default().unknown = true;
        for identity in [root, io_root].into_iter().flatten() {
            history.roots.entry(identity).or_default().unknown = true;
        }
        refresh_native_publication_snapshot(&history);
        false
    }

    fn valid_in(&self, history: &NativePublicationHistory) -> bool {
        history
            .roots
            .get(&self.registration.identity)
            .is_some_and(|root| !root.unknown && !root.started.contains(&self.bucket))
    }
}

pub(crate) fn validate_native_creation_witnesses(witnesses: &[NativeBucketCreationWitness]) -> bool {
    if witnesses.is_empty() || !witnesses.iter().all(NativeBucketCreationWitness::physical_root_is_current) {
        return false;
    }
    let history = NATIVE_PUBLICATION_HISTORY.lock();
    witnesses.iter().all(|witness| witness.valid_in(&history))
}

pub(crate) fn consume_native_creation_witnesses(witnesses: &[NativeBucketCreationWitness]) -> bool {
    if witnesses.is_empty() || !witnesses.iter().all(NativeBucketCreationWitness::physical_root_is_current) {
        return false;
    }
    let mut history = NATIVE_PUBLICATION_HISTORY.lock();
    if !witnesses.iter().all(|witness| witness.valid_in(&history)) {
        return false;
    }
    for witness in witnesses {
        if let Some(root) = history.roots.get_mut(&witness.registration.identity) {
            root.started.insert(witness.bucket.clone());
        }
    }
    refresh_native_publication_snapshot(&history);
    true
}
type NamespaceMutationLock = AsyncMutex<()>;
static DISK_NAMESPACE_MUTATION_LOCKS: LazyLock<ShardedPathLockRegistry<NamespaceMutationLock>> =
    LazyLock::new(ShardedPathLockRegistry::new);

fn default_global_file_sync_limit(cpu_count: usize, max_blocking_threads: usize) -> usize {
    let cpu_scaled = cpu_count
        .max(1)
        .saturating_mul(MAX_PARALLEL_FILE_SYNCS)
        .clamp(MIN_GLOBAL_FILE_SYNCS, MAX_GLOBAL_FILE_SYNCS);
    cpu_scaled.min((max_blocking_threads.max(1) / 2).max(1))
}

#[cfg(not(test))]
fn global_file_sync_limit() -> usize {
    let max_blocking_threads =
        rustfs_utils::get_env_usize(rustfs_config::ENV_MAX_BLOCKING_THREADS, rustfs_config::DEFAULT_MAX_BLOCKING_THREADS);
    default_global_file_sync_limit(crate::runtime::detect_worker_parallelism().get(), max_blocking_threads)
}

#[cfg(test)]
fn global_file_sync_limit() -> usize {
    TEST_GLOBAL_FILE_SYNCS
}

/// Reuse a disk's limiter across reconnects while detached sync calls still hold it.
pub(crate) fn disk_file_sync_limiter(root: &Path) -> Arc<Semaphore> {
    DISK_FILE_SYNC_LIMITERS.get_or_create(root, || Semaphore::new(MAX_PARALLEL_FILE_SYNCS))
}

// Keep warm draining workers per disk/lane and spin briefly in user space
// before exiting `spawn_blocking` so back-to-back stages of `PUT` and `DELETE`
// on the same drive do not thrash Tokio's `BlockingPool` (`futex_wake`/`futex_wait`),
// while allowing concurrent fsync callers to enter the kernel simultaneously and
// coalesce in the filesystem journal (`jbd2`/`xfs` group commit).
// Only mutations holding a path lease may overlap. Raw foreground operations
// include in-place writes and retain their single worker.
const MAX_NAMESPACE_WORKERS_PER_DISK: usize = 4;
pub(crate) const MAX_FSYNC_WORKERS_PER_DISK: usize = 8;
pub(crate) const MAX_METADATA_READ_WORKERS_PER_DISK: usize = 8;
// Return busy workers to the shared pool so other disks can acquire a slot.
const MAX_BLOCKING_JOBS_PER_WORKER: usize = 64;
const MAX_METADATA_READ_JOBS_PER_WORKER: usize = 512;
#[cfg(not(test))]
const METADATA_READ_IDLE_WAIT: Duration = Duration::from_millis(2);
#[cfg(test)]
const METADATA_READ_IDLE_WAIT: Duration = Duration::from_micros(200);
const WORKER_IDLE_SPIN_ITERS: usize = 256;
const FSYNC_IDLE_YIELD_ITERS: usize = 2;
const DEFAULT_FSYNC_WORKER_IDLE_SPIN_ITERS: usize = 256;
const MAX_FSYNC_WORKER_IDLE_SPIN_ITERS: usize = 1024;
const FALLBACK_NAMESPACE_QUEUE_SHARDS: usize = 8;

const ENV_FSYNC_WORKERS_PER_DISK: &str = "RUSTFS_FSYNC_WORKERS_PER_DISK";
/// Upper bound for the configured or derived fsync worker count.
const MAX_CONFIGURED_FSYNC_WORKERS_PER_DISK: usize = 128;
/// Device-derived defaults stay within this range.
#[cfg(target_os = "linux")]
const DEVICE_FSYNC_WORKERS_RANGE: std::ops::RangeInclusive<usize> = MAX_FSYNC_WORKERS_PER_DISK..=64;
const ENV_FSYNC_WORKER_IDLE_SPIN_ITERS: &str = "RUSTFS_EXPERIMENTAL_FSYNC_WORKER_IDLE_SPIN_ITERS";
const ENV_FSYNC_WORKER_KEEP_MULTIPLE_IDLE: &str = "RUSTFS_EXPERIMENTAL_FSYNC_WORKER_KEEP_MULTIPLE_IDLE";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FsyncWorkerPolicy {
    max_workers: usize,
    spin_iters: usize,
    keep_multiple_idle: bool,
}

impl FsyncWorkerPolicy {
    fn from_env() -> Self {
        Self::from_env_with_default(MAX_FSYNC_WORKERS_PER_DISK)
    }

    /// Policy for the disk at `root`: `RUSTFS_FSYNC_WORKERS_PER_DISK` when set,
    /// otherwise a count derived from the block device queue.
    ///
    /// Every metadata barrier of a PUT or DELETE runs on this lane, and each
    /// worker sits in `fsync` until the filesystem commits. The journal (jbd2,
    /// XFS log) commits all waiting callers together, so the number of workers
    /// is how many barriers one commit can carry. With 8, sixteen clients
    /// deleting at once queue behind eight commits at a time; on a virtio disk
    /// with a 256-request queue, 32 workers raised DELETE from ~850 to ~1,150
    /// obj/s one by one and from ~1,000 to ~1,800 in batches of 100, with the
    /// same `fsync` calls in the same order. Waiting workers cost a blocked
    /// thread each, not CPU, so the default follows the device queue depth.
    fn for_disk(root: &Path) -> Self {
        Self::from_env_with_default(device_fsync_workers(root).unwrap_or(MAX_FSYNC_WORKERS_PER_DISK))
    }

    fn from_env_with_default(default_workers: usize) -> Self {
        let max_workers = match rustfs_utils::get_env_usize(ENV_FSYNC_WORKERS_PER_DISK, default_workers) {
            n @ 1..=MAX_CONFIGURED_FSYNC_WORKERS_PER_DISK => n,
            _ => default_workers,
        };
        Self {
            max_workers,
            spin_iters: rustfs_utils::get_env_usize(ENV_FSYNC_WORKER_IDLE_SPIN_ITERS, DEFAULT_FSYNC_WORKER_IDLE_SPIN_ITERS)
                .min(MAX_FSYNC_WORKER_IDLE_SPIN_ITERS),
            keep_multiple_idle: rustfs_utils::get_env_bool(ENV_FSYNC_WORKER_KEEP_MULTIPLE_IDLE, true),
        }
    }
}

// Resolve once so each queue uses one policy throughout worker retirement and respawn.
static FSYNC_WORKER_POLICY: LazyLock<FsyncWorkerPolicy> = LazyLock::new(FsyncWorkerPolicy::from_env);

/// One fsync worker per eight requests the device queue accepts
/// (`queue/nr_requests` of the disk holding `root`), within
/// `DEVICE_FSYNC_WORKERS_RANGE`. `None` when the device is unknown.
#[cfg(target_os = "linux")]
fn device_fsync_workers(root: &Path) -> Option<usize> {
    use std::os::unix::fs::MetadataExt;
    let dev = std::fs::metadata(root).ok()?.dev();
    let (major, minor) = (rustix::fs::major(dev), rustix::fs::minor(dev));
    let device = PathBuf::from(format!("/sys/dev/block/{major}:{minor}"));
    // A partition has no queue of its own: use its disk's.
    let queue = [device.join("queue"), device.join("../queue")]
        .into_iter()
        .find(|queue| queue.is_dir())?;
    let nr_requests: usize = std::fs::read_to_string(queue.join("nr_requests")).ok()?.trim().parse().ok()?;
    Some((nr_requests / 8).clamp(*DEVICE_FSYNC_WORKERS_RANGE.start(), *DEVICE_FSYNC_WORKERS_RANGE.end()))
}

#[cfg(not(target_os = "linux"))]
fn device_fsync_workers(_root: &Path) -> Option<usize> {
    None
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DiskBlockingLane {
    Foreground,
    Isolated,
    Fsync,
    MetadataRead,
    LeasedMutation,
}

impl DiskBlockingLane {
    #[inline]
    const fn index(self) -> usize {
        match self {
            Self::Foreground => 0,
            Self::Isolated => 1,
            Self::Fsync => 2,
            Self::MetadataRead => 3,
            Self::LeasedMutation => 4,
        }
    }
}

#[derive(Default)]
struct DiskBlockingQueueState {
    jobs: VecDeque<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    submitted_jobs: usize,
    active_workers: usize,
    idle_workers: usize,
    waiting_workers: usize,
    #[cfg(any(test, feature = "test-util"))]
    paused_workers: usize,
}

#[derive(Default)]
struct DiskBlockingQueueLane {
    state: Mutex<DiskBlockingQueueState>,
    notify: Condvar,
    // Advisory only: jobs and worker retirement are always checked under state.
    ready: std::sync::atomic::AtomicBool,
}

pub(crate) struct DiskBlockingQueue {
    lanes: [DiskBlockingQueueLane; 5],
    fsync_worker_policy: FsyncWorkerPolicy,
    #[cfg(test)]
    before_idle_spin: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    after_response_sent: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DiskBlockingWorkerState {
    Submitted,
    Running,
    Retired,
}

struct DiskBlockingWorkerGuard {
    queue: Arc<DiskBlockingQueue>,
    lane: DiskBlockingLane,
    state: DiskBlockingWorkerState,
}

impl Drop for DiskBlockingWorkerGuard {
    fn drop(&mut self) {
        #[cfg(any(test, feature = "test-util"))]
        if self.state != DiskBlockingWorkerState::Submitted {
            CURRENT_DISK_BLOCKING_QUEUE.with(|slot| {
                let _ = slot.borrow_mut().take();
            });
        }
        if self.state == DiskBlockingWorkerState::Retired {
            return;
        }
        if self.state == DiskBlockingWorkerState::Submitted {
            let cancelled = {
                let mut state = self.queue.lane(self.lane).state.lock();
                state.active_workers = state.active_workers.saturating_sub(1);
                state.idle_workers = state.idle_workers.saturating_sub(1);
                if state.active_workers == 0 {
                    self.queue
                        .lane(self.lane)
                        .ready
                        .store(false, std::sync::atomic::Ordering::Relaxed);
                    Some(std::mem::take(&mut state.jobs))
                } else {
                    None
                }
            };
            // Queued jobs may own namespace leases and references to this queue.
            // Drop them after unlocking when no executor can start the work.
            drop(cancelled);
            return;
        }
        let should_respawn = {
            let mut state = self.queue.lane(self.lane).state.lock();
            state.active_workers = state.active_workers.saturating_sub(1);
            let max_workers = self.queue.effective_max_workers(self.lane, &state);
            if state.jobs.len() > state.idle_workers && state.active_workers < max_workers {
                state.active_workers += 1;
                state.idle_workers += 1;
                true
            } else {
                false
            }
        };
        if should_respawn {
            DiskBlockingQueue::spawn_worker(Arc::clone(&self.queue), self.lane);
        }
    }
}

impl DiskBlockingQueue {
    fn new() -> Arc<Self> {
        Self::with_fsync_worker_policy(*FSYNC_WORKER_POLICY)
    }

    fn with_fsync_worker_policy(fsync_worker_policy: FsyncWorkerPolicy) -> Arc<Self> {
        Arc::new(Self {
            lanes: std::array::from_fn(|_| DiskBlockingQueueLane::default()),
            fsync_worker_policy,
            #[cfg(test)]
            before_idle_spin: Mutex::new(None),
            #[cfg(test)]
            after_response_sent: Mutex::new(None),
        })
    }

    #[inline]
    fn lane(&self, lane: DiskBlockingLane) -> &DiskBlockingQueueLane {
        &self.lanes[lane.index()]
    }

    #[inline]
    fn lane_max_workers(&self, lane: DiskBlockingLane) -> usize {
        match lane {
            DiskBlockingLane::Foreground | DiskBlockingLane::Isolated => 1,
            DiskBlockingLane::LeasedMutation => MAX_NAMESPACE_WORKERS_PER_DISK,
            DiskBlockingLane::Fsync => self.fsync_worker_policy.max_workers,
            DiskBlockingLane::MetadataRead => MAX_METADATA_READ_WORKERS_PER_DISK,
        }
    }

    #[inline]
    fn effective_max_workers(&self, lane: DiskBlockingLane, state: &DiskBlockingQueueState) -> usize {
        #[cfg(any(test, feature = "test-util"))]
        {
            self.lane_max_workers(lane).saturating_add(state.paused_workers)
        }
        #[cfg(not(any(test, feature = "test-util")))]
        {
            let _ = state;
            self.lane_max_workers(lane)
        }
    }

    fn enqueue_on_lane(self: &Arc<Self>, lane: DiskBlockingLane, job: Box<dyn FnOnce() + Send>) {
        let (should_spawn, should_notify) = {
            let mut state = self.lane(lane).state.lock();
            state.jobs.push_back(job);
            #[cfg(test)]
            {
                state.submitted_jobs += 1;
            }
            self.lane(lane).ready.store(true, std::sync::atomic::Ordering::Relaxed);
            let should_notify = state.waiting_workers > 0;
            let should_spawn =
                if state.jobs.len() > state.idle_workers && state.active_workers < self.effective_max_workers(lane, &state) {
                    state.active_workers += 1;
                    state.idle_workers += 1;
                    true
                } else {
                    false
                };
            (should_spawn, should_notify)
        };
        if should_notify {
            self.lane(lane).notify.notify_one();
        }
        if should_spawn {
            Self::spawn_worker(Arc::clone(self), lane);
        }
    }

    #[cfg(test)]
    pub(crate) fn submitted_jobs_for_test(&self) -> usize {
        self.lanes.iter().map(|lane| lane.state.lock().submitted_jobs).sum()
    }

    #[cfg(test)]
    pub(crate) fn fsync_workers_for_test(&self) -> usize {
        self.lane_max_workers(DiskBlockingLane::Fsync)
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn submitted_fsync_jobs_for_test(&self) -> usize {
        self.lane(DiskBlockingLane::Fsync).state.lock().submitted_jobs
    }

    #[inline]
    fn foreground_lane() -> DiskBlockingLane {
        if is_isolated_io_thread() {
            DiskBlockingLane::Isolated
        } else {
            DiskBlockingLane::Foreground
        }
    }

    #[inline]
    fn fsync_lane() -> DiskBlockingLane {
        if is_isolated_io_thread() {
            DiskBlockingLane::Isolated
        } else {
            DiskBlockingLane::Fsync
        }
    }

    #[inline]
    fn metadata_read_lane() -> DiskBlockingLane {
        if is_isolated_io_thread() {
            DiskBlockingLane::Isolated
        } else {
            DiskBlockingLane::MetadataRead
        }
    }

    fn spawn_worker(queue: Arc<Self>, lane: DiskBlockingLane) {
        // Own the guard before submission: Tokio can reject a task without
        // ever invoking its closure while the runtime is shutting down.
        let guard = DiskBlockingWorkerGuard {
            queue: Arc::clone(&queue),
            lane,
            state: DiskBlockingWorkerState::Submitted,
        };
        let worker = move || {
            let worker_metrics = (lane == DiskBlockingLane::Fsync)
                .then(rustfs_io_metrics::start_disk_fsync_worker_metrics)
                .flatten();
            let mut guard = guard;
            #[cfg(any(test, feature = "test-util"))]
            CURRENT_DISK_BLOCKING_QUEUE.with(|slot| {
                *slot.borrow_mut() = Some((Arc::clone(&queue), lane));
            });
            let mut remaining_jobs = match lane {
                DiskBlockingLane::MetadataRead => MAX_METADATA_READ_JOBS_PER_WORKER,
                // Share one disk batch across workers before yielding to other disks.
                DiskBlockingLane::LeasedMutation => MAX_BLOCKING_JOBS_PER_WORKER / MAX_NAMESPACE_WORKERS_PER_DISK,
                DiskBlockingLane::Foreground | DiskBlockingLane::Isolated | DiskBlockingLane::Fsync => {
                    MAX_BLOCKING_JOBS_PER_WORKER
                }
            };
            let mut idle_polled = false;
            let mut counted_idle = true;
            loop {
                let job = {
                    let mut state = queue.lane(lane).state.lock();
                    if counted_idle {
                        state.idle_workers = state.idle_workers.saturating_sub(1);
                        counted_idle = false;
                    }
                    guard.state = DiskBlockingWorkerState::Running;
                    if state.active_workers > queue.effective_max_workers(lane, &state)
                        || (lane != DiskBlockingLane::MetadataRead && idle_polled && state.jobs.is_empty())
                    {
                        state.active_workers = state.active_workers.saturating_sub(1);
                        guard.state = DiskBlockingWorkerState::Retired;
                        return;
                    }
                    let mut job = state.jobs.pop_front();
                    if job.is_none() && lane == DiskBlockingLane::MetadataRead && (idle_polled || state.idle_workers > 0) {
                        let deadline = Instant::now() + METADATA_READ_IDLE_WAIT;
                        loop {
                            state.idle_workers += 1;
                            state.waiting_workers += 1;
                            let wait_result = queue.lane(lane).notify.wait_until(&mut state, deadline);
                            state.waiting_workers = state.waiting_workers.saturating_sub(1);
                            state.idle_workers = state.idle_workers.saturating_sub(1);
                            if state.active_workers > queue.effective_max_workers(lane, &state) {
                                state.active_workers = state.active_workers.saturating_sub(1);
                                guard.state = DiskBlockingWorkerState::Retired;
                                return;
                            }
                            if let Some(next_job) = state.jobs.pop_front() {
                                job = Some(next_job);
                                break;
                            }
                            if wait_result.timed_out() {
                                state.active_workers = state.active_workers.saturating_sub(1);
                                guard.state = DiskBlockingWorkerState::Retired;
                                return;
                            }
                        }
                    }
                    queue
                        .lane(lane)
                        .ready
                        .store(!state.jobs.is_empty(), std::sync::atomic::Ordering::Relaxed);
                    if job.is_none() {
                        if (lane != DiskBlockingLane::Fsync || !queue.fsync_worker_policy.keep_multiple_idle)
                            && state.idle_workers > 0
                        {
                            state.active_workers = state.active_workers.saturating_sub(1);
                            guard.state = DiskBlockingWorkerState::Retired;
                            return;
                        }
                        state.idle_workers += 1;
                        counted_idle = true;
                    }
                    job
                };
                if let Some(job) = job {
                    job();
                    remaining_jobs -= 1;
                    if remaining_jobs == 0 {
                        return;
                    }
                    idle_polled = false;
                } else {
                    #[cfg(test)]
                    {
                        let hook = queue.before_idle_spin.lock().clone();
                        if let Some(hook) = hook {
                            hook();
                        }
                    }
                    let spin_iters = if lane == DiskBlockingLane::Fsync {
                        queue.fsync_worker_policy.spin_iters
                    } else {
                        WORKER_IDLE_SPIN_ITERS
                    };
                    let spin_metrics = worker_metrics
                        .as_ref()
                        .filter(|_| spin_iters > 0)
                        .map(|metrics| metrics.start_idle_spin());
                    let mut spun = 0;
                    for _ in 0..spin_iters {
                        if queue.lane(lane).ready.load(std::sync::atomic::Ordering::Relaxed) {
                            break;
                        }
                        std::hint::spin_loop();
                        spun += 1;
                    }
                    if lane == DiskBlockingLane::Fsync
                        && spin_iters > 0
                        && spun == spin_iters
                        && !queue.lane(lane).ready.load(std::sync::atomic::Ordering::Relaxed)
                    {
                        for _ in 0..FSYNC_IDLE_YIELD_ITERS {
                            std::thread::yield_now();
                            if queue.lane(lane).ready.load(std::sync::atomic::Ordering::Relaxed) {
                                break;
                            }
                        }
                    }
                    if let Some(metrics) = spin_metrics {
                        metrics.finish(spun);
                    }
                    // Recheck and retire under the same mutex used by enqueue.
                    idle_polled = true;
                }
            }
        };
        if lane == DiskBlockingLane::Fsync {
            drop(fsync_spawn_worker(worker));
        } else {
            drop(tokio::task::spawn_blocking(worker));
        }
    }

    #[cfg(test)]
    async fn run<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.run_cancellable(move |_| operation()).await
    }

    async fn run_on_lane<T: Send + 'static>(
        self: &Arc<Self>,
        lane: DiskBlockingLane,
        label: &'static str,
        stages: (&'static str, &'static str),
        operation: impl FnOnce(&dyn Fn() -> bool) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let (tx, rx) = oneshot::channel();
        let dispatch = StageTimer::new(true, stages.0);
        let resource_unit = super::io_admission::current_resource_unit();
        #[cfg(test)]
        let after_response_sent = self.after_response_sent.lock().take();
        self.enqueue_on_lane(
            lane,
            Box::new(move || {
                // Retain each producer separately, never on the shared worker.
                let _resource_unit = resource_unit;
                drop(dispatch);
                let _execution = StageTimer::new(true, stages.1);
                let result = operation(&|| tx.is_closed());
                // Native work has ended before its waiter observes completion.
                drop(_resource_unit);
                let _ = tx.send(result);
                #[cfg(test)]
                if let Some(after_response_sent) = after_response_sent {
                    after_response_sent();
                }
            }),
        );
        rx.await.map_err(|err| io::Error::other(format!("{label}: {err}")))?
    }

    pub(crate) async fn run_cancellable<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce(&dyn Fn() -> bool) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.run_on_lane(
            Self::foreground_lane(),
            "blocking namespace operation failed",
            ("disk_namespace_worker_dispatch_wait", "disk_namespace_worker_execute"),
            operation,
        )
        .await
    }

    pub(crate) async fn run_fsync_cancellable<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce(&dyn Fn() -> bool) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.run_on_lane(
            Self::fsync_lane(),
            "blocking namespace file sync operation failed",
            ("disk_fsync_worker_dispatch_wait", "disk_fsync_worker_execute"),
            operation,
        )
        .await
    }

    pub(crate) async fn run_metadata_read_cancellable<T: Send + 'static>(
        self: &Arc<Self>,
        operation: impl FnOnce(&dyn Fn() -> bool) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        self.run_on_lane(
            Self::metadata_read_lane(),
            "blocking metadata read operation failed",
            ("disk_metadata_read_worker_dispatch_wait", "disk_metadata_read_worker_execute"),
            operation,
        )
        .await
    }

    #[cfg(test)]
    fn test_stages_for_lane(lane: DiskBlockingLane) -> (&'static str, &'static str) {
        match lane {
            DiskBlockingLane::Fsync => ("disk_fsync_worker_dispatch_wait", "disk_fsync_worker_execute"),
            DiskBlockingLane::MetadataRead => ("disk_metadata_read_worker_dispatch_wait", "disk_metadata_read_worker_execute"),
            DiskBlockingLane::Foreground | DiskBlockingLane::Isolated | DiskBlockingLane::LeasedMutation => {
                ("disk_namespace_worker_dispatch_wait", "disk_namespace_worker_execute")
            }
        }
    }
}

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    static CURRENT_DISK_BLOCKING_QUEUE: std::cell::RefCell<Option<(Arc<DiskBlockingQueue>, DiskBlockingLane)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(any(test, feature = "test-util"))]
pub(crate) struct BlockingTestHookGuard {
    queue: Option<(Arc<DiskBlockingQueue>, DiskBlockingLane)>,
}

#[cfg(any(test, feature = "test-util"))]
impl Drop for BlockingTestHookGuard {
    fn drop(&mut self) {
        if let Some((queue, lane)) = self.queue.take() {
            let mut state = queue.lane(lane).state.lock();
            state.paused_workers = state.paused_workers.saturating_sub(1);
        }
    }
}

#[cfg(any(test, feature = "test-util"))]
pub(crate) fn enter_blocking_test_hook() -> BlockingTestHookGuard {
    let queue = CURRENT_DISK_BLOCKING_QUEUE.with(|slot| slot.borrow().clone());
    if let Some((ref queue, lane)) = queue {
        let should_spawn = {
            let mut state = queue.lane(lane).state.lock();
            state.paused_workers = state.paused_workers.saturating_add(1);
            if state.jobs.len() > state.idle_workers && state.active_workers < queue.effective_max_workers(lane, &state) {
                state.active_workers += 1;
                state.idle_workers += 1;
                true
            } else {
                false
            }
        };
        if should_spawn {
            DiskBlockingQueue::spawn_worker(Arc::clone(queue), lane);
        }
    }
    BlockingTestHookGuard { queue }
}

struct RegisteredDiskBlockingQueue {
    #[cfg(not(unix))]
    root: PathBuf,
    #[cfg(unix)]
    canonical_root: Box<[u8]>,
    queue: Weak<DiskBlockingQueue>,
}

static DISK_BLOCKING_QUEUES: LazyLock<parking_lot::RwLock<Vec<RegisteredDiskBlockingQueue>>> =
    LazyLock::new(|| parking_lot::RwLock::new(Vec::new()));
static FALLBACK_BLOCKING_QUEUES: LazyLock<[Arc<DiskBlockingQueue>; FALLBACK_NAMESPACE_QUEUE_SHARDS]> =
    LazyLock::new(|| std::array::from_fn(|_| DiskBlockingQueue::new()));

pub(crate) fn register_disk_blocking_queue(root: &Path, io_root: &Path) -> Arc<DiskBlockingQueue> {
    #[cfg(unix)]
    let root_key = canonical_unix_path_key(root);
    #[cfg(unix)]
    let io_root_key = canonical_unix_path_key(io_root);

    let mut queues = DISK_BLOCKING_QUEUES.write();
    queues.retain(|entry| entry.queue.strong_count() > 0);
    let queue = queues
        .iter()
        .find_map(|entry| {
            #[cfg(unix)]
            let matches = entry.canonical_root.as_ref() == root_key.as_ref();
            #[cfg(not(unix))]
            let matches = entry.root == root;
            matches.then(|| entry.queue.upgrade()).flatten()
        })
        .unwrap_or_else(|| {
            let queue = DiskBlockingQueue::with_fsync_worker_policy(FsyncWorkerPolicy::for_disk(root));
            queues.push(RegisteredDiskBlockingQueue {
                #[cfg(not(unix))]
                root: root.to_path_buf(),
                #[cfg(unix)]
                canonical_root: root_key.as_ref().into(),
                queue: Arc::downgrade(&queue),
            });
            queue
        });
    #[cfg(unix)]
    let io_matches_root = io_root_key.as_ref() == root_key.as_ref();
    #[cfg(not(unix))]
    let io_matches_root = io_root == root;
    if !io_matches_root {
        let weak = Arc::downgrade(&queue);
        if let Some(existing) = queues.iter_mut().find(|entry| {
            #[cfg(unix)]
            {
                entry.canonical_root.as_ref() == io_root_key.as_ref()
            }
            #[cfg(not(unix))]
            {
                entry.root == io_root
            }
        }) {
            existing.queue = weak;
        } else {
            queues.push(RegisteredDiskBlockingQueue {
                #[cfg(not(unix))]
                root: io_root.to_path_buf(),
                #[cfg(unix)]
                canonical_root: io_root_key.as_ref().into(),
                queue: weak,
            });
        }
    }
    queue
}

fn disk_blocking_queue_for_root(root: &Path) -> Arc<DiskBlockingQueue> {
    #[cfg(unix)]
    let root_key = canonical_unix_path_key(root);
    {
        let queues = DISK_BLOCKING_QUEUES.read();
        for entry in queues.iter() {
            #[cfg(unix)]
            let matches = entry.canonical_root.as_ref() == root_key.as_ref();
            #[cfg(not(unix))]
            let matches = entry.root == root;
            if matches && let Some(queue) = entry.queue.upgrade() {
                return queue;
            }
        }
    }
    register_disk_blocking_queue(root, root)
}

fn disk_blocking_queue_for_path(path: &Path) -> Arc<DiskBlockingQueue> {
    #[cfg(unix)]
    {
        let path_key = canonical_unix_path_key(path);
        {
            let queues = DISK_BLOCKING_QUEUES.read();
            for entry in queues.iter() {
                if unix_canonical_key_starts_with(path_key.as_ref(), entry.canonical_root.as_ref())
                    && let Some(queue) = entry.queue.upgrade()
                {
                    return queue;
                }
            }
        }
        let hash = xxhash_rust::xxh3::xxh3_64(path_key.as_ref());
        let idx = usize::try_from(hash % (FALLBACK_NAMESPACE_QUEUE_SHARDS as u64)).unwrap_or(0);
        Arc::clone(&FALLBACK_BLOCKING_QUEUES[idx])
    }
    #[cfg(not(unix))]
    {
        {
            let queues = DISK_BLOCKING_QUEUES.read();
            for entry in queues.iter() {
                if path.starts_with(&entry.root)
                    && let Some(queue) = entry.queue.upgrade()
                {
                    return queue;
                }
            }
        }
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        path.hash(&mut hasher);
        let idx = usize::try_from(hasher.finish() % (FALLBACK_NAMESPACE_QUEUE_SHARDS as u64)).unwrap_or(0);
        Arc::clone(&FALLBACK_BLOCKING_QUEUES[idx])
    }
}

/// Serialize a bucket's local metadata commits with physical bucket removal.
///
/// The key includes the canonical disk root, so independently reconnected
/// [`LocalDisk`](super::local::LocalDisk) instances share the same lock while
/// disconnected disks do not keep the registry alive.
pub(crate) fn disk_volume_mutation_lock(root: &Path, volume: &str) -> Arc<RwLock<()>> {
    #[cfg(unix)]
    {
        let vol_bytes = volume.as_bytes();
        if !vol_bytes.is_empty()
            && vol_bytes[0] != b'/'
            && vol_bytes != b"."
            && !vol_bytes.starts_with(b"./")
            && !vol_bytes.ends_with(b"/")
            && !vol_bytes.ends_with(b"/.")
            && is_canonical_unix_key_bytes(vol_bytes)
            && let std::borrow::Cow::Borrowed(root_bytes) = canonical_unix_path_key(root)
            && !root_bytes.is_empty()
            && root_bytes != b"/"
        {
            let total_len = root_bytes.len() + 1 + vol_bytes.len();
            if total_len <= 512 {
                let mut stack_key = [0u8; 512];
                stack_key[..root_bytes.len()].copy_from_slice(root_bytes);
                stack_key[root_bytes.len()] = b'/';
                stack_key[root_bytes.len() + 1..total_len].copy_from_slice(vol_bytes);
                return DISK_VOLUME_MUTATION_LOCKS.get_or_create_by_key(&stack_key[..total_len], || RwLock::new(()));
            }
        }
    }
    let key = root.join(volume);
    DISK_VOLUME_MUTATION_LOCKS.get_or_create(&key, || RwLock::new(()))
}

fn disk_namespace_mutation_lock(path: &Path) -> Arc<NamespaceMutationLock> {
    DISK_NAMESPACE_MUTATION_LOCKS.get_or_create(path, || AsyncMutex::new(()))
}

#[cfg(unix)]
#[inline]
fn disk_namespace_mutation_lock_by_key(key: &[u8]) -> Arc<NamespaceMutationLock> {
    DISK_NAMESPACE_MUTATION_LOCKS.get_or_create_by_key(key, || AsyncMutex::new(()))
}

static DISK_METADATA_MUTATION_LOCKS: LazyLock<ShardedPathLockRegistry<MetadataMutationLock>> =
    LazyLock::new(ShardedPathLockRegistry::new);

struct MetadataMutationLock {
    gate: Arc<NamespaceMutationLock>,
    pending_deletes: Mutex<Vec<Arc<dyn LoggedDeleteHandover>>>,
}

/// Distinct handle for the per-object metadata mutation lock domain so callers
/// cannot accidentally swap metadata and namespace lock handles across stages.
#[derive(Clone)]
pub(crate) struct MetadataMutationLockHandle(Arc<MetadataMutationLock>);

#[cfg(all(test, unix))]
impl MetadataMutationLockHandle {
    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Distinct handle for the per-path namespace mutation lock domain.
#[derive(Clone)]
pub(in crate::disk) struct NamespaceMutationLockHandle(Arc<NamespaceMutationLock>, PathBuf);

#[cfg(all(test, unix))]
impl NamespaceMutationLockHandle {
    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Advisory only. A prepared local delete can retain the metadata gate through
/// its staged receipt. Never create a gate, wait on it or infer absence here.
pub(crate) fn metadata_mutation_retained(object: &Path) -> bool {
    #[cfg(unix)]
    {
        let key = canonical_unix_path_key(object);
        let hash = xxhash_rust::xxh3::xxh3_64(key.as_ref());
        let index = ((hash >> 32) as usize) & (PATH_LOCK_SHARDS - 1);
        let shard = DISK_METADATA_MUTATION_LOCKS.shards[index].lock();
        shard.entries.get(key.as_ref()).is_some_and(|entry| entry.strong_count() > 0)
    }
    #[cfg(not(unix))]
    {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        object.hash(&mut hasher);
        let index = ((hasher.finish() >> 32) as usize) & (PATH_LOCK_SHARDS - 1);
        let shard = DISK_METADATA_MUTATION_LOCKS.shards[index].lock();
        shard.entries.get(object).is_some_and(|entry| entry.strong_count() > 0)
    }
}

pub(crate) fn lookup_metadata_mutation_lock(object: &Path) -> MetadataMutationLockHandle {
    MetadataMutationLockHandle(DISK_METADATA_MUTATION_LOCKS.get_or_create(object, || MetadataMutationLock {
        gate: Arc::new(AsyncMutex::new(())),
        pending_deletes: Mutex::new(Vec::new()),
    }))
}

pub(in crate::disk) fn lookup_namespace_mutation_lock(path: &Path) -> NamespaceMutationLockHandle {
    NamespaceMutationLockHandle(disk_namespace_mutation_lock(path), path.to_path_buf())
}

/// Serializes the complete xl.meta read/modify/commit transaction. This domain
/// precedes namespace/volume publication locks, whose narrower syscall leases
/// may retain it after cancellation of the async caller.
pub(crate) struct MetadataMutationLease {
    _guard: OwnedMutexGuard<()>,
    // Keep this entry in the weak registry while the gate is held.
    _lock: MetadataMutationLockHandle,
    _owner: Option<Arc<dyn Send + Sync>>,
}

impl MetadataMutationLease {
    pub(in crate::disk) fn validate_delete_observation(&self, transaction: uuid::Uuid, committed: bool) -> io::Result<()> {
        for delete in logged_deletes(&self._lock, None) {
            delete.validate_observation(committed && delete.transaction() == transaction)?;
        }
        Ok(())
    }
}

/// Hold the metadata gate for a read-only recovery snapshot. The reader must
/// validate logged evidence before treating the snapshot as durable.
pub(in crate::disk) async fn acquire_metadata_observation_lease(object: &Path) -> Arc<MetadataMutationLease> {
    lock_metadata(&lookup_metadata_mutation_lock(object), None).await
}

async fn lock_metadata(lock: &MetadataMutationLockHandle, owner: Option<Arc<dyn Send + Sync>>) -> Arc<MetadataMutationLease> {
    Arc::new(MetadataMutationLease {
        _guard: Arc::clone(&lock.0.gate).lock_owned().await,
        _lock: lock.clone(),
        _owner: owner,
    })
}

pub(crate) async fn acquire_metadata_mutation_lease(
    object: &Path,
    owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<Arc<MetadataMutationLease>> {
    let lock = lookup_metadata_mutation_lock(object);
    acquire_metadata_mutation_lease_with_lock(&lock, owner).await
}

pub(crate) async fn acquire_metadata_mutation_lease_with_lock(
    lock: &MetadataMutationLockHandle,
    owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<Arc<MetadataMutationLease>> {
    acquire_metadata_mutation_lease_allowing(lock, owner, None).await
}

/// Like `acquire_metadata_mutation_lease_with_lock`, but the logged delete
/// `allowed` (the caller's own) keeps depending on the delete log. Any other
/// logged delete of the object is handed over before the lease is returned.
/// A failed handover leaves its tag in place and prevents this mutation.
pub(crate) async fn acquire_metadata_mutation_lease_allowing(
    lock: &MetadataMutationLockHandle,
    owner: Option<Arc<dyn Send + Sync>>,
    allowed: Option<uuid::Uuid>,
) -> io::Result<Arc<MetadataMutationLease>> {
    let lease = lock_metadata(lock, owner).await;
    let pending = logged_deletes(lock, allowed);
    let Some(first) = pending.first() else {
        return Ok(lease);
    };
    let queue = disk_blocking_queue_for_path(first.path());
    let handover_lease = Arc::clone(&lease);
    let lock = lock.clone();
    // Keep the metadata lock and its parent owner in the queued job even if
    // the async waiter disappears. A tag is removed only after its handover.
    queue
        .run_fsync_cancellable(move |_| {
            let _lease = handover_lease;
            for delete in pending {
                let transaction = delete.transaction();
                delete
                    .handover()
                    .inspect_err(|error| log_failed_delete_handover(transaction, error))?;
                unregister_logged_delete(&lock, transaction);
            }
            Ok(())
        })
        .await?;
    Ok(lease)
}

const EVENT_DELETE_LOG_HANDOVER: &str = "delete_log_handover";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_DISK_OS: &str = "disk_os";

fn log_failed_delete_handover(transaction: uuid::Uuid, error: &io::Error) {
    tracing::error!(
        event = EVENT_DELETE_LOG_HANDOVER,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_DISK_OS,
        result = "failed",
        %transaction,
        error_kind = ?error.kind(),
        raw_os_error = ?error.raw_os_error(),
        "Delete log handover failed"
    );
}

/// A delete whose durability still depends on its disk's delete log.
pub(crate) trait LoggedDeleteHandover: Send + Sync {
    fn path(&self) -> &Path;
    fn transaction(&self) -> uuid::Uuid;
    /// Verify that the state visible under the metadata gate is WAL-backed.
    fn validate_observation(&self, observed_commit: bool) -> io::Result<()>;
    /// Make its state durable without the log (blocking).
    fn handover(&self) -> io::Result<()>;
}

pub(crate) fn register_logged_delete(lock: &MetadataMutationLockHandle, pending: Arc<dyn LoggedDeleteHandover>) {
    lock.0.pending_deletes.lock().push(pending);
}

pub(crate) fn unregister_logged_delete(lock: &MetadataMutationLockHandle, transaction: uuid::Uuid) {
    lock.0
        .pending_deletes
        .lock()
        .retain(|pending| pending.transaction() != transaction);
}

fn logged_deletes(lock: &MetadataMutationLockHandle, allowed: Option<uuid::Uuid>) -> Vec<Arc<dyn LoggedDeleteHandover>> {
    lock.0
        .pending_deletes
        .lock()
        .iter()
        .filter(|pending| Some(pending.transaction()) != allowed)
        .cloned()
        .collect()
}

/// Keeps a namespace transaction serialized even when its async waiter is
/// cancelled while a blocking filesystem call is still running.
pub(crate) struct NamespaceMutationLease {
    // Marks the leased paths as changing for directory listings until the
    // lease, and with it the last blocking call that holds it, is gone.
    _dir_ticket: Option<super::dir_listing_cache::DirMutationTicket>,
    _namespace_guard: OwnedMutexGuard<()>,
    _staging_guard: Option<OwnedMutexGuard<()>>,
    _volume_guard: Option<OwnedRwLockReadGuard<()>>,
    external_guard: Mutex<Option<Arc<dyn Send + Sync>>>,
    // Independent of the quota claim; both survive cancellation of the waiter.
    _namespace_owner: Option<Arc<dyn Send + Sync>>,
    blocking_queue: Arc<DiskBlockingQueue>,
}

impl NamespaceMutationLease {
    #[cfg(test)]
    pub(crate) fn blocking_queue_for_test(&self) -> Arc<DiskBlockingQueue> {
        self.blocking_queue.clone()
    }

    pub(crate) fn attach_external_guard(&self, guard: Arc<dyn Send + Sync>) {
        *self.external_guard.lock() = Some(guard);
    }
}

async fn acquire_namespace_mutation_lease(path: &Path) -> Arc<NamespaceMutationLease> {
    acquire_namespace_mutation_lease_with_owner(path, None).await
}

pub(in crate::disk) async fn acquire_namespace_mutation_lease_with_owner(
    path: &Path,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Arc<NamespaceMutationLease> {
    let blocking_queue = disk_blocking_queue_for_path(path);
    acquire_namespace_mutation_lease_with_queue(path, blocking_queue, namespace_owner).await
}

pub(in crate::disk) async fn acquire_namespace_mutation_lease_with_queue(
    path: &Path,
    blocking_queue: Arc<DiskBlockingQueue>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Arc<NamespaceMutationLease> {
    let lock = lookup_namespace_mutation_lock(path);
    acquire_namespace_mutation_lease_with_lock_and_queue(&lock, blocking_queue, namespace_owner).await
}

pub(in crate::disk) async fn acquire_namespace_mutation_lease_with_lock_and_queue(
    lock: &NamespaceMutationLockHandle,
    blocking_queue: Arc<DiskBlockingQueue>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Arc<NamespaceMutationLease> {
    acquire_namespace_lease(lock, blocking_queue, namespace_owner, true).await
}

/// Serialize an inspection with namespace writers without invalidating listings.
pub(in crate::disk) async fn acquire_namespace_observation_lease(
    path: &Path,
    owner: Option<Arc<dyn Send + Sync>>,
) -> Arc<NamespaceMutationLease> {
    let lock = lookup_namespace_mutation_lock(path);
    acquire_namespace_lease(&lock, disk_blocking_queue_for_path(path), owner, false).await
}

async fn acquire_namespace_lease(
    lock: &NamespaceMutationLockHandle,
    blocking_queue: Arc<DiskBlockingQueue>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
    mutating: bool,
) -> Arc<NamespaceMutationLease> {
    let namespace_guard = lock.0.clone().lock_owned().await;
    Arc::new(NamespaceMutationLease {
        _dir_ticket: mutating.then(|| super::dir_listing_cache::DirMutationTicket::begin([lock.1.as_path()])),
        _namespace_guard: namespace_guard,
        _staging_guard: None,
        _volume_guard: None,
        external_guard: Mutex::new(None),
        _namespace_owner: namespace_owner,
        blocking_queue,
    })
}

/// Acquire object serialization before the volume read lock. Bucket deletion
/// only acquires the volume write lock, so this order cannot form a lock cycle.
pub(crate) async fn acquire_rename_data_mutation_lease(
    root: &Path,
    volume: &str,
    destination_object: &Path,
) -> Arc<NamespaceMutationLease> {
    acquire_rename_data_mutation_lease_with_owner(root, volume, destination_object, None, None).await
}

pub(crate) async fn acquire_rename_data_mutation_lease_with_owner(
    root: &Path,
    volume: &str,
    destination_object: &Path,
    staging_prefix: Option<&Path>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Arc<NamespaceMutationLease> {
    // Metadata ownership precedes namespace paths in lexical order, then volume
    // ownership. Deduplicate identical keys so TMP-to-TMP publication cannot self-lock.
    #[cfg(unix)]
    let (namespace_guard, staging_guard) = {
        let dst_key = canonical_unix_path_key(destination_object);
        let destination_lock = disk_namespace_mutation_lock_by_key(dst_key.as_ref());
        match staging_prefix {
            Some(source) => {
                let src_key = canonical_unix_path_key(source);
                match src_key.as_ref().cmp(dst_key.as_ref()) {
                    std::cmp::Ordering::Less => {
                        let staging = disk_namespace_mutation_lock_by_key(src_key.as_ref()).lock_owned().await;
                        (destination_lock.lock_owned().await, Some(staging))
                    }
                    std::cmp::Ordering::Greater => {
                        let destination = destination_lock.lock_owned().await;
                        (
                            destination,
                            Some(disk_namespace_mutation_lock_by_key(src_key.as_ref()).lock_owned().await),
                        )
                    }
                    std::cmp::Ordering::Equal => (destination_lock.lock_owned().await, None),
                }
            }
            None => (destination_lock.lock_owned().await, None),
        }
    };
    #[cfg(not(unix))]
    let (namespace_guard, staging_guard) = {
        let destination_lock = disk_namespace_mutation_lock(destination_object);
        match staging_prefix {
            Some(source) if source < destination_object => {
                let staging = disk_namespace_mutation_lock(source).lock_owned().await;
                (destination_lock.lock_owned().await, Some(staging))
            }
            Some(source) if source > destination_object => {
                let destination = destination_lock.lock_owned().await;
                (destination, Some(disk_namespace_mutation_lock(source).lock_owned().await))
            }
            _ => (destination_lock.lock_owned().await, None),
        }
    };
    let volume_guard = disk_volume_mutation_lock(root, volume).read_owned().await;
    let blocking_queue = disk_blocking_queue_for_root(root);
    Arc::new(NamespaceMutationLease {
        _dir_ticket: Some(super::dir_listing_cache::DirMutationTicket::begin(
            std::iter::once(destination_object).chain(staging_prefix),
        )),
        _namespace_guard: namespace_guard,
        _staging_guard: staging_guard,
        _volume_guard: Some(volume_guard),
        external_guard: Mutex::new(None),
        _namespace_owner: namespace_owner,
        blocking_queue,
    })
}

/// Always acquire the per-disk permit before the process-wide permit. Keeping
/// this order uniform prevents one slow disk from reserving global capacity
/// while it waits for its own concurrency slot.
async fn acquire_file_sync_permits(disk_permits: Arc<Semaphore>) -> io::Result<(OwnedSemaphorePermit, SemaphorePermit<'static>)> {
    let wait_started = rustfs_io_metrics::put_stage_timer();
    let disk_permit = disk_permits
        .acquire_owned()
        .await
        .map_err(|_| io::Error::other("disk file sync concurrency limiter closed"))?;
    let global_permit = FILE_SYNC_PERMITS
        .acquire()
        .await
        .map_err(|_| io::Error::other("global file sync concurrency limiter closed"))?;
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_FILE_SYNC_PERMIT_WAIT,
        wait_started,
    );
    Ok((disk_permit, global_permit))
}

/// Keep the per-disk permit with the blocking syscall so cancellation cannot
/// amplify work on a wedged disk. The global permit stays with the async waiter,
/// allowing healthy disks to make progress after a timed-out request is dropped.
async fn run_file_sync_blocking<T, F>(disk_permits: Arc<Semaphore>, work: F) -> io::Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> io::Result<T> + Send + 'static,
{
    let (disk_permit, global_permit) = acquire_file_sync_permits(disk_permits).await?;
    let result = fsync_spawn_blocking(move || {
        let _disk_permit = disk_permit;
        work()
    })
    .await;
    drop(global_permit);
    result?
}

#[cfg(test)]
pub(crate) mod file_sync_probe {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Condvar, Mutex, RwLock};
    use std::time::Duration;
    use tokio::sync::Notify;
    use tokio::time::timeout;

    static ROOTS: RwLock<Vec<PathBuf>> = RwLock::new(Vec::new());
    static BLOCK_MUTEX: Mutex<()> = Mutex::new(());
    static BLOCK_CONDVAR: Condvar = Condvar::new();
    static ACTIVE_CHANGED: Notify = Notify::const_new();
    static ACTIVE: AtomicUsize = AtomicUsize::new(0);
    static PEAK: AtomicUsize = AtomicUsize::new(0);
    static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
    static FAIL_ON_ATTEMPT: AtomicUsize = AtomicUsize::new(usize::MAX);
    static BLOCK: AtomicBool = AtomicBool::new(false);
    static GROUP_BATCHES: Mutex<Vec<usize>> = Mutex::new(Vec::new());
    static BEFORE_GROUP_BATCH: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);
    static AFTER_EMPTY_GROUP_BATCH: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);
    const WAIT_TIMEOUT: Duration = Duration::from_secs(30);

    pub(crate) struct ProbeGuard;

    pub(super) struct ActiveGuard {
        fail: bool,
    }

    impl ActiveGuard {
        pub(super) fn should_fail(&self) -> bool {
            self.fail
        }
    }

    impl Drop for ActiveGuard {
        fn drop(&mut self) {
            ACTIVE.fetch_sub(1, Ordering::SeqCst);
            ACTIVE_CHANGED.notify_waiters();
        }
    }

    impl Drop for ProbeGuard {
        fn drop(&mut self) {
            release();
            FAIL_ON_ATTEMPT.store(usize::MAX, Ordering::SeqCst);
            GROUP_BATCHES.lock().expect("file sync group batch recorder poisoned").clear();
            BEFORE_GROUP_BATCH.lock().expect("file sync group batch hook poisoned").take();
            AFTER_EMPTY_GROUP_BATCH.lock().expect("empty group hook poisoned").take();
            ROOTS.write().expect("file sync probe lock poisoned").clear();
        }
    }

    fn configure(root: &Path, fail_on_attempt: Option<usize>, block: bool) -> ProbeGuard {
        ACTIVE.store(0, Ordering::SeqCst);
        PEAK.store(0, Ordering::SeqCst);
        ATTEMPTS.store(0, Ordering::SeqCst);
        FAIL_ON_ATTEMPT.store(fail_on_attempt.unwrap_or(usize::MAX), Ordering::SeqCst);
        GROUP_BATCHES.lock().expect("file sync group batch recorder poisoned").clear();
        BEFORE_GROUP_BATCH.lock().expect("file sync group batch hook poisoned").take();
        AFTER_EMPTY_GROUP_BATCH.lock().expect("empty group hook poisoned").take();
        {
            let _guard = BLOCK_MUTEX.lock().expect("file sync probe blocker poisoned");
            BLOCK.store(block, Ordering::SeqCst);
        }
        let mut roots = vec![root.to_path_buf()];
        if let Ok(canonical) = root.canonicalize()
            && canonical != root
        {
            roots.push(canonical);
        }
        *ROOTS.write().expect("file sync probe lock poisoned") = roots;
        ProbeGuard
    }

    pub(super) fn set(root: &Path) -> ProbeGuard {
        configure(root, None, false)
    }

    pub(crate) fn is_active() -> bool {
        !ROOTS.read().expect("file sync probe lock poisoned").is_empty()
    }

    pub(super) fn set_failing(root: &Path) -> ProbeGuard {
        configure(root, Some(1), false)
    }

    pub(super) fn set_failing_blocking(root: &Path) -> ProbeGuard {
        configure(root, Some(1), true)
    }

    pub(crate) fn set_blocking(root: &Path) -> ProbeGuard {
        configure(root, None, true)
    }

    pub(super) fn enter(path: &Path) -> Option<ActiveGuard> {
        let canonical_path = path.canonicalize().ok();
        let enabled =
            ROOTS.read().expect("file sync probe lock poisoned").iter().any(|root| {
                path.starts_with(root) || canonical_path.as_ref().is_some_and(|canonical| canonical.starts_with(root))
            });
        if !enabled {
            return None;
        }

        let attempt = ATTEMPTS.fetch_add(1, Ordering::SeqCst) + 1;
        let active = ACTIVE.fetch_add(1, Ordering::SeqCst) + 1;
        PEAK.fetch_max(active, Ordering::SeqCst);
        ACTIVE_CHANGED.notify_waiters();
        let fail = attempt == FAIL_ON_ATTEMPT.load(Ordering::SeqCst);
        if !fail {
            let _pause = super::enter_blocking_test_hook();
            let guard = BLOCK_MUTEX.lock().expect("file sync probe blocker poisoned");
            drop(
                BLOCK_CONDVAR
                    .wait_while(guard, |_| BLOCK.load(Ordering::SeqCst))
                    .expect("file sync probe blocker poisoned"),
            );
        }
        Some(ActiveGuard { fail })
    }

    pub(crate) fn peak() -> usize {
        PEAK.load(Ordering::SeqCst)
    }

    pub(super) fn attempts() -> usize {
        ATTEMPTS.load(Ordering::SeqCst)
    }

    pub(crate) async fn wait_for_active(target: usize) {
        timeout(WAIT_TIMEOUT, async {
            loop {
                let changed = ACTIVE_CHANGED.notified();
                if ACTIVE.load(Ordering::SeqCst) >= target {
                    return;
                }
                changed.await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for {target} active file sync probes; active={}, peak={}, attempts={}",
                ACTIVE.load(Ordering::SeqCst),
                PEAK.load(Ordering::SeqCst),
                ATTEMPTS.load(Ordering::SeqCst)
            )
        });
    }

    pub(super) async fn wait_for_idle() {
        timeout(WAIT_TIMEOUT, async {
            loop {
                let changed = ACTIVE_CHANGED.notified();
                if ACTIVE.load(Ordering::SeqCst) == 0 {
                    return;
                }
                changed.await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "timed out waiting for file sync probes to become idle; active={}, peak={}, attempts={}",
                ACTIVE.load(Ordering::SeqCst),
                PEAK.load(Ordering::SeqCst),
                ATTEMPTS.load(Ordering::SeqCst)
            )
        });
    }

    pub(crate) fn release() {
        let _guard = BLOCK_MUTEX.lock().expect("file sync probe blocker poisoned");
        BLOCK.store(false, Ordering::SeqCst);
        BLOCK_CONDVAR.notify_all();
    }

    pub(super) fn record_group_batch(batch_len: usize) {
        GROUP_BATCHES
            .lock()
            .expect("file sync group batch recorder poisoned")
            .push(batch_len);
    }

    pub(crate) fn group_batches() -> Vec<usize> {
        GROUP_BATCHES.lock().expect("file sync group batch recorder poisoned").clone()
    }

    pub(crate) fn set_before_group_batch(hook: impl FnOnce() + Send + 'static) {
        *BEFORE_GROUP_BATCH.lock().expect("file sync group batch hook poisoned") = Some(Box::new(hook));
    }

    pub(crate) fn set_after_empty_group_batch(hook: impl FnOnce() + Send + 'static) {
        *AFTER_EMPTY_GROUP_BATCH.lock().expect("empty group hook poisoned") = Some(Box::new(hook));
    }

    pub(super) fn run_after_empty_group_batch() {
        let hook = AFTER_EMPTY_GROUP_BATCH.lock().expect("empty group hook poisoned").take();
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn run_before_group_batch() {
        let hook = BEFORE_GROUP_BATCH.lock().expect("file sync group batch hook poisoned").take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

pub(crate) fn sync_file(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    let _probe = file_sync_probe::enter(path);
    #[cfg(test)]
    if _probe.as_ref().is_some_and(file_sync_probe::ActiveGuard::should_fail) {
        return Err(io::Error::other("injected file sync failure"));
    }
    #[cfg(windows)]
    let file = std::fs::OpenOptions::new().write(true).open(path)?;
    #[cfg(not(windows))]
    let file = std::fs::File::open(path)?;
    file.sync_data()?;
    #[cfg(target_os = "linux")]
    super::local::reclaim_synced_file(&file);
    Ok(())
}

fn sync_file_with_put_stage_metric(path: &Path) -> io::Result<()> {
    let sync_started = rustfs_io_metrics::put_stage_timer();
    let result = sync_file(path);
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_FILE_FDATASYNC,
        sync_started,
    );
    result
}

fn sync_files(paths: &[PathBuf]) -> io::Result<()> {
    for path in paths {
        sync_file_with_put_stage_metric(path)?;
    }
    Ok(())
}

pub(crate) fn regular_files(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut files = Vec::with_capacity(PARALLEL_FILE_SYNC_THRESHOLD);
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            files.push(entry.path());
        }
    }
    Ok(files)
}

/// Fdatasync every regular file directly inside `dir`, then fsync the directory
/// itself.
#[cfg_attr(
    not(target_os = "linux"),
    allow(
        dead_code,
        reason = "reached only through sync_dir_files, whose callers are tests (backlog#1823)"
    )
)]
pub fn sync_dir_files_std(dir: impl AsRef<Path>) -> io::Result<()> {
    let dir = dir.as_ref();
    let files = regular_files(dir)?;
    rustfs_io_metrics::record_put_rename_fdatasync_batch(rustfs_io_metrics::PUT_RENAME_FDATASYNC_BATCH_MODE_SERIAL, files.len());
    sync_files(&files)?;
    let fsync_started = rustfs_io_metrics::put_stage_timer();
    let result = fsync_dir_std(dir);
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_SRC_DIR_FSYNC,
        fsync_started,
    );
    result
}

/// Async wrapper around [`sync_dir_files_std`]. Large directories flush files
/// concurrently, bounded both per directory and process-wide.
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub async fn sync_dir_files(dir: impl AsRef<Path>) -> io::Result<()> {
    sync_dir_files_with_limiter(dir, Arc::new(Semaphore::new(MAX_PARALLEL_FILE_SYNCS))).await
}

pub(crate) async fn sync_dir_files_with_limiter(dir: impl AsRef<Path>, disk_permits: Arc<Semaphore>) -> io::Result<()> {
    let dir = dir.as_ref().to_path_buf();
    let scan_dir = dir.clone();
    let group_file_fdatasync = file_fdatasync_group_commit_enabled();
    let files = run_file_sync_blocking(disk_permits.clone(), move || {
        let files = regular_files(&scan_dir)?;
        if files.len() < PARALLEL_FILE_SYNC_THRESHOLD {
            if group_file_fdatasync && !files.is_empty() {
                return Ok(Some(files));
            }
            rustfs_io_metrics::record_put_rename_fdatasync_batch(
                rustfs_io_metrics::PUT_RENAME_FDATASYNC_BATCH_MODE_SERIAL,
                files.len(),
            );
            sync_files(&files)?;
            let fsync_started = rustfs_io_metrics::put_stage_timer();
            let result = fsync_dir_std(scan_dir);
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_SRC_DIR_FSYNC,
                fsync_started,
            );
            result?;
            return Ok(None);
        }
        Ok::<_, io::Error>(Some(files))
    })
    .await?;

    let Some(files) = files else {
        return Ok(());
    };
    if group_file_fdatasync && files.len() < PARALLEL_FILE_SYNC_THRESHOLD {
        sync_files_group_commit(files, disk_permits.clone()).await?;
        return run_file_sync_blocking(disk_permits, move || {
            let fsync_started = rustfs_io_metrics::put_stage_timer();
            let result = fsync_dir_std(dir);
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_SRC_DIR_FSYNC,
                fsync_started,
            );
            result
        })
        .await;
    }
    rustfs_io_metrics::record_put_rename_fdatasync_batch(
        rustfs_io_metrics::PUT_RENAME_FDATASYNC_BATCH_MODE_PARALLEL,
        files.len(),
    );
    futures::stream::iter(files.into_iter().map(Ok::<_, io::Error>))
        .try_for_each_concurrent(MAX_PARALLEL_FILE_SYNCS, |path| {
            let disk_permits = disk_permits.clone();
            async move { run_file_sync_blocking(disk_permits, move || sync_file_with_put_stage_metric(&path)).await }
        })
        .await?;
    run_file_sync_blocking(disk_permits, move || {
        let fsync_started = rustfs_io_metrics::put_stage_timer();
        let result = fsync_dir_std(dir);
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_SRC_DIR_FSYNC,
            fsync_started,
        );
        result
    })
    .await
}

/// Check if the given disk path is the root disk.
/// On Windows, always return false.
/// On Unix, compare the disk paths.
#[tracing::instrument(level = "debug", skip_all)]
pub fn is_root_disk(disk_path: &str, root_disk: &str) -> Result<bool> {
    if cfg!(target_os = "windows") {
        return Ok(false);
    }

    rustfs_utils::os::same_disk(disk_path, root_disk).map_err(|e| to_file_error(e).into())
}

/// Create a directory and all its parent components if they are missing.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn make_dir_all(path: impl AsRef<Path>, base_dir: impl AsRef<Path>) -> Result<()> {
    check_path_length(path.as_ref().to_string_lossy().to_string().as_str())?;

    reliable_mkdir_all(path.as_ref(), base_dir.as_ref())
        .await
        .map_err(to_file_error)?;

    Ok(())
}

/// Check if a directory is empty.
/// Only reads one entry to determine if the directory is empty.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn is_empty_dir(path: impl AsRef<Path>) -> bool {
    read_dir(path.as_ref(), 1).await.is_ok_and(|v| v.is_empty())
}

const READ_DIR_PROBE_RAW_LIMIT: usize = 256;

#[cfg(test)]
pub(crate) struct ReadDirProbe {
    pub entries: Vec<String>,
    pub complete: bool,
}

#[cfg(test)]
pub(crate) fn read_dir_probe(path: impl AsRef<Path>, entry_limit: usize) -> io::Result<ReadDirProbe> {
    let mut dir = std::fs::read_dir(path)?;
    let mut entries = Vec::with_capacity(entry_limit.min(READ_DIR_PROBE_RAW_LIMIT));
    for _ in 0..READ_DIR_PROBE_RAW_LIMIT {
        let Some(entry) = dir.next() else {
            return Ok(ReadDirProbe { entries, complete: true });
        };
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name.is_empty() || name == "." || name == ".." {
            continue;
        }

        let file_type = entry.file_type()?;
        if file_type.is_file() {
            entries.push(name);
        } else if file_type.is_dir() {
            entries.push(format!("{name}{SLASH_SEPARATOR}"));
        } else {
            continue;
        }

        if entries.len() == entry_limit {
            return Ok(ReadDirProbe {
                entries,
                complete: false,
            });
        }
    }

    Ok(ReadDirProbe {
        entries,
        complete: false,
    })
}

#[cfg(test)]
pub(crate) fn has_non_data_dir_entry(path: impl AsRef<Path>, data_dirs: &[uuid::Uuid]) -> io::Result<bool> {
    has_non_data_dir_entry_lazy(path, || data_dirs.to_vec()).map(|(_, res)| res)
}

#[cfg(target_os = "linux")]
pub(crate) fn has_non_data_dir_entry_lazy_from_fd(
    dir_fd: &std::fs::File,
    load_data_dirs: impl FnOnce() -> Vec<uuid::Uuid>,
) -> io::Result<(Vec<uuid::Uuid>, bool)> {
    use rustix::fs::{AtFlags, FileType, RawDir, statat};

    let mut raw_buf = [std::mem::MaybeUninit::<u8>::uninit(); 1024];
    let mut dir = RawDir::new(dir_fd, &mut raw_buf);
    let mut data_dirs: Option<Vec<uuid::Uuid>> = None;
    let mut load = Some(load_data_dirs);
    let mut valid_entries = 0usize;

    for _ in 0..READ_DIR_PROBE_RAW_LIMIT {
        let Some(entry) = dir.next() else {
            return Ok((data_dirs.unwrap_or_default(), false));
        };
        let entry = match entry {
            Ok(entry) => entry,
            Err(rustix::io::Errno::NOENT) => return Ok((data_dirs.unwrap_or_default(), false)),
            Err(err) => return Err(io::Error::from(err)),
        };
        let c_name = entry.file_name();
        let name_bytes = c_name.to_bytes();
        if name_bytes.is_empty() || name_bytes == b"." || name_bytes == b".." {
            continue;
        }

        let file_type = match entry.file_type() {
            FileType::Unknown => match statat(dir_fd, c_name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(st) => FileType::from_raw_mode(st.st_mode),
                Err(rustix::io::Errno::NOENT) => continue,
                Err(err) => return Err(io::Error::from(err)),
            },
            ft => ft,
        };
        if file_type == FileType::Directory {
            let parsed_uuid = if name_bytes.len() == uuid::fmt::Hyphenated::LENGTH {
                std::str::from_utf8(name_bytes).ok().and_then(|s| {
                    let parsed = uuid::Uuid::try_parse(s).ok()?;
                    let mut buf = [0u8; uuid::fmt::Hyphenated::LENGTH];
                    (parsed.hyphenated().encode_lower(&mut buf) == s).then_some(parsed)
                })
            } else {
                None
            };
            let Some(parsed) = parsed_uuid else {
                let dirs = data_dirs
                    .take()
                    .unwrap_or_else(|| (load.take().expect("load_data_dirs called once"))());
                return Ok((dirs, true));
            };
            let dirs = data_dirs.get_or_insert_with(|| (load.take().expect("load_data_dirs called once"))());
            if dirs.binary_search(&parsed).is_err() {
                return Ok((std::mem::take(dirs), true));
            }
            valid_entries += 1;
        } else if file_type == FileType::RegularFile {
            valid_entries += 1;
        } else {
            continue;
        }

        let entry_limit = data_dirs.as_ref().map_or(2, |dirs| dirs.len().saturating_add(2));
        if valid_entries == entry_limit {
            let dirs = data_dirs.get_or_insert_with(|| (load.take().expect("load_data_dirs called once"))());
            if valid_entries == dirs.len().saturating_add(2) {
                return Ok((std::mem::take(dirs), true));
            }
        }
    }

    let dirs = data_dirs
        .take()
        .unwrap_or_else(|| (load.take().expect("load_data_dirs called once"))());
    Ok((dirs, true))
}

#[cfg(any(not(target_os = "linux"), test))]
pub(crate) fn has_non_data_dir_entry_lazy(
    path: impl AsRef<Path>,
    load_data_dirs: impl FnOnce() -> Vec<uuid::Uuid>,
) -> io::Result<(Vec<uuid::Uuid>, bool)> {
    match has_non_data_dir_entry_lazy_inner(path.as_ref(), load_data_dirs) {
        Ok(res) => Ok(res),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok((Vec::new(), false)),
        Err(err) => Err(err),
    }
}

#[cfg(any(not(target_os = "linux"), test))]
fn has_non_data_dir_entry_lazy_inner(
    path: &Path,
    load_data_dirs: impl FnOnce() -> Vec<uuid::Uuid>,
) -> io::Result<(Vec<uuid::Uuid>, bool)> {
    let mut dir = std::fs::read_dir(path)?;
    let mut data_dirs: Option<Vec<uuid::Uuid>> = None;
    let mut load = Some(load_data_dirs);
    let mut valid_entries = 0usize;

    for _ in 0..READ_DIR_PROBE_RAW_LIMIT {
        let Some(entry) = dir.next() else {
            return Ok((data_dirs.unwrap_or_default(), false));
        };
        let entry = entry?;
        let file_name = entry.file_name();
        if file_name.is_empty() || file_name == "." || file_name == ".." {
            continue;
        }

        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            let parsed_uuid = if file_name.len() == uuid::fmt::Hyphenated::LENGTH {
                file_name.to_str().and_then(|s| {
                    let parsed = uuid::Uuid::try_parse(s).ok()?;
                    let mut buf = [0u8; uuid::fmt::Hyphenated::LENGTH];
                    (parsed.hyphenated().encode_lower(&mut buf) == s).then_some(parsed)
                })
            } else {
                None
            };
            let Some(parsed) = parsed_uuid else {
                let dirs = data_dirs
                    .take()
                    .unwrap_or_else(|| (load.take().expect("load_data_dirs called once"))());
                return Ok((dirs, true));
            };
            let dirs = data_dirs.get_or_insert_with(|| (load.take().expect("load_data_dirs called once"))());
            if dirs.binary_search(&parsed).is_err() {
                return Ok((std::mem::take(dirs), true));
            }
            valid_entries += 1;
        } else if file_type.is_file() {
            valid_entries += 1;
        } else {
            continue;
        }

        let entry_limit = data_dirs.as_ref().map_or(2, |dirs| dirs.len().saturating_add(2));
        if valid_entries == entry_limit {
            let dirs = data_dirs.get_or_insert_with(|| (load.take().expect("load_data_dirs called once"))());
            if valid_entries == dirs.len().saturating_add(2) {
                return Ok((std::mem::take(dirs), true));
            }
        }
    }

    let dirs = data_dirs
        .take()
        .unwrap_or_else(|| (load.take().expect("load_data_dirs called once"))());
    Ok((dirs, true))
}

// read_dir  count read limit. when count == 0 unlimit.
/// Return file names in the directory.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn read_dir(path: impl AsRef<Path>, count: i32) -> std::io::Result<Vec<String>> {
    let mut entries = fs::read_dir(path.as_ref()).await?;

    let mut volumes = Vec::new();

    let mut count = count;

    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name().to_string_lossy().to_string();

        if name.is_empty() || name == "." || name == ".." {
            continue;
        }

        let file_type = entry.file_type().await?;

        if file_type.is_file() {
            volumes.push(name);
        } else if file_type.is_dir() {
            volumes.push(format!("{name}{SLASH_SEPARATOR}"));
        } else {
            // Entries we don't return (symlinks, sockets, fifos) must not consume
            // the limit: is_empty_dir/list_dir(count=1) would misreport otherwise.
            continue;
        }
        count -= 1;
        if count == 0 {
            break;
        }
    }

    Ok(volumes)
}

/// Retain mutation ownership through both metadata publication and its directory
/// barriers, even when the async caller stops waiting after the rename starts.
pub(crate) async fn rename_metadata_and_sync_with_lease(
    source: PathBuf,
    destination: PathBuf,
    base: PathBuf,
    publication_root: PublicationRoot,
    lease: Arc<NamespaceMutationLease>,
) -> crate::disk::error::Result<()> {
    run_blocking_namespace_operation(lease, move || {
        let preparation = prepare_rename_with_retry(&source, &destination, &base, &publication_root)?;
        rename_prepared(&source, &destination, &preparation)?;
        if let Some(parent) = destination.parent() {
            fsync_dir_std(parent)?;
            if parent != base {
                fsync_dir_std(&base)?;
            }
        }
        Ok(())
    })
    .await
    .map_err(to_file_error)?;
    Ok(())
}

pub(crate) async fn fsync_dir_with_owner(path: &Path, namespace_owner: Option<Arc<dyn Send + Sync>>) -> io::Result<()> {
    #[cfg(unix)]
    {
        let queue = disk_blocking_queue_for_path(path);
        let path = path.to_path_buf();
        queue
            .run_fsync_cancellable(move |_| {
                let _namespace_owner = namespace_owner;
                fsync_dir_std(path)
            })
            .await
    }
    #[cfg(not(unix))]
    {
        let _ = namespace_owner;
        fsync_dir_std(path)
    }
}

/// Preserve file, symlink, and empty-directory removal semantics while the
/// actual filesystem executor retains namespace ownership after cancellation.
pub(crate) async fn remove_with_owner(path: impl AsRef<Path>, namespace_owner: Option<Arc<dyn Send + Sync>>) -> io::Result<()> {
    let path = path.as_ref().to_path_buf();
    let lease = acquire_namespace_mutation_lease_with_owner(&path, namespace_owner).await;
    run_blocking_namespace_operation(lease, move || {
        #[cfg(any(all(test, not(windows)), feature = "test-util"))]
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Remove, &path);
        super::fs::remove_std(path)
    })
    .await
}

/// Retain namespace ownership in the actual filesystem executor after timeout.
pub(crate) async fn remove_file_with_owner(
    path: impl AsRef<Path>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<()> {
    let path = path.as_ref().to_path_buf();
    if namespace_owner.is_none() {
        let queue = disk_blocking_queue_for_path(&path);
        return queue
            .run_cancellable(move |is_cancelled| {
                if is_cancelled() {
                    return Err(io::Error::other("blocking namespace operation cancelled"));
                }
                #[cfg(any(all(test, not(windows)), feature = "test-util"))]
                prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Remove, &path);
                super::dir_listing_cache::with_namespace_change([path.as_path()], || std::fs::remove_file(&path))
            })
            .await;
    }
    let lease = acquire_namespace_mutation_lease_with_owner(&path, namespace_owner).await;
    run_blocking_namespace_operation(lease, move || {
        #[cfg(any(all(test, not(windows)), feature = "test-util"))]
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Remove, &path);
        std::fs::remove_file(path)
    })
    .await
}

pub(crate) async fn remove_files_and_fsync_with_owner(
    dir: &Path,
    names: &[&str],
    sync: bool,
    final_remove: Option<&str>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<()> {
    let mut leased_paths = Vec::with_capacity(names.len());
    // Follow caller order, keeping FINISHED before the final quorum receipt
    // to match rollback publication's overlapping namespace leases.
    for name in names {
        let path = dir.join(name);
        let lease = acquire_namespace_mutation_lease_with_owner(&path, namespace_owner.clone()).await;
        leased_paths.push((path, lease));
    }
    let final_leased = if let Some(name) = final_remove {
        let path = dir.join(name);
        let lease = acquire_namespace_mutation_lease_with_owner(&path, namespace_owner.clone()).await;
        Some((path, lease))
    } else {
        None
    };
    let dir_buf = dir.to_path_buf();
    let queue = leased_paths
        .first()
        .or(final_leased.as_ref())
        .map_or_else(|| disk_blocking_queue_for_path(dir), |(_, lease)| Arc::clone(&lease.blocking_queue));
    let operation = move |_: &dyn Fn() -> bool| {
        let _namespace_owner = namespace_owner;
        for (path, lease) in leased_paths {
            let _lease = lease;
            #[cfg(any(all(test, not(windows)), feature = "test-util"))]
            prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Remove, &path);
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        if sync {
            fsync_dir_std(&dir_buf)?;
        }
        if let Some((path, lease)) = final_leased {
            let _lease = lease;
            #[cfg(any(all(test, not(windows)), feature = "test-util"))]
            prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Remove, &path);
            std::fs::remove_file(&path)?;
        }
        Ok(())
    };
    if sync {
        queue.run_fsync_cancellable(operation).await
    } else {
        queue.run_cancellable(operation).await
    }
}

/// Retain namespace ownership in the actual filesystem executor after timeout.
pub(crate) async fn remove_dir_with_owner(
    path: impl AsRef<Path>,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<()> {
    if namespace_owner.is_none() {
        let path = path.as_ref().to_path_buf();
        let queue = disk_blocking_queue_for_path(&path);
        return queue
            .run_cancellable(move |is_cancelled| {
                if is_cancelled() {
                    return Err(io::Error::other("blocking namespace operation cancelled"));
                }
                #[cfg(any(all(test, not(windows)), feature = "test-util"))]
                prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Remove, &path);
                super::dir_listing_cache::with_namespace_change([path.as_path()], || std::fs::remove_dir(&path))
            })
            .await;
    }
    let lease = acquire_namespace_mutation_lease_with_owner(path.as_ref(), namespace_owner).await;
    remove_dir_with_lease(path, lease).await
}

/// Remove a directory whose namespace is already leased by the caller.
pub(crate) async fn remove_dir_with_lease(path: impl AsRef<Path>, lease: Arc<NamespaceMutationLease>) -> io::Result<()> {
    let path = path.as_ref().to_path_buf();
    run_blocking_namespace_operation(lease, move || {
        #[cfg(any(all(test, not(windows)), feature = "test-util"))]
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Remove, &path);
        std::fs::remove_dir(path)
    })
    .await
}

/// Preserve raw rename semantics while retaining a counted owner in the syscall.
/// Unlike reliable rename, this never creates parents or retries a missing source.
pub(in crate::disk) async fn rename_with_namespace_owner(
    src: &Path,
    dst: &Path,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<()> {
    record_native_publication(dst);
    if namespace_owner.is_none() {
        return super::fs::rename(src, dst).await;
    }
    let src = src.to_path_buf();
    let dst = dst.to_path_buf();
    let lease = acquire_namespace_mutation_lease_with_owner(&dst, namespace_owner).await;
    run_blocking_namespace_operation(lease, move || {
        #[cfg(all(test, not(windows)))]
        {
            prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, &src);
            prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, &dst);
        }
        super::dir_listing_cache::with_namespace_change([src.as_path(), dst.as_path()], || std::fs::rename(&src, &dst))
    })
    .await
}

pub(in crate::disk) async fn create_dir_all_with_namespace_owner(
    path: &Path,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> io::Result<()> {
    record_native_publication(path);
    if namespace_owner.is_none() {
        return super::fs::make_dir_all(path).await;
    }
    let path = path.to_path_buf();
    let lease = acquire_namespace_mutation_lease_with_owner(&path, namespace_owner).await;
    run_blocking_namespace_operation(lease, move || {
        #[cfg(all(test, not(windows)))]
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::CreateDirectory, &path);
        record_native_publication(&path);
        std::fs::create_dir_all(path)
    })
    .await
}

#[tracing::instrument(name = "rename_all", level = "debug", skip_all)]
pub(crate) async fn rename_all_with_owner(
    src_file_path: impl AsRef<Path>,
    dst_file_path: impl AsRef<Path>,
    base_dir: impl AsRef<Path>,
    publication_root: &PublicationRoot,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<()> {
    record_native_publication(dst_file_path.as_ref());
    let lease = acquire_namespace_mutation_lease_with_owner(dst_file_path.as_ref(), namespace_owner).await;
    rename_all_with_lease(src_file_path, dst_file_path, base_dir, publication_root, lease).await
}

pub(crate) async fn rename_all_with_lease(
    src_file_path: impl AsRef<Path>,
    dst_file_path: impl AsRef<Path>,
    base_dir: impl AsRef<Path>,
    publication_root: &PublicationRoot,
    lease: Arc<NamespaceMutationLease>,
) -> Result<()> {
    record_native_publication(dst_file_path.as_ref());
    reliable_rename_inner_with_lease(
        src_file_path.as_ref().to_path_buf(),
        dst_file_path.as_ref().to_path_buf(),
        base_dir.as_ref().to_path_buf(),
        publication_root.clone(),
        true,
        lease,
    )
    .await
    .map_err(to_file_error)?;
    Ok(())
}

/// A source admission must run before destination preparation can mkdir and
/// again before the consuming rename, inside the actual owned callback.
pub(crate) async fn rename_all_with_precondition_and_parent_sync(
    source: &Path,
    destination: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
    owner: Option<Arc<dyn Send + Sync>>,
    precondition: Option<Arc<dyn Fn() -> io::Result<()> + Send + Sync>>,
    sync_parent: bool,
) -> Result<()> {
    if precondition.is_none() && !sync_parent {
        return rename_all_with_owner(source, destination, base, publication_root, owner).await;
    }
    let source = source.to_path_buf();
    let destination = destination.to_path_buf();
    let base = base.to_path_buf();
    let root = publication_root.clone();
    let lease = acquire_namespace_mutation_lease_with_owner(&destination, owner).await;
    run_blocking_namespace_operation_with_sync(lease, sync_parent, move || {
        rename_all_with_precondition_and_parent_sync_std(
            &source,
            &destination,
            &base,
            &root,
            precondition.as_deref(),
            sync_parent,
        )
    })
    .await
    .map_err(|error| to_file_error(error).into())
}

pub(crate) fn rename_all_with_precondition_and_parent_sync_std(
    source: &Path,
    destination: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
    precondition: Option<&(dyn Fn() -> io::Result<()> + Send + Sync)>,
    sync_parent: bool,
) -> io::Result<()> {
    if let Some(check) = precondition {
        check()?;
    }
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut preparation = prepare_rename_with_retry(source, destination, base, publication_root)?;
    #[cfg(all(test, not(windows)))]
    prepared_publication_test_hooks::run_rename_destination(source, destination);
    #[cfg(all(any(test, feature = "test-util"), not(windows)))]
    if prepared_publication_test_hooks::has_any_hooks() {
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, source);
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, destination);
        if let Some(check) = precondition {
            check()?;
        }
    }
    rename_prepared(source, destination, &preparation)?;
    if sync_parent {
        let parent = destination
            .parent()
            .ok_or_else(|| io::Error::other("source metadata parent is missing"))?;
        #[cfg(unix)]
        {
            let pinned = preparation
                .parent_guard
                .as_mut()
                .and_then(Vec::pop)
                .ok_or_else(|| io::Error::other("source metadata parent was not pinned"))?;
            let opened = std::fs::File::from(pinned);
            fsync_directory_handle_std(parent, Some(&opened))?;
        }
        #[cfg(not(unix))]
        fsync_dir_std(parent)?;
    }
    Ok(())
}

/// Publish a conditional repair and sync its directory in one owned executor.
/// Cancellation cannot release its metadata/fleet/tier leases between rename
/// and fsync. The last authority check runs after destination preparation.
pub(crate) async fn rename_reconciled_metadata(
    source: PathBuf,
    destination: PathBuf,
    base_dir: PathBuf,
    publication_root: PublicationRoot,
    owner: Option<Arc<dyn Send + Sync>>,
    authority: Arc<crate::bucket::lifecycle::legacy_transition_state_reconcile::TransitionStateReconcileAuthority>,
) -> Result<()> {
    record_native_publication(&destination);
    let lease = acquire_namespace_mutation_lease_with_owner(&destination, owner).await;
    run_blocking_namespace_operation_with_sync(lease, true, move || {
        let preparation = prepare_rename_with_retry(&source, &destination, &base_dir, &publication_root)?;
        #[cfg(all(any(test, feature = "test-util"), not(windows)))]
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, &destination);
        if !authority.is_current() {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "transition reconciliation authority expired"));
        }
        rename_prepared(&source, &destination, &preparation)?;
        if let Some(parent) = destination.parent() {
            fsync_dir_std(parent)?;
        }
        Ok(())
    })
    .await
    .map_err(|err| {
        if err.kind() == io::ErrorKind::WouldBlock {
            DiskError::OutdatedXLMeta
        } else {
            to_file_error(err).into()
        }
    })
}

#[cfg(windows)]
#[tracing::instrument(level = "debug", skip_all)]
pub(crate) async fn rename_all_with_commit_guard(
    src_file_path: impl AsRef<Path>,
    dst_file_path: impl AsRef<Path>,
    base_dir: impl AsRef<Path>,
    _publication_root: &PublicationRoot,
    commit_guard: &RenameCommitGuard,
    lease: Arc<NamespaceMutationLease>,
) -> Result<()> {
    let src_file_path = src_file_path.as_ref().to_path_buf();
    let dst_file_path = dst_file_path.as_ref().to_path_buf();
    let base_dir = base_dir.as_ref().to_path_buf();
    let commit_guard = commit_guard.clone();
    let operation = {
        let src_file_path = src_file_path.clone();
        let dst_file_path = dst_file_path.clone();
        move || rename_with_commit_guard_std(&src_file_path, &dst_file_path, &commit_guard)
    };
    let result = run_blocking_namespace_operation(lease, operation).await;
    if let Err(err) = &result {
        warn_reliable_rename_failure(&src_file_path, &dst_file_path, &base_dir, err);
    }
    result.map_err(to_file_error)?;
    Ok(())
}

#[cfg(unix)]
pub(crate) struct DurableFileReceipt {
    root: std::fs::File,
    head: std::fs::File,
    raw_length: u64,
    sha256: [u8; 32],
}

#[cfg(unix)]
fn open_anchored_metadata(path: &Path, publication_root: &PublicationRoot) -> io::Result<std::fs::File> {
    #[cfg(target_os = "linux")]
    {
        let parent = path.parent().ok_or_else(|| io::Error::other("metadata has no parent"))?;
        existing_base_directory_suffix(parent, publication_root.path())
            .or_else(|_| existing_base_directory_suffix(parent, publication_root.io_path()))?;
        publication_root.open_readonly(path)
    }
    #[cfg(not(target_os = "linux"))]
    {
        use rustix::fs::{Mode, OFlags, openat};
        let parents = open_existing_directory_below_base_std(
            path.parent().ok_or_else(|| io::Error::other("metadata has no parent"))?,
            publication_root.path(),
            publication_root,
        )?;
        let directory = parents
            .last()
            .ok_or_else(|| io::Error::other("missing metadata directory guard"))?;
        Ok(openat(
            directory,
            path.file_name().ok_or_else(|| io::Error::other("metadata has no name"))?,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?
        .into())
    }
}

#[cfg(unix)]
pub(in crate::disk) fn same_inode(first: &std::fs::File, second: &std::fs::File) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let first = first.metadata()?;
    let second = second.metadata()?;
    Ok(first.dev() == second.dev() && first.ino() == second.ino())
}

#[cfg(unix)]
fn bounded_file_sha256(file: &mut std::fs::File, length: u64) -> io::Result<[u8; 32]> {
    use sha2::{Digest, Sha256};
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() != length || length > 64 * 1024 * 1024 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "metadata receipt length changed"));
    }
    let mut bytes = Vec::with_capacity(usize::try_from(length).map_err(|_| io::Error::other("metadata length overflow"))?);
    std::io::Read::read_to_end(&mut std::io::Read::take(file, length + 1), &mut bytes)?;
    if bytes.len() as u64 != length {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "metadata receipt contents changed"));
    }
    Ok(Sha256::digest(bytes).into())
}

#[cfg(unix)]
impl DurableFileReceipt {
    /// This is only a candidate until the caller completes the head and all
    /// ancestor barriers. Both descriptors are read-only and pin their inodes.
    pub(crate) fn capture(root: &PublicationRoot, path: &Path, expected: &[u8]) -> io::Result<Self> {
        use sha2::{Digest, Sha256};
        let parents = open_existing_directory_below_base_std(root.path(), root.path(), root)?;
        let directory = parents
            .last()
            .ok_or_else(|| io::Error::other("missing root directory guard"))?;
        let mut head = open_anchored_metadata(path, root)?;
        let raw_length = u64::try_from(expected.len()).map_err(|_| io::Error::other("metadata length overflow"))?;
        let sha256 = Sha256::digest(expected).into();
        if bounded_file_sha256(&mut head, raw_length)? != sha256 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "metadata receipt contents changed"));
        }
        Ok(Self {
            root: directory.try_clone()?.into(),
            head,
            raw_length,
            sha256,
        })
    }

    fn matches_root(&self, root: &PublicationRoot) -> io::Result<bool> {
        let parents = open_existing_directory_below_base_std(root.path(), root.path(), root)?;
        let directory = std::fs::File::from(
            parents
                .last()
                .ok_or_else(|| io::Error::other("missing root directory guard"))?
                .try_clone()?,
        );
        same_inode(&self.root, &directory)
    }

    pub(crate) fn matches_source(&self, root: &PublicationRoot, source: &std::fs::File, expected: &[u8]) -> bool {
        use sha2::{Digest, Sha256};
        self.matches_root(root).unwrap_or(false)
            && same_inode(&self.head, source).unwrap_or(false)
            && self.raw_length == expected.len() as u64
            && self.sha256 == <[u8; 32]>::from(Sha256::digest(expected))
    }

    pub(crate) fn matches_current(&self, root: &PublicationRoot, path: &Path) -> bool {
        (|| -> io::Result<bool> {
            let mut current = open_anchored_metadata(path, root)?;
            Ok(self.matches_root(root)?
                && same_inode(&self.head, &current)?
                && bounded_file_sha256(&mut current, self.raw_length)? == self.sha256)
        })()
        .unwrap_or(false)
    }
}

#[cfg(all(test, unix))]
static POOL_META_BACKUP_SYNCS: LazyLock<Mutex<HashMap<PathBuf, usize>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(all(test, unix))]
pub(in crate::disk) fn take_pool_meta_backup_sync_count(path: &Path) -> usize {
    POOL_META_BACKUP_SYNCS.lock().remove(path).unwrap_or(0)
}

#[cfg(unix)]
pub(crate) struct PreparedPoolMetaBackup {
    path: PathBuf,
    source_path: PathBuf,
    file: std::fs::File,
    directory: std::fs::File,
    source: std::fs::File,
    linked: bool,
    _ancestors: (ExistingBaseDirectoryGuard, ExistingBaseDirectoryGuard),
}

#[cfg(not(unix))]
pub(crate) struct PreparedPoolMetaBackup;

#[cfg(unix)]
impl PreparedPoolMetaBackup {
    pub(crate) fn sync_data(&self) -> io::Result<()> {
        #[cfg(test)]
        {
            *POOL_META_BACKUP_SYNCS.lock().entry(self.path.clone()).or_default() += 1;
        }
        self.file.sync_data()
    }

    pub(crate) fn is_linked(&self) -> bool {
        self.linked
    }

    pub(crate) fn can_reuse_durability(&self, receipt: &DurableFileReceipt, root: &PublicationRoot, expected: &[u8]) -> bool {
        self.linked
            && receipt.matches_source(root, &self.source, expected)
            && same_inode(&self.source, &self.file).unwrap_or(false)
    }

    pub(crate) fn sync_directory(&self) -> io::Result<()> {
        fsync_directory_handle_std(
            self.path.parent().ok_or_else(|| io::Error::other("backup has no parent"))?,
            Some(&self.directory),
        )
    }

    pub(crate) fn verify_paths(&self, base: &Path, publication_root: &PublicationRoot) -> io::Result<()> {
        use rustix::fs::{Mode, OFlags, openat};
        use std::os::unix::fs::MetadataExt;
        for (path, expected) in [(&self.source_path, &self.source), (&self.path, &self.file)] {
            let parents = open_existing_directory_below_base_std(
                path.parent().ok_or_else(|| io::Error::other("metadata has no parent"))?,
                base,
                publication_root,
            )?;
            let directory = parents
                .last()
                .ok_or_else(|| io::Error::other("missing metadata directory guard"))?;
            let name = path.file_name().ok_or_else(|| io::Error::other("metadata has no name"))?;
            let current = std::fs::File::from(openat(
                directory,
                name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )?);
            let current = current.metadata()?;
            let expected = expected.metadata()?;
            if current.dev() != expected.dev() || current.ino() != expected.ino() {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "pool metadata backup publication changed"));
            }
        }
        Ok(())
    }
}

#[cfg(unix)]
fn open_existing_directory_below_base_std(
    directory: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<ExistingBaseDirectoryGuard> {
    use rustix::fs::{Mode, OFlags, openat};
    let relative = existing_base_directory_suffix(directory, base)?;
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{ResolveFlags, openat2};
        let base_relative = publication_root.relative_path(base)?;
        if linux_relative_path_has_invalid_component(base_relative) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid relative disk path"));
        }
        let target = publication_root.relative_path(directory)?;
        if linux_relative_path_has_invalid_component(target) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid relative disk path"));
        }
        let target = if target.as_os_str().is_empty() {
            Path::new(".")
        } else {
            target
        };
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        match openat2(
            &*publication_root.directory,
            target,
            flags,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        ) {
            Ok(leaf) => return Ok(vec![leaf]),
            Err(rustix::io::Errno::NOSYS) => {}
            Err(err) => return Err(err.into()),
        }
    }
    #[cfg(target_os = "linux")]
    let base = publication_root.open_directory(base)?.into();
    #[cfg(not(target_os = "linux"))]
    let base = {
        let _ = publication_root;
        rustix::fs::open(
            base,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?
    };
    let mut parents = vec![base];
    for component in relative.components() {
        let Component::Normal(component) = component else { continue };
        let parent = parents
            .last()
            .ok_or_else(|| io::Error::other("missing base directory guard"))?;
        parents.push(openat(
            parent,
            component,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
    }
    Ok(parents)
}

/// Publish the immutable predecessor directly into its exclusive rollback
/// directory. The caller owns metadata, head and backup namespace leases.
#[cfg(unix)]
pub(crate) fn prepare_pool_meta_owned_backup(
    source: &Path,
    backup: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
    expected: &[u8],
    force_copy: bool,
) -> io::Result<PreparedPoolMetaBackup> {
    use rustix::fs::{AtFlags, Mode, OFlags, linkat, openat, unlinkat};
    use std::os::unix::fs::MetadataExt;

    let source_parent = source.parent().ok_or_else(|| io::Error::other("source has no parent"))?;
    let backup_parent = backup.parent().ok_or_else(|| io::Error::other("backup has no parent"))?;
    let source_guards = open_existing_directory_below_base_std(source_parent, base, publication_root)?;
    let backup_guards = mkdir_all_below_existing_base_std(backup_parent, base, publication_root)?;
    let source_directory = source_guards
        .last()
        .ok_or_else(|| io::Error::other("missing source directory guard"))?;
    let backup_directory = backup_guards
        .last()
        .ok_or_else(|| io::Error::other("missing backup directory guard"))?;
    let source_name = source.file_name().ok_or_else(|| io::Error::other("source has no name"))?;
    let backup_name = backup.file_name().ok_or_else(|| io::Error::other("backup has no name"))?;
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut old = std::fs::File::from(openat(source_directory, source_name, flags, Mode::empty())?);
    let identity = old.metadata()?;
    let expected_length = u64::try_from(expected.len()).map_err(|_| io::Error::other("pool metadata length overflow"))?;
    if !identity.is_file() || identity.len() != expected_length {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "pool metadata predecessor changed"));
    }
    let mut observed = Vec::with_capacity(expected.len());
    let read_limit = expected_length
        .checked_add(1)
        .ok_or_else(|| io::Error::other("pool metadata length overflow"))?;
    std::io::Read::read_to_end(&mut std::io::Read::take(&mut old, read_limit), &mut observed)?;
    if observed != expected {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "pool metadata predecessor changed"));
    }

    let linked = !force_copy && linkat(source_directory, source_name, backup_directory, backup_name, AtFlags::empty()).is_ok();
    let file = if linked {
        let file = std::fs::File::from(openat(backup_directory, backup_name, flags, Mode::empty())?);
        let actual = file.metadata()?;
        if actual.dev() != identity.dev() || actual.ino() != identity.ino() {
            let _ = unlinkat(backup_directory, backup_name, AtFlags::empty());
            return Err(io::Error::new(io::ErrorKind::InvalidData, "pool metadata hardlink source changed"));
        }
        file
    } else {
        let mut file = std::fs::File::from(openat(
            backup_directory,
            backup_name,
            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o666),
        )?);
        if let Err(error) = std::io::Write::write_all(&mut file, expected) {
            drop(file);
            let _ = unlinkat(backup_directory, backup_name, AtFlags::empty());
            return Err(error);
        }
        file
    };
    let directory = std::fs::File::from(backup_directory.try_clone()?);
    Ok(PreparedPoolMetaBackup {
        path: backup.to_path_buf(),
        source_path: source.to_path_buf(),
        file,
        directory,
        source: old,
        linked,
        _ancestors: (source_guards, backup_guards),
    })
}

/// Faults are keyed by the final physical destination, including metadata
/// written through random native sibling names. Absent from production builds.
#[cfg(test)]
pub(crate) mod multipart_source_syscall_failures {
    use super::*;
    #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
    pub(crate) enum Stage {
        Read,
        Create,
        Write,
        FileSync,
        Rename,
    }
    type Key = (Stage, PathBuf);
    struct Failure {
        error: Mutex<Option<io::Error>>,
        triggered: std::sync::atomic::AtomicUsize,
    }
    static FAILURES: LazyLock<Mutex<HashMap<Key, Arc<Failure>>>> = LazyLock::new(|| Mutex::new(HashMap::new()));
    /// Faults for any direct child of a directory, for destinations with
    /// unpredictable names such as trash entries.
    static FAILURES_BELOW: LazyLock<Mutex<HashMap<Key, Arc<Failure>>>> = LazyLock::new(|| Mutex::new(HashMap::new()));
    pub(crate) struct FailureGuard {
        key: Key,
        failure: Arc<Failure>,
        below: bool,
    }
    impl FailureGuard {
        pub(crate) fn was_triggered(&self) -> bool {
            self.failure.triggered.load(std::sync::atomic::Ordering::Acquire) > 0
        }
    }
    impl Drop for FailureGuard {
        fn drop(&mut self) {
            let mut failures = if self.below { FAILURES_BELOW.lock() } else { FAILURES.lock() };
            if failures
                .get(&self.key)
                .is_some_and(|current| Arc::ptr_eq(current, &self.failure))
            {
                failures.remove(&self.key);
            }
        }
    }
    pub(crate) fn fail_once(stage: Stage, path: &Path, kind: io::ErrorKind) -> FailureGuard {
        fail_once_with_error(stage, path, io::Error::new(kind, "injected native physical syscall failure"))
    }
    pub(crate) fn fail_once_with_error(stage: Stage, path: &Path, error: io::Error) -> FailureGuard {
        arm(&FAILURES, stage, path, error, false)
    }
    /// Fails the first `stage` on any direct child of `dir`.
    #[cfg(target_os = "linux")]
    pub(crate) fn fail_once_below(stage: Stage, dir: &Path, kind: io::ErrorKind) -> FailureGuard {
        let error = io::Error::new(kind, "injected native physical syscall failure");
        arm(&FAILURES_BELOW, stage, dir, error, true)
    }
    fn arm(
        failures: &Mutex<HashMap<Key, Arc<Failure>>>,
        stage: Stage,
        path: &Path,
        error: io::Error,
        below: bool,
    ) -> FailureGuard {
        let key = (stage, path.to_path_buf());
        let failure = Arc::new(Failure {
            error: Mutex::new(Some(error)),
            triggered: std::sync::atomic::AtomicUsize::new(0),
        });
        assert!(
            failures.lock().insert(key.clone(), failure.clone()).is_none(),
            "physical fault already armed"
        );
        FailureGuard { key, failure, below }
    }
    pub(crate) fn check(stage: Stage, path: &Path) -> io::Result<()> {
        let failure = FAILURES.lock().remove(&(stage, path.to_path_buf())).or_else(|| {
            let parent = path.parent()?;
            FAILURES_BELOW.lock().remove(&(stage, parent.to_path_buf()))
        });
        if let Some(failure) = failure {
            failure.triggered.fetch_add(1, std::sync::atomic::Ordering::Release);
            return Err(failure.error.lock().take().expect("one-shot physical fault owns its error"));
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
static PREPARED_METADATA_SYNCS: LazyLock<Mutex<HashMap<PathBuf, usize>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(all(test, unix))]
pub(crate) fn take_prepared_metadata_sync_count(destination: &Path) -> usize {
    PREPARED_METADATA_SYNCS.lock().remove(destination).unwrap_or(0)
}

pub(crate) struct PreparedRenameSource {
    path: PathBuf,
    #[cfg(test)]
    test_destination: PathBuf,
    #[cfg(windows)]
    source: winapi_util::Handle,
    #[cfg(not(windows))]
    source: std::fs::File,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
}

impl PreparedRenameSource {
    pub(crate) fn write_all(&mut self, data: &[u8], sync: bool) -> io::Result<()> {
        #[cfg(test)]
        multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Write, &self.test_destination)?;
        #[cfg(all(test, windows))]
        windows_rename_test_hooks::run_before_source_write(&self.path);
        #[cfg(windows)]
        std::io::Write::write_all(self.source.as_file_mut(), data)?;
        #[cfg(not(windows))]
        std::io::Write::write_all(&mut self.source, data)?;
        if sync {
            self.sync_data()?;
        }
        Ok(())
    }

    pub(crate) fn sync_data(&self) -> io::Result<()> {
        #[cfg(test)]
        multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::FileSync, &self.test_destination)?;
        #[cfg(all(test, unix))]
        {
            *PREPARED_METADATA_SYNCS
                .lock()
                .entry(self.test_destination.clone())
                .or_default() += 1;
        }
        let _sync = StageTimer::new(true, "disk_prepared_metadata_fdatasync");
        #[cfg(windows)]
        self.source.as_file().sync_data()?;
        #[cfg(not(windows))]
        self.source.sync_data()?;
        #[cfg(target_os = "linux")]
        super::local::reclaim_synced_file(&self.source);
        Ok(())
    }
}

pub(crate) fn create_prepared_rename_source_with_commit_guard(
    src_file_path: &Path,
    dst_file_path: &Path,
    commit_guard: &RenameCommitGuard,
) -> io::Result<PreparedRenameSource> {
    #[cfg(test)]
    multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Create, dst_file_path)?;
    #[cfg(windows)]
    {
        if src_file_path.parent() != Some(commit_guard.source_parent.as_path()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "rename source parent does not match its commit guard",
            ));
        }
        if dst_file_path.parent() != Some(commit_guard.destination_parent.as_path()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "rename destination parent does not match its commit guard",
            ));
        }
        let source_name = src_file_path
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename source must have a file name"))?;
        let source = create_windows_superseding_file(commit_guard.source_parent_guard.last_handle()?, source_name)?;
        return Ok(PreparedRenameSource {
            path: src_file_path.to_path_buf(),
            #[cfg(test)]
            test_destination: dst_file_path.to_path_buf(),
            source,
        });
    }

    #[cfg(not(windows))]
    {
        let _ = (dst_file_path, commit_guard);
        #[cfg(target_os = "linux")]
        let source = {
            use rustix::fs::{Mode, OFlags};
            let directories = &commit_guard.directories;
            let name = directories.file_name(src_file_path, true)?;
            directories.file_name(dst_file_path, false)?;
            if let Some(source_dir) = directories.source.get() {
                open_linux_relative(
                    &source_dir.file,
                    Path::new(name),
                    OFlags::CREATE | OFlags::TRUNC | OFlags::WRONLY,
                    Mode::from_raw_mode(0o666),
                )?
            } else {
                directories.root.open_relative(
                    src_file_path,
                    OFlags::CREATE | OFlags::TRUNC | OFlags::WRONLY,
                    Mode::from_raw_mode(0o666),
                )?
            }
        };
        #[cfg(not(target_os = "linux"))]
        let source = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(src_file_path)?;
        #[cfg(unix)]
        let metadata = source.metadata()?;
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Ok(PreparedRenameSource {
            path: src_file_path.to_path_buf(),
            #[cfg(test)]
            test_destination: dst_file_path.to_path_buf(),
            source,
            #[cfg(unix)]
            device: metadata.dev(),
            #[cfg(unix)]
            inode: metadata.ino(),
        })
    }
}

#[cfg(target_os = "linux")]
pub(crate) struct ReadDestinationFile {
    pub(crate) bytes: bytes::Bytes,
    pub(crate) file: std::fs::File,
}

// A conditional directory checkpoint must bound the read *before*
// allocation and keep this exact descriptor for rollback hard links.
#[cfg(target_os = "linux")]
pub(in crate::disk) fn open_checkpoint_destination(
    file_path: &Path,
    commit_guard: &RenameCommitGuard,
) -> io::Result<Option<std::fs::File>> {
    use rustix::fs::{Mode, OFlags};
    let directories = &commit_guard.directories;
    let name = directories.file_name(file_path, false)?;
    let Some(parent) = directories.destination.get() else { return Ok(None) };
    match open_linux_relative(&parent.file, Path::new(name), OFlags::RDONLY | OFlags::NONBLOCK, Mode::empty()) {
        Ok(file) => Ok(Some(file)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn read_destination_file_handle_with_commit_guard(
    file_path: &Path,
    commit_guard: &RenameCommitGuard,
) -> io::Result<Option<ReadDestinationFile>> {
    use rustix::fs::{Mode, OFlags};
    let directories = &commit_guard.directories;
    let name = directories.file_name(file_path, false)?;
    let Some(parent) = directories.destination.get() else {
        return Ok(None);
    };
    match open_linux_relative(&parent.file, Path::new(name), OFlags::RDONLY, Mode::empty()) {
        Ok(mut file) => {
            let len = file.metadata()?.len();
            let cap = usize::try_from(len).map_or(0, |len| len.saturating_add(1));
            let mut data = Vec::with_capacity(cap);
            std::io::Read::read_to_end(&mut std::io::Read::take(&mut file, len), &mut data)?;
            Ok(Some(ReadDestinationFile {
                bytes: bytes::Bytes::from(data),
                file,
            }))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn unlink_flat_tmp_source_std(src_file_path: &Path, src_parent: &Path, publication_root: &PublicationRoot) {
    use rustix::fs::{AtFlags, unlinkat};
    let Some(name) = rustfs_utils::path::unix_direct_child_file_name(src_file_path, src_parent) else {
        return;
    };
    if let Ok(source_dir) = publication_root.open_directory(src_parent) {
        let _ = unlinkat(&source_dir, name, AtFlags::empty());
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn unlink_prepared_rename_source_with_commit_guard_std(src_file_path: &Path, commit_guard: &RenameCommitGuard) {
    use rustix::fs::{AtFlags, unlinkat};
    let directories = &commit_guard.directories;
    let Ok(name) = directories.file_name(src_file_path, true) else {
        return;
    };
    if let Some(source_dir) = directories.source.get()
        && unlinkat(&*source_dir.file, name, AtFlags::empty()).is_ok()
    {
        return;
    }
    unlink_flat_tmp_source_std(src_file_path, &directories.source_path, &directories.root);
}

#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn read_destination_file_with_commit_guard(
    file_path: &Path,
    commit_guard: &RenameCommitGuard,
) -> io::Result<Option<Vec<u8>>> {
    #[cfg(target_os = "linux")]
    {
        Ok(read_destination_file_handle_with_commit_guard(file_path, commit_guard)?.map(|read| Vec::from(read.bytes)))
    }
    #[cfg(windows)]
    {
        if file_path.parent() != Some(commit_guard.destination_parent.as_path()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "destination file parent does not match its commit guard",
            ));
        }
        read_windows_relative_file(file_path, &commit_guard.destination_parent_guard)
    }
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn stage_inline_rollback_backup_with_commit_guard_std(
    dst_file_path: &Path,
    backup_parent: &Path,
    backup_path: &Path,
    old_destination_file: &ReadDestinationFile,
    sync_backup: bool,
    allow_hardlink: bool,
    commit_guard: &RenameCommitGuard,
) -> io::Result<()> {
    stage_inline_rollback_backup_in_dir_with_commit_guard_std(
        dst_file_path,
        backup_parent,
        backup_path,
        old_destination_file,
        sync_backup,
        allow_hardlink,
        false,
        commit_guard,
    )
}

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn stage_inline_rollback_backup_in_dir_with_commit_guard_std(
    dst_file_path: &Path,
    backup_parent: &Path,
    backup_path: &Path,
    old_destination_file: &ReadDestinationFile,
    sync_backup: bool,
    allow_hardlink: bool,
    expect_existing_dir: bool,
    commit_guard: &RenameCommitGuard,
) -> io::Result<()> {
    use rustix::fs::{AtFlags, CWD, Mode, OFlags, linkat, mkdirat, openat, unlinkat};
    use rustix::io::Errno;
    use std::os::fd::AsRawFd;

    record_native_publication(backup_path);
    let directories = &commit_guard.directories;
    let _dst_file_name = directories.file_name(dst_file_path, false)?;
    if backup_parent.parent() != Some(directories.destination_path.as_path()) || backup_path.parent() != Some(backup_parent) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "rollback backup parent does not match commit guard",
        ));
    }
    let rollback_dir_name = backup_parent
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rollback directory name is missing"))?;
    let backup_name = backup_path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rollback backup file name is missing"))?;
    let dst_dir = directories
        .destination
        .get()
        .ok_or_else(|| io::Error::other("missing destination commit directory"))?;
    let old_metadata = old_destination_file.bytes.as_ref();
    let proc_fd_path = format!("/proc/self/fd/{}", old_destination_file.file.as_raw_fd());

    let mut last_err = None;
    for attempt in 0..=2 {
        let mut created_dir = false;
        let rollback_dir_file = if expect_existing_dir {
            match open_linux_relative(
                &dst_dir.file,
                Path::new(rollback_dir_name),
                OFlags::RDONLY | OFlags::DIRECTORY,
                Mode::empty(),
            ) {
                Ok(dir_file) => dir_file,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    match mkdirat(&*dst_dir.file, rollback_dir_name, Mode::from_raw_mode(0o777)) {
                        Ok(()) => created_dir = true,
                        Err(Errno::EXIST) => {}
                        Err(err) => return Err(io::Error::from(err)),
                    }
                    match open_linux_relative(
                        &dst_dir.file,
                        Path::new(rollback_dir_name),
                        OFlags::RDONLY | OFlags::DIRECTORY,
                        Mode::empty(),
                    ) {
                        Ok(dir_file) => dir_file,
                        Err(err) if err.kind() == io::ErrorKind::NotFound && attempt < 2 => {
                            last_err = Some(err);
                            continue;
                        }
                        Err(err) => {
                            if created_dir {
                                let _ = unlinkat(&*dst_dir.file, rollback_dir_name, AtFlags::REMOVEDIR);
                            }
                            return Err(err);
                        }
                    }
                }
                Err(err) => return Err(err),
            }
        } else {
            match mkdirat(&*dst_dir.file, rollback_dir_name, Mode::from_raw_mode(0o777)) {
                Ok(()) => created_dir = true,
                Err(Errno::EXIST) => {}
                Err(err) => return Err(io::Error::from(err)),
            }
            match open_linux_relative(
                &dst_dir.file,
                Path::new(rollback_dir_name),
                OFlags::RDONLY | OFlags::DIRECTORY,
                Mode::empty(),
            ) {
                Ok(dir_file) => dir_file,
                Err(err) if err.kind() == io::ErrorKind::NotFound && attempt < 2 => {
                    last_err = Some(err);
                    continue;
                }
                Err(err) => {
                    if created_dir {
                        let _ = unlinkat(&*dst_dir.file, rollback_dir_name, AtFlags::REMOVEDIR);
                    }
                    return Err(err);
                }
            }
        };

        let stage_res = (|| -> io::Result<()> {
            let linked = if allow_hardlink {
                match linkat(CWD, proc_fd_path.as_str(), &rollback_dir_file, backup_name, AtFlags::SYMLINK_FOLLOW) {
                    Ok(()) => true,
                    Err(Errno::EXIST) => {
                        match unlinkat(&rollback_dir_file, backup_name, AtFlags::empty()) {
                            Ok(()) | Err(Errno::NOENT) => {}
                            Err(err) => return Err(io::Error::from(err)),
                        }
                        linkat(CWD, proc_fd_path.as_str(), &rollback_dir_file, backup_name, AtFlags::SYMLINK_FOLLOW).is_ok()
                    }
                    Err(_) => false,
                }
            } else {
                false
            };
            if linked {
                if sync_backup && !old_metadata.is_empty() {
                    old_destination_file.file.sync_data()?;
                }
            } else {
                match unlinkat(&rollback_dir_file, backup_name, AtFlags::empty()) {
                    Ok(()) | Err(Errno::NOENT) => {}
                    Err(err) => return Err(io::Error::from(err)),
                }
                let mut file = std::fs::File::from(openat(
                    &rollback_dir_file,
                    backup_name,
                    OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o666),
                )?);
                std::io::Write::write_all(&mut file, old_metadata)?;
                if sync_backup && !old_metadata.is_empty() {
                    file.sync_data()?;
                }
            }
            if sync_backup {
                #[cfg(test)]
                fsync_dir_recorder::record_limited(backup_parent);
                fsync_directory_handle_std(backup_parent, Some(&rollback_dir_file))?;
            }
            Ok(())
        })();
        match stage_res {
            Ok(()) => return Ok(()),
            Err(err) => {
                let _ = unlinkat(&rollback_dir_file, backup_name, AtFlags::empty());
                drop(rollback_dir_file);
                if created_dir {
                    let _ = unlinkat(&*dst_dir.file, rollback_dir_name, AtFlags::REMOVEDIR);
                }
                if err.kind() == io::ErrorKind::NotFound && attempt < 2 {
                    last_err = Some(err);
                    continue;
                }
                return Err(err);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| io::Error::from(io::ErrorKind::NotFound)))
}

#[cfg(target_os = "linux")]
pub(crate) fn discard_inline_rollback_backup_with_commit_guard_std(
    rollback_dir_name: &str,
    remove_empty_dir: bool,
    commit_guard: &RenameCommitGuard,
) {
    use rustix::fs::{AtFlags, Mode, OFlags, unlinkat};

    let Some(dst_dir) = commit_guard.directories.destination.get() else {
        return;
    };
    if let Ok(rollback_dir_file) = open_linux_relative(
        &dst_dir.file,
        Path::new(rollback_dir_name),
        OFlags::RDONLY | OFlags::DIRECTORY,
        Mode::empty(),
    ) {
        let _ = unlinkat(&rollback_dir_file, crate::disk::STORAGE_FORMAT_FILE_BACKUP, AtFlags::empty());
    }
    if remove_empty_dir {
        let _ = unlinkat(&*dst_dir.file, rollback_dir_name, AtFlags::REMOVEDIR);
    }
}

fn rename_prepared_source_std(
    prepared_source: &PreparedRenameSource,
    src_file_path: &Path,
    dst_file_path: &Path,
    base_dir: &Path,
    publication_root: &PublicationRoot,
    commit_guard: &RenameCommitGuard,
) -> io::Result<()> {
    #[cfg(test)]
    multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Rename, dst_file_path)?;
    let result = {
        #[cfg(windows)]
        {
            let _ = publication_root;
            rename_prepared_source_with_commit_guard_std(prepared_source, src_file_path, dst_file_path, commit_guard)
        }
        #[cfg(target_os = "linux")]
        {
            let _ = publication_root;
            #[cfg(any(test, feature = "test-util"))]
            prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::PreparedRename, dst_file_path);
            commit_guard
                .directories
                .rename(src_file_path, dst_file_path, Some(prepared_source))
        }
        #[cfg(all(not(windows), not(target_os = "linux")))]
        {
            let _ = commit_guard;
            validate_prepared_rename_source(prepared_source, src_file_path)
                .and_then(|()| prepare_rename_with_retry(src_file_path, dst_file_path, base_dir, publication_root))
                .and_then(|preparation| {
                    #[cfg(any(test, feature = "test-util"))]
                    prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::PreparedRename, dst_file_path);
                    rename_prepared(src_file_path, dst_file_path, &preparation)
                })
        }
    };
    if let Err(err) = &result {
        warn_reliable_rename_failure(src_file_path, dst_file_path, base_dir, err);
    }
    result
}

pub(crate) fn rename_prepared_source_on_thread(
    prepared_source: PreparedRenameSource,
    src_file_path: &Path,
    dst_file_path: &Path,
    base_dir: &Path,
    publication_root: &PublicationRoot,
    commit_guard: &RenameCommitGuard,
) -> Result<()> {
    rename_prepared_source_std(&prepared_source, src_file_path, dst_file_path, base_dir, publication_root, commit_guard)
        .map_err(to_file_error)?;
    Ok(())
}

#[cfg_attr(windows, tracing::instrument(level = "debug", skip_all))]
pub(crate) async fn rename_all_with_prepared_source(
    prepared_source: PreparedRenameSource,
    src_file_path: impl AsRef<Path>,
    dst_file_path: impl AsRef<Path>,
    base_dir: impl AsRef<Path>,
    publication_root: &PublicationRoot,
    commit_guard: &RenameCommitGuard,
    lease: Arc<NamespaceMutationLease>,
) -> Result<()> {
    record_native_publication(dst_file_path.as_ref());
    let src_file_path = src_file_path.as_ref().to_path_buf();
    let dst_file_path = dst_file_path.as_ref().to_path_buf();
    let base_dir = base_dir.as_ref().to_path_buf();
    let publication_root = publication_root.clone();
    let commit_guard = commit_guard.clone();
    run_blocking_namespace_operation(lease, move || {
        rename_prepared_source_std(
            &prepared_source,
            &src_file_path,
            &dst_file_path,
            &base_dir,
            &publication_root,
            &commit_guard,
        )
    })
    .await
    .map_err(to_file_error)?;
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn rename_all_with_commit_guard_on_thread(source: &Path, destination: &Path, guard: &RenameCommitGuard) -> Result<()> {
    #[cfg(any(test, feature = "test-util"))]
    if prepared_publication_test_hooks::has_rename_hooks(source, destination) {
        guard.directories.prepare_destination().map_err(to_file_error)?;
        #[cfg(test)]
        prepared_publication_test_hooks::run_rename_destination(source, destination);
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, source);
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, destination);
    }
    #[cfg(test)]
    multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Rename, destination)
        .map_err(to_file_error)?;
    guard.directories.rename(source, destination, None).map_err(to_file_error)?;
    Ok(())
}

#[cfg(not(windows))]
pub(crate) async fn rename_all_with_commit_guard(
    src_file_path: impl AsRef<Path>,
    dst_file_path: impl AsRef<Path>,
    base_dir: impl AsRef<Path>,
    publication_root: &PublicationRoot,
    commit_guard: &RenameCommitGuard,
    lease: Arc<NamespaceMutationLease>,
) -> Result<()> {
    record_native_publication(dst_file_path.as_ref());
    #[cfg(target_os = "linux")]
    {
        let source = src_file_path.as_ref().to_path_buf();
        let destination = dst_file_path.as_ref().to_path_buf();
        let guard = commit_guard.clone();
        let _ = (base_dir, publication_root);
        run_blocking_namespace_operation(lease, move || {
            guard.directories.prepare_destination()?;
            #[cfg(test)]
            prepared_publication_test_hooks::run_rename_destination(&source, &destination);
            #[cfg(any(test, feature = "test-util"))]
            {
                prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, &source);
                prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, &destination);
            }
            #[cfg(test)]
            multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Rename, &destination)?;
            guard.directories.rename(&source, &destination, None)
        })
        .await
        .map_err(to_file_error)
        .map_err(DiskError::from)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = commit_guard;
        rename_all_with_lease(src_file_path, dst_file_path, base_dir, publication_root, lease).await
    }
}

#[tracing::instrument(level = "debug", skip_all)]
pub async fn rename_all_ignore_missing_source(
    src_file_path: impl AsRef<Path>,
    dst_file_path: impl AsRef<Path>,
    base_dir: impl AsRef<Path>,
    publication_root: &PublicationRoot,
) -> Result<()> {
    let src_file_path = src_file_path.as_ref();
    match reliable_rename_inner(src_file_path, dst_file_path.as_ref(), base_dir, publication_root, false).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound && rename_source_is_missing(src_file_path, publication_root) => Ok(()),
        Err(err) => Err(to_file_error(err).into()),
    }
}

#[tracing::instrument(name = "rename_all_ignore_missing_source", level = "debug", skip_all)]
pub(crate) async fn rename_all_ignore_missing_source_with_owner(
    src_file_path: impl AsRef<Path>,
    dst_file_path: impl AsRef<Path>,
    base_dir: impl AsRef<Path>,
    publication_root: &PublicationRoot,
    namespace_owner: Option<Arc<dyn Send + Sync>>,
) -> Result<()> {
    record_native_publication(dst_file_path.as_ref());
    let src_file_path = src_file_path.as_ref();
    let lease = acquire_namespace_mutation_lease_with_owner(dst_file_path.as_ref(), namespace_owner).await;
    match reliable_rename_inner_with_lease(
        src_file_path.to_path_buf(),
        dst_file_path.as_ref().to_path_buf(),
        base_dir.as_ref().to_path_buf(),
        publication_root.clone(),
        false,
        lease,
    )
    .await
    {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound && rename_source_is_missing(src_file_path, publication_root) => Ok(()),
        Err(err) => Err(to_file_error(err).into()),
    }
}

#[cfg(windows)]
pub(crate) fn rename_source_is_missing(src_file_path: &Path, publication_root: &PublicationRoot) -> bool {
    let Some(source_parent) = src_file_path.parent() else {
        return false;
    };
    let source_parent_guard = match lock_windows_directory_tree(source_parent, publication_root) {
        Ok(guard) => guard,
        Err(err) => return err.kind() == io::ErrorKind::NotFound,
    };
    match open_windows_rename_source_identity(src_file_path, &source_parent_guard) {
        Ok(_) => false,
        Err(err) => err.kind() == io::ErrorKind::NotFound,
    }
}

#[cfg(target_os = "macos")]
fn open_macos_dir_below_publication_root(dir: &Path, publication_root: &PublicationRoot) -> io::Result<std::os::fd::OwnedFd> {
    use rustix::fs::{Mode, OFlags, openat};
    let relative = existing_base_directory_suffix(dir, publication_root.path())?;
    let root_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    let component_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut current = rustix::fs::open(publication_root.path(), root_flags, Mode::empty()).map_err(io::Error::from)?;
    for component in relative.components() {
        match component {
            Component::Normal(name) => {
                current = openat(&current, name, component_flags, Mode::empty()).map_err(io::Error::from)?;
            }
            Component::CurDir => {}
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid relative disk path")),
        }
    }
    Ok(current)
}

#[cfg(not(windows))]
pub(crate) fn rename_source_is_missing(src_file_path: &Path, publication_root: &PublicationRoot) -> bool {
    #[cfg(target_os = "macos")]
    if src_file_path.as_os_str().len() > MACOS_PATH_LIMIT {
        let Some(parent) = src_file_path.parent() else {
            return false;
        };
        let Some(name) = src_file_path.file_name() else {
            return false;
        };
        let parent_fd = match open_macos_dir_below_publication_root(parent, publication_root) {
            Ok(fd) => fd,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return true,
            Err(_) => return false,
        };
        return matches!(
            rustix::fs::statat(&parent_fd, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW),
            Err(rustix::io::Errno::NOENT)
        );
    }
    #[cfg(not(target_os = "macos"))]
    let _ = publication_root;
    matches!(std::fs::symlink_metadata(src_file_path), Err(err) if err.kind() == io::ErrorKind::NotFound)
}

async fn reliable_rename_inner(
    src_file_path: impl AsRef<Path>,
    dst_file_path: impl AsRef<Path>,
    base_dir: impl AsRef<Path>,
    publication_root: &PublicationRoot,
    warn_on_missing_source: bool,
) -> io::Result<()> {
    record_native_publication(dst_file_path.as_ref());
    let src_file_path = src_file_path.as_ref().to_path_buf();
    let dst_file_path = dst_file_path.as_ref().to_path_buf();
    let base_dir = base_dir.as_ref().to_path_buf();
    let lease = acquire_namespace_mutation_lease(&dst_file_path).await;
    reliable_rename_inner_with_lease(
        src_file_path,
        dst_file_path,
        base_dir,
        publication_root.clone(),
        warn_on_missing_source,
        lease,
    )
    .await
}

async fn reliable_rename_inner_with_lease(
    src_file_path: PathBuf,
    dst_file_path: PathBuf,
    base_dir: PathBuf,
    publication_root: PublicationRoot,
    warn_on_missing_source: bool,
    lease: Arc<NamespaceMutationLease>,
) -> io::Result<()> {
    record_native_publication(&dst_file_path);
    let operation = {
        let src_file_path = src_file_path.clone();
        let dst_file_path = dst_file_path.clone();
        let base_dir = base_dir.clone();
        move || {
            let preparation = prepare_rename_with_retry(&src_file_path, &dst_file_path, &base_dir, &publication_root)?;
            #[cfg(all(test, not(windows)))]
            prepared_publication_test_hooks::run_rename_destination(&src_file_path, &dst_file_path);
            #[cfg(all(any(test, feature = "test-util"), not(windows)))]
            {
                prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, &src_file_path);
                prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, &dst_file_path);
            }
            rename_prepared(&src_file_path, &dst_file_path, &preparation)
        }
    };
    let result = run_blocking_namespace_operation(lease, operation).await;
    if let Err(err) = &result
        && (warn_on_missing_source || err.kind() != io::ErrorKind::NotFound)
    {
        warn_reliable_rename_failure(&src_file_path, &dst_file_path, &base_dir, err);
    }
    result
}

#[cfg(not(any(windows, target_os = "linux")))]
fn validate_prepared_rename_source(prepared_source: &PreparedRenameSource, src_file_path: &Path) -> io::Result<()> {
    if prepared_source.path != src_file_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "prepared rename source does not match the requested source path",
        ));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        let metadata = std::fs::symlink_metadata(src_file_path)?;
        if metadata.dev() != prepared_source.device || metadata.ino() != prepared_source.inode {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "rename source identity changed while publication was prepared",
            ));
        }
    }

    Ok(())
}

#[cfg(windows)]
fn rename_with_commit_guard_std(src_file_path: &Path, dst_file_path: &Path, commit_guard: &RenameCommitGuard) -> io::Result<()> {
    #[cfg(test)]
    multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Rename, dst_file_path)?;
    let prepared_source = PreparedRenameSource {
        path: src_file_path.to_path_buf(),
        #[cfg(test)]
        test_destination: dst_file_path.to_path_buf(),
        source: prepare_windows_rename_source(src_file_path, dst_file_path, commit_guard)?,
    };
    rename_prepared_source_with_commit_guard_std(&prepared_source, src_file_path, dst_file_path, commit_guard)
}

#[cfg(windows)]
fn prepare_windows_rename_source(
    src_file_path: &Path,
    _dst_file_path: &Path,
    commit_guard: &RenameCommitGuard,
) -> io::Result<winapi_util::Handle> {
    if src_file_path.parent() != Some(commit_guard.source_parent.as_path()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "rename source parent does not match its commit guard",
        ));
    }
    let (source_identity_anchor, expected_source_identity) =
        open_windows_rename_source_identity(src_file_path, &commit_guard.source_parent_guard)?;
    let mut attempt = 0;
    let source = loop {
        match open_windows_rename_source(src_file_path, &commit_guard.source_parent_guard) {
            Ok(source) => break source,
            Err(err) if should_retry_rename(&err, attempt) => {
                #[cfg(test)]
                windows_rename_test_hooks::run_before_rename_retry(_dst_file_path);
                attempt += 1;
            }
            Err(err) => return Err(err),
        }
    };
    if windows_file_identity(&source)? != expected_source_identity {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "rename source identity changed while publication was prepared",
        ));
    }
    drop(source_identity_anchor);

    Ok(source)
}

#[cfg(windows)]
fn rename_prepared_source_with_commit_guard_std(
    prepared_source: &PreparedRenameSource,
    src_file_path: &Path,
    dst_file_path: &Path,
    commit_guard: &RenameCommitGuard,
) -> io::Result<()> {
    if prepared_source.path != src_file_path {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "prepared rename source does not match the requested source path",
        ));
    }
    if src_file_path.parent() != Some(commit_guard.source_parent.as_path()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "rename source parent does not match its commit guard",
        ));
    }
    if dst_file_path.parent() != Some(commit_guard.destination_parent.as_path()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "rename destination parent does not match its commit guard",
        ));
    }

    rename_windows_prepared(dst_file_path, &commit_guard.destination_parent_guard, &prepared_source.source, 0)
}

/// Run a blocking namespace operation without making its async waiter
/// uncancellable. The owned lease moves into the closure, so a timed-out task
/// cannot release transaction serialization before the syscall returns.
pub(crate) async fn run_blocking_namespace_operation<T: Send + 'static>(
    lease: Arc<NamespaceMutationLease>,
    operation: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    run_cancellable_blocking_namespace_operation(lease, move |_| operation()).await
}

/// Keep a coalesced durable mutation off the foreground metadata-read lane.
pub(crate) async fn run_blocking_namespace_operation_with_sync<T: Send + 'static>(
    lease: Arc<NamespaceMutationLease>,
    sync: bool,
    operation: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    if !sync {
        return run_blocking_namespace_operation(lease, operation).await;
    }
    let queue = Arc::clone(&lease.blocking_queue);
    queue
        .run_fsync_cancellable(move |_| {
            let _lease = lease;
            operation()
        })
        .await
}

pub(crate) async fn run_cancellable_blocking_namespace_operation<T: Send + 'static>(
    lease: Arc<NamespaceMutationLease>,
    operation: impl FnOnce(&dyn Fn() -> bool) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let queue = Arc::clone(&lease.blocking_queue);
    let lane = if is_isolated_io_thread() {
        DiskBlockingLane::Isolated
    } else {
        DiskBlockingLane::LeasedMutation
    };
    queue
        .run_on_lane(
            lane,
            "blocking namespace operation failed",
            ("disk_namespace_worker_dispatch_wait", "disk_namespace_worker_execute"),
            move |is_cancelled| {
                let _lease = lease;
                operation(is_cancelled)
            },
        )
        .await
}

pub(crate) async fn run_cancellable_blocking_namespace_operation_with_sync<T: Send + 'static>(
    lease: Arc<NamespaceMutationLease>,
    sync: bool,
    operation: impl FnOnce(&dyn Fn() -> bool) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    if !sync {
        return run_cancellable_blocking_namespace_operation(lease, operation).await;
    }
    let queue = Arc::clone(&lease.blocking_queue);
    queue
        .run_fsync_cancellable(move |is_cancelled| {
            let _lease = lease;
            operation(is_cancelled)
        })
        .await
}

/// Admit one strict inline commit under the disk sync limit. The caller already
/// owns the namespace lease, establishing namespace -> disk ordering. Holding
/// admission across adjacent durability barriers prevents one transaction from
/// repeatedly joining the disk semaphore tail.
pub(crate) struct FileSyncAdmission {
    disk_permit: Arc<OwnedSemaphorePermit>,
}

pub(crate) async fn acquire_file_sync_admission(disk_permits: Arc<Semaphore>) -> io::Result<FileSyncAdmission> {
    let wait_started = rustfs_io_metrics::put_stage_timer();
    let disk_permit = disk_permits
        .acquire_owned()
        .await
        .map_err(|_| io::Error::other("disk file sync concurrency limiter closed"))?;
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_FILE_SYNC_PERMIT_WAIT,
        wait_started,
    );
    Ok(FileSyncAdmission {
        disk_permit: Arc::new(disk_permit),
    })
}

/// Keep the disk admission and namespace lease with the blocking syscall if
/// the async waiter is cancelled. The process-wide admission remains with the
/// waiter so cancellation cannot starve healthy disks.
#[cfg(any(unix, test))]
pub(crate) async fn run_blocking_namespace_file_sync_operation<T: Send + 'static>(
    lease: Arc<NamespaceMutationLease>,
    admission: &FileSyncAdmission,
    operation: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    run_cancellable_blocking_namespace_file_sync_operation(lease, admission, move |_| operation()).await
}

pub(crate) async fn run_cancellable_blocking_namespace_file_sync_operation<T: Send + 'static>(
    lease: Arc<NamespaceMutationLease>,
    admission: &FileSyncAdmission,
    operation: impl FnOnce(&dyn Fn() -> bool) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    run_cancellable_blocking_namespace_file_sync_operation_with_global(lease, admission, &FILE_SYNC_PERMITS, operation).await
}

async fn run_cancellable_blocking_namespace_file_sync_operation_with_global<T: Send + 'static>(
    lease: Arc<NamespaceMutationLease>,
    admission: &FileSyncAdmission,
    global_permits: &Semaphore,
    operation: impl FnOnce(&dyn Fn() -> bool) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let global_permit = acquire_global_file_sync_permit(global_permits).await?;
    let disk_permit = admission.disk_permit.clone();
    let queue = Arc::clone(&lease.blocking_queue);
    let result = queue
        .run_fsync_cancellable(move |is_cancelled| {
            let _lease = lease;
            let _disk_permit = disk_permit;
            operation(is_cancelled)
        })
        .await;
    drop(global_permit);
    result
}

async fn acquire_global_file_sync_permit(global_permits: &Semaphore) -> io::Result<SemaphorePermit<'_>> {
    let wait_started = rustfs_io_metrics::put_stage_timer();
    let permit = global_permits
        .acquire()
        .await
        .map_err(|_| io::Error::other("global file sync concurrency limiter closed"))?;
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_GLOBAL_FILE_SYNC_PERMIT_WAIT,
        wait_started,
    );
    Ok(permit)
}

pub(crate) async fn fsync_dir_with_namespace_file_sync_limit(
    dir: impl AsRef<Path>,
    lease: Arc<NamespaceMutationLease>,
    admission: &FileSyncAdmission,
) -> io::Result<()> {
    #[cfg(unix)]
    {
        let dir = dir.as_ref().to_path_buf();
        run_blocking_namespace_file_sync_operation(lease, admission, move || fsync_dir_limited_std(&dir)).await
    }

    #[cfg(not(unix))]
    {
        let _ = (lease, admission);
        fsync_dir_std(dir)
    }
}

struct RenamePreparation {
    parent_guard: Option<ExistingBaseDirectoryGuard>,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    publication_root: PublicationRoot,
    #[cfg(windows)]
    _source_parent_guard: ExistingBaseDirectoryGuard,
    #[cfg(windows)]
    source: winapi_util::Handle,
}

#[cfg(not(windows))]
fn prepare_rename_with_retry(
    _src_file_path: &Path,
    dst_file_path: &Path,
    base_dir: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<RenamePreparation> {
    let parent_guard = dst_file_path
        .parent()
        .map(|parent| {
            #[cfg(target_os = "linux")]
            {
                #[cfg(test)]
                let has_hooks = prepare_rename_test_hooks::has_hooks();
                #[cfg(not(test))]
                let has_hooks = false;
                if !has_hooks
                    && existing_base_directory_suffix(parent, base_dir)
                        .is_ok_and(|rel| rel.as_os_str().as_encoded_bytes().contains(&b'/'))
                    && let Ok(guard) = open_existing_directory_below_base_std(parent, base_dir, publication_root)
                {
                    return Ok(guard);
                }
            }
            prepare_destination_parent_with_retry(parent, base_dir, publication_root)
        })
        .transpose()?;
    Ok(RenamePreparation {
        parent_guard,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        publication_root: publication_root.clone(),
    })
}

#[cfg(not(windows))]
fn prepare_destination_parent_with_retry(
    parent: &Path,
    base_dir: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<ExistingBaseDirectoryGuard> {
    let mut prune_budget = None;
    let mut attempt = 0;
    loop {
        match mkdir_all_below_existing_base_std(parent, base_dir, publication_root) {
            Ok(preparation) => return Ok(preparation),
            Err(err)
                if should_retry_prepare(
                    &err,
                    attempt,
                    *prune_budget.get_or_insert_with(|| parent_prune_budget(parent, base_dir)),
                ) =>
            {
                attempt += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

#[cfg(windows)]
fn prepare_rename_with_retry(
    src_file_path: &Path,
    dst_file_path: &Path,
    base_dir: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<RenamePreparation> {
    let source_parent = src_file_path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename source must have a parent directory"))?;
    let destination_parent = dst_file_path.parent();
    let prune_budget = prepare_prune_budget(dst_file_path, base_dir);
    // The destination walk and the source open below keep separate counters:
    // exhausting one must not deny the other its own retry.
    let prepare_destination_parent = || -> io::Result<Option<ExistingBaseDirectoryGuard>> {
        let mut attempt = 0;
        loop {
            let result = destination_parent
                .map(|parent| mkdir_all_below_existing_base_std(parent, base_dir, publication_root))
                .transpose();
            match result {
                Ok(parent_guard) => break Ok(parent_guard),
                Err(err) if should_retry_prepare(&err, attempt, prune_budget) => {
                    #[cfg(test)]
                    windows_rename_test_hooks::run_before_rename_retry(dst_file_path);
                    attempt += 1;
                }
                Err(err) => break Err(err),
            }
        }
    };
    let same_parent = match destination_parent {
        Some(destination_parent) => {
            publication_root.relative_path(source_parent)? == publication_root.relative_path(destination_parent)?
        }
        None => false,
    };
    let (source_parent_guard, parent_guard, source_identity_anchor, expected_source_identity) = if same_parent {
        let parent_guard = prepare_destination_parent()?;
        let source_parent_guard = parent_guard
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename destination must have a parent directory"))?
            .clone();
        let (source_identity_anchor, expected_source_identity) =
            open_windows_rename_source_identity(src_file_path, &source_parent_guard)?;
        (source_parent_guard, parent_guard, source_identity_anchor, expected_source_identity)
    } else {
        let source_parent_guard = lock_windows_directory_tree(source_parent, publication_root)?;
        let (source_identity_anchor, expected_source_identity) =
            open_windows_rename_source_identity(src_file_path, &source_parent_guard)?;
        let parent_guard = prepare_destination_parent()?;
        (source_parent_guard, parent_guard, source_identity_anchor, expected_source_identity)
    };
    let mut source_attempt = 0;
    let source = loop {
        match open_windows_rename_source(src_file_path, &source_parent_guard) {
            Ok(source) => break source,
            Err(err) if should_retry_rename(&err, source_attempt) => {
                #[cfg(test)]
                windows_rename_test_hooks::run_before_rename_retry(dst_file_path);
                source_attempt += 1;
            }
            Err(err) => return Err(err),
        }
    };
    if windows_file_identity(&source)? != expected_source_identity {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "rename source identity changed while publication was prepared",
        ));
    }
    drop(source_identity_anchor);

    Ok(RenamePreparation {
        parent_guard,
        _source_parent_guard: source_parent_guard,
        source,
    })
}

/// Publish a prepared rename. The retry budget starts fresh here: preparation
/// keeps its own counter, so a chain rebuilt after a concurrent prune must not
/// cost the rename its one retry.
fn rename_prepared(_src_file_path: &Path, dst_file_path: &Path, preparation: &RenamePreparation) -> io::Result<()> {
    #[cfg(test)]
    multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Rename, dst_file_path)?;
    // The source's directory loses an entry and the destination's gains one.
    let _listing_ticket = super::dir_listing_cache::DirMutationTicket::begin([_src_file_path, dst_file_path]);
    #[cfg(windows)]
    {
        let parent_guard = preparation
            .parent_guard
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename destination must have a parent directory"))?;
        rename_windows_prepared(dst_file_path, parent_guard, &preparation.source, 0)
    }

    #[cfg(not(windows))]
    {
        // A missing source parent is not a destination-prune race. Open it once
        // outside both retry loops, retaining it through any rename retry.
        #[cfg(target_os = "linux")]
        let source_parent = preparation.publication_root.open_directory(
            _src_file_path
                .parent()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing rename source parent"))?,
        )?;
        let mut attempt = 0;
        loop {
            let rename_result = rename_into_existing_parent(
                _src_file_path,
                dst_file_path,
                preparation.parent_guard.as_ref(),
                #[cfg(target_os = "linux")]
                &source_parent,
                #[cfg(target_os = "macos")]
                &preparation.publication_root,
            );
            match rename_result {
                Ok(()) => return Ok(()),
                Err(err) if should_retry_rename(&err, attempt) => {
                    attempt += 1;
                }
                Err(err) => return Err(err),
            }
        }
    }
}

#[cfg(windows)]
fn rename_windows_prepared(
    dst_file_path: &Path,
    parent_guard: &ExistingBaseDirectoryGuard,
    source: &winapi_util::Handle,
    mut attempt: usize,
) -> io::Result<()> {
    loop {
        #[cfg(test)]
        windows_rename_test_hooks::record_guard_generation(dst_file_path, parent_guard.generation);
        match rename_into_existing_parent(dst_file_path, Some(parent_guard), source) {
            Ok(()) => return Ok(()),
            Err(err) if should_retry_rename(&err, attempt) => {
                #[cfg(test)]
                windows_rename_test_hooks::run_before_rename_retry(dst_file_path);
                attempt += 1;
            }
            Err(err) => return Err(err),
        }
    }
}

#[cfg(unix)]
fn rename_into_existing_parent(
    src_file_path: &Path,
    dst_file_path: &Path,
    parent_guard: Option<&ExistingBaseDirectoryGuard>,
    #[cfg(target_os = "linux")] source_parent: &std::fs::File,
    #[cfg(target_os = "macos")] publication_root: &PublicationRoot,
) -> io::Result<()> {
    record_native_publication(dst_file_path);
    use rustix::fs::renameat;

    let Some(parent_guard) = parent_guard else {
        let rename_started = rustfs_io_metrics::put_stage_timer();
        let result = super::fs::rename_std(src_file_path, dst_file_path);
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_RENAME_SYSCALL,
            rename_started,
        );
        return result;
    };
    #[cfg(not(target_os = "linux"))]
    let src_parent = src_file_path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename source must have a parent directory"))?;
    let src_name = src_file_path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename source must have a file name"))?;
    let dst_name = dst_file_path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename destination must have a file name"))?;
    #[cfg(target_os = "macos")]
    let src_parent = if src_parent.as_os_str().len() > MACOS_PATH_LIMIT {
        open_macos_dir_below_publication_root(src_parent, publication_root)?
    } else {
        rustix::fs::open(
            src_parent,
            rustix::fs::OFlags::RDONLY
                | rustix::fs::OFlags::DIRECTORY
                | rustix::fs::OFlags::NOFOLLOW
                | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )
        .map_err(io::Error::from)?
    };
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let src_parent = rustix::fs::open(
        src_parent,
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::DIRECTORY | rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .map_err(io::Error::from)?;
    let dst_parent = parent_guard
        .last()
        .ok_or_else(|| io::Error::other("rename destination parent guard is empty"))?;

    let rename_started = rustfs_io_metrics::put_stage_timer();
    #[cfg(target_os = "linux")]
    let result = renameat(source_parent, src_name, dst_parent, dst_name).map_err(io::Error::from);
    #[cfg(not(target_os = "linux"))]
    let result = renameat(&src_parent, src_name, dst_parent, dst_name).map_err(io::Error::from);
    rustfs_io_metrics::record_put_object_stage_duration_from(
        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_RENAME_SYSCALL,
        rename_started,
    );
    result
}

#[cfg(windows)]
// SAFETY: this helper builds the variable-length FILE_RENAME_INFORMATION buffer
// with checked sizes and passes borrowed live handles only to synchronous NT calls.
#[allow(unsafe_code)]
fn rename_into_existing_parent(
    dst_file_path: &Path,
    parent_guard: Option<&ExistingBaseDirectoryGuard>,
    source: &winapi_util::Handle,
) -> io::Result<()> {
    record_native_publication(dst_file_path);
    use std::{
        mem::size_of,
        os::windows::{ffi::OsStrExt, io::AsRawHandle},
    };
    use windows_sys::{
        Wdk::Storage::FileSystem::{
            FILE_RENAME_INFORMATION, FILE_RENAME_INFORMATION_0, FileRenameInformation, FileRenameInformationEx,
            NtSetInformationFile,
        },
        Win32::{
            Foundation::{ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION, RtlNtStatusToDosError},
            System::IO::IO_STATUS_BLOCK,
        },
    };

    let parent_guard = parent_guard
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename destination must have a parent directory"))?;
    #[cfg(test)]
    windows_rename_test_hooks::run_before_publication(dst_file_path);
    let dst_parent = parent_guard.last_handle()?;
    let dst_name = dst_file_path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename destination must have a file name"))?;
    let dst_name = dst_name.encode_wide().collect::<Vec<_>>();
    if dst_name.is_empty() || dst_name.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "rename destination file name is empty or contains a NUL",
        ));
    }

    let file_name_bytes = dst_name
        .len()
        .checked_mul(size_of::<u16>())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename destination file name is too long"))?;
    let file_name_length = u32::try_from(file_name_bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "rename destination file name is too long"))?;
    let buffer_size = size_of::<FILE_RENAME_INFORMATION>()
        .checked_add(file_name_bytes)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename information buffer is too large"))?;
    let buffer_size_u32 = u32::try_from(buffer_size)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "rename information buffer is too large"))?;
    let words = buffer_size.div_ceil(size_of::<usize>());
    let mut buffer = vec![0usize; words];
    let rename_info = buffer.as_mut_ptr().cast::<FILE_RENAME_INFORMATION>();

    // SAFETY: `buffer` is aligned for FILE_RENAME_INFORMATION and large enough for
    // its header, the complete UTF-16 name, and trailing zeroed storage.
    // `dst_parent` and `source` remain live until the synchronous call returns.
    unsafe {
        (*rename_info).Anonymous = FILE_RENAME_INFORMATION_0 { ReplaceIfExists: 1 };
        (*rename_info).RootDirectory = dst_parent.as_raw_handle();
        (*rename_info).FileNameLength = file_name_length;
        std::ptr::copy_nonoverlapping(
            dst_name.as_ptr(),
            std::ptr::addr_of_mut!((*rename_info).FileName).cast::<u16>(),
            dst_name.len(),
        );
    }

    // Keep the target relative to the retained parent handle so publication
    // cannot be redirected by replacing a pathname component.
    let mut io_status = IO_STATUS_BLOCK::default();
    let status = unsafe {
        NtSetInformationFile(
            source.as_raw_handle(),
            &mut io_status,
            rename_info.cast(),
            buffer_size_u32,
            FileRenameInformation,
        )
    };
    if status >= 0 {
        return Ok(());
    }

    let status_error = |status| {
        let code = unsafe { RtlNtStatusToDosError(status) };
        let error = match i32::try_from(code) {
            Ok(code) => io::Error::from_raw_os_error(code),
            Err(_) => io::Error::other(format!("Windows rename failed with NTSTATUS {status:#x}")),
        };
        (code, error)
    };
    let (legacy_error_code, legacy_error) = status_error(status);
    if !matches!(legacy_error_code, ERROR_ACCESS_DENIED | ERROR_SHARING_VIOLATION) {
        return Err(legacy_error);
    }

    // Match std::fs::rename's Windows fallback for read-only or open
    // destinations while retaining the guarded, handle-relative target. Older
    // FileRenameInformationEx implementations reject IGNORE_READONLY; retry
    // without only that optional flag so open-destination replacement remains
    // compatible while read-only destinations still fail explicitly there.
    windows_extended_rename_with_compatibility_fallback(legacy_error, |flags| {
        unsafe {
            (*rename_info).Anonymous = FILE_RENAME_INFORMATION_0 { Flags: flags };
        }
        let status = unsafe {
            NtSetInformationFile(
                source.as_raw_handle(),
                &mut io_status,
                rename_info.cast(),
                buffer_size_u32,
                FileRenameInformationEx,
            )
        };
        if status >= 0 { Ok(()) } else { Err(status_error(status).1) }
    })
}

#[cfg(windows)]
fn windows_extended_rename_with_compatibility_fallback(
    legacy_error: io::Error,
    mut rename: impl FnMut(u32) -> io::Result<()>,
) -> io::Result<()> {
    use windows_sys::{
        Wdk::Storage::FileSystem::{
            FILE_RENAME_IGNORE_READONLY_ATTRIBUTE, FILE_RENAME_POSIX_SEMANTICS, FILE_RENAME_REPLACE_IF_EXISTS,
        },
        Win32::Foundation::{ERROR_INVALID_FUNCTION, ERROR_INVALID_PARAMETER, ERROR_NOT_SUPPORTED},
    };

    let compatible_flags = FILE_RENAME_REPLACE_IF_EXISTS | FILE_RENAME_POSIX_SEMANTICS;
    let result = match rename(compatible_flags | FILE_RENAME_IGNORE_READONLY_ATTRIBUTE) {
        Err(err)
            if err
                .raw_os_error()
                .and_then(|code| u32::try_from(code).ok())
                .is_some_and(|code| matches!(code, ERROR_INVALID_FUNCTION | ERROR_INVALID_PARAMETER | ERROR_NOT_SUPPORTED)) =>
        {
            rename(compatible_flags)
        }
        result => result,
    };
    match result {
        Err(err)
            if err
                .raw_os_error()
                .and_then(|code| u32::try_from(code).ok())
                .is_some_and(|code| matches!(code, ERROR_INVALID_FUNCTION | ERROR_INVALID_PARAMETER | ERROR_NOT_SUPPORTED)) =>
        {
            Err(legacy_error)
        }
        result => result,
    }
}

#[cfg(all(not(unix), not(windows)))]
fn rename_into_existing_parent(
    src_file_path: &Path,
    dst_file_path: &Path,
    _parent_guard: Option<&ExistingBaseDirectoryGuard>,
) -> io::Result<()> {
    super::fs::rename_std(src_file_path, dst_file_path)
}

#[cfg(windows)]
#[derive(Clone)]
struct WindowsDirectoryHandle {
    handle: Arc<winapi_util::Handle>,
}

/// Stable root for namespace-changing disk operations.
///
/// Linux and Windows pin the configured directory for the lifetime of the disk.
/// Linux also exposes a procfs alias for operations not yet using relative IO;
/// both access forms share one root handle and therefore one mount identity.
#[derive(Clone)]
pub(crate) struct PublicationRoot {
    path: Arc<PathBuf>,
    #[cfg(target_os = "linux")]
    directory: Arc<std::fs::File>,
    #[cfg(target_os = "linux")]
    io_path: Arc<PathBuf>,
    #[cfg(windows)]
    configured_path: Arc<PathBuf>,
    #[cfg(windows)]
    directory: WindowsDirectoryHandle,
}

impl PublicationRoot {
    pub(crate) fn new(path: &Path) -> io::Result<Self> {
        if !path.is_absolute() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "publication root must be absolute"));
        }

        #[cfg(windows)]
        let (resolved_path, directory) = open_windows_publication_root(path)?;

        #[cfg(target_os = "linux")]
        let directory = {
            use rustix::fs::{Mode, OFlags, open};
            Arc::new(std::fs::File::from(open(
                path,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )?))
        };
        #[cfg(target_os = "linux")]
        let io_path = {
            use std::os::fd::AsRawFd;
            use std::os::unix::fs::MetadataExt;
            let proc_alias = PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd()));
            if let Ok(metadata) = directory.metadata()
                && metadata.is_dir()
            {
                let identity = (metadata.dev(), metadata.ino());
                let mut history = NATIVE_PUBLICATION_HISTORY.lock();
                history
                    .live_proc_roots
                    .insert(proc_alias.clone(), (identity, Arc::downgrade(&directory)));
                refresh_native_publication_snapshot(&history);
            }
            Arc::new(proc_alias.join("."))
        };

        Ok(Self {
            #[cfg(not(windows))]
            path: Arc::new(path.to_path_buf()),
            #[cfg(windows)]
            path: Arc::new(resolved_path),
            #[cfg(windows)]
            configured_path: Arc::new(path.to_path_buf()),
            #[cfg(windows)]
            directory,
            #[cfg(target_os = "linux")]
            directory,
            #[cfg(target_os = "linux")]
            io_path,
        })
    }

    /// Distinguish reconnects from replacement mounts before reusing disk-local state.
    pub(crate) fn physical_identity(&self) -> io::Result<(u64, [u8; 16])> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            #[cfg(target_os = "linux")]
            let metadata = self.directory.metadata()?;
            #[cfg(not(target_os = "linux"))]
            let metadata = std::fs::metadata(&*self.path)?;
            let mut inode = [0; 16];
            inode[..8].copy_from_slice(&metadata.ino().to_le_bytes());
            Ok((metadata.dev(), inode))
        }
        #[cfg(windows)]
        {
            windows_file_identity(&self.directory.handle)
        }
        #[cfg(not(any(unix, windows)))]
        {
            Err(io::Error::new(io::ErrorKind::Unsupported, "physical root identity unavailable"))
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn directory(&self) -> &Arc<std::fs::File> {
        &self.directory
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn io_path(&self) -> &Path {
        &self.io_path
    }

    pub(crate) fn open_readonly(&self, path: &Path) -> io::Result<std::fs::File> {
        #[cfg(target_os = "linux")]
        return self.open_relative(path, rustix::fs::OFlags::RDONLY, rustix::fs::Mode::empty());
        #[cfg(windows)]
        return open_windows_readonly(path);
        #[cfg(not(any(target_os = "linux", windows)))]
        std::fs::File::open(path)
    }

    pub(crate) fn check_writable(&self, path: &Path) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        let directory = self.open_directory(path)?;
        #[cfg(target_os = "linux")]
        let probe_directory = {
            use std::os::fd::AsRawFd;
            PathBuf::from(format!("/proc/self/fd/{}/.", directory.as_raw_fd()))
        };
        #[cfg(not(target_os = "linux"))]
        let probe_directory = path;

        // Keep the Linux parent handle pinned through deletion, including when
        // a startup timeout detaches the blocking task.
        let mut probe = tempfile::Builder::new()
            .prefix(".rustfs-write-check-")
            .tempfile_in(probe_directory)?;
        let write_result = std::io::Write::write_all(probe.as_file_mut(), b"rustfs");
        let delete_result = probe.close();
        write_result.and(delete_result)
    }

    pub(crate) fn create_truncate(&self, path: &Path) -> io::Result<std::fs::File> {
        record_native_publication(path);
        #[cfg(target_os = "linux")]
        {
            use rustix::fs::{Mode, OFlags};
            self.open_relative(path, OFlags::CREATE | OFlags::WRONLY | OFlags::TRUNC, Mode::from_raw_mode(0o666))
        }
        #[cfg(not(target_os = "linux"))]
        std::fs::OpenOptions::new().create(true).write(true).truncate(true).open(path)
    }

    pub(crate) fn open_append(&self, path: &Path) -> io::Result<std::fs::File> {
        record_native_publication(path);
        #[cfg(target_os = "linux")]
        {
            use rustix::fs::{Mode, OFlags};
            self.open_relative(path, OFlags::CREATE | OFlags::APPEND | OFlags::WRONLY, Mode::from_raw_mode(0o666))
        }
        #[cfg(not(target_os = "linux"))]
        std::fs::OpenOptions::new().create(true).append(true).open(path)
    }

    pub(crate) fn create_truncate_with_parent(&self, path: &Path) -> io::Result<(std::fs::File, Option<std::fs::File>)> {
        record_native_publication(path);
        #[cfg(target_os = "linux")]
        {
            use rustix::fs::{Mode, OFlags};
            let (parent_path, name) = rustfs_utils::path::unix_split_parent_and_file_name(path)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing file parent or name"))?;
            let parent = self.open_directory(parent_path)?;
            let file = open_linux_relative(
                &parent,
                Path::new(name),
                OFlags::CREATE | OFlags::WRONLY | OFlags::TRUNC,
                Mode::from_raw_mode(0o666),
            )?;
            Ok((file, Some(parent)))
        }
        #[cfg(not(target_os = "linux"))]
        Ok((self.create_truncate(path)?, None))
    }

    #[cfg(target_os = "linux")]
    fn open_relative(&self, path: &Path, flags: rustix::fs::OFlags, mode: rustix::fs::Mode) -> io::Result<std::fs::File> {
        open_linux_relative(&self.directory, self.relative_path(path)?, flags, mode)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn open_directory(&self, path: &Path) -> io::Result<std::fs::File> {
        self.open_relative(
            path,
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::DIRECTORY,
            rustix::fs::Mode::empty(),
        )
    }

    /// Opens a directory below the root as an `O_PATH` handle for `*at`
    /// lookups relative to it, refusing symlinks on the way like every other
    /// open here.
    #[cfg(target_os = "linux")]
    pub(crate) fn open_path_directory(&self, path: &Path) -> io::Result<std::fs::File> {
        self.open_relative(path, rustix::fs::OFlags::PATH | rustix::fs::OFlags::DIRECTORY, rustix::fs::Mode::empty())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn open_directory_and_readonly_child(
        &self,
        dir_path: &Path,
        child_name: &str,
    ) -> io::Result<(std::fs::File, std::fs::File)> {
        let dir = self.open_directory(dir_path)?;
        let child = open_linux_relative(&dir, Path::new(child_name), rustix::fs::OFlags::RDONLY, rustix::fs::Mode::empty())?;
        Ok((dir, child))
    }

    #[cfg(target_os = "linux")]
    fn relative_path<'a>(&self, path: &'a Path) -> io::Result<&'a Path> {
        rustfs_utils::path::unix_normalized_path_strip_prefix(path, self.io_path.as_path())
            .or_else(|| rustfs_utils::path::unix_normalized_path_strip_prefix(path, self.path.as_path()))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path must remain below its publication root"))
    }

    #[cfg(windows)]
    fn relative_path<'a>(&self, path: &'a Path) -> io::Result<&'a Path> {
        // The configured path only derives a suffix; traversal stays rooted at the pinned directory handle.
        path.strip_prefix(self.path.as_path())
            .or_else(|_| path.strip_prefix(self.configured_path.as_path()))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path must remain below its publication root"))
    }
}

#[cfg(target_os = "linux")]
#[inline]
fn linux_relative_path_has_invalid_component(relative: &Path) -> bool {
    let bytes = relative.as_os_str().as_encoded_bytes();
    bytes.starts_with(b"/") || rustfs_utils::path::unix_path_has_dotdot_segment(bytes)
}

/// Open the actual IO handle with the same containment policy as path validation.
/// Older kernels retain fd-relative traversal; only ENOSYS enables the fallback.
#[cfg(target_os = "linux")]
pub(in crate::disk) fn open_linux_relative(
    directory: &std::fs::File,
    relative: &Path,
    flags: rustix::fs::OFlags,
    mode: rustix::fs::Mode,
) -> io::Result<std::fs::File> {
    use rustix::fs::{OFlags, ResolveFlags, openat2};
    if linux_relative_path_has_invalid_component(relative) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid relative disk path"));
    }
    let relative = if relative.as_os_str().is_empty() {
        Path::new(".")
    } else {
        relative
    };
    let flags = flags | OFlags::CLOEXEC | OFlags::NOFOLLOW;
    match openat2(directory, relative, flags, mode, ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS) {
        Ok(fd) => Ok(fd.into()),
        Err(rustix::io::Errno::NOSYS) => open_linux_relative_legacy(directory, relative, flags, mode),
        Err(rustix::io::Errno::LOOP | rustix::io::Errno::XDEV) => Err(DiskError::InvalidPath.into()),
        Err(err) => Err(err.into()),
    }
}

#[cfg(target_os = "linux")]
pub(in crate::disk) fn open_linux_relative_legacy(
    directory: &std::fs::File,
    relative: &Path,
    flags: rustix::fs::OFlags,
    mode: rustix::fs::Mode,
) -> io::Result<std::fs::File> {
    use rustix::fs::OFlags;
    if linux_relative_path_has_invalid_component(relative) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid relative disk path"));
    }

    let mut parent = None;
    let mut components = relative
        .components()
        .filter_map(|component| match component {
            Component::Normal(name) => Some(name),
            _ => None,
        })
        .peekable();
    while let Some(name) = components.next() {
        let current = parent.as_ref().unwrap_or(directory);
        if components.peek().is_none() {
            return open_linux_relative_component(current, name, flags, mode);
        }
        parent = Some(open_linux_relative_component(
            current,
            name,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )?);
    }
    open_linux_relative_component(directory, std::ffi::OsStr::new("."), flags, mode)
}

#[cfg(target_os = "linux")]
fn open_linux_relative_component(
    directory: &std::fs::File,
    name: &std::ffi::OsStr,
    flags: rustix::fs::OFlags,
    mode: rustix::fs::Mode,
) -> io::Result<std::fs::File> {
    use rustix::fs::{AtFlags, FileType, openat, statat};
    use rustix::io::Errno;
    match openat(directory, name, flags, mode) {
        Ok(fd) => Ok(fd.into()),
        Err(Errno::LOOP) => Err(DiskError::InvalidPath.into()),
        // O_DIRECTORY | O_NOFOLLOW reports ENOTDIR for an intermediate link.
        // Inspect only this failure so ordinary non-directory errors retain
        // their classification without adding a stat to successful opens.
        Err(Errno::NOTDIR)
            if statat(directory, name, AtFlags::SYMLINK_NOFOLLOW)
                .is_ok_and(|metadata| FileType::from_raw_mode(metadata.st_mode) == FileType::Symlink) =>
        {
            Err(DiskError::InvalidPath.into())
        }
        Err(err) => Err(err.into()),
    }
}

#[cfg(windows)]
#[derive(Clone)]
pub(crate) struct ExistingBaseDirectoryGuard {
    handles: Vec<WindowsDirectoryHandle>,
    #[cfg(test)]
    generation: u64,
}

#[cfg(all(test, windows))]
static WINDOWS_DIRECTORY_GUARD_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[cfg(windows)]
impl ExistingBaseDirectoryGuard {
    fn new(handles: Vec<WindowsDirectoryHandle>) -> Self {
        Self {
            handles,
            #[cfg(test)]
            generation: WINDOWS_DIRECTORY_GUARD_GENERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        }
    }

    fn last_handle(&self) -> io::Result<&winapi_util::Handle> {
        self.handles
            .last()
            .map(|directory| directory.handle.as_ref())
            .ok_or_else(|| io::Error::other("Windows directory guard is empty"))
    }
}

#[cfg(unix)]
pub(crate) type ExistingBaseDirectoryGuard = Vec<std::os::fd::OwnedFd>;

#[cfg(all(not(unix), not(windows)))]
pub(crate) type ExistingBaseDirectoryGuard = ();

#[derive(Clone)]
pub(crate) struct RenameCommitGuard {
    #[cfg(target_os = "linux")]
    directories: Arc<LinuxCommitDirectories>,
    #[cfg(windows)]
    source_parent: PathBuf,
    #[cfg(windows)]
    destination_parent: PathBuf,
    #[cfg(windows)]
    source_parent_guard: ExistingBaseDirectoryGuard,
    #[cfg(windows)]
    destination_parent_guard: ExistingBaseDirectoryGuard,
}

#[cfg(target_os = "linux")]
struct LinuxCommitDirectory {
    file: Arc<std::fs::File>,
    identity: std::sync::OnceLock<(u64, u64)>,
}

#[cfg(target_os = "linux")]
impl LinuxCommitDirectory {
    fn new(file: std::fs::File) -> io::Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let metadata = file.metadata()?;
        Ok(Self {
            file: Arc::new(file),
            identity: std::sync::OnceLock::from((metadata.dev(), metadata.ino())),
        })
    }

    fn new_lazy(file: std::fs::File) -> Self {
        Self {
            file: Arc::new(file),
            identity: std::sync::OnceLock::new(),
        }
    }

    fn identity(&self) -> io::Result<(u64, u64)> {
        if let Some(&id) = self.identity.get() {
            return Ok(id);
        }
        use std::os::unix::fs::MetadataExt;
        let metadata = self.file.metadata()?;
        let id = (metadata.dev(), metadata.ino());
        let _ = self.identity.set(id);
        Ok(id)
    }

    fn clone_shared(&self) -> Self {
        let identity = std::sync::OnceLock::new();
        if let Some(&id) = self.identity.get() {
            let _ = identity.set(id);
        }
        Self {
            file: Arc::clone(&self.file),
            identity,
        }
    }
}

#[cfg(target_os = "linux")]
struct LinuxCommitDirectories {
    root: PublicationRoot,
    source_path: PathBuf,
    destination_path: PathBuf,
    source: std::sync::OnceLock<LinuxCommitDirectory>,
    destination: std::sync::OnceLock<LinuxCommitDirectory>,
    destination_ancestors: std::sync::OnceLock<Vec<std::fs::File>>,
    destination_base: PathBuf,
}

#[cfg(target_os = "linux")]
impl LinuxCommitDirectories {
    fn prepare_destination(&self) -> io::Result<&LinuxCommitDirectory> {
        if let Some(directory) = self.destination.get() {
            return Ok(directory);
        }
        let mut parents = prepare_destination_parent_with_retry(&self.destination_path, &self.destination_base, &self.root)?;
        let directory = std::fs::File::from(
            parents
                .pop()
                .ok_or_else(|| io::Error::other("missing destination directory guard"))?,
        );
        let directory = LinuxCommitDirectory::new_lazy(directory);
        let ancestors = parents.into_iter().map(std::fs::File::from).collect();
        let _ = self.destination_ancestors.set(ancestors);
        Ok(self.destination.get_or_init(|| directory))
    }

    fn ensure_source_eager(&self) -> io::Result<&LinuxCommitDirectory> {
        if let Some(source) = self.source.get() {
            let _ = source.identity()?;
            return Ok(source);
        }
        let directory = LinuxCommitDirectory::new(self.root.open_directory(&self.source_path)?)?;
        let _ = self.source.set(directory);
        self.source
            .get()
            .ok_or_else(|| io::Error::other("missing source commit directory"))
    }

    fn file_name<'a>(&self, path: &'a Path, source: bool) -> io::Result<&'a std::ffi::OsStr> {
        let parent = if source { &self.source_path } else { &self.destination_path };
        rustfs_utils::path::unix_direct_child_file_name(path, parent)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "file parent does not match its commit guard"))
    }

    fn validate(&self, check_destination: bool) -> io::Result<()> {
        use std::os::unix::fs::MetadataExt;
        // A pinned directory may have been unlinked or replaced. Do not report a
        // successful publication into a detached object tree.
        let source = self.ensure_source_eager()?;
        let source_identity = source.identity()?;
        let current = self.root.open_directory(&self.source_path)?.metadata()?;
        if (current.dev(), current.ino()) != source_identity {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "commit directory identity changed"));
        }
        let destination = self.prepare_destination()?;
        if check_destination {
            let destination_identity = destination.identity()?;
            if source_identity != destination_identity || self.source_path.as_os_str() != self.destination_path.as_os_str() {
                let current = self.root.open_directory(&self.destination_path)?.metadata()?;
                if (current.dev(), current.ino()) != destination_identity {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "commit directory identity changed"));
                }
            }
        }
        Ok(())
    }

    fn rename(&self, source: &Path, destination: &Path, prepared: Option<&PreparedRenameSource>) -> io::Result<()> {
        record_native_publication(destination);
        let _listing_ticket = super::dir_listing_cache::DirMutationTicket::begin([source, destination]);
        let source_name = self.file_name(source, true)?;
        let destination_name = self.file_name(destination, false)?;
        let destination_was_prepared = self.destination.get().is_some();
        let source_was_prepared = self.source.get().is_some();
        let destination_parent = self.prepare_destination()?;
        let source_dir = if source_was_prepared || prepared.is_none() {
            self.validate(destination_was_prepared)?;
            self.source
                .get()
                .ok_or_else(|| io::Error::other("missing source commit directory"))?
        } else {
            if destination_was_prepared {
                use std::os::unix::fs::MetadataExt;
                let destination_identity = destination_parent.identity()?;
                let current = self.root.open_directory(&self.destination_path)?.metadata()?;
                if (current.dev(), current.ino()) != destination_identity {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "commit directory identity changed"));
                }
            }
            let dir = self.root.open_directory(&self.source_path)?;
            self.source.get_or_init(|| LinuxCommitDirectory::new_lazy(dir))
        };
        let mut attempt = 0;
        loop {
            if let Some(prepared) = prepared {
                let metadata = match rustix::fs::statat(&*source_dir.file, source_name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(metadata) => metadata,
                    Err(rustix::io::Errno::NOENT) if !source_was_prepared => {
                        use std::os::unix::fs::MetadataExt;
                        if prepared.source.metadata().is_ok_and(|meta| meta.nlink() > 0) {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "rename source identity changed while publication was prepared",
                            ));
                        }
                        return Err(io::Error::from(rustix::io::Errno::NOENT));
                    }
                    Err(err) => return Err(io::Error::from(err)),
                };
                if (prepared.path.as_os_str() != source.as_os_str() && prepared.path != source)
                    || metadata.st_dev != prepared.device
                    || metadata.st_ino != prepared.inode
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "rename source identity changed while publication was prepared",
                    ));
                }
            }
            let started = rustfs_io_metrics::put_stage_timer();
            let result = rustix::fs::renameat(&*source_dir.file, source_name, &*destination_parent.file, destination_name)
                .map_err(io::Error::from);
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_RENAME_SYSCALL,
                started,
            );
            match result {
                Err(err) if should_retry_rename(&err, attempt) => attempt += 1,
                result => return result,
            }
        }
    }
}

pub(crate) struct RenameDestinationPathGuard {
    #[cfg(windows)]
    directory: PathBuf,
    #[cfg(windows)]
    _directory_guard: ExistingBaseDirectoryGuard,
}

impl RenameDestinationPathGuard {
    pub(crate) fn write_file_for_path_access(
        &self,
        file_path: &Path,
        data: &[u8],
        sync_file: bool,
        sync_parent: bool,
    ) -> io::Result<()> {
        self.write_file_for_path_access_guarded(file_path, data, sync_file, sync_parent, || Ok(()))
    }

    fn write_file_for_path_access_guarded(
        &self,
        file_path: &Path,
        data: &[u8],
        sync_file: bool,
        sync_parent: bool,
        before_publish: impl Fn() -> io::Result<()>,
    ) -> io::Result<()> {
        #[cfg(windows)]
        {
            if file_path.parent() != Some(self.directory.as_path()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "guarded destination file must be an immediate child of its directory",
                ));
            }
            file_path
                .file_name()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "guarded destination file must have a name"))?;
            let staging_name = format!(".rustfs-write-{}", uuid::Uuid::new_v4());
            let WindowsStagedFile { mut writer, publication } =
                create_windows_staged_file(self._directory_guard.last_handle()?, staging_name.as_ref())?;
            let write_result: io::Result<()> = (|| {
                std::io::Write::write_all(writer.as_file_mut(), data)?;
                if sync_file {
                    writer.as_file().sync_data()?;
                }
                Ok(())
            })();
            if let Err(write_err) = write_result {
                if let Err(cleanup_err) = set_windows_file_delete_on_close(&publication, true) {
                    return Err(io::Error::new(
                        write_err.kind(),
                        format!("{write_err}; failed to schedule staged file cleanup: {cleanup_err}"),
                    ));
                }
                return Err(write_err);
            }
            // Windows rejects replacement while the staged entry still has an
            // active data writer, even though that writer shares deletion. Keep
            // the separate publication handle as the identity anchor and close
            // the writer before issuing the handle-relative rename.
            drop(writer);
            if let Err(rename_err) =
                before_publish().and_then(|()| rename_windows_prepared(file_path, &self._directory_guard, &publication, 0))
            {
                if let Err(cleanup_err) = set_windows_file_delete_on_close(&publication, true) {
                    return Err(io::Error::new(
                        rename_err.kind(),
                        format!("{rename_err}; failed to schedule staged file cleanup: {cleanup_err}"),
                    ));
                }
                return Err(rename_err);
            }
            drop(publication);
            if sync_parent {
                fsync_dir_std(&self.directory)?;
            }
            return Ok(());
        }

        #[cfg(not(windows))]
        {
            let _ = self;
            before_publish()?;
            match std::fs::remove_file(file_path) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
            let mut file = std::fs::OpenOptions::new().create_new(true).write(true).open(file_path)?;
            std::io::Write::write_all(&mut file, data)?;
            if sync_file {
                file.sync_data()?;
            }
            if sync_parent && let Some(parent) = file_path.parent() {
                fsync_dir_std(parent)?;
            }
            Ok(())
        }
    }
}

impl RenameCommitGuard {
    #[cfg(target_os = "linux")]
    pub(crate) fn has_prepared_destination(&self) -> bool {
        self.directories.destination.get().is_some()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn ensure_source_pinned(&self) -> io::Result<()> {
        self.directories.ensure_source_eager().map(|_| ())
    }

    #[cfg(windows)]
    pub(crate) fn lock_source_directory_for_path_access(&self, directory: &Path) -> io::Result<RenameDestinationPathGuard> {
        if directory != self.source_parent {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "guarded source directory does not match the rename source parent",
            ));
        }
        Ok(RenameDestinationPathGuard {
            directory: directory.to_path_buf(),
            _directory_guard: self.source_parent_guard.clone(),
        })
    }

    pub(crate) fn create_destination_directory_for_path_access(
        &self,
        directory: &Path,
    ) -> io::Result<RenameDestinationPathGuard> {
        self.destination_directory_guard(directory, true)
    }

    /// Reopen a destination tree for handle-relative child publication.
    /// Every component is pinned by `open_windows_directory_component`.
    fn destination_directory_guard(&self, directory: &Path, create_missing: bool) -> io::Result<RenameDestinationPathGuard> {
        #[cfg(windows)]
        {
            use windows_sys::Wdk::Storage::FileSystem::{FILE_OPEN, FILE_OPEN_IF};

            let relative = directory.strip_prefix(&self.destination_parent).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "guarded path must remain below the rename destination parent",
                )
            })?;
            for component in relative.components() {
                if !matches!(component, Component::Normal(_) | Component::CurDir) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "guarded destination path contains an invalid component",
                    ));
                }
            }

            let component = self.destination_parent.file_name().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "cannot safely reopen the publication root for pathname access",
                )
            })?;
            let parent_index = self.destination_parent_guard.handles.len().checked_sub(2).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "cannot safely reopen the publication root for pathname access",
                )
            })?;
            let mut handles = self.destination_parent_guard.handles[..=parent_index].to_vec();
            let parent = handles
                .last()
                .ok_or_else(|| io::Error::other("Windows destination guard lost its parent handle"))?;
            handles.push(open_windows_directory_component(parent, component, FILE_OPEN)?);
            let relative_components = relative.components().filter_map(|component| match component {
                Component::Normal(component) => Some(component),
                _ => None,
            });
            for component in relative_components {
                let parent = handles
                    .last()
                    .ok_or_else(|| io::Error::other("Windows destination path guard lost its parent handle"))?;
                let disposition = if create_missing { FILE_OPEN_IF } else { FILE_OPEN };
                handles.push(open_windows_directory_component(parent, component, disposition)?);
            }
            Ok(RenameDestinationPathGuard {
                directory: directory.to_path_buf(),
                _directory_guard: ExistingBaseDirectoryGuard::new(handles),
            })
        }

        #[cfg(not(windows))]
        {
            let _ = (self, directory, create_missing);
            Ok(RenameDestinationPathGuard {})
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn multipart_payload_commit_guard_std(
    metadata_guard: &RenameCommitGuard,
    source_parent: &Path,
) -> io::Result<RenameCommitGuard> {
    let original = &metadata_guard.directories;
    original.validate(true)?;
    let source = LinuxCommitDirectory::new(original.root.open_directory(source_parent)?)?;
    let destination = original.prepare_destination()?;
    let _ = destination.identity()?;
    // Clone the pinned file identity, never recapture the target pathname
    // between payload and canonical-head publication.
    let destination = destination.clone_shared();
    Ok(RenameCommitGuard {
        directories: Arc::new(LinuxCommitDirectories {
            root: original.root.clone(),
            source_path: source_parent.to_path_buf(),
            destination_path: original.destination_path.clone(),
            source: std::sync::OnceLock::from(source),
            destination: std::sync::OnceLock::from(destination),
            destination_ancestors: std::sync::OnceLock::new(),
            destination_base: original.destination_base.clone(),
        }),
    })
}

#[cfg(windows)]
fn multipart_payload_commit_guard_std(
    metadata_guard: &RenameCommitGuard,
    source_parent: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<RenameCommitGuard> {
    // Pin the payload staging tree like a distinct-tree metadata source; the
    // target stays the exact parent handle the metadata transaction holds.
    let source_parent_guard = lock_windows_directory_tree(source_parent, publication_root)?;
    Ok(RenameCommitGuard {
        source_parent: source_parent.to_path_buf(),
        destination_parent: metadata_guard.destination_parent.clone(),
        source_parent_guard,
        destination_parent_guard: metadata_guard.destination_parent_guard.clone(),
    })
}

/// Native MPU metadata and payload have distinct source parents. Reuse the
/// exact target identity already held by the metadata transaction, while
/// independently pinning the private payload source under the same root.
#[cfg(any(target_os = "linux", windows))]
pub(crate) async fn multipart_payload_commit_guard(
    metadata_guard: &RenameCommitGuard,
    source_parent: &Path,
    publication_root: &PublicationRoot,
    lease: Arc<NamespaceMutationLease>,
) -> io::Result<RenameCommitGuard> {
    let metadata_guard = metadata_guard.clone();
    let source_parent = source_parent.to_path_buf();
    #[cfg(target_os = "linux")]
    let operation = {
        // The Linux guard already carries its publication root.
        let _ = publication_root;
        move || multipart_payload_commit_guard_std(&metadata_guard, &source_parent)
    };
    #[cfg(windows)]
    let operation = {
        let publication_root = publication_root.clone();
        move || multipart_payload_commit_guard_std(&metadata_guard, &source_parent, &publication_root)
    };
    run_blocking_namespace_operation(lease, operation).await
}

#[cfg(target_os = "linux")]
pub(crate) fn prepare_rename_commit_guard_flat_inline(
    source_parent: &Path,
    destination_parent: &Path,
    destination_base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<RenameCommitGuard> {
    existing_base_directory_suffix(destination_parent, destination_base)?;
    publication_root.relative_path(source_parent)?;
    let destination = std::sync::OnceLock::new();
    match publication_root.open_directory(destination_parent) {
        Ok(directory) => {
            let _ = destination.set(LinuxCommitDirectory::new_lazy(directory));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    Ok(RenameCommitGuard {
        directories: Arc::new(LinuxCommitDirectories {
            root: publication_root.clone(),
            source_path: source_parent.to_path_buf(),
            destination_path: destination_parent.to_path_buf(),
            source: std::sync::OnceLock::new(),
            destination,
            destination_ancestors: std::sync::OnceLock::new(),
            destination_base: destination_base.to_path_buf(),
        }),
    })
}

pub(crate) fn prepare_rename_commit_guard(
    source_parent: &Path,
    destination_parent: &Path,
    destination_base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<RenameCommitGuard> {
    #[cfg(target_os = "linux")]
    {
        existing_base_directory_suffix(destination_parent, destination_base)?;
        let source = LinuxCommitDirectory::new_lazy(publication_root.open_directory(source_parent)?);
        let destination = std::sync::OnceLock::new();
        if source_parent == destination_parent {
            let _ = source.identity()?;
            let _ = destination.set(source.clone_shared());
        } else {
            match publication_root.open_directory(destination_parent) {
                Ok(directory) => {
                    let _ = destination.set(LinuxCommitDirectory::new_lazy(directory));
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        Ok(RenameCommitGuard {
            directories: Arc::new(LinuxCommitDirectories {
                root: publication_root.clone(),
                source_path: source_parent.to_path_buf(),
                destination_path: destination_parent.to_path_buf(),
                source: std::sync::OnceLock::from(source),
                destination,
                destination_ancestors: std::sync::OnceLock::new(),
                destination_base: destination_base.to_path_buf(),
            }),
        })
    }
    #[cfg(windows)]
    {
        // A same-directory rename reuses one guard for both sides. Every pin
        // shares writes and excludes delete; see
        // `open_windows_directory_component`.
        let same_parent = publication_root.relative_path(source_parent)? == publication_root.relative_path(destination_parent)?;
        let (source_parent_guard, destination_parent_guard) = if same_parent {
            let destination_parent_guard =
                mkdir_all_below_existing_base_std(destination_parent, destination_base, publication_root)?;
            (destination_parent_guard.clone(), destination_parent_guard)
        } else {
            let source_parent_guard = lock_windows_directory_tree(source_parent, publication_root)?;
            let destination_parent_guard =
                mkdir_all_below_existing_base_std(destination_parent, destination_base, publication_root)?;
            (source_parent_guard, destination_parent_guard)
        };
        Ok(RenameCommitGuard {
            source_parent: source_parent.to_path_buf(),
            destination_parent: destination_parent.to_path_buf(),
            source_parent_guard,
            destination_parent_guard,
        })
    }

    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = (source_parent, destination_parent, destination_base, publication_root);
        Ok(RenameCommitGuard {})
    }
}

/// Unix opens a directory read-only and lets the reader classify it, while
/// Windows refuses the plain open with ACCESS_DENIED. Reopen only an actual
/// directory with backup semantics so the same `is_dir` checks apply.
#[cfg(windows)]
fn open_windows_readonly(path: &Path) -> io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS;

    match std::fs::File::open(path) {
        Err(error)
            if error.kind() == io::ErrorKind::PermissionDenied
                && std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir()) =>
        {
            std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
                .open(path)
        }
        result => result,
    }
}

#[cfg(windows)]
fn open_windows_publication_root(path: &Path) -> io::Result<(PathBuf, WindowsDirectoryHandle)> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TRAVERSE,
    };

    // Follow a configured endpoint mount/junction once, then pin the resolved
    // directory identity. The configured root is the trust boundary: allow
    // ordinary writes beneath it, but omit delete sharing so its directory entry
    // cannot be replaced while this disk is active. Publication resolves all
    // children relative to the retained identity.
    let file = std::fs::OpenOptions::new()
        .access_mode(FILE_TRAVERSE | FILE_READ_ATTRIBUTES)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    let directory = windows_directory_handle(winapi_util::Handle::from_file(file))?;
    let resolved_path = windows_final_path(directory.handle.as_ref())?;
    Ok((resolved_path, directory))
}

#[cfg(windows)]
fn windows_final_path(handle: &winapi_util::Handle) -> io::Result<PathBuf> {
    use windows_sys::Win32::Storage::FileSystem::{FILE_NAME_NORMALIZED, VOLUME_NAME_DOS, VOLUME_NAME_GUID, VOLUME_NAME_NT};

    windows_final_path_with_fallbacks(
        windows_final_path_with_flags(handle, FILE_NAME_NORMALIZED | VOLUME_NAME_DOS),
        || windows_final_path_with_flags(handle, FILE_NAME_NORMALIZED | VOLUME_NAME_GUID),
        || windows_final_path_with_flags(handle, FILE_NAME_NORMALIZED | VOLUME_NAME_NT).and_then(windows_nt_path_to_global_root),
    )
}

#[cfg(windows)]
fn windows_final_path_with_fallbacks(
    dos_path: io::Result<PathBuf>,
    guid_path: impl FnOnce() -> io::Result<PathBuf>,
    nt_path: impl FnOnce() -> io::Result<PathBuf>,
) -> io::Result<PathBuf> {
    use windows_sys::Win32::Foundation::ERROR_PATH_NOT_FOUND;

    match dos_path {
        Ok(path) => Ok(path),
        Err(err)
            if err
                .raw_os_error()
                .and_then(|code| u32::try_from(code).ok())
                .is_some_and(|code| code == ERROR_PATH_NOT_FOUND) =>
        {
            match guid_path() {
                Ok(path) => Ok(path),
                Err(err)
                    if err
                        .raw_os_error()
                        .and_then(|code| u32::try_from(code).ok())
                        .is_some_and(|code| code == ERROR_PATH_NOT_FOUND) =>
                {
                    nt_path()
                }
                Err(err) => Err(err),
            }
        }
        Err(err) => Err(err),
    }
}

#[cfg(windows)]
fn windows_nt_path_to_global_root(path: PathBuf) -> io::Result<PathBuf> {
    use std::ffi::OsString;

    if !matches!(path.components().next(), Some(Component::RootDir)) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "Windows NT final path is not rooted"));
    }

    let mut global_root = OsString::from(r"\\?\GLOBALROOT");
    global_root.push(path.as_os_str());
    Ok(PathBuf::from(global_root))
}

#[cfg(windows)]
// SAFETY: the output buffer is owned and sized in UTF-16 code units, and the
// borrowed root handle remains live for both synchronous queries.
#[allow(unsafe_code)]
fn windows_final_path_with_flags(handle: &winapi_util::Handle, flags: u32) -> io::Result<PathBuf> {
    use std::{ffi::OsString, os::windows::ffi::OsStringExt, os::windows::io::AsRawHandle};
    use windows_sys::Win32::Storage::FileSystem::GetFinalPathNameByHandleW;

    let required = unsafe { GetFinalPathNameByHandleW(handle.as_raw_handle(), std::ptr::null_mut(), 0, flags) };
    if required == 0 {
        return Err(io::Error::last_os_error());
    }
    let capacity = required
        .checked_add(1)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Windows final path length overflow"))?;
    let capacity_usize = usize::try_from(capacity)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Windows final path length exceeds usize"))?;
    let mut buffer = vec![0u16; capacity_usize];
    let length = unsafe { GetFinalPathNameByHandleW(handle.as_raw_handle(), buffer.as_mut_ptr(), capacity, flags) };
    if length == 0 {
        return Err(io::Error::last_os_error());
    }
    if length >= capacity {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Windows final path changed while it was queried",
        ));
    }
    buffer.truncate(
        usize::try_from(length)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Windows final path length exceeds usize"))?,
    );
    let path = PathBuf::from(OsString::from_wide(&buffer));
    // Keep the root in the non-verbatim form: callers extend it by joining
    // `/`-separated relative paths, which a verbatim (`\\?\`) root would
    // turn into ERROR_INVALID_NAME for UNC shares and roots past MAX_PATH.
    Ok(rustfs_utils::non_verbatim(&path).into_owned())
}

#[cfg(windows)]
fn windows_directory_handle(handle: winapi_util::Handle) -> io::Result<WindowsDirectoryHandle> {
    use windows_sys::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT};

    let info = windows_file_attribute_tag(&handle)?;
    if info.FileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0 || info.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(io::Error::from(io::ErrorKind::NotADirectory));
    }
    Ok(WindowsDirectoryHandle {
        handle: Arc::new(handle),
    })
}

#[cfg(windows)]
// SAFETY: the output buffer has the exact FILE_ATTRIBUTE_TAG_INFO layout and
// the borrowed handle remains live for the synchronous query.
#[allow(unsafe_code)]
fn windows_file_attribute_tag(
    handle: &winapi_util::Handle,
) -> io::Result<windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_TAG_INFO> {
    use std::{mem::size_of, os::windows::io::AsRawHandle};
    use windows_sys::Win32::{
        Foundation::{ERROR_INVALID_FUNCTION, ERROR_INVALID_PARAMETER, ERROR_NOT_SUPPORTED},
        Storage::FileSystem::{
            FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_TAG_INFO, FileAttributeTagInfo, GetFileInformationByHandleEx,
        },
    };

    let mut info = FILE_ATTRIBUTE_TAG_INFO::default();
    let info_size = u32::try_from(size_of::<FILE_ATTRIBUTE_TAG_INFO>())
        .map_err(|_| io::Error::other("Windows file attribute tag information size exceeds u32"))?;
    let queried = unsafe {
        GetFileInformationByHandleEx(
            handle.as_raw_handle(),
            FileAttributeTagInfo,
            std::ptr::addr_of_mut!(info).cast(),
            info_size,
        )
    };
    if queried != 0 {
        return Ok(info);
    }

    let err = io::Error::last_os_error();
    let unsupported = err
        .raw_os_error()
        .and_then(|code| u32::try_from(code).ok())
        .is_some_and(|code| matches!(code, ERROR_INVALID_FUNCTION | ERROR_INVALID_PARAMETER | ERROR_NOT_SUPPORTED));
    if !unsupported {
        return Err(err);
    }

    // Some local Windows filesystems do not implement FileAttributeTagInfo.
    // The legacy handle query is enough for ordinary entries; fail closed for
    // reparse points because it cannot identify a safe tag.
    let legacy = winapi_util::file::information(handle)?;
    let attributes = u32::try_from(legacy.file_attributes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Windows file attributes exceed u32"))?;
    if attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(err);
    }
    Ok(FILE_ATTRIBUTE_TAG_INFO {
        FileAttributes: attributes,
        ReparseTag: 0,
    })
}

#[cfg(windows)]
fn lock_windows_directory_tree(path: &Path, publication_root: &PublicationRoot) -> io::Result<ExistingBaseDirectoryGuard> {
    use windows_sys::Wdk::Storage::FileSystem::FILE_OPEN;

    let relative = publication_root.relative_path(path)?;
    let mut handles = Vec::with_capacity(relative.components().count().saturating_add(1));
    handles.push(publication_root.directory.clone());

    for component in relative.components() {
        let Component::Normal(component) = component else {
            if matches!(component, Component::CurDir) {
                continue;
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Windows guarded path contains an invalid component",
            ));
        };
        let parent = handles
            .last()
            .ok_or_else(|| io::Error::other("Windows directory guard lost its root handle"))?;
        handles.push(open_windows_directory_component(parent, component, FILE_OPEN)?);
    }

    Ok(ExistingBaseDirectoryGuard::new(handles))
}

#[cfg(windows)]
fn open_windows_relative(
    parent: &winapi_util::Handle,
    component: &std::ffi::OsStr,
    desired_access: u32,
    share_access: u32,
    create_disposition: u32,
    create_options: u32,
    file_attributes: u32,
    dont_reparse: bool,
) -> io::Result<winapi_util::Handle> {
    open_windows_relative_with_status(
        parent,
        component,
        &WindowsRelativeOpen {
            desired_access,
            share_access,
            create_disposition,
            create_options,
            file_attributes,
            dont_reparse,
        },
    )
    .map_err(|failure| failure.error)
}

/// `NtCreateFile` arguments for one handle-relative open.
#[cfg(windows)]
struct WindowsRelativeOpen {
    desired_access: u32,
    share_access: u32,
    create_disposition: u32,
    create_options: u32,
    file_attributes: u32,
    dont_reparse: bool,
}

/// A failed relative open that keeps the NTSTATUS, which tells transient
/// states such as a pending delete apart from errors that share its Win32 code.
#[cfg(windows)]
struct WindowsRelativeOpenError {
    status: Option<windows_sys::Win32::Foundation::NTSTATUS>,
    error: io::Error,
}

#[cfg(windows)]
impl From<io::Error> for WindowsRelativeOpenError {
    fn from(error: io::Error) -> Self {
        Self { status: None, error }
    }
}

#[cfg(windows)]
// SAFETY: the object attributes borrow a checked UTF-16 component and live
// parent handle for the duration of the synchronous NtCreateFile call.
#[allow(unsafe_code)]
fn open_windows_relative_with_status(
    parent: &winapi_util::Handle,
    component: &std::ffi::OsStr,
    request: &WindowsRelativeOpen,
) -> std::result::Result<winapi_util::Handle, WindowsRelativeOpenError> {
    let &WindowsRelativeOpen {
        desired_access,
        share_access,
        create_disposition,
        create_options,
        file_attributes,
        dont_reparse,
    } = request;
    use std::{
        mem::size_of,
        os::windows::{ffi::OsStrExt, io::AsRawHandle, io::FromRawHandle},
    };
    use windows_sys::{
        Wdk::{Foundation::OBJECT_ATTRIBUTES, Storage::FileSystem::NtCreateFile},
        Win32::{
            Foundation::{HANDLE, OBJ_CASE_INSENSITIVE, OBJ_DONT_REPARSE, RtlNtStatusToDosError, UNICODE_STRING},
            System::IO::IO_STATUS_BLOCK,
        },
    };

    let mut name = component.encode_wide().collect::<Vec<_>>();
    if name.is_empty() || name.contains(&0) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "relative Windows file name is empty or contains a NUL").into());
    }
    let name_bytes = name
        .len()
        .checked_mul(size_of::<u16>())
        .and_then(|length| u16::try_from(length).ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "relative Windows file name is too long"))?;
    let unicode_name = UNICODE_STRING {
        Length: name_bytes,
        MaximumLength: name_bytes,
        Buffer: name.as_mut_ptr(),
    };
    let object_attributes_length = u32::try_from(size_of::<OBJECT_ATTRIBUTES>())
        .map_err(|_| io::Error::other("Windows object attributes size exceeds u32"))?;
    let object_attributes = OBJECT_ATTRIBUTES {
        Length: object_attributes_length,
        RootDirectory: parent.as_raw_handle(),
        ObjectName: &unicode_name,
        Attributes: OBJ_CASE_INSENSITIVE | if dont_reparse { OBJ_DONT_REPARSE } else { 0 },
        SecurityDescriptor: std::ptr::null(),
        SecurityQualityOfService: std::ptr::null(),
    };
    let mut handle: HANDLE = std::ptr::null_mut();
    let mut io_status = IO_STATUS_BLOCK::default();
    let status = unsafe {
        NtCreateFile(
            &mut handle,
            desired_access,
            &object_attributes,
            &mut io_status,
            std::ptr::null(),
            file_attributes,
            share_access,
            create_disposition,
            create_options,
            std::ptr::null(),
            0,
        )
    };
    if status < 0 {
        let error = match i32::try_from(unsafe { RtlNtStatusToDosError(status) }) {
            Ok(code) => io::Error::from_raw_os_error(code),
            Err(_) => io::Error::other(format!("Windows relative open failed with NTSTATUS {status:#x}")),
        };
        return Err(WindowsRelativeOpenError {
            status: Some(status),
            error,
        });
    }
    if handle.is_null() {
        return Err(io::Error::other("Windows relative open returned an invalid handle").into());
    }

    Ok(unsafe { winapi_util::Handle::from_raw_handle(handle) })
}

#[cfg(windows)]
fn create_windows_superseding_file(parent: &winapi_util::Handle, component: &std::ffi::OsStr) -> io::Result<winapi_util::Handle> {
    use windows_sys::Wdk::Storage::FileSystem::FILE_SUPERSEDE;

    create_windows_owned_file(parent, component, FILE_SUPERSEDE)
}

#[cfg(windows)]
struct WindowsStagedFile {
    writer: winapi_util::Handle,
    publication: winapi_util::Handle,
}

#[cfg(windows)]
fn create_windows_staged_file(parent: &winapi_util::Handle, component: &std::ffi::OsStr) -> io::Result<WindowsStagedFile> {
    use windows_sys::{
        Wdk::Storage::FileSystem::{
            FILE_CREATE, FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT,
        },
        Win32::Storage::FileSystem::{
            DELETE, FILE_ATTRIBUTE_NORMAL, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
            FILE_WRITE_DATA, SYNCHRONIZE,
        },
    };

    // Keep writing and namespace mutation on separate handles. Both handles
    // must share deletion because Windows requires every open source handle to
    // allow deletion before a rename. The random staging name and publication
    // handle retain the exact file identity while excluding other writers.
    let writer = open_windows_relative(
        parent,
        component,
        SYNCHRONIZE | FILE_READ_ATTRIBUTES | FILE_WRITE_DATA,
        FILE_SHARE_READ | FILE_SHARE_DELETE,
        FILE_CREATE,
        FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
        FILE_ATTRIBUTE_NORMAL,
        true,
    )?;
    validate_windows_owned_file(&writer)?;
    let expected_identity = windows_file_identity(&writer)?;
    let publication = open_windows_relative(
        parent,
        component,
        DELETE | SYNCHRONIZE | FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        FILE_OPEN,
        FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
        0,
        false,
    )?;
    validate_windows_owned_file(&publication)?;
    if windows_file_identity(&publication)? != expected_identity {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staged Windows metadata identity changed while publication was prepared",
        ));
    }

    Ok(WindowsStagedFile { writer, publication })
}

#[cfg(windows)]
fn create_windows_owned_file(
    parent: &winapi_util::Handle,
    component: &std::ffi::OsStr,
    create_disposition: u32,
) -> io::Result<winapi_util::Handle> {
    use windows_sys::{
        Wdk::Storage::FileSystem::{FILE_NON_DIRECTORY_FILE, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT},
        Win32::Storage::FileSystem::{
            DELETE, FILE_ATTRIBUTE_NORMAL, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_WRITE_DATA, SYNCHRONIZE,
        },
    };

    // Open relative to the retained parent so the caller's disposition cannot
    // be redirected through a replaced path component or final reparse point.
    let file = open_windows_relative(
        parent,
        component,
        DELETE | SYNCHRONIZE | FILE_READ_ATTRIBUTES | FILE_WRITE_DATA,
        FILE_SHARE_READ,
        create_disposition,
        FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
        FILE_ATTRIBUTE_NORMAL,
        true,
    )?;
    validate_windows_owned_file(&file)?;
    Ok(file)
}

#[cfg(windows)]
fn validate_windows_owned_file(file: &winapi_util::Handle) -> io::Result<()> {
    use windows_sys::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT};

    let info = windows_file_attribute_tag(file)?;
    if info.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "guarded Windows metadata entry is not an ordinary file",
        ));
    }
    if winapi_util::file::information(file)?.number_of_links() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "guarded Windows metadata entry retained an unexpected hard link",
        ));
    }
    Ok(())
}

#[cfg(windows)]
// SAFETY: the disposition buffer has the exact kernel layout and the borrowed
// file handle remains live for the synchronous NtSetInformationFile call.
#[allow(unsafe_code)]
fn set_windows_file_delete_on_close(file: &winapi_util::Handle, delete_file: bool) -> io::Result<()> {
    use std::{mem::size_of, os::windows::io::AsRawHandle};
    use windows_sys::{
        Wdk::Storage::FileSystem::{FILE_DISPOSITION_INFORMATION, FileDispositionInformation, NtSetInformationFile},
        Win32::{Foundation::RtlNtStatusToDosError, System::IO::IO_STATUS_BLOCK},
    };

    let mut disposition = FILE_DISPOSITION_INFORMATION {
        DeleteFile: u8::from(delete_file),
    };
    let length = u32::try_from(size_of::<FILE_DISPOSITION_INFORMATION>())
        .map_err(|_| io::Error::other("Windows file disposition size exceeds u32"))?;
    let mut io_status = IO_STATUS_BLOCK::default();
    let status = unsafe {
        NtSetInformationFile(
            file.as_raw_handle(),
            &mut io_status,
            std::ptr::addr_of_mut!(disposition).cast(),
            length,
            FileDispositionInformation,
        )
    };
    if status >= 0 {
        return Ok(());
    }
    let code = unsafe { RtlNtStatusToDosError(status) };
    match i32::try_from(code) {
        Ok(code) => Err(io::Error::from_raw_os_error(code)),
        Err(_) => Err(io::Error::other(format!("Windows file disposition failed with NTSTATUS {status:#x}"))),
    }
}

#[cfg(windows)]
fn read_windows_relative_file(file_path: &Path, parent_guard: &ExistingBaseDirectoryGuard) -> io::Result<Option<Vec<u8>>> {
    use windows_sys::{
        Wdk::Storage::FileSystem::{FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT},
        Win32::Storage::FileSystem::{
            FILE_READ_ATTRIBUTES, FILE_READ_DATA, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, SYNCHRONIZE,
        },
    };

    let file_name = file_path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "destination metadata must have a file name"))?;
    let identity_anchor = match open_windows_relative(
        parent_guard.last_handle()?,
        file_name,
        SYNCHRONIZE | FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        FILE_OPEN,
        FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
        0,
        false,
    ) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let anchor_info = windows_file_attribute_tag(&identity_anchor)?;
    if !windows_rename_source_is_allowed(anchor_info.FileAttributes, anchor_info.ReparseTag) {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, WINDOWS_RENAME_SOURCE_REPARSE_ERROR));
    }
    let expected_identity = windows_file_identity(&identity_anchor)?;

    // Data Dedup entries must be opened normally for reads. The reparse-point
    // anchor above validates the tag first, and the identity comparison below
    // rejects any final-entry substitution between the two opens.
    let mut file = open_windows_relative(
        parent_guard.last_handle()?,
        file_name,
        SYNCHRONIZE | FILE_READ_ATTRIBUTES | FILE_READ_DATA,
        FILE_SHARE_READ,
        FILE_OPEN,
        FILE_NON_DIRECTORY_FILE | FILE_SYNCHRONOUS_IO_NONALERT,
        0,
        false,
    )?;
    if windows_file_identity(&file)? != expected_identity {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "destination metadata identity changed while it was opened",
        ));
    }
    drop(identity_anchor);

    let file_size = winapi_util::file::information(&file)?.file_size();
    let capacity = usize::try_from(file_size)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "destination metadata size exceeds usize"))?;
    let mut data = Vec::new();
    data.try_reserve_exact(capacity)
        .map_err(|err| io::Error::other(format!("failed to reserve destination metadata buffer: {err}")))?;
    std::io::Read::read_to_end(file.as_file_mut(), &mut data)?;
    Ok(Some(data))
}

#[cfg(any(unix, windows))]
pub(crate) fn lock_conditional_file(lock: &std::fs::File) -> io::Result<()> {
    lock.try_lock().map_err(|error| {
        let error = match error {
            std::fs::TryLockError::WouldBlock => io::Error::from(io::ErrorKind::WouldBlock),
            std::fs::TryLockError::Error(error) => error,
        };
        DiskError::conditional_file_not_committed(error)
    })
}

#[cfg(windows)]
pub(crate) fn compare_and_update_control_file(
    file_path: &Path,
    expected: Option<&[u8]>,
    replacement: Option<&[u8]>,
    sync_metadata: bool,
    publication_root: &PublicationRoot,
    before_publish: impl Fn() -> io::Result<()>,
) -> io::Result<ConditionalFileUpdate> {
    use windows_sys::{
        Wdk::Storage::FileSystem::{
            FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_IF, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT,
        },
        Win32::Storage::FileSystem::{
            DELETE, FILE_ATTRIBUTE_NORMAL, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_WRITE_DATA, SYNCHRONIZE,
        },
    };

    let not_committed = DiskError::conditional_file_not_committed;
    let parent = file_path
        .parent()
        .ok_or_else(|| not_committed(io::Error::new(io::ErrorKind::InvalidInput, "conditional file has no parent")))?;
    let parent_guard = lock_windows_directory_tree(parent, publication_root).map_err(not_committed)?;
    let lock = open_windows_relative(
        parent_guard.last_handle().map_err(not_committed)?,
        std::ffi::OsStr::new(".rustfs-cas.lock"),
        SYNCHRONIZE | FILE_READ_ATTRIBUTES | FILE_WRITE_DATA,
        FILE_SHARE_READ | FILE_SHARE_WRITE,
        FILE_OPEN_IF,
        FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
        FILE_ATTRIBUTE_NORMAL,
        true,
    )
    .map_err(not_committed)?;
    validate_windows_owned_file(&lock).map_err(not_committed)?;
    lock_conditional_file(lock.as_file())?;

    let current = read_windows_relative_file(file_path, &parent_guard)?;
    let matches = match (&current, expected) {
        (None, None) => true,
        (Some(current), Some(expected)) => current.as_slice() == expected,
        _ => false,
    };
    if !matches {
        return Ok(match current {
            None => ConditionalFileUpdate::Missing,
            Some(_) => ConditionalFileUpdate::Mismatch,
        });
    }

    match replacement {
        Some(replacement) => RenameDestinationPathGuard {
            directory: parent.to_path_buf(),
            _directory_guard: parent_guard,
        }
        .write_file_for_path_access_guarded(file_path, replacement, sync_metadata, sync_metadata, before_publish)?,
        None => {
            let file_name = file_path
                .file_name()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "conditional file must have a name"))?;
            let file = open_windows_relative(
                parent_guard.last_handle()?,
                file_name,
                DELETE | SYNCHRONIZE | FILE_READ_ATTRIBUTES,
                FILE_SHARE_READ,
                FILE_OPEN,
                FILE_NON_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
                0,
                true,
            )?;
            validate_windows_owned_file(&file)?;
            before_publish()?;
            set_windows_file_delete_on_close(&file, true)?;
            drop(file);
            if sync_metadata {
                fsync_dir_std(parent)?;
            }
        }
    }

    Ok(ConditionalFileUpdate::Updated)
}

/// How often a directory pin retries a transient delete-access conflict.
/// Six doubling delays from 1 ms wait about 63 ms in total, which outlasts a
/// prune whose thread is preempted while it holds delete access.
#[cfg(windows)]
const WINDOWS_DIRECTORY_PIN_RETRIES: u32 = 6;
#[cfg(windows)]
const WINDOWS_DIRECTORY_PIN_FIRST_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(1);

/// Pin one directory component of a guarded path.
///
/// The handle shares reads and writes but never delete: renaming or removing
/// a directory needs delete access to it, so omitting delete sharing pins its
/// identity. Write sharing must stay granted on every component, ancestors
/// included, because the kernel opens the target parent for write during a
/// rename. A directory pinned here as one object's ancestor is also the
/// publication parent of a nested object (`a/b` holds `a/b/c`), and a
/// read-only share would make that unrelated rename fail with
/// ERROR_SHARING_VIOLATION. Write sharing does not unpin an ancestor: a
/// pinned ancestor always contains its pinned child, and NTFS sets a
/// name-surrogate reparse point only on an empty directory.
///
/// Excluding delete also means the open fails while another handle holds
/// delete access. Pruning an empty prefix directory takes that access only
/// briefly: `RemoveDirectoryW` opens the directory for delete and closes it
/// again, whether or not the directory turns out to be empty. A sharing
/// violation or a pending delete is therefore retried a bounded number of
/// times. After a removal finishes, the retry sees the directory as missing
/// and follows `create_disposition`, so `FILE_OPEN` still reports it missing
/// and `FILE_OPEN_IF` creates it again.
#[cfg(windows)]
fn open_windows_directory_component(
    parent: &WindowsDirectoryHandle,
    component: &std::ffi::OsStr,
    create_disposition: u32,
) -> io::Result<WindowsDirectoryHandle> {
    use windows_sys::{
        Wdk::Storage::FileSystem::{FILE_DIRECTORY_FILE, FILE_OPEN_REPARSE_POINT},
        Win32::{
            Foundation::{STATUS_DELETE_PENDING, STATUS_SHARING_VIOLATION},
            Storage::FileSystem::{
                FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE,
                FILE_TRAVERSE,
            },
        },
    };

    let request = WindowsRelativeOpen {
        desired_access: FILE_TRAVERSE | FILE_READ_ATTRIBUTES,
        share_access: FILE_SHARE_READ | FILE_SHARE_WRITE,
        create_disposition,
        create_options: FILE_DIRECTORY_FILE | FILE_OPEN_REPARSE_POINT,
        file_attributes: FILE_ATTRIBUTE_DIRECTORY,
        dont_reparse: true,
    };
    let mut retry_delay = WINDOWS_DIRECTORY_PIN_FIRST_RETRY_DELAY;
    let mut retries = 0;
    let anchor = loop {
        match open_windows_relative_with_status(&parent.handle, component, &request) {
            Ok(anchor) => break anchor,
            Err(WindowsRelativeOpenError {
                status: Some(STATUS_SHARING_VIOLATION | STATUS_DELETE_PENDING),
                ..
            }) if retries < WINDOWS_DIRECTORY_PIN_RETRIES => {
                #[cfg(test)]
                prepare_rename_test_hooks::run_before_component_retry(component);
                std::thread::sleep(retry_delay);
                retry_delay = retry_delay.saturating_mul(2);
                retries += 1;
            }
            Err(failure) => return Err(failure.error),
        }
    };
    let info = windows_file_attribute_tag(&anchor)?;
    if info.FileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0 {
        return Err(io::Error::from(io::ErrorKind::NotADirectory));
    }
    if info.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT == 0 {
        return Ok(WindowsDirectoryHandle {
            handle: Arc::new(anchor),
        });
    }
    Err(io::Error::new(
        io::ErrorKind::PermissionDenied,
        "guarded Windows path contains a reparse point below its publication root",
    ))
}

#[cfg(windows)]
const WINDOWS_RENAME_SOURCE_REPARSE_ERROR: &str = "rename source must be an ordinary file or a Windows data-dedup entry";

#[cfg(windows)]
fn open_windows_rename_source(
    src_file_path: &Path,
    source_parent_guard: &ExistingBaseDirectoryGuard,
) -> io::Result<winapi_util::Handle> {
    use windows_sys::{
        Wdk::Storage::FileSystem::{FILE_OPEN, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT},
        Win32::Storage::FileSystem::{DELETE, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, SYNCHRONIZE},
    };

    let src_name = src_file_path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename source must have a file name"))?;
    // The parent tree is already pinned and reparse-free. Open the final entry
    // itself so an approved Data Dedup reparse point can be tag-validated below.
    let source = open_windows_relative(
        source_parent_guard.last_handle()?,
        src_name,
        DELETE | SYNCHRONIZE | FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ,
        FILE_OPEN,
        FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
        0,
        false,
    )?;
    let source_info = windows_file_attribute_tag(&source)?;
    if !windows_rename_source_is_allowed(source_info.FileAttributes, source_info.ReparseTag) {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, WINDOWS_RENAME_SOURCE_REPARSE_ERROR));
    }
    Ok(source)
}

#[cfg(windows)]
fn open_windows_rename_source_identity(
    src_file_path: &Path,
    source_parent_guard: &ExistingBaseDirectoryGuard,
) -> io::Result<(winapi_util::Handle, (u64, [u8; 16]))> {
    use windows_sys::{
        Wdk::Storage::FileSystem::{FILE_OPEN, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT},
        Win32::Storage::FileSystem::{FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, SYNCHRONIZE},
    };

    let src_name = src_file_path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "rename source must have a file name"))?;
    // Match the rename handle: bypass final-entry reparse processing, then
    // admit only ordinary files or the Data Dedup tag below.
    let source = open_windows_relative(
        source_parent_guard.last_handle()?,
        src_name,
        SYNCHRONIZE | FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        FILE_OPEN,
        FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
        0,
        false,
    )?;
    let source_info = windows_file_attribute_tag(&source)?;
    if !windows_rename_source_is_allowed(source_info.FileAttributes, source_info.ReparseTag) {
        return Err(io::Error::new(io::ErrorKind::PermissionDenied, WINDOWS_RENAME_SOURCE_REPARSE_ERROR));
    }
    let identity = windows_file_identity(&source)?;
    Ok((source, identity))
}

#[cfg(windows)]
// SAFETY: FILE_ID_INFO is an initialized fixed-size output buffer and the
// borrowed handle remains live for the synchronous query.
#[allow(unsafe_code)]
fn windows_file_identity(handle: &winapi_util::Handle) -> io::Result<(u64, [u8; 16])> {
    use std::{mem::size_of, os::windows::io::AsRawHandle};
    use windows_sys::Win32::{
        Foundation::{ERROR_INVALID_FUNCTION, ERROR_INVALID_PARAMETER, ERROR_NOT_SUPPORTED},
        Storage::FileSystem::{FILE_ID_INFO, FileIdInfo, GetFileInformationByHandleEx},
    };

    let mut identity = FILE_ID_INFO::default();
    let identity_size = u32::try_from(size_of::<FILE_ID_INFO>())
        .map_err(|_| io::Error::other("Windows file identity information size exceeds u32"))?;
    let queried = unsafe {
        GetFileInformationByHandleEx(handle.as_raw_handle(), FileIdInfo, std::ptr::addr_of_mut!(identity).cast(), identity_size)
    };
    if queried != 0 {
        if windows_file_id_is_available(&identity.FileId.Identifier) {
            return Ok((identity.VolumeSerialNumber, identity.FileId.Identifier));
        }
        return windows_legacy_file_identity(handle);
    }

    let err = io::Error::last_os_error();
    let unsupported = err
        .raw_os_error()
        .and_then(|code| u32::try_from(code).ok())
        .is_some_and(|code| matches!(code, ERROR_INVALID_FUNCTION | ERROR_INVALID_PARAMETER | ERROR_NOT_SUPPORTED));
    if !unsupported {
        return Err(err);
    }

    windows_legacy_file_identity(handle)
}

#[cfg(windows)]
fn windows_legacy_file_identity(handle: &winapi_util::Handle) -> io::Result<(u64, [u8; 16])> {
    use std::mem::size_of;

    // FileIdInfo is unavailable on a few older local filesystems. Keep the
    // source identity pinned by its live anchor handle and compare the legacy
    // volume/file index instead of silently disabling the check.
    let information = winapi_util::file::information(handle)?;
    let legacy_file_id = information.file_index().to_ne_bytes();
    if !windows_file_id_is_available(&legacy_file_id) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Windows filesystem did not provide a stable 64-bit file identity",
        ));
    }
    let mut file_id = [0; 16];
    file_id[..size_of::<u64>()].copy_from_slice(&legacy_file_id);
    Ok((information.volume_serial_number(), file_id))
}

#[cfg(windows)]
fn windows_file_id_is_available(file_id: &[u8]) -> bool {
    file_id.iter().any(|byte| *byte != 0) && file_id.iter().any(|byte| *byte != u8::MAX)
}

#[cfg(windows)]
fn windows_rename_source_is_allowed(attributes: u32, reparse_tag: u32) -> bool {
    use windows_sys::Win32::{Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT, System::SystemServices::IO_REPARSE_TAG_DEDUP};

    attributes & FILE_ATTRIBUTE_REPARSE_POINT == 0 || reparse_tag == IO_REPARSE_TAG_DEDUP
}

pub(crate) fn existing_base_directory_suffix<'a>(dir_path: &'a Path, base_dir: &Path) -> io::Result<&'a Path> {
    #[cfg(target_os = "linux")]
    {
        let relative = rustfs_utils::path::unix_normalized_path_strip_prefix(dir_path, base_dir).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "rename destination must remain below its base directory")
        })?;
        if linux_relative_path_has_invalid_component(relative) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "rename destination contains an invalid path component",
            ));
        }
        Ok(relative)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let relative = dir_path.strip_prefix(base_dir).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "rename destination must remain below its base directory")
        })?;
        for component in relative.components() {
            if !matches!(component, Component::Normal(_) | Component::CurDir) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "rename destination contains an invalid path component",
                ));
            }
        }

        Ok(relative)
    }
}

/// Missing state never downgrades surviving native control records to legacy.
/// Inspect only this pinned upload root; parts and proof trees are not traversed.
#[cfg(test)]
pub(crate) fn multipart_source_has_native_controls(source: &Path, base: &Path, root: &PublicationRoot) -> io::Result<bool> {
    let pin = match pin_multipart_source_directory(source, base, root) {
        Ok(pin) => pin,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    multipart_source_has_native_controls_in_pinned(source, &pin)
}

pub(crate) fn multipart_source_has_native_controls_in_pinned(
    source: &Path,
    _pin: &ExistingBaseDirectoryGuard,
) -> io::Result<bool> {
    let mut entries = std::fs::read_dir(source)?;
    for _ in 0..READ_DIR_PROBE_RAW_LIMIT {
        let Some(entry) = entries.next() else {
            return Ok(false);
        };
        let entry = entry?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "multipart control inventory has an unknown name"))?;
        if name.get(..5).is_some_and(|prefix| prefix.eq_ignore_ascii_case(".mpu-")) {
            return Ok(true);
        }
        let kind = entry.file_type()?;
        if !kind.is_file() && !kind.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "multipart control inventory has an unsupported entry",
            ));
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "multipart control inventory exceeded its bounded probe",
    ))
}

#[cfg(test)]
mod multipart_orphan_control_probe_tests {
    use super::*;

    #[test]
    fn missing_state_control_probe_is_root_only_and_recognizes_every_reserved_family() {
        let temporary = tempfile::tempdir().expect("temporary native root");
        let base = temporary.path().canonicalize().expect("canonical test root");
        let root = PublicationRoot::new(&base).expect("pinned test root");
        let source = base.join("upload");
        assert!(!multipart_source_has_native_controls(&source, &base, &root).expect("missing source"));
        std::fs::create_dir(&source).expect("source root");
        std::fs::write(source.join(".abort-authority"), b"legacy authority").expect("legacy input");
        let data = source.join("data");
        std::fs::create_dir(&data).expect("data directory");
        std::fs::write(data.join(".mpu-record-nested"), []).expect("nested data stays unvisited");
        assert!(!multipart_source_has_native_controls(&source, &base, &root).expect("legacy root"));
        for name in [
            ".mpu-completions",
            ".mpu-recovery",
            ".mpu-prepared-owned",
            ".MPU-record-owned",
        ] {
            let path = source.join(name);
            std::fs::write(&path, []).expect("orphan native record");
            assert!(multipart_source_has_native_controls(&source, &base, &root).expect("native presence"));
            std::fs::remove_file(path).expect("remove probe input");
        }
    }

    #[test]
    fn missing_state_control_probe_never_classifies_an_exhausted_inventory_as_legacy() {
        let temporary = tempfile::tempdir().expect("temporary native root");
        let base = temporary.path().canonicalize().expect("canonical test root");
        let root = PublicationRoot::new(&base).expect("pinned test root");
        let source = base.join("upload");
        std::fs::create_dir(&source).expect("source root");
        for index in 0..=READ_DIR_PROBE_RAW_LIMIT {
            std::fs::write(source.join(format!("entry-{index}")), []).expect("bounded inventory input");
        }
        assert_eq!(
            multipart_source_has_native_controls(&source, &base, &root)
                .expect_err("unknown inventory retains bytes")
                .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[cfg(unix)]
    #[test]
    fn missing_state_control_probe_rejects_alias_roots_and_unsupported_entries() {
        let temporary = tempfile::tempdir().expect("temporary native root");
        let base = temporary.path().canonicalize().expect("canonical test root");
        let root = PublicationRoot::new(&base).expect("pinned test root");
        let source = base.join("upload");
        std::fs::create_dir(&source).expect("source root");
        let alias = base.join("alias");
        std::os::unix::fs::symlink(&source, &alias).expect("alias input");
        assert!(multipart_source_has_native_controls(&alias, &base, &root).is_err());
        std::os::unix::fs::symlink(base.join("absent"), source.join("unknown")).expect("unsupported input");
        assert!(multipart_source_has_native_controls(&source, &base, &root).is_err());
    }
}

/// Pin an existing MPU tree without creating any missing source directory.
pub(crate) fn pin_multipart_source_directory(
    directory: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<ExistingBaseDirectoryGuard> {
    #[cfg(unix)]
    {
        open_existing_directory_below_base_std(directory, base, publication_root)
    }
    #[cfg(windows)]
    {
        let _ = base;
        lock_windows_directory_tree(directory, publication_root)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (directory, base, publication_root);
        Err(io::Error::new(io::ErrorKind::Unsupported, "native MPU metadata is unsupported"))
    }
}

fn same_parent_commit_guard(
    parent: &Path,
    create_base: Option<&Path>,
    base: &Path,
    publication_root: &PublicationRoot,
    directory_guard: Option<&RenameCommitGuard>,
    #[cfg(unix)] leaf_fd: Option<std::os::fd::OwnedFd>,
) -> io::Result<RenameCommitGuard> {
    #[cfg(target_os = "linux")]
    let same_dir = if let Some(directory_guard) = directory_guard.filter(|g| g.directories.source_path == parent) {
        let dir = directory_guard.directories.ensure_source_eager()?;
        Some((directory_guard.directories.root.clone(), dir.clone_shared()))
    } else if let Some(fd) = leaf_fd {
        existing_base_directory_suffix(parent, base)?;
        Some((publication_root.clone(), LinuxCommitDirectory::new(std::fs::File::from(fd))?))
    } else if let Some(staging_base) = create_base {
        existing_base_directory_suffix(parent, base)?;
        let file = match publication_root.open_directory(parent) {
            Ok(dir) => dir,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                let mut parents = mkdir_all_below_existing_base_std(parent, staging_base, publication_root)?;
                std::fs::File::from(parents.pop().ok_or_else(|| io::Error::other("missing directory guard"))?)
            }
            Err(err) => return Err(err),
        };
        Some((publication_root.clone(), LinuxCommitDirectory::new(file)?))
    } else {
        None
    };
    #[cfg(target_os = "linux")]
    if let Some((root, dir)) = same_dir {
        let source_dir = dir.clone_shared();
        return Ok(RenameCommitGuard {
            directories: Arc::new(LinuxCommitDirectories {
                root,
                source_path: parent.to_path_buf(),
                destination_path: parent.to_path_buf(),
                source: std::sync::OnceLock::from(source_dir),
                destination: std::sync::OnceLock::from(dir),
                destination_ancestors: std::sync::OnceLock::new(),
                destination_base: base.to_path_buf(),
            }),
        });
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    let _ = leaf_fd;
    #[cfg(not(target_os = "linux"))]
    {
        if let Some(staging_base) = create_base {
            let _ = mkdir_all_below_existing_base_std(parent, staging_base, publication_root)?;
        }
        let _ = directory_guard;
    }
    prepare_rename_commit_guard(parent, parent, base, publication_root)
}

/// A small control record always gets its own inode and an atomic replacement.
/// The caller owns the upload SourceRW and keeps its namespace lease alive.
pub(crate) fn replace_multipart_source_metadata(
    path: &Path,
    bytes: &[u8],
    base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<()> {
    replace_multipart_source_metadata_inner(
        path,
        bytes,
        None,
        base,
        publication_root,
        None,
        #[cfg(unix)]
        None,
    )
}

pub(crate) fn replace_multipart_source_metadata_creating_parent(
    path: &Path,
    bytes: &[u8],
    create_base: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<()> {
    replace_multipart_source_metadata_inner(
        path,
        bytes,
        Some(create_base),
        base,
        publication_root,
        None,
        #[cfg(unix)]
        None,
    )
}

pub(crate) fn replace_multipart_source_metadata_with_leaf_fd(
    path: &Path,
    bytes: &[u8],
    base: &Path,
    publication_root: &PublicationRoot,
    #[cfg(unix)] leaf_fd: Option<std::os::fd::OwnedFd>,
) -> io::Result<()> {
    replace_multipart_source_metadata_inner(
        path,
        bytes,
        None,
        base,
        publication_root,
        None,
        #[cfg(unix)]
        leaf_fd,
    )
}

pub(crate) fn replace_multipart_source_metadata_with_guard(
    path: &Path,
    bytes: &[u8],
    base: &Path,
    publication_root: &PublicationRoot,
    directory_guard: Option<&RenameCommitGuard>,
) -> io::Result<()> {
    replace_multipart_source_metadata_inner(
        path,
        bytes,
        None,
        base,
        publication_root,
        directory_guard,
        #[cfg(unix)]
        None,
    )
}

#[cfg(target_os = "macos")]
fn replace_multipart_source_metadata_macos_at(
    parent: &Path,
    parent_fd: &std::os::fd::OwnedFd,
    staged_path: &Path,
    staged_name: &str,
    dst_path: &Path,
    dst_name: &std::ffi::OsStr,
    bytes: &[u8],
) -> io::Result<()> {
    use rustix::fs::{AtFlags, Mode, OFlags, fstat, openat, renameat, statat, unlinkat};
    use std::os::fd::AsFd;

    record_native_publication(dst_path);
    #[cfg(test)]
    multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Create, dst_path)?;
    let mut file = std::fs::File::from(
        openat(
            parent_fd,
            staged_name,
            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o666),
        )
        .map_err(io::Error::from)?,
    );
    let mut own_staged = true;
    let write_and_rename = (|| -> io::Result<()> {
        #[cfg(test)]
        multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Write, dst_path)?;
        std::io::Write::write_all(&mut file, bytes)?;
        #[cfg(test)]
        multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::FileSync, dst_path)?;
        #[cfg(test)]
        {
            *PREPARED_METADATA_SYNCS.lock().entry(dst_path.to_path_buf()).or_default() += 1;
        }
        {
            let _sync = StageTimer::new(true, "disk_prepared_metadata_fdatasync");
            file.sync_data()?;
        }
        let expected = fstat(&file).map_err(io::Error::from)?;
        drop(file);
        #[cfg(test)]
        multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Rename, dst_path)?;
        #[cfg(any(test, feature = "test-util"))]
        prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::PreparedRename, dst_path);
        let current = match statat(parent_fd, staged_name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(err) => {
                own_staged = false;
                return Err(io::Error::from(err));
            }
        };
        if current.st_dev != expected.st_dev || current.st_ino != expected.st_ino {
            own_staged = false;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "rename source identity changed while publication was prepared",
            ));
        }
        let _listing_ticket = super::dir_listing_cache::DirMutationTicket::begin([staged_path, dst_path]);
        let rename_started = rustfs_io_metrics::put_stage_timer();
        let rename_res = renameat(parent_fd, staged_name, parent_fd, dst_name).map_err(io::Error::from);
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_RENAME_SYSCALL,
            rename_started,
        );
        rename_res
    })();
    if let Err(err) = write_and_rename {
        if own_staged {
            let _ = unlinkat(parent_fd, staged_name, AtFlags::empty());
        }
        return Err(err);
    }
    #[cfg(test)]
    fsync_dir_recorder::record_limited(parent);
    let parent_file = std::fs::File::from(parent_fd.as_fd().try_clone_to_owned()?);
    fsync_directory_handle_std(parent, Some(&parent_file))
}

fn replace_multipart_source_metadata_inner(
    path: &Path,
    bytes: &[u8],
    create_base: Option<&Path>,
    base: &Path,
    publication_root: &PublicationRoot,
    directory_guard: Option<&RenameCommitGuard>,
    #[cfg(unix)] leaf_fd: Option<std::os::fd::OwnedFd>,
) -> io::Result<()> {
    let parent = path.parent().ok_or_else(|| io::Error::other("MPU record has no parent"))?;
    #[cfg(not(target_os = "linux"))]
    let pinned = if create_base.is_none() {
        Some(pin_multipart_source_directory(parent, base, publication_root)?)
    } else {
        None
    };
    let staged_name = format!(".mpu-record-{}", uuid::Uuid::new_v4());
    let staged = parent.join(&staged_name);
    #[cfg(target_os = "macos")]
    if staged.as_os_str().len() > MACOS_PATH_LIMIT {
        let _ = (directory_guard, leaf_fd);
        let dst_name = path
            .file_name()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "MPU record has no file name"))?;
        let created_guard = if let Some(staging_base) = create_base {
            existing_base_directory_suffix(parent, base)?;
            Some(mkdir_all_below_existing_base_std(parent, staging_base, publication_root)?)
        } else {
            None
        };
        let parent_guard = created_guard
            .as_ref()
            .or(pinned.as_ref())
            .ok_or_else(|| io::Error::other("missing MPU record parent directory guard"))?;
        let parent_fd = parent_guard
            .last()
            .ok_or_else(|| io::Error::other("missing MPU record parent directory handle"))?;
        return replace_multipart_source_metadata_macos_at(parent, parent_fd, &staged, &staged_name, path, dst_name, bytes);
    }
    #[cfg(not(target_os = "linux"))]
    let _pinned = pinned;
    let guard = same_parent_commit_guard(
        parent,
        create_base,
        base,
        publication_root,
        directory_guard,
        #[cfg(unix)]
        leaf_fd,
    )?;
    let mut prepared = create_prepared_rename_source_with_commit_guard(&staged, path, &guard)?;
    prepared.write_all(bytes, true)?;
    rename_prepared_source_on_thread(prepared, &staged, path, base, publication_root, &guard).map_err(io::Error::other)?;
    fsync_commit_directory_limited_std(parent, &guard)
}

/// Used only by native source closure. Both parents, physical ownership and the
/// caller's exact-state precondition survive through rename and both barriers.
pub(crate) fn rename_multipart_source_owned_std(
    source: &Path,
    destination: &Path,
    base: &Path,
    root: &PublicationRoot,
    precondition: impl Fn() -> io::Result<()>,
) -> io::Result<()> {
    let source_parent = source
        .parent()
        .ok_or_else(|| io::Error::other("closed source parent missing"))?;
    let destination_parent = destination
        .parent()
        .ok_or_else(|| io::Error::other("closed destination parent missing"))?;
    let guard = prepare_rename_commit_guard(source_parent, destination_parent, base, root)?;
    #[cfg(all(test, not(windows)))]
    prepared_publication_test_hooks::run_rename_destination(source, destination);
    precondition()?;
    #[cfg(unix)]
    let pinned_source = {
        use rustix::fs::{Mode, OFlags, openat};
        use std::os::unix::fs::MetadataExt;
        let parents = open_existing_directory_below_base_std(source_parent, base, root)?;
        let parent = parents
            .last()
            .ok_or_else(|| io::Error::other("closed source directory unpinned"))?;
        let file = std::fs::File::from(openat(
            parent,
            source
                .file_name()
                .ok_or_else(|| io::Error::other("closed source leaf missing"))?,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let metadata = file.metadata()?;
        PreparedRenameSource {
            path: source.to_path_buf(),
            #[cfg(test)]
            test_destination: destination.to_path_buf(),
            source: file,
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    };
    #[cfg(target_os = "linux")]
    {
        guard.directories.prepare_destination()?;
        #[cfg(all(any(test, feature = "test-util"), not(windows)))]
        {
            prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, source);
            prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, destination);
        }
        precondition()?;
        guard.directories.rename(source, destination, Some(&pinned_source))?;
        let source_dir = guard.directories.ensure_source_eager()?;
        fsync_directory_handle_std(source_parent, Some(&source_dir.file))?;
        fsync_commit_directory_limited_std(destination_parent, &guard)?;
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = &guard;
        let source_guard = pin_multipart_source_directory(source_parent, base, root)?;
        // The prepared Windows source holds DELETE access and shares only
        // read, so the precondition's own opens of that entry (or, for a
        // directory, of its guarded tree) would fail with a sharing violation.
        // Check it first under a non-exclusive identity anchor, then require
        // the exclusive handle to name the same file.
        #[cfg(windows)]
        let (_source_identity_anchor, expected_source_identity) = {
            let anchor = open_windows_rename_source_identity(source, &source_guard)?;
            precondition()?;
            anchor
        };
        let preparation = prepare_rename_with_retry(source, destination, base, root)?;
        #[cfg(windows)]
        if windows_file_identity(&preparation.source)? != expected_source_identity {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "rename source identity changed after its precondition",
            ));
        }
        #[cfg(all(any(test, feature = "test-util"), not(windows)))]
        {
            prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, source);
            prepared_publication_test_hooks::run(prepared_publication_test_hooks::Stage::Rename, destination);
        }
        #[cfg(not(windows))]
        precondition()?;
        #[cfg(unix)]
        validate_prepared_rename_source(&pinned_source, source)?;
        rename_prepared(source, destination, &preparation)?;
        #[cfg(unix)]
        {
            let source_file = std::fs::File::from(
                source_guard
                    .last()
                    .ok_or_else(|| io::Error::other("closed source parent unpinned"))?
                    .try_clone()?,
            );
            let destination_file = std::fs::File::from(
                preparation
                    .parent_guard
                    .as_ref()
                    .and_then(|g| g.last())
                    .ok_or_else(|| io::Error::other("closed destination parent unpinned"))?
                    .try_clone()?,
            );
            fsync_directory_handle_std(source_parent, Some(&source_file))?;
            fsync_directory_handle_std(destination_parent, Some(&destination_file))?;
        }
        #[cfg(not(unix))]
        {
            let _ = (source_guard, guard);
            fsync_dir_std(source_parent)?;
            fsync_dir_std(destination_parent)?;
        }
    }
    Ok(())
}

/// Retire the canonical head once; a retry validates the immutable retired
/// inode by streaming its recorded length and digest, including large proxies.
pub(crate) fn retire_multipart_source_head_std(
    source: &Path,
    destination: &Path,
    base: &Path,
    root: &PublicationRoot,
    length: u64,
    sha256: [u8; 32],
) -> io::Result<()> {
    let observed = |path: &Path| match observe_multipart_source_metadata(path, base, root, length) {
        Ok(actual) if actual == (length, sha256) => Ok(true),
        Ok(_) => Err(io::Error::new(io::ErrorKind::InvalidData, "retired source identity changed")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    };
    let source_exists = observed(source)?;
    let destination_exists = observed(destination)?;
    if destination_exists {
        if source_exists {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, "source head exists beside retired receipt"));
        }
        let parent = source
            .parent()
            .ok_or_else(|| io::Error::other("retired source parent missing"))?;
        let _pin = pin_multipart_source_directory(parent, base, root)?;
        return fsync_dir_std(parent);
    }
    if !source_exists {
        return Err(io::Error::new(io::ErrorKind::NotFound, "retired source bytes missing"));
    }
    rename_multipart_source_owned_std(source, destination, base, root, || {
        if !observed(source)? || observed(destination)? {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, "source retirement compare failed"));
        }
        Ok(())
    })
}

/// Persist only the fixed native owner/round directory chain below an
/// already-existing upload. Existing immutable records repair a prior failed
/// barrier too; no per-part tree walk or source reconstruction is involved.
pub(crate) fn sync_multipart_owned_record_parents(
    source: &Path,
    record_parent: &Path,
    include_leaf: bool,
    base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<()> {
    sync_multipart_owned_record_parents_options(source, record_parent, include_leaf, true, base, publication_root, None)
}

pub(crate) fn sync_multipart_owned_record_parents_options(
    source: &Path,
    record_parent: &Path,
    include_leaf: bool,
    sync_source_root: bool,
    base: &Path,
    publication_root: &PublicationRoot,
    #[cfg_attr(not(unix), allow(unused_mut, unused_variables))] mut pinned_parents: Option<ExistingBaseDirectoryGuard>,
) -> io::Result<()> {
    let relative = record_parent
        .strip_prefix(source)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "native record escaped source"))?;
    let depth = relative.components().count();
    if depth > 2
        || relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid native record parent depth"));
    }
    if depth == 0 && !include_leaf {
        return Ok(());
    }
    let mut directory = if include_leaf {
        record_parent
    } else {
        record_parent
            .parent()
            .ok_or_else(|| io::Error::other("native record has no parent"))?
    };
    for _ in 0..=2 {
        if !directory.starts_with(source) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "native record barrier escaped source"));
        }
        if directory == source && !sync_source_root {
            return Ok(());
        }
        #[cfg(unix)]
        if let Some(fd) = pinned_parents.as_mut().and_then(Vec::pop) {
            let opened = std::fs::File::from(fd);
            fsync_directory_handle_std(directory, Some(&opened))?;
        } else {
            let mut pinned = pin_multipart_source_directory(directory, base, publication_root)?;
            let opened = std::fs::File::from(pinned.pop().ok_or_else(|| io::Error::other("empty native directory guard"))?);
            fsync_directory_handle_std(directory, Some(&opened))?;
        }
        #[cfg(not(unix))]
        {
            let _pinned = pin_multipart_source_directory(directory, base, publication_root)?;
            fsync_dir_std(directory)?;
        }
        if directory == source {
            return Ok(());
        }
        directory = directory
            .parent()
            .ok_or_else(|| io::Error::other("native record parent disappeared"))?;
    }
    Err(io::Error::new(io::ErrorKind::InvalidInput, "native record barrier depth exceeded"))
}

/// Install a complete proxy without truncating the original head, retaining
/// this exact open inode for the following source-head -> target publication.
pub(crate) fn install_multipart_prepared_head(
    mut prepared: PreparedRenameSource,
    canonical_head: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
    directory_guard: Option<&RenameCommitGuard>,
) -> io::Result<PreparedRenameSource> {
    let original_path = prepared.path.clone();
    let parent = canonical_head
        .parent()
        .ok_or_else(|| io::Error::other("MPU head has no parent"))?;
    if original_path.parent() != Some(parent) || original_path == canonical_head {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "MPU proxy must be a private sibling"));
    }
    #[cfg(not(target_os = "linux"))]
    let _pinned = pin_multipart_source_directory(parent, base, publication_root)?;
    let guard = same_parent_commit_guard(
        parent,
        None,
        base,
        publication_root,
        directory_guard,
        #[cfg(unix)]
        None,
    )?;
    rename_prepared_source_std(&prepared, &original_path, canonical_head, base, publication_root, &guard)?;
    prepared.path = canonical_head.to_path_buf();
    fsync_commit_directory_limited_std(parent, &guard)?;
    Ok(prepared)
}

/// Observe an owned prepared metadata inode with constant buffer memory. The
/// maximum comes from its durable native length receipt, not a caller vector.
pub(crate) fn observe_multipart_source_metadata(
    path: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
    maximum_length: u64,
) -> io::Result<(u64, [u8; 32])> {
    use sha2::{Digest, Sha256};
    #[cfg(unix)]
    let mut file = open_anchored_metadata(path, publication_root)?;
    #[cfg(windows)]
    let mut opened = {
        use windows_sys::{
            Wdk::Storage::FileSystem::{FILE_OPEN, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT},
            Win32::Storage::FileSystem::{FILE_READ_ATTRIBUTES, FILE_READ_DATA, FILE_SHARE_READ, SYNCHRONIZE},
        };
        let parent = path.parent().ok_or_else(|| io::Error::other("metadata has no parent"))?;
        let guard = prepare_rename_commit_guard(parent, parent, base, publication_root)?;
        open_windows_relative(
            guard.source_parent_guard.last_handle()?,
            path.file_name().ok_or_else(|| io::Error::other("metadata has no name"))?,
            SYNCHRONIZE | FILE_READ_ATTRIBUTES | FILE_READ_DATA,
            FILE_SHARE_READ,
            FILE_OPEN,
            FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
            0,
            true,
        )?
    };
    #[cfg(windows)]
    let mut file = opened.as_file_mut();
    #[cfg(not(any(unix, windows)))]
    return Err(io::Error::new(io::ErrorKind::Unsupported, "native multipart observation is unsupported"));
    #[cfg(any(unix, windows))]
    {
        let _ = base;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() > maximum_length {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "metadata length exceeds its owned receipt"));
        }
        let mut buffer = [0u8; 64 * 1024];
        let mut digest = Sha256::new();
        let mut count = 0u64;
        loop {
            let n = std::io::Read::read(&mut file, &mut buffer)?;
            if n == 0 {
                break;
            }
            count = count
                .checked_add(n as u64)
                .ok_or_else(|| io::Error::other("metadata length overflow"))?;
            if count > metadata.len() {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "metadata changed during observation"));
            }
            digest.update(&buffer[..n]);
        }
        if count != metadata.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "metadata changed during observation"));
        }
        Ok((count, digest.finalize().into()))
    }
}

/// Read the upload head without following a substituted source entry.
pub(crate) fn read_multipart_source_metadata(
    path: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<Vec<u8>> {
    read_multipart_metadata(path, base, publication_root, Some(16 * 1024 * 1024))
}

pub(crate) fn read_multipart_source_metadata_in_pinned(
    pinned: &ExistingBaseDirectoryGuard,
    parent: &Path,
    name: &std::ffi::OsStr,
    base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<Vec<u8>> {
    #[cfg(test)]
    multipart_source_syscall_failures::check(multipart_source_syscall_failures::Stage::Read, &parent.join(name))?;
    read_multipart_metadata_in_pinned(pinned, parent, name, base, publication_root, Some(16 * 1024 * 1024))
}

/// Target FI histories have no source-control size limit. Keep the same
/// pinned-parent and no-follow checks when inspecting every referenced DD.
pub(crate) fn read_multipart_reclaim_target_metadata(
    path: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<Vec<u8>> {
    read_multipart_metadata(path, base, publication_root, None)
}

fn read_multipart_metadata_bytes(
    mut reader: impl std::io::Read,
    size_hint: Option<u64>,
    maximum: Option<u64>,
) -> io::Result<Vec<u8>> {
    if let (Some(len), Some(maximum)) = (size_hint, maximum)
        && len > maximum
    {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart metadata exceeds its size limit"));
    }
    let cap = size_hint
        .and_then(|len| usize::try_from(len).ok())
        .map_or(0, |len| len.saturating_add(1));
    let mut bytes = Vec::with_capacity(cap);
    match (size_hint, maximum) {
        (Some(len), _) => {
            std::io::Read::read_to_end(&mut reader.take(len), &mut bytes)?;
        }
        (None, Some(maximum)) => {
            std::io::Read::read_to_end(&mut reader.take(maximum.saturating_add(1)), &mut bytes)?;
            if bytes.len() as u64 > maximum {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart metadata exceeds its size limit"));
            }
        }
        (None, None) => {
            std::io::Read::read_to_end(&mut reader, &mut bytes)?;
        }
    }
    Ok(bytes)
}

fn read_multipart_metadata_in_pinned(
    pinned: &ExistingBaseDirectoryGuard,
    parent: &Path,
    name: &std::ffi::OsStr,
    base: &Path,
    publication_root: &PublicationRoot,
    maximum: Option<u64>,
) -> io::Result<Vec<u8>> {
    #[cfg(unix)]
    {
        use rustix::fs::{Mode, OFlags, openat};
        let _ = (parent, base, publication_root);
        let directory = pinned
            .last()
            .ok_or_else(|| io::Error::other("missing multipart source directory"))?;
        let mut file = std::fs::File::from(openat(
            directory,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart metadata is not a regular file"));
        }
        read_multipart_metadata_bytes(&mut file, Some(metadata.len()), maximum)
    }
    #[cfg(not(unix))]
    {
        let _ = pinned;
        read_multipart_metadata(&parent.join(name), base, publication_root, maximum)
    }
}

pub(crate) fn read_and_sync_multipart_target_metadata(
    directory: &Path,
    name: &std::ffi::OsStr,
    base: &Path,
    publication_root: &PublicationRoot,
    validate: impl FnOnce(&[u8]) -> io::Result<()>,
) -> io::Result<()> {
    #[cfg(unix)]
    {
        use rustix::fs::{Mode, OFlags, openat};
        let mut pinned = pin_multipart_source_directory(directory, base, publication_root)?;
        let dir_fd = pinned
            .last()
            .ok_or_else(|| io::Error::other("missing multipart target directory"))?;
        let mut file =
            std::fs::File::from(openat(dir_fd, name, OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC, Mode::empty())?);
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart metadata is not a regular file"));
        }
        let bytes = read_multipart_metadata_bytes(&mut file, Some(metadata.len()), None)?;
        validate(&bytes)?;
        file.sync_data()?;
        let opened = std::fs::File::from(pinned.pop().ok_or_else(|| io::Error::other("empty target directory guard"))?);
        fsync_directory_handle_std(directory, Some(&opened))
    }
    #[cfg(not(unix))]
    {
        let _pinned = pin_multipart_source_directory(directory, base, publication_root)?;
        let file = directory.join(name);
        let bytes = read_multipart_metadata(&file, base, publication_root, None)?;
        validate(&bytes)?;
        sync_file(&file)?;
        fsync_dir_std(directory)
    }
}

fn read_multipart_metadata(
    path: &Path,
    base: &Path,
    publication_root: &PublicationRoot,
    maximum: Option<u64>,
) -> io::Result<Vec<u8>> {
    #[cfg(target_os = "linux")]
    {
        let parent = path
            .parent()
            .ok_or_else(|| io::Error::other("multipart metadata has no parent"))?;
        let name = path
            .file_name()
            .ok_or_else(|| io::Error::other("multipart metadata has no name"))?;
        if name.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "multipart metadata has no name"));
        }
        existing_base_directory_suffix(parent, base)?;
        let mut file = publication_root.open_readonly(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart metadata is not a regular file"));
        }
        read_multipart_metadata_bytes(&mut file, Some(metadata.len()), maximum)
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        let parent = path
            .parent()
            .ok_or_else(|| io::Error::other("multipart metadata has no parent"))?;
        let name = path
            .file_name()
            .ok_or_else(|| io::Error::other("multipart metadata has no name"))?;
        let guards = open_existing_directory_below_base_std(parent, base, publication_root)?;
        read_multipart_metadata_in_pinned(&guards, parent, name, base, publication_root, maximum)
    }
    #[cfg(windows)]
    {
        use windows_sys::{
            Wdk::Storage::FileSystem::{FILE_OPEN, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT},
            Win32::Storage::FileSystem::{
                FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_READ_DATA, FILE_SHARE_READ,
                SYNCHRONIZE,
            },
        };
        let parent = path
            .parent()
            .ok_or_else(|| io::Error::other("multipart metadata has no parent"))?;
        // A read must not recreate a retired upload: pin the existing parent
        // instead of taking the write-side guard, which creates missing parents.
        existing_base_directory_suffix(parent, base)?;
        let guard = pin_multipart_source_directory(parent, base, publication_root)?;
        let name = path
            .file_name()
            .ok_or_else(|| io::Error::other("multipart metadata has no name"))?;
        let mut file = open_windows_relative(
            guard.last_handle()?,
            name,
            SYNCHRONIZE | FILE_READ_ATTRIBUTES | FILE_READ_DATA,
            FILE_SHARE_READ,
            FILE_OPEN,
            FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
            0,
            true,
        )?;
        if windows_file_attribute_tag(&file)?.FileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart metadata is not a regular file"));
        }
        read_multipart_metadata_bytes(file.as_file_mut(), None, maximum)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (path, base, publication_root, maximum);
        Err(io::Error::new(io::ErrorKind::Unsupported, "multipart source preservation is unsupported"))
    }
}

/// Link immutable shard files into a unique private completion attempt.
/// Both parent trees stay pinned through the complete batch; a source inode
/// substitution is rejected before the staged entry can be used for publication.
pub(crate) fn hardlink_multipart_source_files(
    source: &Path,
    destination: &Path,
    names: &[String],
    base: &Path,
    publication_root: &PublicationRoot,
    sync_directory: bool,
    cancelled: &dyn Fn() -> bool,
) -> io::Result<()> {
    if names.iter().any(|name| {
        let mut components = Path::new(name).components();
        !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some()
    }) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "multipart shard name must be one path component",
        ));
    }
    #[cfg(unix)]
    {
        use rustix::fs::{AtFlags, FileType, linkat, statat, unlinkat};
        #[cfg(test)]
        let source_path = source.to_path_buf();
        #[cfg(test)]
        let destination_path = destination.to_path_buf();
        let sources = open_existing_directory_below_base_std(source, base, publication_root)?;
        let destinations = mkdir_all_below_existing_base_std(destination, base, publication_root)?;
        let source = sources
            .last()
            .ok_or_else(|| io::Error::other("missing multipart source directory"))?;
        let destination = destinations
            .last()
            .ok_or_else(|| io::Error::other("missing multipart attempt directory"))?;
        #[cfg(test)]
        prepared_publication_test_hooks::run_hardlink_destination(&source_path, &destination_path);
        for name in names {
            if cancelled() {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "multipart staging cancelled"));
            }
            let expected = statat(source, name.as_str(), AtFlags::SYMLINK_NOFOLLOW)?;
            let expected_type = FileType::from_raw_mode(expected.st_mode);
            if expected_type.is_symlink() {
                return Err(io::Error::from_raw_os_error(libc::ELOOP));
            }
            if !expected_type.is_file() {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart shard is not a regular file"));
            }
            linkat(source, name.as_str(), destination, name.as_str(), AtFlags::empty())?;
            let actual = statat(destination, name.as_str(), AtFlags::SYMLINK_NOFOLLOW)?;
            if !FileType::from_raw_mode(actual.st_mode).is_file()
                || actual.st_dev != expected.st_dev
                || actual.st_ino != expected.st_ino
                || actual.st_size != expected.st_size
                || actual.st_mtime != expected.st_mtime
            {
                let _ = unlinkat(destination, name.as_str(), AtFlags::empty());
                return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart shard changed during staging"));
            }
        }
        if sync_directory {
            #[cfg(test)]
            {
                fsync_dir_recorder::record(&destination_path);
                if let Some(kind) = fsync_dir_recorder::take_failure(&destination_path) {
                    return Err(io::Error::from(kind));
                }
            }
            rustix::fs::fsync(destination)?;
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        use windows_sys::{
            Wdk::Storage::FileSystem::{FILE_OPEN, FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT},
            Win32::Storage::FileSystem::{
                FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE, FILE_SHARE_READ,
                FILE_SHARE_WRITE, SYNCHRONIZE,
            },
        };
        let _destination_guard = mkdir_all_below_existing_base_std(destination, base, publication_root)?;
        let guard = prepare_rename_commit_guard(source, destination, base, publication_root)?;
        for name in names {
            if cancelled() {
                return Err(io::Error::new(io::ErrorKind::Interrupted, "multipart staging cancelled"));
            }
            let original = open_windows_relative(
                guard.source_parent_guard.last_handle()?,
                name.as_ref(),
                SYNCHRONIZE | FILE_READ_ATTRIBUTES,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                FILE_OPEN,
                FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
                0,
                true,
            )?;
            let attributes = windows_file_attribute_tag(&original)?.FileAttributes;
            if attributes & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_DIRECTORY) != 0 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart shard is not a regular file"));
            }
            let expected = windows_file_identity(&original)?;
            let linked_path = destination.join(name);
            std::fs::hard_link(source.join(name), &linked_path)?;
            let (linked, actual) = open_windows_rename_source_identity(&linked_path, &guard.destination_parent_guard)?;
            drop(linked);
            if actual != expected {
                let _ = std::fs::remove_file(&linked_path);
                return Err(io::Error::new(io::ErrorKind::InvalidData, "multipart shard changed during staging"));
            }
        }
        if sync_directory {
            fsync_dir_std(destination)?;
        }
        Ok(())
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (source, destination, names, base, publication_root, sync_directory, cancelled);
        Err(io::Error::new(io::ErrorKind::Unsupported, "multipart source preservation is unsupported"))
    }
}

#[cfg(test)]
mod multipart_source_preservation_tests {
    use super::*;

    fn fixture() -> (tempfile::TempDir, PublicationRoot, PathBuf, PathBuf) {
        let root = tempfile::tempdir().expect("temporary publication root");
        let source = root.path().join("upload/data");
        let destination = root.path().join("tmp/attempt/new-data");
        std::fs::create_dir_all(&source).expect("source directory");
        std::fs::write(source.join("part.1"), b"immutable shard").expect("source shard");
        std::fs::write(source.join("part.1.proof"), b"integrity proof").expect("source proof");
        let publication = PublicationRoot::new(root.path()).expect("pinned publication root");
        (root, publication, source, destination)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn multipart_payload_guard_pins_distinct_sources_and_the_same_destination() {
        let (_root, publication, _source, _destination) = fixture();
        let root = publication.io_path();
        let canonical = root.join("multipart/upload");
        let temporary = root.join("tmp/attempt");
        let bucket = root.join("bucket");
        let target = bucket.join("object");
        for directory in [&canonical, &temporary, &target] {
            std::fs::create_dir_all(directory).expect("two-source guard directories");
        }
        let payload = temporary.join("payload");
        std::fs::create_dir(&payload).expect("private payload DD");
        std::fs::write(payload.join("part.1"), b"native selected shard").expect("private payload shard");
        let head = canonical.join("xl.meta");
        let destination = target.join("xl.meta");
        let metadata_guard =
            prepare_rename_commit_guard(&canonical, &target, &bucket, &publication).expect("canonical metadata guard");
        let lease = acquire_namespace_mutation_lease(&target).await;
        let payload_guard = multipart_payload_commit_guard(&metadata_guard, &temporary, &publication, lease.clone())
            .await
            .expect("distinct pinned payload source");
        assert!(
            Arc::ptr_eq(
                &metadata_guard
                    .directories
                    .prepare_destination()
                    .expect("metadata target")
                    .file,
                &payload_guard.directories.prepare_destination().expect("payload target").file
            ),
            "both publications must retain the exact same target FD"
        );
        assert_ne!(metadata_guard.directories.source_path, payload_guard.directories.source_path);
        let mut prepared = create_prepared_rename_source_with_commit_guard(&head, &destination, &metadata_guard)
            .expect("canonical prepared metadata");
        prepared
            .write_all(b"prepared native metadata", true)
            .expect("durable canonical metadata");
        rename_all_with_commit_guard(&payload, target.join("payload"), &bucket, &publication, &payload_guard, lease.clone())
            .await
            .expect("payload rename uses private TMP parent FD");
        assert!(head.exists(), "payload publication must not consume the canonical head");
        rename_all_with_prepared_source(prepared, &head, &destination, &bucket, &publication, &metadata_guard, lease)
            .await
            .expect("metadata rename keeps its canonical parent FD");
        assert!(!head.exists());
        assert_eq!(std::fs::read(&destination).expect("published metadata"), b"prepared native metadata");
        assert_eq!(
            std::fs::read(target.join("payload/part.1")).expect("published selected shard"),
            b"native selected shard"
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_multipart_payload_guard_publishes_distinct_source_into_metadata_target() {
        // Build paths from the configured root: the resolved handle path may
        // be verbatim, where `/` in a joined key is not a separator.
        let (root, publication, _source, _destination) = fixture();
        let root = root.path();
        let canonical = root.join("multipart/upload");
        let temporary = root.join("tmp/attempt");
        let bucket = root.join("bucket");
        let target = bucket.join("object");
        for directory in [&canonical, &temporary, &target] {
            std::fs::create_dir_all(directory).expect("two-source guard directories");
        }
        let payload = temporary.join("payload");
        std::fs::create_dir(&payload).expect("private payload DD");
        std::fs::write(payload.join("part.1"), b"native selected shard").expect("private payload shard");
        let head = canonical.join("xl.meta");
        let destination = target.join("xl.meta");
        let metadata_guard =
            prepare_rename_commit_guard(&canonical, &target, &bucket, &publication).expect("canonical metadata guard");
        let lease = acquire_namespace_mutation_lease(&target).await;
        assert!(
            rename_all_with_commit_guard(&payload, target.join("payload"), &bucket, &publication, &metadata_guard, lease.clone())
                .await
                .is_err(),
            "the metadata guard does not pin the private payload parent"
        );
        assert!(
            payload.join("part.1").exists(),
            "a rejected payload rename must leave its source in place"
        );
        let payload_guard = multipart_payload_commit_guard(&metadata_guard, &temporary, &publication, lease.clone())
            .await
            .expect("distinct pinned payload source");
        let mut prepared = create_prepared_rename_source_with_commit_guard(&head, &destination, &metadata_guard)
            .expect("canonical prepared metadata");
        prepared
            .write_all(b"prepared native metadata", true)
            .expect("durable canonical metadata");
        rename_all_with_commit_guard(&payload, target.join("payload"), &bucket, &publication, &payload_guard, lease.clone())
            .await
            .expect("payload rename uses its own pinned TMP parent");
        assert!(head.exists(), "payload publication must not consume the canonical head");
        rename_all_with_prepared_source(prepared, &head, &destination, &bucket, &publication, &metadata_guard, lease)
            .await
            .expect("metadata rename keeps its canonical parent");
        assert!(!head.exists());
        assert_eq!(std::fs::read(&destination).expect("published metadata"), b"prepared native metadata");
        assert_eq!(
            std::fs::read(target.join("payload/part.1")).expect("published selected shard"),
            b"native selected shard"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn multipart_payload_guard_rejects_replaced_private_source_or_shared_destination() {
        for replace_source in [false, true] {
            let (_root, publication, _source, _destination) = fixture();
            let root = publication.io_path();
            let canonical = root.join("multipart/upload");
            let temporary = root.join("tmp/attempt");
            let bucket = root.join("bucket");
            let target = bucket.join("object");
            for directory in [&canonical, &temporary, &target] {
                std::fs::create_dir_all(directory).expect("guard replacement directories");
            }
            let payload = temporary.join("payload");
            std::fs::create_dir(&payload).expect("private payload DD");
            std::fs::write(payload.join("part.1"), b"retained selected shard").expect("private payload shard");
            let head = canonical.join("xl.meta");
            std::fs::write(&head, b"unconsumed canonical head").expect("canonical head");
            let metadata_guard =
                prepare_rename_commit_guard(&canonical, &target, &bucket, &publication).expect("canonical metadata guard");
            let lease = acquire_namespace_mutation_lease(&target).await;
            let payload_guard = multipart_payload_commit_guard(&metadata_guard, &temporary, &publication, lease.clone())
                .await
                .expect("pin payload and shared target");
            let replaced = if replace_source { &temporary } else { &target };
            let moved = replaced.with_extension("detached");
            std::fs::rename(replaced, &moved).expect("replace actual guarded parent");
            std::fs::create_dir(replaced).expect("new pathname identity");
            let result =
                rename_all_with_commit_guard(&payload, target.join("payload"), &bucket, &publication, &payload_guard, lease)
                    .await;
            assert!(
                matches!(result, Err(DiskError::FileCorrupt)),
                "changed source/target identity must reject before rename: {result:?}"
            );
            assert_eq!(
                std::fs::read(&head).expect("canonical head after rejection"),
                b"unconsumed canonical head"
            );
            let retained = if replace_source {
                moved.join("payload/part.1")
            } else {
                payload.join("part.1")
            };
            assert_eq!(
                std::fs::read(retained).expect("rejected publication retains selected data"),
                b"retained selected shard"
            );
            assert!(!target.join("payload").exists());
        }
    }

    #[test]
    fn multipart_owned_record_parent_barriers_repair_an_existing_record_after_failure() {
        let (_root, publication, _source, _destination) = fixture();
        let source = publication.path().join("upload");
        let control = source.join(".mpu-completions");
        let owner = control.join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&owner).expect("owned metadata directory fixture");
        let record = owner.join("original.xl.meta");
        std::fs::write(&record, b"immutable independent original FI").expect("original metadata fixture");
        fsync_dir_recorder::set_failure(&control, io::ErrorKind::Other);
        let error = sync_multipart_owned_record_parents(&source, &owner, true, publication.path(), &publication)
            .expect_err("ancestor barrier failure must reach the owner");
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(
            !fsync_dir_recorder::was_fsynced(&source),
            "failed intermediate barrier must stop before source ACK barrier"
        );
        sync_multipart_owned_record_parents(&source, &owner, true, publication.path(), &publication)
            .expect("an existing immutable record retries every required parent barrier");
        assert!(fsync_dir_recorder::was_fsynced(&owner));
        assert!(fsync_dir_recorder::was_fsynced(&control));
        assert!(fsync_dir_recorder::was_fsynced(&source));
        assert_eq!(
            std::fs::read(&record).expect("record retained after failed barrier"),
            b"immutable independent original FI"
        );
    }

    #[test]
    fn multipart_owned_record_parent_barriers_reject_depth_and_source_escape() {
        let (_root, publication, _source, _destination) = fixture();
        let source = publication.path().join("upload");
        for parent in [
            source.join(".mpu-recovery/round/unexpected"),
            publication.path().join("outside"),
        ] {
            let error = sync_multipart_owned_record_parents(&source, &parent, true, publication.path(), &publication)
                .expect_err("only fixed owner/round ancestry is admitted");
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(!parent.exists(), "barriers cannot create a source or arbitrary parent");
        }
    }

    #[test]
    fn multipart_source_staging_links_payload_and_proof_without_consuming_source() {
        let (root, publication, source, destination) = fixture();
        hardlink_multipart_source_files(
            &source,
            &destination,
            &["part.1".into(), "part.1.proof".into()],
            root.path(),
            &publication,
            true,
            &|| false,
        )
        .expect("immutable shard batch should link and sync");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(
                std::fs::metadata(source.join("part.1")).expect("source inode").ino(),
                std::fs::metadata(destination.join("part.1")).expect("private inode").ino()
            );
        }
        assert_eq!(
            std::fs::read(destination.join("part.1.proof")).expect("private proof"),
            b"integrity proof"
        );
        std::fs::remove_dir_all(&destination).expect("failed attempt cleanup");
        assert_eq!(
            std::fs::read(source.join("part.1")).expect("authoritative source must remain"),
            b"immutable shard"
        );
        assert_eq!(
            std::fs::read(source.join("part.1.proof")).expect("authoritative proof must remain"),
            b"integrity proof"
        );
    }

    #[test]
    fn multipart_source_staging_rejects_path_escape_and_cancelled_batch() {
        let (root, publication, source, destination) = fixture();
        let escaped = hardlink_multipart_source_files(
            &source,
            &destination,
            &["../part.1".into()],
            root.path(),
            &publication,
            false,
            &|| false,
        )
        .expect_err("shard names must not escape their pinned directory");
        assert_eq!(escaped.kind(), io::ErrorKind::InvalidInput);
        let cancelled =
            hardlink_multipart_source_files(&source, &destination, &["part.1".into()], root.path(), &publication, false, &|| {
                true
            })
            .expect_err("cancelled batches must not create links");
        assert_eq!(cancelled.kind(), io::ErrorKind::Interrupted);
        assert!(!destination.join("part.1").exists());
        assert_eq!(
            std::fs::read(source.join("part.1")).expect("source after cancellation"),
            b"immutable shard"
        );
    }

    #[cfg(unix)]
    #[test]
    fn multipart_source_staging_rejects_symlink_shard_and_source_ancestor() {
        let (root, publication, source, destination) = fixture();
        std::os::unix::fs::symlink(source.join("part.1"), source.join("part.2")).expect("source symlink fixture");
        assert!(
            hardlink_multipart_source_files(&source, &destination, &["part.2".into()], root.path(), &publication, false, &|| {
                false
            })
            .is_err()
        );
        let alias = root.path().join("source-alias");
        std::os::unix::fs::symlink(&source, &alias).expect("source ancestor symlink fixture");
        assert!(
            hardlink_multipart_source_files(&alias, &destination, &["part.1".into()], root.path(), &publication, false, &|| {
                false
            })
            .is_err()
        );
        assert!(!destination.join("part.1").exists());
        assert_eq!(
            std::fs::read(source.join("part.1")).expect("source after rejected links"),
            b"immutable shard"
        );
    }

    #[cfg(unix)]
    #[test]
    fn multipart_source_staging_metadata_reader_rejects_symlink() {
        let (root, publication, source, _) = fixture();
        let metadata = source.join("xl.meta");
        std::os::unix::fs::symlink(source.join("part.1"), &metadata).expect("source metadata symlink fixture");
        assert!(read_multipart_source_metadata(&metadata, root.path(), &publication).is_err());
        assert_eq!(
            std::fs::read(source.join("part.1")).expect("symlink target remains unchanged"),
            b"immutable shard"
        );
    }

    #[test]
    fn multipart_source_staging_metadata_reader_bounds_allocation() {
        let (root, publication, source, _) = fixture();
        let metadata = source.join("xl.meta");
        let file = std::fs::File::create(&metadata).expect("oversized metadata fixture");
        file.set_len(16 * 1024 * 1024 + 1).expect("sparse oversized metadata fixture");
        let error = read_multipart_source_metadata(&metadata, root.path(), &publication)
            .expect_err("oversized metadata must be rejected");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            std::fs::metadata(&metadata).expect("source metadata remains present").len(),
            16 * 1024 * 1024 + 1
        );
    }
}

pub(crate) fn mkdir_all_below_existing_base_std(
    dir_path: &Path,
    base_dir: &Path,
    publication_root: &PublicationRoot,
) -> io::Result<ExistingBaseDirectoryGuard> {
    record_native_publication(dir_path);
    // Every directory created here gains an entry in its parent.
    let _listing_ticket = super::dir_listing_cache::DirMutationTicket::begin([dir_path]);
    let relative = existing_base_directory_suffix(dir_path, base_dir)?;

    #[cfg(unix)]
    {
        use rustix::fs::{Mode, OFlags, mkdirat, openat};
        use rustix::io::Errno;

        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mode = Mode::RWXU | Mode::RWXG | Mode::RWXO;
        #[cfg(target_os = "linux")]
        let base = publication_root.open_directory(base_dir)?.into();
        #[cfg(not(target_os = "linux"))]
        let base = {
            // The configured endpoint is trusted; every component beneath it
            // must remain an existing non-symlink directory, even when the
            // caller supplies a deep base rather than the volume root.
            let base_relative = existing_base_directory_suffix(base_dir, publication_root.path())?;
            let root_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
            let mut base = rustix::fs::open(publication_root.path(), root_flags, Mode::empty()).map_err(io::Error::from)?;
            for component in base_relative.components() {
                if matches!(component, Component::CurDir) {
                    continue;
                }
                let Component::Normal(component) = component else {
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid existing base component"));
                };
                base = openat(&base, Path::new(component), flags, Mode::empty()).map_err(io::Error::from)?;
            }
            base
        };
        let mut parents = vec![base];

        #[cfg(test)]
        let mut walked_path = base_dir.to_path_buf();
        for component in relative.components() {
            let Component::Normal(component) = component else {
                continue;
            };
            let parent = parents
                .last()
                .expect("base directory guard should contain the base directory");
            match mkdirat(parent, component, mode) {
                Ok(()) => {}
                Err(Errno::EXIST) => {}
                Err(err) => return Err(err.into()),
            }
            parents.push(openat(parent, component, flags, Mode::empty()).map_err(io::Error::from)?);
            #[cfg(test)]
            {
                walked_path.push(component);
                prepare_rename_test_hooks::run_after_component_opened(&walked_path);
            }
        }

        Ok(parents)
    }

    #[cfg(windows)]
    {
        use windows_sys::Wdk::Storage::FileSystem::{FILE_OPEN, FILE_OPEN_IF};

        let base_relative = publication_root.relative_path(base_dir)?;
        let capacity = base_relative
            .components()
            .count()
            .saturating_add(relative.components().count())
            .saturating_add(1);
        let mut handles = Vec::with_capacity(capacity);
        handles.push(publication_root.directory.clone());
        let mut guard = ExistingBaseDirectoryGuard::new(handles);
        let components = base_relative
            .components()
            .map(|component| (component, FILE_OPEN))
            .chain(relative.components().map(|component| (component, FILE_OPEN_IF)))
            .filter(|(component, _)| !matches!(component, Component::CurDir));
        for (component, disposition) in components {
            let Component::Normal(component) = component else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "rename base directory contains an invalid path component",
                ));
            };
            let parent = guard
                .handles
                .last()
                .ok_or_else(|| io::Error::other("Windows publication root guard is empty"))?;
            // Every component, including the final parent the kernel opens
            // for write during a relative rename, shares writes from its first
            // open; see `open_windows_directory_component`.
            let child = open_windows_directory_component(parent, component, disposition)?;
            guard.handles.push(child);
        }
        // The hook observes the window right after the final component opened.
        #[cfg(test)]
        if guard.handles.len() > 1 {
            prepare_rename_test_hooks::run_after_component_opened(dir_path);
        }

        Ok(guard)
    }

    #[cfg(all(not(unix), not(windows)))]
    {
        let _ = (relative, publication_root);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "safe recursive directory creation is unavailable on this platform",
        ))
    }
}

fn warn_reliable_rename_failure(src_file_path: &Path, dst_file_path: &Path, base_dir: &Path, err: &io::Error) {
    warn!(
        "reliable_rename failed. src_file_path: {:?}, dst_file_path: {:?}, base_dir: {:?}, err: {:?}",
        src_file_path, dst_file_path, base_dir, err
    );
}

/// Whether a failed `rename` in [`reliable_rename_inner`] should be retried.
///
/// Only the first failure is retried, and `NotFound` is never retried: the
/// stable parent guard cannot recreate a missing source or base directory, so
/// a second attempt is guaranteed to fail identically. This spares speculative
/// cleanup renames (e.g. `move_to_trash` on an already-removed tmp path) a
/// pointless second syscall. This predicate is shared by the `rename_data`
/// commit path via `rename_all`, so any relaxation here must keep genuine
/// transient errors retryable. The *preparation* phase deliberately uses
/// [`should_retry_prepare`] instead — see there for why `NotFound` is
/// recoverable while the destination parent chain is still being built.
fn should_retry_rename(err: &io::Error, attempt: usize) -> bool {
    attempt == 0 && err.kind() != io::ErrorKind::NotFound
}

/// How many times rename preparation may retry a `NotFound`.
///
/// A pruning walk (`LocalDisk::delete_file`) removes empty ancestors
/// monotonically upward and stops at the volume root, so it can invalidate
/// each component *below* the base at most once. One attempt per such
/// component therefore outlasts a pruning walk, and concurrent walks only
/// steal an attempt by making that same upward progress. A destination whose
/// parent *is* the base gets a budget of zero, keeping `NotFound` immediately
/// terminal for speculative cleanup renames.
#[cfg(any(windows, test))]
fn prepare_prune_budget(dst_file_path: &Path, base_dir: &Path) -> usize {
    dst_file_path
        .parent()
        .map(|parent| parent_prune_budget(parent, base_dir))
        .unwrap_or(0)
}

fn parent_prune_budget(parent: &Path, base_dir: &Path) -> usize {
    parent
        .strip_prefix(base_dir)
        .ok()
        .map(|relative| relative.components().count())
        .unwrap_or(0)
}

/// Whether a failed rename *preparation* attempt (building the destination
/// parent chain) should be retried.
///
/// Unlike [`should_retry_rename`], `NotFound` is recoverable here: a concurrent
/// delete prunes now-empty parent directories, so it can unlink an intermediate
/// destination component between this walk opening a directory and creating the
/// next child inside it, which a handle-relative `mkdirat`/`openat` reports as
/// `NotFound`. Each retry rebuilds the whole chain from the base directory,
/// which no walk below it can remove; `prune_budget` bounds how far a pruner
/// can push the walk back. A genuinely missing base directory fails identically
/// on every attempt — the base is only ever opened, never created — so the
/// missing-base contract holds at the cost of a few extra syscalls on an
/// already-failing path.
fn should_retry_prepare(err: &io::Error, attempt: usize, prune_budget: usize) -> bool {
    if err.kind() == io::ErrorKind::NotFound {
        attempt < prune_budget
    } else {
        attempt == 0
    }
}

pub async fn reliable_mkdir_all(path: impl AsRef<Path>, base_dir: impl AsRef<Path>) -> io::Result<()> {
    let mut i = 0;

    let mut base_dir = base_dir.as_ref();
    loop {
        if let Err(e) = os_mkdir_all(path.as_ref(), base_dir).await {
            if e.kind() == io::ErrorKind::NotFound && i == 0 {
                i += 1;

                if let Some(base_parent) = base_dir.parent()
                    && let Some(c) = base_parent.components().next()
                    && c != Component::RootDir
                {
                    base_dir = base_parent
                }
                continue;
            }

            return Err(e);
        }

        break;
    }

    Ok(())
}

/// Create a directory and all its parent components if they are missing.
/// Without recursion support, fall back to create_dir_all
/// This function will not create directories under base_dir.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn os_mkdir_all(dir_path: impl AsRef<Path>, base_dir: impl AsRef<Path>) -> io::Result<()> {
    let dir_path = dir_path.as_ref();
    let base_dir = base_dir.as_ref();
    if !base_dir.as_os_str().is_empty() && base_dir.starts_with(dir_path) {
        return Ok(());
    }

    if let Err(err) = super::fs::make_dir_all(dir_path).await
        && err.kind() != io::ErrorKind::AlreadyExists
    {
        return Err(err);
    }

    Ok(())
}

/// Whether an [`io::Error`] means "the directory is not empty".
///
/// POSIX lets `rmdir`/`rename` report a non-empty directory as either
/// `ENOTEMPTY` or `EEXIST`. Linux uses `ENOTEMPTY` (which Rust surfaces as
/// [`io::ErrorKind::DirectoryNotEmpty`]); illumos/Solaris return `EEXIST`
/// (errno 17), which Rust surfaces as [`io::ErrorKind::AlreadyExists`] and
/// which the `DirectoryNotEmpty` kind therefore never catches. Matching only on
/// the kind silently misclassifies the Solaris case as a hard failure, so
/// callers that must treat a still-populated directory as benign (deleting the
/// object metadata while a rollback-staging dir remains, non-force
/// `DeleteBucket` on a populated bucket) have to test the raw errno as well.
/// Mirrors MinIO's `isSysErrNotEmpty`.
pub fn is_dir_not_empty_error(err: &io::Error) -> bool {
    // Linux/Windows: ENOTEMPTY / ERROR_DIR_NOT_EMPTY -> DirectoryNotEmpty.
    if err.kind() == io::ErrorKind::DirectoryNotEmpty {
        return true;
    }
    // illumos/Solaris report a non-empty `rmdir`/`rename` as EEXIST (errno 17),
    // which Rust surfaces as `AlreadyExists` (so the `DirectoryNotEmpty` kind
    // never catches it). Confirm against the raw errno directly so the
    // classification holds regardless of how the platform std maps it.
    #[cfg(unix)]
    if matches!(err.raw_os_error(), Some(libc::ENOTEMPTY) | Some(libc::EEXIST)) {
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_metrics::CapturingRecorder;
    use std::sync::Mutex;
    use std::time::Duration;
    use tempfile::tempdir;
    use tracing_subscriber::fmt::MakeWriter;

    #[tokio::test]
    async fn cancelled_metadata_handover_keeps_lease_until_all_records_are_durable() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Handover {
            path: PathBuf,
            transaction: uuid::Uuid,
            gate: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
            completed: AtomicUsize,
        }

        impl LoggedDeleteHandover for Handover {
            fn path(&self) -> &Path {
                &self.path
            }

            fn transaction(&self) -> uuid::Uuid {
                self.transaction
            }

            fn validate_observation(&self, _: bool) -> io::Result<()> {
                Ok(())
            }

            fn handover(&self) -> io::Result<()> {
                if let Some((entered, release)) = self.gate.lock().expect("handover gate").take() {
                    let _ = entered.send(());
                    let _ = release.blocking_recv();
                }
                self.completed.fetch_add(1, Ordering::Release);
                Ok(())
            }
        }

        let root = tempdir().expect("drive");
        let queue = register_disk_blocking_queue(root.path(), root.path());
        let path = root.path().join("bucket/key");
        let lock = lookup_metadata_mutation_lock(&path);
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let first = Arc::new(Handover {
            path: path.clone(),
            transaction: uuid::Uuid::new_v4(),
            gate: Mutex::new(Some((entered_tx, release_rx))),
            completed: AtomicUsize::new(0),
        });
        register_logged_delete(&lock, first.clone());
        drop(
            acquire_metadata_mutation_lease_allowing(&lock, None, Some(first.transaction))
                .await
                .expect("the delete can acquire its own lease"),
        );
        assert_eq!(first.completed.load(Ordering::Acquire), 0, "the delete can continue its own transaction");
        let second = Arc::new(Handover {
            path,
            transaction: uuid::Uuid::new_v4(),
            gate: Mutex::new(None),
            completed: AtomicUsize::new(0),
        });
        register_logged_delete(&lock, second.clone());

        let owner = Arc::new(());
        let weak_owner = Arc::downgrade(&owner);
        let waiting_lock = lock.clone();
        let waiting = tokio::spawn(async move { acquire_metadata_mutation_lease_with_lock(&waiting_lock, Some(owner)).await });
        tokio::time::timeout(Duration::from_secs(10), entered_rx)
            .await
            .expect("the blocking handover started")
            .expect("receive handover entry");
        waiting.abort();
        assert!(matches!(waiting.await, Err(err) if err.is_cancelled()));
        assert!(
            Arc::clone(&lock.0.gate).try_lock_owned().is_err(),
            "another mutation cannot overtake a detached handover"
        );
        assert!(weak_owner.upgrade().is_some(), "the worker retains the caller's parent owner");
        assert_eq!(logged_deletes(&lock, None).len(), 2, "pending records survive cancellation");
        release_tx.send(()).expect("release handover");
        let next = tokio::time::timeout(Duration::from_secs(10), acquire_metadata_mutation_lease_with_lock(&lock, None))
            .await
            .expect("the next mutation can acquire the lease after both handovers")
            .expect("both handovers succeeded");
        assert_eq!(first.completed.load(Ordering::Acquire), 1);
        assert_eq!(second.completed.load(Ordering::Acquire), 1);
        assert!(logged_deletes(&lock, None).is_empty());
        drop(lock);
        let same_key = lookup_metadata_mutation_lock(&root.path().join("bucket/key"));
        assert!(
            Arc::clone(&same_key.0.gate).try_lock_owned().is_err(),
            "an active lease keeps the same entry in the weak registry"
        );
        drop((next, queue));
    }

    #[tokio::test]
    async fn failed_metadata_handover_retains_tag_and_blocks_later_mutations() {
        struct FailingHandover {
            path: PathBuf,
            transaction: uuid::Uuid,
        }

        impl LoggedDeleteHandover for FailingHandover {
            fn path(&self) -> &Path {
                &self.path
            }

            fn transaction(&self) -> uuid::Uuid {
                self.transaction
            }

            fn validate_observation(&self, _: bool) -> io::Result<()> {
                Ok(())
            }

            fn handover(&self) -> io::Result<()> {
                Err(io::Error::from(io::ErrorKind::StorageFull))
            }
        }

        let root = tempdir().expect("drive");
        let path = root.path().join("bucket/key");
        let lock = lookup_metadata_mutation_lock(&path);
        let transaction = uuid::Uuid::new_v4();
        register_logged_delete(
            &lock,
            Arc::new(FailingHandover {
                path: path.clone(),
                transaction,
            }),
        );

        for _ in 0..2 {
            let result = acquire_metadata_mutation_lease(&path, None).await;
            assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::StorageFull));
            assert_eq!(logged_deletes(&lock, None).len(), 1, "handover tag must survive failure");
        }

        let other = root.path().join("bucket/other");
        assert!(acquire_metadata_mutation_lease(&other, None).await.is_ok());
    }

    #[tokio::test]
    async fn rename_staging_leases_are_ordered_and_deduplicated() {
        let root = tempdir().expect("namespace fixture");
        let early = root.path().join("a");
        let late = root.path().join("b");
        let blocker = acquire_namespace_mutation_lease_with_owner(&late, None).await;
        let first_root = root.path().to_path_buf();
        let first_early = early.clone();
        let first_late = late.clone();
        let first = tokio::spawn(async move {
            drop(
                acquire_rename_data_mutation_lease_with_owner(&first_root, "bucket", &first_late, Some(&first_early), None).await,
            );
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            while disk_namespace_mutation_lock(&early).try_lock_owned().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("source must acquire the earlier key before waiting for destination");
        let second_root = root.path().to_path_buf();
        let second_early = early.clone();
        let second_late = late.clone();
        let second = tokio::spawn(async move {
            drop(
                acquire_rename_data_mutation_lease_with_owner(&second_root, "bucket", &second_early, Some(&second_late), None)
                    .await,
            );
        });
        drop(blocker);
        tokio::time::timeout(Duration::from_secs(10), async {
            first.await.expect("first publication");
            second.await.expect("reverse publication");
        })
        .await
        .expect("reverse source/destination order must not deadlock");
        drop(
            tokio::time::timeout(
                Duration::from_secs(10),
                acquire_rename_data_mutation_lease_with_owner(root.path(), "bucket", &early, Some(&early), None),
            )
            .await
            .expect("identical source and destination key must be acquired once"),
        );
    }

    #[test]
    fn fsync_groups_do_not_mix_cleanup_and_foreground_workers() {
        let dir = tempdir().unwrap();
        let dst_groups = Arc::new(DstDirFsyncGroupCommit::default());
        let file_groups = Arc::new(FileFdatasyncGroupCommit::default());
        let disk_permits = Arc::new(Semaphore::new(1));
        let (_, dst_worker) = dst_groups.enqueue_for_test(dir.path()).unwrap();
        let FileFdatasyncEnqueued {
            result_rx: _,
            worker: file_worker,
            follower: _,
        } = file_groups
            .enqueue(disk_permits.clone(), vec![dir.path().join("one")], true)
            .unwrap();
        assert!(dst_worker.is_some());
        assert!(file_worker.is_some());
        let cleanup_dst_groups = dst_groups.clone();
        let cleanup_file_groups = file_groups.clone();
        std::thread::spawn(move || {
            use_current_runtime_for_fsync();
            let (_, dst_worker) = cleanup_dst_groups.enqueue_for_test(dir.path()).unwrap();
            let FileFdatasyncEnqueued {
                result_rx: _,
                worker: file_worker,
                follower: _,
            } = cleanup_file_groups
                .enqueue(disk_permits, vec![dir.path().join("two")], true)
                .unwrap();
            assert!(dst_worker.is_some(), "cleanup must not join a foreground directory worker");
            assert!(file_worker.is_some(), "cleanup must not join a foreground file worker");
        })
        .join()
        .unwrap();
        assert_eq!(dst_groups.inner.lock().groups.len(), 2);
        assert_eq!(file_groups.inner.lock().groups.len(), 2);
    }

    #[tokio::test]
    async fn isolated_runtime_keeps_fsync_on_its_own_blocking_pool() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .thread_name("isolated-fsync-test")
            .on_thread_start(use_current_runtime_for_fsync)
            .enable_all()
            .build()
            .unwrap();
        let result = runtime
            .spawn(async {
                fsync_spawn_blocking(|| {
                    assert_eq!(std::thread::current().name(), Some("isolated-fsync-test"));
                })
                .await
                .unwrap();
            })
            .await;
        // A runtime cannot be dropped from another runtime's async context.
        runtime.shutdown_background();
        result.unwrap();
        assert!(!FSYNC_ON_CURRENT_RUNTIME.get(), "the calling runtime must retain normal fsync routing");
    }

    fn file_sync_limiter() -> Arc<Semaphore> {
        Arc::new(Semaphore::new(MAX_PARALLEL_FILE_SYNCS))
    }

    fn test_publication_root(paths: &[&Path]) -> PublicationRoot {
        let mut common = paths
            .first()
            .expect("test publication root requires at least one path")
            .to_path_buf();
        // The disk root must exist independently of a missing or symlinked
        // rename base; those are inputs whose rejection the tests exercise.
        while !paths.iter().all(|path| path.starts_with(&common))
            || !std::fs::symlink_metadata(&common).is_ok_and(|metadata| metadata.is_dir())
        {
            assert!(common.pop(), "test paths must share an absolute root");
        }
        PublicationRoot::new(&common).expect("test publication root should open")
    }

    #[test]
    #[serial_test::serial(file_sync_metrics)]
    fn sync_file_with_put_stage_metric_records_fdatasync_only_when_enabled() {
        let previous_gate = rustfs_io_metrics::put_stage_metrics_enabled();
        rustfs_io_metrics::set_put_stage_metrics_enabled(false);
        let dir = tempdir().expect("temp dir should be created");
        let path = dir.path().join("part.1");
        std::fs::write(&path, b"payload").expect("test file should be written");
        let recorder = CapturingRecorder::default();

        metrics::with_local_recorder(&recorder, || {
            sync_file_with_put_stage_metric(&path).expect("disabled metric sync_file should succeed");
            assert_eq!(
                recorder.histogram_sample_count("rustfs_s3_put_object_stage_duration_ms"),
                0,
                "disabled PUT stage metrics must not emit fdatasync samples"
            );

            rustfs_io_metrics::set_put_stage_metrics_enabled(true);
            sync_file_with_put_stage_metric(&path).expect("enabled metric sync_file should succeed");
            rustfs_io_metrics::set_put_stage_metrics_enabled(false);
        });

        assert_eq!(
            recorder
                .histogram_values(
                    "rustfs_s3_put_object_stage_duration_ms",
                    &[("stage", rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_FILE_FDATASYNC)]
                )
                .len(),
            1,
            "enabled PUT stage metrics must emit one fdatasync sample"
        );
        rustfs_io_metrics::set_put_stage_metrics_enabled(previous_gate);
    }

    async fn rename_all(
        src_file_path: impl AsRef<Path>,
        dst_file_path: impl AsRef<Path>,
        base_dir: impl AsRef<Path>,
    ) -> Result<()> {
        let src_file_path = src_file_path.as_ref();
        let dst_file_path = dst_file_path.as_ref();
        let base_dir = base_dir.as_ref();
        let publication_root = test_publication_root(&[src_file_path, dst_file_path, base_dir]);
        super::rename_all_with_owner(src_file_path, dst_file_path, base_dir, &publication_root, None).await
    }

    async fn rename_all_ignore_missing_source(
        src_file_path: impl AsRef<Path>,
        dst_file_path: impl AsRef<Path>,
        base_dir: impl AsRef<Path>,
    ) -> Result<()> {
        let src_file_path = src_file_path.as_ref();
        let dst_file_path = dst_file_path.as_ref();
        let base_dir = base_dir.as_ref();
        let publication_root = test_publication_root(&[src_file_path, dst_file_path, base_dir]);
        super::rename_all_ignore_missing_source(src_file_path, dst_file_path, base_dir, &publication_root).await
    }

    fn mkdir_all_below_existing_base_std(dir_path: &Path, base_dir: &Path) -> io::Result<ExistingBaseDirectoryGuard> {
        let publication_root = test_publication_root(&[dir_path, base_dir]);
        super::mkdir_all_below_existing_base_std(dir_path, base_dir, &publication_root)
    }

    #[tokio::test]
    async fn disk_volume_mutation_lock_is_shared_per_root_and_volume() {
        let temp_dir = tempdir().expect("create temp dir");
        let first = disk_volume_mutation_lock(temp_dir.path(), "bucket");
        let second = disk_volume_mutation_lock(temp_dir.path(), "bucket");
        let other = disk_volume_mutation_lock(temp_dir.path(), "other-bucket");

        assert!(Arc::ptr_eq(&first, &second), "reconnected disks must share a bucket mutation lock");
        assert!(!Arc::ptr_eq(&first, &other), "different buckets must not serialize each other");

        let _write_guard = first.write().await;
        assert!(second.try_read().is_err(), "a bucket delete lock must exclude local commits");
    }

    #[derive(Clone, Default)]
    struct CapturedLogs {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    struct CapturedLogWriter {
        buffer: Arc<Mutex<Vec<u8>>>,
    }

    impl CapturedLogs {
        fn contents(&self) -> String {
            let buffer = self
                .buffer
                .lock()
                .expect("captured logs mutex should not be poisoned")
                .clone();
            String::from_utf8(buffer).expect("captured logs should be valid UTF-8")
        }
    }

    impl std::io::Write for CapturedLogWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.buffer
                .lock()
                .expect("captured logs mutex should not be poisoned")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for CapturedLogs {
        type Writer = CapturedLogWriter;

        fn make_writer(&'a self) -> Self::Writer {
            CapturedLogWriter {
                buffer: Arc::clone(&self.buffer),
            }
        }
    }

    /// Holds a `warn_capture()` capture alive: the thread-local subscriber, plus
    /// the pin that keeps tracing's process-global callsite-interest cache from
    /// being decided by some other test's thread.
    struct WarnCaptureGuard {
        _subscriber: tracing::subscriber::DefaultGuard,
        _callsite_pin: tracing::Dispatch,
    }

    /// Capture WARN-level output on the current thread; tokio tests here run on
    /// the current-thread runtime, so the guard covers the whole test body.
    ///
    /// The callsite pin matters because `warn_reliable_rename_failure` is a
    /// single production callsite shared with tests that call `rename_all`
    /// *without* installing a subscriber — `rename_all_missing_source_returns_file_not_found`
    /// is one. Whichever thread reaches it first fixes its `Interest`
    /// process-wide, so without the pin that sibling can cache
    /// `Interest::never()` and the WARN never fires here at all, leaving the
    /// "must keep the WARN" assertions staring at empty output. See
    /// [`crate::test_tracing::pin_callsite_interest_for_test`].
    fn warn_capture() -> (CapturedLogs, WarnCaptureGuard) {
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(logs.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        let guard = WarnCaptureGuard {
            _subscriber: tracing::subscriber::set_default(subscriber),
            _callsite_pin: crate::test_tracing::pin_callsite_interest_for_test(),
        };
        (logs, guard)
    }

    #[cfg(windows)]
    fn try_set_windows_mount_point(directory: &winapi_util::Handle, target: &Path) -> io::Result<()> {
        use std::os::windows::ffi::OsStrExt;

        const VERBATIM_PREFIX: [u16; 4] = [b'\\' as u16, b'\\' as u16, b'?' as u16, b'\\' as u16];
        const NT_PREFIX: [u16; 4] = [b'\\' as u16, b'?' as u16, b'?' as u16, b'\\' as u16];

        let target = std::fs::canonicalize(target)?;
        let target_name = target.as_os_str().encode_wide().collect::<Vec<_>>();
        let target_without_prefix = target_name.strip_prefix(&VERBATIM_PREFIX).unwrap_or(&target_name);
        let substitute_name = NT_PREFIX
            .into_iter()
            .chain(target_without_prefix.iter().copied())
            .collect::<Vec<_>>();
        try_set_windows_mount_point_names(directory, &substitute_name, &target_name)
    }

    #[cfg(windows)]
    // SAFETY: this test helper passes a valid live directory handle and a
    // fully initialized mount-point reparse buffer to synchronous DeviceIoControl.
    #[allow(unsafe_code)]
    fn try_set_windows_mount_point_names(
        directory: &winapi_util::Handle,
        substitute_name: &[u16],
        print_name: &[u16],
    ) -> io::Result<()> {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::{
            IO::DeviceIoControl, Ioctl::FSCTL_SET_REPARSE_POINT, SystemServices::IO_REPARSE_TAG_MOUNT_POINT,
        };

        const REPARSE_HEADER_SIZE: usize = 8;
        const MOUNT_POINT_HEADER_SIZE: usize = 8;

        let substitute_name_bytes = substitute_name
            .len()
            .checked_mul(std::mem::size_of::<u16>())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "mount-point target is too long"))?;
        let print_name_bytes = print_name
            .len()
            .checked_mul(std::mem::size_of::<u16>())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "mount-point target is too long"))?;
        let substitute_name_length = u16::try_from(substitute_name_bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "mount-point target is too long"))?;
        let print_name_offset = u16::try_from(substitute_name_bytes + std::mem::size_of::<u16>())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "mount-point target is too long"))?;
        let print_name_length = u16::try_from(print_name_bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "mount-point target is too long"))?;

        let mut path_buffer = Vec::with_capacity(substitute_name_bytes + print_name_bytes + 2 * std::mem::size_of::<u16>());
        for unit in substitute_name
            .iter()
            .copied()
            .chain([0])
            .chain(print_name.iter().copied())
            .chain([0])
        {
            path_buffer.extend_from_slice(&unit.to_le_bytes());
        }
        let reparse_data_length = u16::try_from(MOUNT_POINT_HEADER_SIZE + path_buffer.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "mount-point reparse buffer is too large"))?;
        let mut buffer = Vec::with_capacity(REPARSE_HEADER_SIZE + usize::from(reparse_data_length));
        buffer.extend_from_slice(&IO_REPARSE_TAG_MOUNT_POINT.to_le_bytes());
        buffer.extend_from_slice(&reparse_data_length.to_le_bytes());
        buffer.extend_from_slice(&0u16.to_le_bytes());
        buffer.extend_from_slice(&0u16.to_le_bytes());
        buffer.extend_from_slice(&substitute_name_length.to_le_bytes());
        buffer.extend_from_slice(&print_name_offset.to_le_bytes());
        buffer.extend_from_slice(&print_name_length.to_le_bytes());
        buffer.extend_from_slice(&path_buffer);
        let input_size = u32::try_from(buffer.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "mount-point reparse buffer is too large"))?;
        let mut bytes_returned = 0;

        // SAFETY: `directory` and `buffer` remain live for the synchronous
        // call, and the buffer lengths above match REPARSE_DATA_BUFFER layout.
        let changed = unsafe {
            DeviceIoControl(
                directory.as_raw_handle(),
                FSCTL_SET_REPARSE_POINT,
                buffer.as_ptr().cast(),
                input_size,
                std::ptr::null_mut(),
                0,
                &mut bytes_returned,
                std::ptr::null_mut(),
            )
        };
        if changed == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    #[cfg(windows)]
    // SAFETY: this test helper passes a valid live directory handle and the
    // documented mount-point delete header to synchronous DeviceIoControl.
    #[allow(unsafe_code)]
    fn try_delete_windows_mount_point(directory: &winapi_util::Handle) -> io::Result<()> {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::{
            IO::DeviceIoControl, Ioctl::FSCTL_DELETE_REPARSE_POINT, SystemServices::IO_REPARSE_TAG_MOUNT_POINT,
        };

        let mut buffer = [0u8; 8];
        buffer[..4].copy_from_slice(&IO_REPARSE_TAG_MOUNT_POINT.to_le_bytes());
        let mut bytes_returned = 0;
        // SAFETY: `directory` and `buffer` remain live for the synchronous
        // call, and the eight-byte input is the documented delete header.
        let changed = unsafe {
            DeviceIoControl(
                directory.as_raw_handle(),
                FSCTL_DELETE_REPARSE_POINT,
                buffer.as_ptr().cast(),
                u32::try_from(buffer.len()).expect("reparse delete header length fits in u32"),
                std::ptr::null_mut(),
                0,
                &mut bytes_returned,
                std::ptr::null_mut(),
            )
        };
        if changed == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    #[test]
    fn read_dir_probe_matches_uuid_namespace_probe() {
        let data_dir = uuid::Uuid::from_u128(0xabcdef);
        let canonical = data_dir.to_string();
        let uppercase = canonical.to_uppercase();
        let simple = data_dir.simple().to_string();
        for (directories, file_count) in [
            (vec![], 0),
            (vec![], 1),
            (vec![canonical.as_str()], 1),
            (vec![canonical.as_str(), "child"], 1),
            (vec![uppercase.as_str()], 1),
            (vec![simple.as_str()], 1),
            (vec![canonical.as_str()], 2),
            (vec![canonical.as_str()], 3),
        ] {
            let root = tempdir().expect("create probe directory");
            for name in &directories {
                std::fs::create_dir(root.path().join(name)).expect("create test directory");
            }
            for i in 0..file_count {
                std::fs::write(root.path().join(format!("file-{i}")), []).expect("create test file");
            }
            let probe = read_dir_probe(root.path(), 3).expect("reference probe");
            let expected = !probe.complete
                || probe
                    .entries
                    .iter()
                    .any(|entry| entry.strip_suffix('/').is_some_and(|name| name != canonical));
            assert_eq!(
                has_non_data_dir_entry(root.path(), &[data_dir]).expect("UUID probe"),
                expected,
                "directories={directories:?}, files={file_count}"
            );
        }
        let missing = tempdir().expect("missing probe parent");
        assert!(!has_non_data_dir_entry(missing.path().join("absent"), &[]).expect("missing directory is not a child"));
    }

    #[cfg(unix)]
    #[test]
    fn read_dir_probe_bounds_unsupported_entries() {
        use std::os::unix::fs::symlink;

        let temp_dir = tempdir().expect("create temp dir");
        for index in 0..=READ_DIR_PROBE_RAW_LIMIT {
            symlink("missing", temp_dir.path().join(format!("ignored-link-{index:04}"))).expect("create symlink");
        }

        let probe = read_dir_probe(temp_dir.path(), 1).expect("probe directory");

        assert!(probe.entries.is_empty());
        assert!(!probe.complete, "a bounded probe must not claim that an oversized directory is complete");
        assert!(has_non_data_dir_entry(temp_dir.path(), &[]).expect("probe directory"));
    }

    #[test]
    fn global_file_sync_limit_scales_and_preserves_blocking_capacity() {
        assert_eq!(default_global_file_sync_limit(1, 1024), MIN_GLOBAL_FILE_SYNCS);
        assert_eq!(default_global_file_sync_limit(16, 1024), 256);
        assert_eq!(default_global_file_sync_limit(64, 1024), MAX_GLOBAL_FILE_SYNCS);
        assert_eq!(default_global_file_sync_limit(64, 128), 64);
        assert_eq!(default_global_file_sync_limit(0, 0), 1);
    }

    #[cfg(unix)]
    #[test]
    fn existing_base_preparation_rejects_symlink_ancestors() {
        let root = tempdir().expect("publication root");
        let outside = tempdir().expect("outside publication root");
        std::fs::create_dir(outside.path().join("upload")).expect("outside existing base");
        std::os::unix::fs::symlink(outside.path(), root.path().join("hash")).expect("replace an intermediate component");
        let publication_root = PublicationRoot::new(root.path()).expect("root identity");
        let base = root.path().join("hash/upload");
        let result = super::mkdir_all_below_existing_base_std(&base.join("recovery"), &base, &publication_root);
        assert!(
            result.is_err(),
            "an existing base must not follow an ancestor outside the publication root"
        );
        assert!(!outside.path().join("upload/recovery").exists());

        let valid = root.path().join("valid/upload");
        std::fs::create_dir_all(&valid).expect("ordinary nested base");
        super::mkdir_all_below_existing_base_std(&valid.join("recovery"), &valid, &publication_root)
            .expect("an existing ordinary base remains usable");
        assert!(valid.join("recovery").is_dir());
        assert!(
            super::mkdir_all_below_existing_base_std(&outside.path().join("direct"), outside.path(), &publication_root,).is_err()
        );
        assert!(!outside.path().join("direct").exists());
        #[cfg(not(target_os = "linux"))]
        {
            let alias_directory = tempdir().expect("configured alias directory");
            let configured = alias_directory.path().join("endpoint");
            std::os::unix::fs::symlink(root.path(), &configured).expect("configured endpoint alias");
            let aliased_root = PublicationRoot::new(&configured).expect("trusted configured endpoint");
            let aliased_base = configured.join("valid/upload");
            super::mkdir_all_below_existing_base_std(&aliased_base.join("alias-recovery"), &aliased_base, &aliased_root)
                .expect("configured endpoint aliases remain supported");
            assert!(valid.join("alias-recovery").is_dir());
            std::fs::remove_file(configured).expect("remove the test endpoint alias");
        }
    }

    #[tokio::test]
    async fn rename_all_missing_source_returns_file_not_found() {
        let temp_dir = tempdir().expect("create temp dir");
        let src = temp_dir.path().join("missing");
        let dst = temp_dir.path().join("dst");

        let err = rename_all(&src, &dst, temp_dir.path())
            .await
            .expect_err("missing source must fail");

        assert!(matches!(err, DiskError::FileNotFound));
        assert!(!dst.exists());
    }

    #[tokio::test]
    async fn rename_all_ignore_missing_source_returns_ok_without_warn() {
        let temp_dir = tempdir().expect("create temp dir");
        let src = temp_dir.path().join("missing");
        let dst = temp_dir.path().join("dst");

        let (logs, _guard) = warn_capture();
        rename_all_ignore_missing_source(&src, &dst, temp_dir.path())
            .await
            .expect("missing cleanup source must be ignored");

        assert!(!dst.exists());
        assert!(!logs.contents().contains("reliable_rename failed"));
    }

    #[tokio::test]
    async fn rename_all_ignore_missing_source_preserves_a_source_when_the_destination_base_is_missing() {
        let temp_dir = tempdir().expect("create temp dir");
        let src = temp_dir.path().join("source");
        let base = temp_dir.path().join("missing-base");
        let dst = base.join("destination");
        std::fs::write(&src, b"payload").expect("write source");

        let err = rename_all_ignore_missing_source(&src, &dst, &base)
            .await
            .expect_err("a missing destination base must not masquerade as a missing source");

        assert!(matches!(err, DiskError::FileNotFound));
        assert_eq!(std::fs::read(&src).expect("source must remain readable"), b"payload");
        assert!(!base.exists());
    }

    #[tokio::test]
    async fn rename_all_missing_source_still_warns() {
        let temp_dir = tempdir().expect("create temp dir");
        let src = temp_dir.path().join("missing");
        let dst = temp_dir.path().join("dst");

        let (logs, _guard) = warn_capture();
        let err = rename_all(&src, &dst, temp_dir.path())
            .await
            .expect_err("missing source must still fail");

        assert!(matches!(err, DiskError::FileNotFound));
        let captured = logs.contents();
        assert!(
            captured.contains("reliable_rename failed"),
            "ordinary missing-source failures must keep the WARN, got: {captured}"
        );
    }

    #[tokio::test]
    async fn rename_all_real_failure_still_warns() {
        // Renaming a file onto an existing directory fails on every platform
        // with a non-NotFound error; genuine failures must keep the WARN.
        let temp_dir = tempdir().expect("create temp dir");
        let src = temp_dir.path().join("src");
        std::fs::write(&src, b"payload").expect("write src");
        let dst = temp_dir.path().join("dst-dir");
        std::fs::create_dir(&dst).expect("create dst dir");

        let (logs, _guard) = warn_capture();
        rename_all(&src, &dst, temp_dir.path())
            .await
            .expect_err("rename onto an existing directory must fail");

        let captured = logs.contents();
        assert!(
            captured.contains("reliable_rename failed"),
            "genuine rename failure must keep the WARN, got: {captured}"
        );
    }

    #[test]
    fn rename_retry_never_retries_not_found() {
        // NotFound is terminal for the retry loop: the retry does not recreate
        // the missing source/base, so a second rename would fail identically.
        let not_found = io::Error::new(io::ErrorKind::NotFound, "missing");
        assert!(!should_retry_rename(&not_found, 0));
        assert!(!should_retry_rename(&not_found, 1));
    }

    #[test]
    fn rename_retry_allows_single_retry_for_other_errors() {
        let denied = io::Error::new(io::ErrorKind::PermissionDenied, "denied");
        assert!(should_retry_rename(&denied, 0));
        assert!(!should_retry_rename(&denied, 1));
    }

    #[test]
    fn prepare_retry_budget_covers_every_prunable_component() {
        // A pruner can invalidate each component below the base once, so the
        // budget must match the chain depth, not a fixed count.
        let not_found = io::Error::new(io::ErrorKind::NotFound, "pruned");
        assert!(should_retry_prepare(&not_found, 0, 2));
        assert!(should_retry_prepare(&not_found, 1, 2));
        assert!(!should_retry_prepare(&not_found, 2, 2));
    }

    #[test]
    fn prepare_retry_keeps_other_errors_at_a_single_retry() {
        // Only a prune produces a recoverable NotFound; everything else keeps
        // the historical single retry so persistent failures stay cheap.
        let denied = io::Error::new(io::ErrorKind::PermissionDenied, "denied");
        assert!(should_retry_prepare(&denied, 0, 3));
        assert!(!should_retry_prepare(&denied, 1, 3));
    }

    #[test]
    fn prepare_retry_budget_is_zero_when_the_parent_is_the_base() {
        // Speculative cleanup renames (move_to_trash) land directly in their
        // base, so a NotFound there is a missing base: terminal, not a prune.
        let base = Path::new("/vol");
        assert_eq!(prepare_prune_budget(Path::new("/vol/entry"), base), 0);
        assert_eq!(prepare_prune_budget(Path::new("/vol/data-movement/sha/id/xl.meta"), base), 3);
        let not_found = io::Error::new(io::ErrorKind::NotFound, "missing base");
        assert!(!should_retry_prepare(&not_found, 0, 0));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rename_all_survives_concurrent_empty_parent_prune() {
        // A multipart staging cleanup prunes the momentarily empty shared
        // `data-movement/` prefix while a concurrent upload publishes its
        // xl.meta below that same prefix. The writer's walk holds an fd to the
        // pruned component, so its next handle-relative mkdirat fails
        // NotFound; preparation must rebuild the chain and still publish.
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("multipart-volume");
        let shared = base.join("data-movement");
        std::fs::create_dir_all(&shared).expect("create shared prefix");
        let src = temp_dir.path().join("staged.meta");
        std::fs::write(&src, b"payload").expect("write staged meta");
        let dst = shared.join("sha").join("upload-id").join("xl.meta");

        let pruned = shared.clone();
        prepare_rename_test_hooks::queue_after_component_opened(&shared, move || {
            // The cleanup chain's empty-parent prune lands after the writer
            // opened the shared component but before it creates its child.
            std::fs::remove_dir(&pruned).expect("prune the empty shared prefix");
        });

        rename_all(&src, &dst, &base)
            .await
            .expect("a concurrently pruned intermediate directory must not fail the publish");

        assert_eq!(std::fs::read(&dst).expect("read published meta"), b"payload");
        assert!(!src.exists(), "publish must consume the staged source");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rename_all_survives_a_prune_walking_up_every_shared_component() {
        // The multipart data-movement chain has TWO shared components below the
        // volume (`data-movement/` and the per-object `<sha>/`), so one cleanup
        // walk pruning upward can invalidate the writer twice: once at <sha>,
        // then again at data-movement while the writer rebuilds. A budget that
        // covers only a single component would still break write quorum here.
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("multipart-volume");
        let movement = base.join("data-movement");
        let sha = movement.join("sha");
        std::fs::create_dir_all(&sha).expect("create shared chain");
        let src = temp_dir.path().join("staged.meta");
        std::fs::write(&src, b"payload").expect("write staged meta");
        let dst = sha.join("upload-id").join("xl.meta");

        // First visit of `data-movement` is the writer's initial walk, which the
        // pruner has not reached yet; it prunes on the writer's rebuild.
        prepare_rename_test_hooks::queue_after_component_opened(&movement, || {});
        let pruned_sha = sha.clone();
        prepare_rename_test_hooks::queue_after_component_opened(&sha, move || {
            std::fs::remove_dir(&pruned_sha).expect("prune the empty per-object prefix");
        });
        let pruned_movement = movement.clone();
        prepare_rename_test_hooks::queue_after_component_opened(&movement, move || {
            std::fs::remove_dir(&pruned_movement).expect("prune the empty data-movement prefix");
        });

        rename_all(&src, &dst, &base)
            .await
            .expect("a prune walking up the whole shared chain must not fail the publish");

        assert_eq!(std::fs::read(&dst).expect("read published meta"), b"payload");
        assert!(!src.exists(), "publish must consume the staged source");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rename_all_rejects_a_symlink_swapped_in_between_prepare_attempts() {
        // The retry must not become a traversal window: replacing the pruned
        // component with a symlink out of the volume before the rebuilt walk
        // reopens it must fail closed, exactly as a symlink staged before the
        // first attempt does.
        use std::os::unix::fs::symlink;

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("multipart-volume");
        let shared = base.join("data-movement");
        let outside = temp_dir.path().join("outside");
        std::fs::create_dir_all(&shared).expect("create shared prefix");
        std::fs::create_dir_all(&outside).expect("create outside target");
        let src = temp_dir.path().join("staged.meta");
        std::fs::write(&src, b"payload").expect("write staged meta");
        let dst = shared.join("sha").join("upload-id").join("xl.meta");

        let swapped = shared.clone();
        let outside_target = outside.clone();
        prepare_rename_test_hooks::queue_after_component_opened(&shared, move || {
            std::fs::remove_dir(&swapped).expect("prune the shared prefix");
            symlink(&outside_target, &swapped).expect("replace the pruned component with a symlink");
        });

        rename_all(&src, &dst, &base)
            .await
            .expect_err("a symlink swapped in between attempts must not be followed");

        assert!(src.exists(), "rejected publish must preserve the staged source");
        assert!(
            !outside.join("sha").exists(),
            "the rebuilt walk must not create or publish through the replacement symlink"
        );
    }

    #[test]
    fn is_dir_not_empty_error_recognizes_directory_not_empty_kind() {
        let err = io::Error::from(io::ErrorKind::DirectoryNotEmpty);
        assert!(is_dir_not_empty_error(&err));
    }

    #[cfg(unix)]
    #[test]
    fn is_dir_not_empty_error_recognizes_raw_enotempty() {
        // Linux/BSD/macOS non-empty rmdir/rename errno.
        let err = io::Error::from_raw_os_error(libc::ENOTEMPTY);
        assert!(is_dir_not_empty_error(&err));
    }

    #[cfg(unix)]
    #[test]
    fn is_dir_not_empty_error_recognizes_solaris_eexist() {
        // illumos/Solaris report a non-empty rmdir/rename as EEXIST, which Rust
        // surfaces as `AlreadyExists` (never `DirectoryNotEmpty`). This is the
        // core of rustfs/rustfs#4978: matching only the kind misclassified this
        // benign condition as a hard failure.
        let err = io::Error::from_raw_os_error(libc::EEXIST);
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert!(is_dir_not_empty_error(&err));
    }

    #[test]
    fn is_dir_not_empty_error_rejects_unrelated_errors() {
        assert!(!is_dir_not_empty_error(&io::Error::from(io::ErrorKind::NotFound)));
        assert!(!is_dir_not_empty_error(&io::Error::from(io::ErrorKind::PermissionDenied)));
        #[cfg(unix)]
        {
            assert!(!is_dir_not_empty_error(&io::Error::from_raw_os_error(libc::EACCES)));
            assert!(!is_dir_not_empty_error(&io::Error::from_raw_os_error(libc::ENOENT)));
        }
    }

    #[tokio::test]
    async fn is_dir_not_empty_error_matches_real_non_empty_rmdir() {
        // Validate against the host's actual errno, whatever it is: Linux/macOS
        // return ENOTEMPTY, illumos/Solaris return EEXIST. The removal must be
        // classified as "not empty" on every platform.
        let temp_dir = tempdir().expect("create temp dir");
        let populated = temp_dir.path().join("populated");
        std::fs::create_dir(&populated).expect("create dir");
        std::fs::write(populated.join("child"), b"x").expect("write child");

        let err = std::fs::remove_dir(&populated).expect_err("non-empty rmdir must fail");
        assert!(
            is_dir_not_empty_error(&err),
            "non-empty rmdir must classify as not-empty, got kind {:?} errno {:?}",
            err.kind(),
            err.raw_os_error()
        );
    }

    #[tokio::test]
    async fn rename_all_moves_existing_directory_tree() {
        // Guards the rename_data commit path, which funnels through
        // reliable_rename_inner via rename_all.
        let temp_dir = tempdir().expect("create temp dir");
        let src = temp_dir.path().join("src-dir");
        std::fs::create_dir_all(src.join("nested")).expect("create src tree");
        std::fs::write(src.join("nested").join("part.1"), b"payload").expect("write part");
        let dst = temp_dir.path().join("dst-parent").join("dst-dir");

        rename_all(&src, &dst, temp_dir.path()).await.expect("rename must succeed");

        assert!(!src.exists());
        assert_eq!(std::fs::read(dst.join("nested").join("part.1")).expect("read moved part"), b"payload");
    }

    #[tokio::test]
    async fn rename_all_does_not_recreate_missing_base_directory() {
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        std::fs::create_dir(&base).expect("create destination base");
        let src = temp_dir.path().join("staged-object");
        std::fs::write(&src, b"payload").expect("write staged object");
        let dst = base.join("object").join("xl.meta");
        std::fs::remove_dir(&base).expect("delete destination base before commit");

        let err = rename_all(&src, &dst, &base)
            .await
            .expect_err("rename must not recreate a deleted destination base");

        assert!(matches!(err, DiskError::FileNotFound));
        assert!(src.exists(), "failed commit must preserve the staged source");
        assert!(!base.exists(), "failed commit must not recreate the deleted bucket");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rename_all_rejects_a_replaced_base_with_an_existing_parent() {
        use std::os::unix::fs::symlink;

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let outside = temp_dir.path().join("outside");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::create_dir_all(outside.join("object")).expect("create outside destination parent");
        let src = temp_dir.path().join("staged-object");
        std::fs::write(&src, b"payload").expect("write staged object");
        let dst = base.join("object").join("xl.meta");

        std::fs::remove_dir(&base).expect("remove destination base before replacement");
        symlink(&outside, &base).expect("replace destination base with a symlink");

        rename_all(&src, &dst, &base)
            .await
            .expect_err("rename must reject an existing destination parent below a replaced base");

        assert!(src.exists(), "rejected rename must preserve the staged source");
        assert!(
            !outside.join("object/xl.meta").exists(),
            "rename must not publish through the replacement symlink"
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_parent_guard_blocks_parent_replacement() {
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        std::fs::create_dir(&base).expect("create destination base");
        let parent = base.join("object").join("nested");
        let guard = mkdir_all_below_existing_base_std(&parent, &base).expect("create and lock destination parents");

        std::fs::read_dir(&parent).expect("the locked parent must remain readable");
        std::fs::rename(&base, temp_dir.path().join("replacement-base"))
            .expect_err("the locked base must not be replaceable before commit");
        std::fs::rename(base.join("object"), base.join("replacement-object"))
            .expect_err("a locked intermediate directory must not be replaceable before commit");
        std::fs::rename(&parent, base.join("replacement-parent"))
            .expect_err("the locked destination parent must not be replaceable before commit");
        assert!(parent.is_dir(), "failed replacement must leave the guarded parent in place");

        drop(guard);
        std::fs::rename(base.join("object"), base.join("replacement-object"))
            .expect("replacement should succeed after the commit guard is released");
    }

    #[cfg(windows)]
    #[test]
    fn windows_publication_root_keeps_normal_root_writes_available() {
        let temp_dir = tempdir().expect("create temp dir");
        let publication_root = PublicationRoot::new(temp_dir.path()).expect("open publication root");

        let bucket = temp_dir.path().join("bucket-created-after-root-open");
        std::fs::create_dir(&bucket).expect("root handle must not block normal bucket creation");
        std::fs::write(bucket.join("marker"), b"payload").expect("root handle must not block normal writes");

        drop(publication_root);
        assert_eq!(std::fs::read(bucket.join("marker")).expect("read marker"), b"payload");
    }

    #[cfg(windows)]
    #[test]
    fn windows_rename_all_publication_root_excludes_delete_sharing() {
        let temp_dir = tempdir().expect("create temp dir");
        let root = temp_dir.path().join("publication-root");
        let replacement = temp_dir.path().join("replacement-root");
        std::fs::create_dir(&root).expect("create publication root");
        let publication_root = PublicationRoot::new(&root).expect("open publication root");

        std::fs::rename(&root, &replacement).expect_err("the live publication root must not be replaceable");
        assert!(root.is_dir(), "failed replacement must retain the configured root");

        drop(publication_root);
        std::fs::rename(&root, &replacement).expect("replacement should succeed after the root handle is released");
    }

    #[cfg(windows)]
    #[test]
    fn windows_final_path_falls_back_from_dos_to_guid_and_nt_paths() {
        use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_PATH_NOT_FOUND};

        let path_not_found =
            || io::Error::from_raw_os_error(i32::try_from(ERROR_PATH_NOT_FOUND).expect("Windows error code should fit i32"));
        let guid_path = PathBuf::from(r"\\?\Volume{11111111-2222-3333-4444-555555555555}\data");
        let resolved = windows_final_path_with_fallbacks(
            Err(path_not_found()),
            || Ok(guid_path.clone()),
            || panic!("a successful GUID lookup must not query the NT path"),
        )
        .expect("a volume without a DOS name should use its GUID path");
        assert_eq!(resolved, guid_path);

        let nt_path = PathBuf::from(r"\\?\GLOBALROOT\Device\HarddiskVolume42\data");
        let resolved = windows_final_path_with_fallbacks(Err(path_not_found()), || Err(path_not_found()), || Ok(nt_path.clone()))
            .expect("a volume without Mount Manager names should use its NT path");
        assert_eq!(resolved, nt_path);

        let access_denied = i32::try_from(ERROR_ACCESS_DENIED).expect("Windows error code should fit i32");
        let err = windows_final_path_with_fallbacks(
            Err(io::Error::from_raw_os_error(access_denied)),
            || panic!("non-path errors must not be hidden by a GUID retry"),
            || panic!("non-path errors must not be hidden by an NT retry"),
        )
        .expect_err("a non-path error should be preserved");
        assert_eq!(err.raw_os_error(), Some(access_denied));
    }

    #[cfg(windows)]
    #[test]
    fn windows_rename_all_queries_a_real_volume_guid_path() {
        use windows_sys::Win32::Storage::FileSystem::{FILE_NAME_NORMALIZED, VOLUME_NAME_GUID, VOLUME_NAME_NT};

        let temp_dir = tempdir().expect("create temp dir");
        let root = temp_dir.path().join("publication-root");
        std::fs::create_dir(&root).expect("create publication root");
        let publication_root = PublicationRoot::new(&root).expect("open publication root");
        let guid_path =
            windows_final_path_with_flags(publication_root.directory.handle.as_ref(), FILE_NAME_NORMALIZED | VOLUME_NAME_GUID)
                .expect("query the root through its real volume GUID path");

        assert!(guid_path.is_absolute(), "the volume GUID result must be absolute");
        assert!(std::fs::metadata(guid_path).expect("stat the volume GUID path").is_dir());

        let nt_path =
            windows_final_path_with_flags(publication_root.directory.handle.as_ref(), FILE_NAME_NORMALIZED | VOLUME_NAME_NT)
                .and_then(windows_nt_path_to_global_root)
                .expect("query the root through its real NT path");
        assert!(nt_path.is_absolute(), "the GLOBALROOT result must be absolute");
        assert!(std::fs::metadata(nt_path).expect("stat the GLOBALROOT NT path").is_dir());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_publication_root_follows_a_configured_junction_once() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::GENERIC_WRITE,
            Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE},
        };

        let temp_dir = tempdir().expect("create temp dir");
        let target = temp_dir.path().join("target");
        let mount = temp_dir.path().join("configured-root");
        std::fs::create_dir(&target).expect("create configured target");
        std::fs::create_dir(&mount).expect("create configured mount point");
        let mount_writer = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&mount)
            .map(winapi_util::Handle::from_file)
            .expect("open configured mount point");
        try_set_windows_mount_point(&mount_writer, &target).expect("configure root junction");
        drop(mount_writer);

        let publication_root = PublicationRoot::new(&mount).expect("configured root junction should be followed once");
        let resolved_root = publication_root.path().to_path_buf();
        assert_eq!(
            resolved_root,
            rustfs_utils::canonicalize(&target).expect("canonicalize configured target")
        );
        let configured_base = mount.join("configured-bucket");
        let configured_src = mount.join("configured-staging");
        let configured_dst = configured_base.join("object");
        std::fs::create_dir(&configured_base).expect("create bucket through configured root");
        std::fs::write(&configured_src, b"configured").expect("write staged object through configured root");
        super::rename_all_with_owner(&configured_src, &configured_dst, &configured_base, &publication_root, None)
            .await
            .expect("publish a configured path relative to the pinned root");
        assert_eq!(
            std::fs::read(target.join("configured-bucket/object")).expect("read configured-path publication"),
            b"configured"
        );

        let resolved_base = resolved_root.join("resolved-bucket");
        let resolved_src = resolved_root.join("resolved-staging");
        let resolved_dst = resolved_base.join("object");
        std::fs::create_dir(&resolved_base).expect("create bucket through resolved root");
        std::fs::write(&resolved_src, b"resolved").expect("write staged object through resolved root");
        super::rename_all_with_owner(&resolved_src, &resolved_dst, &resolved_base, &publication_root, None)
            .await
            .expect("publish a resolved path relative to the pinned root");

        assert_eq!(
            std::fs::read(target.join("resolved-bucket/object")).expect("read resolved-path publication"),
            b"resolved"
        );
        drop(publication_root);
        let mount_writer = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&mount)
            .map(winapi_util::Handle::from_file)
            .expect("reopen configured mount point for cleanup");
        try_delete_windows_mount_point(&mount_writer).expect("remove configured root junction");
    }

    #[cfg(windows)]
    #[test]
    fn windows_rename_source_reparse_policy_only_allows_data_dedup() {
        use windows_sys::Win32::{
            Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT,
            System::SystemServices::{IO_REPARSE_TAG_DEDUP, IO_REPARSE_TAG_MOUNT_POINT, IO_REPARSE_TAG_SYMLINK},
        };

        assert!(windows_rename_source_is_allowed(0, 0));
        assert!(windows_rename_source_is_allowed(FILE_ATTRIBUTE_REPARSE_POINT, IO_REPARSE_TAG_DEDUP));
        assert!(!windows_rename_source_is_allowed(
            FILE_ATTRIBUTE_REPARSE_POINT,
            IO_REPARSE_TAG_MOUNT_POINT
        ));
        assert!(!windows_rename_source_is_allowed(FILE_ATTRIBUTE_REPARSE_POINT, IO_REPARSE_TAG_SYMLINK));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_publishes_a_direct_child_with_a_short_name() {
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        std::fs::create_dir(&base).expect("create destination base");
        let src = temp_dir.path().join("staged-object");
        let dst = base.join("x");
        std::fs::write(&src, b"payload").expect("write staged object");

        rename_all(&src, &dst, &base).await.expect("direct-child rename must succeed");

        assert!(!src.exists());
        assert_eq!(std::fs::read(&dst).expect("read published object"), b"payload");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_commit_guard_reuses_source_and_destination_trees() {
        let temp_dir = tempdir().expect("create temp dir");
        let source_parent = temp_dir.path().join("staging/object");
        let destination_base = temp_dir.path().join("bucket");
        let destination_parent = destination_base.join("object");
        std::fs::create_dir_all(&source_parent).expect("create staging parent");
        std::fs::create_dir(&destination_base).expect("create destination base");
        let publication_root = PublicationRoot::new(temp_dir.path()).expect("open publication root");
        let commit_guard = prepare_rename_commit_guard(&source_parent, &destination_parent, &destination_base, &publication_root)
            .expect("prepare shared commit guard");
        let mutation_lease = acquire_namespace_mutation_lease(&destination_parent).await;

        let first_src = source_parent.join("part.1");
        let second_src = source_parent.join("xl.meta");
        let first_dst = destination_parent.join("part.1");
        let second_dst = destination_parent.join("xl.meta");
        std::fs::write(&first_src, b"part").expect("write staged part");
        std::fs::write(&second_src, b"meta").expect("write staged metadata");
        windows_rename_test_hooks::observe_guard_generations(&first_dst);
        windows_rename_test_hooks::observe_guard_generations(&second_dst);

        super::rename_all_with_commit_guard(
            &first_src,
            &first_dst,
            &destination_base,
            &publication_root,
            &commit_guard,
            mutation_lease.clone(),
        )
        .await
        .expect("publish first entry with shared guards");
        super::rename_all_with_commit_guard(
            &second_src,
            &second_dst,
            &destination_base,
            &publication_root,
            &commit_guard,
            mutation_lease,
        )
        .await
        .expect("publish second entry with shared guards");

        let first_generation = windows_rename_test_hooks::take_guard_generations(&first_dst);
        let second_generation = windows_rename_test_hooks::take_guard_generations(&second_dst);
        assert_eq!(first_generation.len(), 1);
        assert_eq!(second_generation, first_generation);
        std::fs::rename(&source_parent, temp_dir.path().join("replacement-staging"))
            .expect_err("the retained source parent must not be replaceable");
        std::fs::rename(&destination_parent, destination_base.join("replacement-object"))
            .expect_err("the retained destination parent must not be replaceable");

        drop(commit_guard);
        std::fs::rename(&source_parent, temp_dir.path().join("replacement-staging"))
            .expect("source replacement should succeed after guard release");
        std::fs::rename(&destination_parent, destination_base.join("replacement-object"))
            .expect("destination replacement should succeed after guard release");
    }

    #[cfg(windows)]
    #[test]
    fn windows_rename_commit_guard_publishes_data_directory_with_prepared_metadata() {
        let temp_dir = tempdir().expect("create temp dir");
        let configured_root = temp_dir.path();
        let publication_root = PublicationRoot::new(configured_root).expect("open publication root");
        let root = publication_root.path();
        let source_parent = root.join(".rustfs.sys/tmp/staged-object");
        let destination_base = root.join("bucket");
        let destination_parent = destination_base.join("object");
        let source_data = source_parent.join("data-dir");
        let destination_data = destination_parent.join("data-dir");
        std::fs::create_dir_all(&source_data).expect("create staged data directory");
        std::fs::write(source_data.join("part.1"), b"payload").expect("write staged part");
        std::fs::create_dir(&destination_base).expect("create destination bucket");

        let commit_guard = prepare_rename_commit_guard(&source_parent, &destination_parent, &destination_base, &publication_root)
            .expect("prepare shared commit guard");
        let source_metadata = source_parent.join("xl.meta");
        let destination_metadata = destination_parent.join("xl.meta");
        let mut prepared_metadata =
            create_prepared_rename_source_with_commit_guard(&source_metadata, &destination_metadata, &commit_guard)
                .expect("prepare staged metadata");
        prepared_metadata
            .write_all(b"metadata", false)
            .expect("write staged metadata");

        rename_with_commit_guard_std(&source_data, &destination_data, &commit_guard)
            .expect("publish staged data directory while metadata source remains open");
        rename_prepared_source_with_commit_guard_std(&prepared_metadata, &source_metadata, &destination_metadata, &commit_guard)
            .expect("publish prepared metadata");

        assert_eq!(std::fs::read(destination_data.join("part.1")).expect("read published part"), b"payload");
        assert_eq!(std::fs::read(destination_metadata).expect("read published metadata"), b"metadata");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_commit_guard_shares_a_same_parent_handle() {
        let temp_dir = tempdir().expect("create temp dir");
        let destination_base = temp_dir.path().join("bucket");
        let parent = destination_base.join("object");
        let src = parent.join("staged-xl.meta");
        let dst = parent.join("xl.meta");
        std::fs::create_dir_all(&parent).expect("create shared parent");
        std::fs::write(&src, b"metadata").expect("write staged metadata");
        let publication_root = PublicationRoot::new(temp_dir.path()).expect("open publication root");
        let commit_guard = prepare_rename_commit_guard(&parent, &parent, &destination_base, &publication_root)
            .expect("prepare same-parent commit guard");
        let mutation_lease = acquire_namespace_mutation_lease(&parent).await;
        assert_eq!(
            commit_guard.source_parent_guard.generation, commit_guard.destination_parent_guard.generation,
            "same-parent publication must reuse one guarded directory identity"
        );

        super::rename_all_with_commit_guard(&src, &dst, &destination_base, &publication_root, &commit_guard, mutation_lease)
            .await
            .expect("same-parent commit rename must not conflict with its own guard");

        assert!(!src.exists());
        assert_eq!(std::fs::read(dst).expect("read committed metadata"), b"metadata");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rename_all_concurrent_trash_renames_remove_every_rollback_directory() {
        let temp_dir = tempdir().expect("create temp dir");
        let trash = temp_dir.path().join(".rustfs.sys/tmp/.trash");
        std::fs::create_dir_all(&trash).expect("create trash directory");
        let publication_root = PublicationRoot::new(temp_dir.path()).expect("open publication root");
        let sources: Vec<_> = (0..16)
            .map(|index| {
                let source = temp_dir
                    .path()
                    .join(format!("bucket/{index}.mp4"))
                    .join(uuid::Uuid::new_v4().to_string());
                std::fs::create_dir_all(&source).expect("create rollback directory");
                std::fs::write(source.join("xl.meta.bkp"), b"rollback metadata").expect("write metadata backup");
                source
            })
            .collect();

        let results = futures::future::join_all(sources.iter().enumerate().map(|(index, source)| {
            super::rename_all_ignore_missing_source(source, trash.join(index.to_string()), &trash, &publication_root)
        }))
        .await;

        for (index, (source, result)) in sources.iter().zip(results).enumerate() {
            result.expect("concurrent rollback cleanup must reach the shared trash directory");
            assert!(!source.exists(), "rollback cleanup must not leave a directory in the bucket");
            assert_eq!(
                std::fs::read(trash.join(index.to_string()).join("xl.meta.bkp")).expect("read moved metadata backup"),
                b"rollback metadata",
                "trash staging must retain the complete backup"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_trash_rename_succeeds_during_concurrent_parent_preparation() {
        use std::os::windows::fs::OpenOptionsExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        use windows_sys::Win32::{
            Foundation::ERROR_SHARING_VIOLATION,
            Storage::FileSystem::{
                DELETE, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE, FILE_SHARE_READ,
                FILE_SHARE_WRITE,
            },
        };

        // Exercise the final parent both in the existing base walk and in the
        // creatable suffix walk. Neither may briefly deny write sharing.
        for nested_parent in [false, true] {
            let temp_dir = tempdir().expect("create temp dir");
            let tmp = temp_dir.path().join(".rustfs.sys/tmp");
            let trash = tmp.join(".trash");
            std::fs::create_dir_all(&trash).expect("create trash directory");
            let base = if nested_parent { &tmp } else { &trash };
            let publication_root = PublicationRoot::new(temp_dir.path()).expect("open publication root");
            let sources = ["first", "second"].map(|name| {
                let source = temp_dir
                    .path()
                    .join("bucket")
                    .join(name)
                    .join(uuid::Uuid::new_v4().to_string());
                std::fs::create_dir_all(&source).expect("create rollback directory");
                std::fs::write(source.join("xl.meta.bkp"), name.as_bytes()).expect("write metadata backup");
                source
            });
            let destinations = [trash.join("first"), trash.join("second")];
            let first_preparation = prepare_rename_with_retry(&sources[0], &destinations[0], base, &publication_root)
                .expect("prepare the first trash rename");
            let first_source = sources[0].clone();
            let first_destination = destinations[0].clone();
            let interleaved = Arc::new(AtomicBool::new(false));
            let interleaved_hook = Arc::clone(&interleaved);
            prepare_rename_test_hooks::queue_after_component_opened(&trash, move || {
                interleaved_hook.store(true, Ordering::Release);
                rename_prepared(&first_source, &first_destination, &first_preparation)
                    .expect("another preparation's first parent handle must allow the pending trash rename");
            });

            let second_preparation = prepare_rename_with_retry(&sources[1], &destinations[1], base, &publication_root)
                .expect("prepare the second trash rename");
            assert!(interleaved.load(Ordering::Acquire), "the competing parent-open window must be exercised");
            for path in [&tmp, &trash] {
                let err = std::fs::OpenOptions::new()
                    .access_mode(DELETE)
                    .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
                    .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                    .open(path)
                    .expect_err("pinned ancestors and final parents must exclude deletion");
                assert_eq!(
                    err.raw_os_error(),
                    Some(i32::try_from(ERROR_SHARING_VIOLATION).expect("Windows error code must fit i32"))
                );
            }
            rename_prepared(&sources[1], &destinations[1], &second_preparation).expect("publish the second trash rename");
            for (index, payload) in [b"first".as_slice(), b"second".as_slice()].into_iter().enumerate() {
                assert!(!sources[index].exists(), "both rollback directories must leave the bucket");
                assert_eq!(
                    std::fs::read(destinations[index].join("xl.meta.bkp")).expect("read the staged backup"),
                    payload
                );
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_rename_into_a_pinned_ancestor_succeeds_while_deletion_stays_excluded() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::ERROR_SHARING_VIOLATION,
            Storage::FileSystem::{
                DELETE, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE, FILE_SHARE_READ,
                FILE_SHARE_WRITE,
            },
        };

        // `bucket/parent` is an object directory and also the prefix of the
        // nested object `bucket/parent/child`. A guard on the nested object
        // pins `parent` as an ancestor while the parent object publishes a new
        // data directory into it by pathname.
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let parent = base.join("parent");
        let child = parent.join("child");
        std::fs::create_dir_all(&child).expect("create nested object directory");
        let staged = temp_dir.path().join("staged-data-dir");
        std::fs::create_dir(&staged).expect("create staged data directory");
        std::fs::write(staged.join("part.1"), b"payload").expect("write staged part");
        let publication_root = PublicationRoot::new(temp_dir.path()).expect("open publication root");
        let child_guard =
            super::mkdir_all_below_existing_base_std(&child, &base, &publication_root).expect("pin the nested object tree");

        let destination = parent.join(uuid::Uuid::new_v4().to_string());
        std::fs::rename(&staged, &destination).expect("a pinned ancestor must accept a rename into it");
        assert_eq!(std::fs::read(destination.join("part.1")).expect("read published part"), b"payload");

        let err = std::fs::OpenOptions::new()
            .access_mode(DELETE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&parent)
            .expect_err("the pinned ancestor must still refuse deletion");
        assert_eq!(
            err.raw_os_error(),
            Some(i32::try_from(ERROR_SHARING_VIOLATION).expect("Windows error code must fit i32"))
        );
        drop(child_guard);
    }

    #[cfg(windows)]
    #[test]
    fn windows_directory_pin_retries_a_transient_delete_holder_and_fails_closed_on_a_lasting_one() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::ERROR_SHARING_VIOLATION,
            Storage::FileSystem::{
                DELETE, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_DELETE,
                FILE_SHARE_READ, FILE_SHARE_WRITE, SYNCHRONIZE,
            },
        };

        // Open the prefix the way `RemoveDirectoryW` does while it prunes an
        // object prefix: delete access, every share mode granted.
        let open_like_a_pruner = |path: &Path| {
            std::fs::OpenOptions::new()
                .access_mode(DELETE | SYNCHRONIZE | FILE_READ_ATTRIBUTES)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(path)
                .expect("open the prefix for delete")
        };
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let publication_root = PublicationRoot::new(temp_dir.path()).expect("open publication root");

        let transient_name = uuid::Uuid::new_v4().to_string();
        let transient_prefix = base.join(&transient_name);
        std::fs::create_dir_all(&transient_prefix).expect("create transient prefix");
        let holder = Arc::new(std::sync::Mutex::new(Some(open_like_a_pruner(&transient_prefix))));
        let holder_for_hook = Arc::clone(&holder);
        let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let released_for_hook = Arc::clone(&released);
        prepare_rename_test_hooks::install_before_component_retry(std::ffi::OsStr::new(&transient_name), move || {
            holder_for_hook.lock().expect("holder mutex poisoned").take();
            released_for_hook.store(true, std::sync::atomic::Ordering::Release);
        });
        let child = transient_prefix.join("child");
        let guard = super::mkdir_all_below_existing_base_std(&child, &base, &publication_root)
            .expect("a pin must outlast a transient delete holder");
        assert!(
            released.load(std::sync::atomic::Ordering::Acquire),
            "the pin must have met the delete holder"
        );
        assert!(child.is_dir(), "the retried walk must still create the child");
        let err = std::fs::OpenOptions::new()
            .access_mode(DELETE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&transient_prefix)
            .expect_err("the retried pin must still exclude deletion");
        assert_eq!(err.raw_os_error(), i32::try_from(ERROR_SHARING_VIOLATION).ok());
        drop(guard);

        let lasting_prefix = base.join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&lasting_prefix).expect("create lasting prefix");
        let lasting_holder = open_like_a_pruner(&lasting_prefix);
        let Err(err) = super::mkdir_all_below_existing_base_std(&lasting_prefix.join("child"), &base, &publication_root) else {
            panic!("a pin must not wait forever on a lasting delete holder");
        };
        assert_eq!(err.raw_os_error(), i32::try_from(ERROR_SHARING_VIOLATION).ok());
        drop(lasting_holder);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_supports_same_parent_publication() {
        let temp_dir = tempdir().expect("create temp dir");
        let parent = temp_dir.path().join("metadata");
        let src = parent.join("temporary-format.json");
        let dst = parent.join("format.json");
        std::fs::create_dir(&parent).expect("create metadata directory");
        std::fs::write(&src, b"format").expect("write temporary format");

        rename_all(&src, &dst, &parent)
            .await
            .expect("same-parent reliable rename must not conflict with its source guard");

        assert!(!src.exists());
        assert_eq!(std::fs::read(dst).expect("read published format"), b"format");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_supports_child_to_parent_rollback_publication() {
        let temp_dir = tempdir().expect("create temp dir");
        let object_dir = temp_dir.path().join("bucket/object");
        let rollback_dir = object_dir.join("rollback-id");
        let src = rollback_dir.join("xl.meta.backup");
        let dst = object_dir.join("xl.meta");
        std::fs::create_dir_all(&rollback_dir).expect("create rollback directory");
        std::fs::write(&src, b"old-metadata").expect("write rollback metadata");
        std::fs::write(&dst, b"uncommitted-metadata").expect("write metadata to replace");
        let publication_root = PublicationRoot::new(temp_dir.path()).expect("open publication root above the object tree");

        super::rename_all_with_owner(&src, &dst, &object_dir, &publication_root, None)
            .await
            .expect("a rollback source below its destination parent must not conflict with its own guards");

        assert!(!src.exists());
        assert_eq!(std::fs::read(dst).expect("read restored metadata"), b"old-metadata");
    }

    #[cfg(windows)]
    #[test]
    fn windows_rename_all_rejects_unavailable_modern_file_ids() {
        assert!(!super::windows_file_id_is_available(&[0; 16]));
        assert!(!super::windows_file_id_is_available(&[u8::MAX; 16]));
        assert!(!super::windows_file_id_is_available(&[0; 8]));
        assert!(!super::windows_file_id_is_available(&[u8::MAX; 8]));

        let mut available = [0; 16];
        available[0] = 1;
        assert!(super::windows_file_id_is_available(&available));
    }

    #[cfg(windows)]
    #[test]
    fn windows_rename_all_retries_without_unsupported_readonly_flag() {
        use windows_sys::{
            Wdk::Storage::FileSystem::{
                FILE_RENAME_IGNORE_READONLY_ATTRIBUTE, FILE_RENAME_POSIX_SEMANTICS, FILE_RENAME_REPLACE_IF_EXISTS,
            },
            Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_DISK_FULL, ERROR_INVALID_PARAMETER},
        };

        let invalid_parameter = i32::try_from(ERROR_INVALID_PARAMETER).expect("Windows error code should fit i32");
        let access_denied = i32::try_from(ERROR_ACCESS_DENIED).expect("Windows error code should fit i32");
        let disk_full = i32::try_from(ERROR_DISK_FULL).expect("Windows error code should fit i32");
        let mut attempts = Vec::new();
        windows_extended_rename_with_compatibility_fallback(io::Error::from_raw_os_error(access_denied), |flags| {
            attempts.push(flags);
            if attempts.len() == 1 {
                Err(io::Error::from_raw_os_error(invalid_parameter))
            } else {
                Ok(())
            }
        })
        .expect("unsupported optional flags should use the compatible fallback");
        assert_eq!(
            attempts,
            vec![
                FILE_RENAME_REPLACE_IF_EXISTS | FILE_RENAME_POSIX_SEMANTICS | FILE_RENAME_IGNORE_READONLY_ATTRIBUTE,
                FILE_RENAME_REPLACE_IF_EXISTS | FILE_RENAME_POSIX_SEMANTICS,
            ]
        );

        let mut attempts = 0;
        let err = windows_extended_rename_with_compatibility_fallback(io::Error::from_raw_os_error(invalid_parameter), |_| {
            attempts += 1;
            Err(io::Error::from_raw_os_error(access_denied))
        })
        .expect_err("ordinary rename failures must not be retried with weaker flags");
        assert_eq!(attempts, 1);
        assert_eq!(err.raw_os_error(), Some(access_denied));

        let mut attempts = 0;
        let err = windows_extended_rename_with_compatibility_fallback(io::Error::from_raw_os_error(access_denied), |_| {
            attempts += 1;
            Err(io::Error::from_raw_os_error(invalid_parameter))
        })
        .expect_err("an unsupported extended rename must preserve the legacy error");
        assert_eq!(attempts, 2);
        assert_eq!(err.raw_os_error(), Some(access_denied));

        let mut attempts = 0;
        let err = windows_extended_rename_with_compatibility_fallback(io::Error::from_raw_os_error(access_denied), |_| {
            attempts += 1;
            if attempts == 1 {
                Err(io::Error::from_raw_os_error(invalid_parameter))
            } else {
                Err(io::Error::from_raw_os_error(disk_full))
            }
        })
        .expect_err("a supported extended rename failure must replace the stale legacy error");
        assert_eq!(attempts, 2);
        assert_eq!(err.raw_os_error(), Some(disk_full));
    }

    #[cfg(windows)]
    #[test]
    fn windows_native_root_identity_matches_directory_handles() {
        let temp = tempdir().expect("create native identity fixture");
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        std::fs::create_dir(&first).expect("create first root");
        std::fs::create_dir(&second).expect("create second root");
        let (_, first_anchor) = open_windows_publication_root(&first).expect("open first directory anchor");
        let (_, second_anchor) = open_windows_publication_root(&second).expect("open second directory anchor");
        let first_identity = windows_file_identity(first_anchor.handle.as_ref()).expect("query full first identity");
        let second_identity = windows_file_identity(second_anchor.handle.as_ref()).expect("query full second identity");

        assert_eq!(native_root_identity(&first), Some(first_identity));
        assert_eq!(native_root_identity(&first.join(".")), Some(first_identity));
        assert_eq!(native_root_identity(&second), Some(second_identity));
        assert_ne!(first_identity, second_identity, "distinct physical roots must have distinct identities");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_native_creation_witness_retains_started_history() {
        let temp = tempdir().expect("create native witness fixture");
        let root = std::fs::canonicalize(temp.path()).expect("canonical native root");
        let _publication_root = PublicationRoot::new(&root).expect("retain native directory anchor");
        let registration = register_native_publication_root(&root, &root.join(".")).expect("register same physical root");
        let backend: Arc<dyn super::super::local::LocalIoBackend> = Arc::new(super::super::local::StdBackend::new(root.clone()));
        let disk_id = uuid::Uuid::new_v4();
        let witness = registration
            .witness("published", disk_id, Arc::clone(&backend))
            .expect("fresh native witness");
        let bucket = root.join("published");

        super::super::fs::mkdir(&bucket)
            .await
            .expect("publish through the actual native entry");
        assert!(bucket.is_dir(), "the production entry must create the directory");
        assert!(!validate_native_creation_witnesses(std::slice::from_ref(&witness)));
        std::fs::remove_dir(&bucket).expect("remove published directory");
        assert!(registration.witness("published", disk_id, Arc::clone(&backend)).is_none());
        let reconnected = register_native_publication_root(&root, &root).expect("reconnect same physical root");
        assert!(reconnected.witness("published", disk_id, Arc::clone(&backend)).is_none());

        let unstarted = reconnected
            .witness("unstarted", disk_id, Arc::clone(&backend))
            .expect("untouched bucket keeps its witness");
        assert!(consume_native_creation_witnesses(std::slice::from_ref(&unstarted)));
        assert!(!validate_native_creation_witnesses(std::slice::from_ref(&unstarted)));
        assert!(reconnected.witness("unstarted", disk_id, backend).is_none());
    }

    #[cfg(windows)]
    #[test]
    fn windows_native_creation_witness_rejects_unknown_roots() {
        let temp = tempdir().expect("create unknown identity fixture");
        let root = temp.path().join("root");
        let other = temp.path().join("other");
        let file = temp.path().join("file");
        std::fs::create_dir(&root).expect("create native root");
        std::fs::create_dir(&other).expect("create distinct native root");
        std::fs::write(&file, b"not a directory").expect("create regular file");

        assert!(native_root_identity(&temp.path().join("missing")).is_none());
        assert!(native_root_identity(&file).is_none());
        assert!(register_native_publication_root(&root, &other).is_none());
        let registration = register_native_publication_root(&root, &root).expect("register actual native root");
        let backend: Arc<dyn super::super::local::LocalIoBackend> = Arc::new(super::super::local::StdBackend::new(root));
        registration.invalidate();
        assert!(registration.witness("unstarted", uuid::Uuid::new_v4(), backend).is_none());
    }

    #[cfg(windows)]
    #[test]
    fn windows_rename_all_legacy_file_identity_distinguishes_sources() {
        let temp_dir = tempdir().expect("create temp dir");
        let first_path = temp_dir.path().join("first");
        let second_path = temp_dir.path().join("second");
        std::fs::write(&first_path, b"first").expect("write first source");
        std::fs::write(&second_path, b"second").expect("write second source");
        let first = winapi_util::Handle::from_file(std::fs::File::open(first_path).expect("open first source"));
        let second = winapi_util::Handle::from_file(std::fs::File::open(second_path).expect("open second source"));

        let first_identity = windows_legacy_file_identity(&first).expect("query first legacy identity");
        assert_eq!(
            windows_legacy_file_identity(&first).expect("repeat first legacy identity"),
            first_identity
        );
        assert_ne!(
            windows_legacy_file_identity(&second).expect("query second legacy identity"),
            first_identity
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_replaces_a_read_only_destination() {
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        std::fs::create_dir(&base).expect("create destination base");
        let src = temp_dir.path().join("staged-object");
        let dst = base.join("xl.meta");
        std::fs::write(&src, b"new").expect("write staged object");
        std::fs::write(&dst, b"old").expect("write old destination");
        let mut permissions = std::fs::metadata(&dst).expect("inspect old destination").permissions();
        permissions.set_readonly(true);
        std::fs::set_permissions(&dst, permissions).expect("make old destination read-only");

        let result = rename_all(&src, &dst, &base).await;
        if result.is_err() && dst.exists() {
            let mut permissions = std::fs::metadata(&dst).expect("inspect failed destination").permissions();
            permissions.set_readonly(false);
            std::fs::set_permissions(&dst, permissions).expect("restore failed destination permissions");
        }
        result.expect("read-only destination replacement must match std::fs::rename");

        assert_eq!(std::fs::read(&dst).expect("read replacement"), b"new");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_replaces_an_open_destination() {
        use std::io::Read;
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE};

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        std::fs::create_dir(&base).expect("create destination base");
        let src = temp_dir.path().join("staged-object");
        let dst = base.join("xl.meta");
        std::fs::write(&src, b"new").expect("write staged object");
        std::fs::write(&dst, b"old").expect("write old destination");
        let mut open_destination = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(&dst)
            .expect("open destination with delete sharing");

        rename_all(&src, &dst, &base)
            .await
            .expect("an open destination that shares delete must remain replaceable");

        let mut old_contents = Vec::new();
        open_destination
            .read_to_end(&mut old_contents)
            .expect("read replaced file through its retained handle");
        assert_eq!(old_contents, b"old");
        assert_eq!(std::fs::read(&dst).expect("read replacement by path"), b"new");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_fails_closed_during_parent_reparse_mutation() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::GENERIC_WRITE,
            Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE},
        };

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let parent = base.join("object");
        let outside = temp_dir.path().join("outside");
        std::fs::create_dir_all(&parent).expect("create destination parent");
        std::fs::create_dir(&outside).expect("create outside target");
        let src = temp_dir.path().join("staged-object");
        let dst = parent.join("xl.meta");
        std::fs::write(&src, b"payload").expect("write staged object");

        let parent_for_hook = parent.clone();
        let outside_for_hook = outside.clone();
        let reparse_writer = Arc::new(std::sync::Mutex::new(None));
        let reparse_writer_for_hook = Arc::clone(&reparse_writer);
        windows_rename_test_hooks::install_before_publication(&dst, move || {
            let writable_parent = std::fs::OpenOptions::new()
                .access_mode(GENERIC_WRITE)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(&parent_for_hook)
                .map(winapi_util::Handle::from_file)
                .expect("open the retained parent for a concurrent reparse mutation");
            try_set_windows_mount_point(&writable_parent, &outside_for_hook)
                .expect("redirect the destination parent after it is pinned");
            *reparse_writer_for_hook.lock().expect("reparse writer mutex poisoned") = Some(writable_parent);
        });

        rename_all(&src, &dst, &base)
            .await
            .expect_err("publication must fail closed when the retained parent becomes a reparse point");

        assert!(src.exists(), "failed publication must retain its staged source");
        assert!(!outside.join("xl.meta").exists(), "reparse mutation must not redirect publication");
        let writable_parent = reparse_writer
            .lock()
            .expect("reparse writer mutex poisoned")
            .take()
            .expect("publication hook must retain the parent handle");
        try_delete_windows_mount_point(&writable_parent).expect("remove destination parent mount point");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_rejects_a_preexisting_reparse_base() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::GENERIC_WRITE,
            Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE},
        };

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let outside = temp_dir.path().join("outside");
        let src = temp_dir.path().join("staged-object");
        let dst = base.join("object").join("xl.meta");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::create_dir(&outside).expect("create outside target");
        std::fs::write(&src, b"payload").expect("write staged object");
        let writable_base = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&base)
            .map(winapi_util::Handle::from_file)
            .expect("open destination base for reparse mutation");
        try_set_windows_mount_point(&writable_base, &outside).expect("redirect the destination base");
        drop(writable_base);

        let err = rename_all(&src, &dst, &base)
            .await
            .expect_err("a reparse destination base must be rejected");

        assert!(matches!(err, DiskError::FileAccessDenied));
        assert!(src.exists(), "rejected publication must preserve the staged source");
        assert!(!outside.join("object").exists(), "reparse base must not redirect parent creation");
        let writable_base = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&base)
            .map(winapi_util::Handle::from_file)
            .expect("reopen destination base to remove its mount point");
        try_delete_windows_mount_point(&writable_base).expect("remove destination base mount point");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_rejects_a_preexisting_reparse_intermediate() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::GENERIC_WRITE,
            Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE},
        };

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let linked = base.join("linked");
        let outside = temp_dir.path().join("outside");
        let src = temp_dir.path().join("staged-object");
        let dst = linked.join("object").join("xl.meta");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::create_dir(&linked).expect("create intermediate directory");
        std::fs::create_dir(&outside).expect("create outside target");
        std::fs::write(&src, b"payload").expect("write staged object");
        let writable_intermediate = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&linked)
            .map(winapi_util::Handle::from_file)
            .expect("open intermediate directory for reparse mutation");
        try_set_windows_mount_point(&writable_intermediate, &outside).expect("redirect the intermediate directory");
        drop(writable_intermediate);

        let err = rename_all(&src, &dst, &base)
            .await
            .expect_err("a reparse destination intermediate must be rejected");

        assert!(matches!(err, DiskError::FileAccessDenied));
        assert!(src.exists(), "rejected publication must preserve the staged source");
        assert!(!outside.join("object").exists(), "reparse intermediate must not redirect parent creation");
        let writable_intermediate = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&linked)
            .map(winapi_util::Handle::from_file)
            .expect("reopen intermediate directory to remove its mount point");
        try_delete_windows_mount_point(&writable_intermediate).expect("remove intermediate mount point");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_rejects_a_reparse_ancestor_of_nested_base() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::GENERIC_WRITE,
            Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE},
        };

        let temp_dir = tempdir().expect("create temp dir");
        let storage = temp_dir.path().join("storage");
        let linked = storage.join("linked");
        let outside = temp_dir.path().join("outside");
        let outside_base = outside.join("bucket");
        let base = linked.join("bucket");
        let src = temp_dir.path().join("staged-object");
        let dst = base.join("object").join("xl.meta");
        std::fs::create_dir(&storage).expect("create storage root");
        std::fs::create_dir(&linked).expect("create base ancestor");
        std::fs::create_dir(&outside).expect("create outside target");
        std::fs::create_dir(&outside_base).expect("create terminal base through redirect target");
        std::fs::write(&src, b"payload").expect("write staged object");
        let writable_ancestor = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&linked)
            .map(winapi_util::Handle::from_file)
            .expect("open base ancestor for reparse mutation");
        try_set_windows_mount_point(&writable_ancestor, &outside).expect("redirect the base ancestor");
        drop(writable_ancestor);

        let err = rename_all(&src, &dst, &base)
            .await
            .expect_err("a reparse ancestor before a nested base must be rejected");

        assert!(matches!(err, DiskError::FileAccessDenied));
        assert!(src.exists(), "rejected publication must preserve the staged source");
        assert!(
            !outside_base.join("object").exists(),
            "a reparse ancestor must not redirect publication outside the guarded tree"
        );
        let writable_ancestor = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&linked)
            .map(winapi_util::Handle::from_file)
            .expect("reopen base ancestor to remove its mount point");
        try_delete_windows_mount_point(&writable_ancestor).expect("remove base ancestor mount point");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_rejects_a_reparse_ancestor_of_source_parent() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::GENERIC_WRITE,
            Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE},
        };

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let staging = temp_dir.path().join("staging");
        let linked = staging.join("linked");
        let outside = temp_dir.path().join("outside");
        let outside_parent = outside.join("parent");
        let src = linked.join("parent").join("staged-object");
        let dst = base.join("published-object");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::create_dir(&staging).expect("create staging root");
        std::fs::create_dir(&linked).expect("create source ancestor");
        std::fs::create_dir(&outside).expect("create outside target");
        std::fs::create_dir(&outside_parent).expect("create redirected source parent");
        std::fs::write(outside_parent.join("staged-object"), b"outside").expect("write redirected source object");
        let writable_ancestor = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&linked)
            .map(winapi_util::Handle::from_file)
            .expect("open source ancestor for reparse mutation");
        try_set_windows_mount_point(&writable_ancestor, &outside).expect("redirect the source ancestor");
        drop(writable_ancestor);

        let err = rename_all(&src, &dst, &base)
            .await
            .expect_err("a reparse ancestor before the source parent must be rejected");

        assert!(matches!(err, DiskError::FileAccessDenied));
        assert!(!dst.exists(), "rejected publication must not create a destination");
        assert_eq!(
            std::fs::read(outside_parent.join("staged-object")).expect("read unchanged redirected source"),
            b"outside"
        );
        let writable_ancestor = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&linked)
            .map(winapi_util::Handle::from_file)
            .expect("reopen source ancestor to remove its mount point");
        try_delete_windows_mount_point(&writable_ancestor).expect("remove source ancestor mount point");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_retry_retains_destination_identity() {
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let parent = base.join("object");
        let src = temp_dir.path().join("staged-directory");
        let dst = parent.join("published-directory");
        std::fs::create_dir_all(&parent).expect("create destination parent");
        std::fs::create_dir(&src).expect("create staged directory");

        let dst_for_first_attempt = dst.clone();
        windows_rename_test_hooks::install_before_publication(&dst, move || {
            std::fs::create_dir(&dst_for_first_attempt).expect("create conflicting destination directory");
            std::fs::write(dst_for_first_attempt.join("child"), b"occupied").expect("populate conflicting destination");
        });
        let parent_for_retry = parent.clone();
        let replacement = base.join("replacement-object");
        let replacement_for_retry = replacement.clone();
        let replacement_source = temp_dir.path().join("replacement-source");
        let src_for_retry = src.clone();
        let replacement_source_for_retry = replacement_source.clone();
        let dst_for_retry = dst.clone();
        windows_rename_test_hooks::install_before_rename_retry(&dst, move || {
            std::fs::rename(&parent_for_retry, &replacement_for_retry)
                .expect_err("the destination guard must remain held between rename attempts");
            std::fs::rename(&src_for_retry, &replacement_source_for_retry)
                .expect_err("the source handle must remain held between rename attempts");
            std::fs::remove_file(dst_for_retry.join("child")).expect("remove retry conflict child");
            std::fs::remove_dir(&dst_for_retry).expect("remove retry conflict directory");
        });
        windows_rename_test_hooks::observe_guard_generations(&dst);

        rename_all(&src, &dst, &base)
            .await
            .expect("the second rename attempt must publish through the original guard");

        let generations = windows_rename_test_hooks::take_guard_generations(&dst);
        assert_eq!(generations.len(), 2, "the retry test must observe both publication attempts");
        assert_eq!(generations[0], generations[1], "both attempts must retain the same destination guard");
        assert!(dst.is_dir(), "the staged directory must be published");
        assert!(!replacement.exists(), "the guarded destination parent must not be replaced");
        assert!(!replacement_source.exists(), "the guarded source entry must not be replaced");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_retry_recovers_from_a_transient_source_open_conflict() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE};

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let src = temp_dir.path().join("staged-object");
        let dst = base.join("published-object");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::write(&src, b"payload").expect("write staged object");
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(&src)
            .expect("retain a transient source writer");
        windows_rename_test_hooks::install_before_rename_retry(&dst, move || drop(writer));

        rename_all(&src, &dst, &base)
            .await
            .expect("the preparation retry must succeed after the writer closes");

        assert!(!src.exists());
        assert_eq!(std::fs::read(&dst).expect("read retried publication"), b"payload");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_retry_rejects_a_replaced_source_entry() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE};

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let src = temp_dir.path().join("staged-object");
        let original = temp_dir.path().join("original-staged-object");
        let dst = base.join("published-object");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::write(&src, b"original").expect("write staged object");
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(&src)
            .expect("retain a transient source writer");
        let src_for_retry = src.clone();
        let original_for_retry = original.clone();
        windows_rename_test_hooks::install_before_rename_retry(&dst, move || {
            drop(writer);
            std::fs::rename(&src_for_retry, &original_for_retry).expect("move the original staged object aside");
            std::fs::write(&src_for_retry, b"replacement").expect("install a replacement staged object");
        });

        let err = rename_all(&src, &dst, &base)
            .await
            .expect_err("a retry must not publish a replacement source entry");

        assert!(matches!(err, DiskError::FileCorrupt));
        assert!(!dst.exists(), "the replacement source must not be published");
        assert_eq!(std::fs::read(&src).expect("read replacement source"), b"replacement");
        assert_eq!(std::fs::read(&original).expect("read original source"), b"original");
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn windows_cancelled_rename_serializes_retry_until_preparation_finishes() {
        use std::os::windows::fs::OpenOptionsExt;
        use std::sync::mpsc;
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE};

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let src = temp_dir.path().join("staged-object");
        let retry_src = temp_dir.path().join("retry-staged-object");
        let dst = base.join("object");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::write(&src, b"payload").expect("write staged object");
        std::fs::write(&retry_src, b"retry-payload").expect("write retry staged object");
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(&src)
            .expect("retain a transient source writer");

        let (release_tx, release_rx) = mpsc::channel();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        windows_rename_test_hooks::install_before_rename_retry(&dst, move || {
            entered_tx.send(()).expect("signal preparation hook entry");
            release_rx.recv().expect("wait until the operation has been cancelled");
            drop(writer);
        });

        let destination = dst.clone();
        let retry_destination = dst.clone();
        let retry_base = base.clone();
        let rename = tokio::spawn(async move { rename_all(&src, &dst, &base).await });
        tokio::time::timeout(std::time::Duration::from_secs(30), entered_rx)
            .await
            .expect("timed out waiting for preparation to start before cancellation")
            .expect("preparation hook sender dropped before cancellation");
        rename.abort();
        let cancellation = tokio::time::timeout(std::time::Duration::from_secs(1), rename)
            .await
            .expect("the async waiter should observe cancellation without waiting for the blocking syscall")
            .expect_err("the aborted rename task should be cancelled");
        assert!(cancellation.is_cancelled(), "the rename waiter should report cancellation");

        let mut retry = tokio::spawn(async move { rename_all(&retry_src, &retry_destination, &retry_base).await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut retry)
                .await
                .is_err(),
            "a retry must wait while cancelled preparation still owns the destination namespace"
        );
        release_tx.send(()).expect("release preparation after cancellation");
        tokio::time::timeout(std::time::Duration::from_secs(10), retry)
            .await
            .expect("retry should finish after cancelled preparation releases the namespace")
            .expect("retry task should not panic")
            .expect("retry publication should succeed");
        assert_eq!(
            std::fs::read(destination).expect("read retried publication"),
            b"retry-payload",
            "the serialized retry must be the final destination value"
        );
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn windows_cancelled_rename_serializes_retry_until_publication_finishes() {
        use std::sync::mpsc;

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let src = temp_dir.path().join("staged-object");
        let retry_src = temp_dir.path().join("retry-staged-object");
        let dst = base.join("object");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::write(&src, b"payload").expect("write staged object");
        std::fs::write(&retry_src, b"retry-payload").expect("write retry staged object");

        let (release_tx, release_rx) = mpsc::channel();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        windows_rename_test_hooks::install_before_publication(&dst, move || {
            entered_tx.send(()).expect("signal publication hook entry");
            release_rx.recv().expect("wait until the operation has been cancelled");
        });

        let destination = dst.clone();
        let retry_destination = dst.clone();
        let retry_base = base.clone();
        let rename = tokio::spawn(async move { rename_all(&src, &dst, &base).await });
        tokio::time::timeout(std::time::Duration::from_secs(30), entered_rx)
            .await
            .expect("timed out waiting for publication to start before cancellation")
            .expect("publication hook sender dropped before cancellation");
        rename.abort();
        let cancellation = tokio::time::timeout(std::time::Duration::from_secs(1), rename)
            .await
            .expect("the async waiter should observe cancellation without waiting for publication")
            .expect_err("the aborted rename task should be cancelled");
        assert!(cancellation.is_cancelled(), "the rename waiter should report cancellation");

        let mut retry = tokio::spawn(async move { rename_all(&retry_src, &retry_destination, &retry_base).await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut retry)
                .await
                .is_err(),
            "a retry must wait while cancelled publication still owns the destination namespace"
        );
        release_tx.send(()).expect("release publication after cancellation");
        tokio::time::timeout(std::time::Duration::from_secs(10), retry)
            .await
            .expect("retry should finish after cancelled publication releases the namespace")
            .expect("retry task should not panic")
            .expect("retry publication should succeed");
        assert_eq!(
            std::fs::read(destination).expect("read retried publication"),
            b"retry-payload",
            "the serialized retry must be the final destination value"
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_rejects_a_source_reparse_entry() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::GENERIC_WRITE,
            Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE},
        };

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let src = temp_dir.path().join("staged-directory");
        let outside = temp_dir.path().join("outside");
        let dst = base.join("published-directory");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::create_dir(&src).expect("create source reparse entry");
        std::fs::create_dir(&outside).expect("create source target");
        std::fs::write(outside.join("marker"), b"outside").expect("write source target marker");
        let source_reparse = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&src)
            .map(winapi_util::Handle::from_file)
            .expect("open source reparse entry");
        try_set_windows_mount_point(&source_reparse, &outside).expect("redirect the staged source");
        drop(source_reparse);

        let publication_root = test_publication_root(&[&src, &dst, &base]);
        let source_parent_guard =
            lock_windows_directory_tree(src.parent().expect("source reparse entry must have a parent"), &publication_root)
                .expect("pin the source parent tree");
        let identity_error = match open_windows_rename_source_identity(&src, &source_parent_guard) {
            Ok(_) => panic!("a non-dedup source reparse entry must be rejected by its tag"),
            Err(err) => err,
        };
        assert_eq!(identity_error.to_string(), WINDOWS_RENAME_SOURCE_REPARSE_ERROR);
        let rename_error = match open_windows_rename_source(&src, &source_parent_guard) {
            Ok(_) => panic!("the rename handle must apply the same final-entry tag policy"),
            Err(err) => err,
        };
        assert_eq!(rename_error.to_string(), WINDOWS_RENAME_SOURCE_REPARSE_ERROR);

        let err = rename_all(&src, &dst, &base)
            .await
            .expect_err("a staged reparse point must not be published into the object tree");

        assert!(matches!(err, DiskError::FileAccessDenied));
        assert!(!dst.exists(), "rejected reparse publication must not create a destination");
        let retained_reparse = std::fs::OpenOptions::new()
            .access_mode(GENERIC_WRITE)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&src)
            .map(winapi_util::Handle::from_file)
            .expect("open retained source reparse entry");
        try_delete_windows_mount_point(&retained_reparse).expect("remove retained source reparse point");
        drop(retained_reparse);
        assert!(src.is_dir(), "failed publication must preserve the staged source entry");
        assert_eq!(std::fs::read(outside.join("marker")).expect("read unchanged target marker"), b"outside");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_keeps_the_source_parent_from_becoming_a_reparse_point() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::{
            Foundation::{ERROR_DIR_NOT_EMPTY, ERROR_SHARING_VIOLATION, GENERIC_WRITE},
            Storage::FileSystem::{
                DELETE, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE, FILE_SHARE_READ,
                FILE_SHARE_WRITE,
            },
        };

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let source_parent = temp_dir.path().join("staging");
        let outside = temp_dir.path().join("outside");
        let src = source_parent.join("staged-object");
        let dst = base.join("published-object");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::create_dir(&source_parent).expect("create source parent");
        std::fs::create_dir(&outside).expect("create outside target");
        std::fs::write(&src, b"original").expect("write original staged object");

        let source_parent_for_hook = source_parent.clone();
        let outside_for_hook = outside.clone();
        windows_rename_test_hooks::install_before_publication(&dst, move || {
            // The pin shares writes, so a writer can open the source parent,
            // but the parent still holds the staged entry and NTFS refuses to
            // turn a non-empty directory into a mount point.
            let writable_parent = std::fs::OpenOptions::new()
                .access_mode(GENERIC_WRITE)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(&source_parent_for_hook)
                .map(winapi_util::Handle::from_file)
                .expect("a write-sharing pin admits a concurrent writer");
            let err = try_set_windows_mount_point(&writable_parent, &outside_for_hook)
                .expect_err("the pinned source parent must not become a mount point");
            assert_eq!(err.raw_os_error(), i32::try_from(ERROR_DIR_NOT_EMPTY).ok());

            let err = std::fs::OpenOptions::new()
                .access_mode(DELETE)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(&source_parent_for_hook)
                .expect_err("the source-parent guard must exclude deletion and rename");
            assert_eq!(err.raw_os_error(), i32::try_from(ERROR_SHARING_VIOLATION).ok());
        });

        rename_all(&src, &dst, &base)
            .await
            .expect("source publication must use the anchored source parent");

        assert!(!src.exists(), "the original staged entry must be moved");
        assert_eq!(std::fs::read(&dst).expect("read published original object"), b"original");
        assert!(!outside.join("published-object").exists(), "publication must not escape the base");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_rename_all_allows_source_readers_but_excludes_writers_and_deleters() {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{DELETE, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE};

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        std::fs::create_dir(&base).expect("create destination base");
        let share_all = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;

        let readable_src = temp_dir.path().join("readable-stage");
        let readable_dst = base.join("readable-object");
        std::fs::write(&readable_src, b"reader").expect("write readable source");
        let _reader = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(share_all)
            .open(&readable_src)
            .expect("retain a source reader");
        rename_all(&readable_src, &readable_dst, &base)
            .await
            .expect("a retained reader must not block publication");
        assert_eq!(std::fs::read(&readable_dst).expect("read reader-compatible publication"), b"reader");

        let writable_src = temp_dir.path().join("writable-stage");
        let writable_dst = base.join("writable-object");
        std::fs::write(&writable_src, b"writer").expect("write writable source");
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .share_mode(share_all)
            .open(&writable_src)
            .expect("retain a source writer");
        rename_all(&writable_src, &writable_dst, &base)
            .await
            .expect_err("a retained writer must block publication");
        assert!(writable_src.exists(), "failed writer-conflicting publication must preserve its source");
        assert!(
            !writable_dst.exists(),
            "failed writer-conflicting publication must not create a destination"
        );
        drop(writer);

        let deletable_src = temp_dir.path().join("deletable-stage");
        let deletable_dst = base.join("deletable-object");
        std::fs::write(&deletable_src, b"deleter").expect("write deletable source");
        let deleter = std::fs::OpenOptions::new()
            .access_mode(DELETE)
            .share_mode(share_all)
            .open(&deletable_src)
            .expect("retain a source delete handle");
        rename_all(&deletable_src, &deletable_dst, &base)
            .await
            .expect_err("a retained delete handle must block duplicate publication");
        assert!(deletable_src.exists(), "failed delete-conflicting publication must preserve its source");
        assert!(
            !deletable_dst.exists(),
            "failed delete-conflicting publication must not create a destination"
        );
        drop(deleter);
    }

    #[cfg(windows)]
    #[test]
    fn windows_rename_all_preserves_directory_not_empty_error() {
        use windows_sys::Win32::Foundation::ERROR_DIR_NOT_EMPTY;

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let src = temp_dir.path().join("source-directory");
        let dst = base.join("destination-directory");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::create_dir(&src).expect("create source directory");
        std::fs::create_dir(&dst).expect("create destination directory");
        std::fs::write(dst.join("child"), b"occupied").expect("populate destination directory");
        let guard = mkdir_all_below_existing_base_std(&base, &base).expect("guard destination base");
        let publication_root = test_publication_root(&[&src, &dst, &base]);
        let source_parent_guard =
            lock_windows_directory_tree(src.parent().expect("source path must have a parent"), &publication_root)
                .expect("anchor source parent");
        let source = open_windows_rename_source(&src, &source_parent_guard).expect("anchor source entry");

        let err = rename_into_existing_parent(&dst, Some(&guard), &source)
            .expect_err("replacing a non-empty destination directory must fail");

        assert_eq!(err.raw_os_error(), i32::try_from(ERROR_DIR_NOT_EMPTY).ok());
        assert!(src.is_dir(), "failed directory replacement must preserve the source");
        assert!(dst.join("child").is_file(), "failed directory replacement must preserve the destination");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_guarded_parent_allows_same_and_descendant_publication() {
        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let parent = base.join("object");
        std::fs::create_dir_all(&parent).expect("create destination parent");
        let _guard = mkdir_all_below_existing_base_std(&parent, &base).expect("guard destination parent");
        let first_src = temp_dir.path().join("first-stage");
        let second_src = temp_dir.path().join("second-stage");
        std::fs::write(&first_src, b"first").expect("write first source");
        std::fs::write(&second_src, b"second").expect("write second source");

        rename_all(&first_src, parent.join("first"), &base)
            .await
            .expect("same-parent rename must succeed while a guard is held");
        rename_all(&second_src, parent.join("nested").join("second"), &base)
            .await
            .expect("descendant-parent rename must succeed while an ancestor guard is held");
        assert_eq!(std::fs::read(parent.join("first")).expect("read first destination"), b"first");
        assert_eq!(
            std::fs::read(parent.join("nested").join("second")).expect("read second destination"),
            b"second"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rename_parent_creation_rejects_symlinked_base() {
        use std::os::unix::fs::symlink;

        let temp_dir = tempdir().expect("create temp dir");
        let outside = temp_dir.path().join("outside");
        std::fs::create_dir(&outside).expect("create outside directory");
        let base = temp_dir.path().join("bucket");
        symlink(&outside, &base).expect("create symlinked base");

        mkdir_all_below_existing_base_std(&base.join("object"), &base).expect_err("symlinked base must be rejected");

        assert!(!outside.join("object").exists(), "parent creation must remain confined to the base");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rename_parent_creation_rejects_symlink_below_base() {
        use std::os::unix::fs::symlink;

        let temp_dir = tempdir().expect("create temp dir");
        let base = temp_dir.path().join("bucket");
        let outside = temp_dir.path().join("outside");
        std::fs::create_dir(&base).expect("create destination base");
        std::fs::create_dir(&outside).expect("create outside directory");
        symlink(&outside, base.join("linked")).expect("create symlink below base");

        mkdir_all_below_existing_base_std(&base.join("linked/object"), &base).expect_err("symlink below base must be rejected");

        assert!(
            !outside.join("object").exists(),
            "parent creation must not follow a symlink outside the base"
        );
    }

    #[tokio::test]
    async fn fsync_dir_succeeds_on_directory() {
        let temp_dir = tempdir().expect("create temp dir");

        fsync_dir(temp_dir.path()).await.expect("fsync dir must succeed");
    }

    async fn wait_for_dst_dir_fsync_group_commit_idle() {
        for _ in 0..100 {
            if dst_dir_fsync_group_commit_counts_for_test() == (0, 0) {
                return;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            dst_dir_fsync_group_commit_counts_for_test(),
            (0, 0),
            "dst dir fsync group registry must release idle groups and waiters"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn dst_dir_fsync_group_commit_default_off_uses_direct_fsync() {
        let temp_dir = tempdir().expect("create temp dir");
        let dir = temp_dir.path().join("object");
        std::fs::create_dir(&dir).expect("create object dir");

        fsync_dst_dir_group_commit_for_test(&dir, false)
            .await
            .expect("direct dst dir fsync should succeed");

        assert!(fsync_dir_recorder::was_fsynced(&dir), "default-off path must still fsync the dst dir");
        assert!(
            fsync_dir_recorder::grouped_batch_sizes(&dir).is_empty(),
            "default-off path must not enter the group commit coordinator"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn dst_dir_fsync_group_commit_batches_same_directory_waiters() {
        use std::sync::mpsc;
        let temp_dir = tempdir().expect("create temp dir");
        let dir = temp_dir.path().join("object");
        std::fs::create_dir(&dir).expect("create object dir");
        let (batch_entered_tx, batch_entered_rx) = mpsc::channel();
        let (release_batch_tx, release_batch_rx) = mpsc::channel();
        fsync_dir_recorder::set_before_group_batch(&dir, move || {
            batch_entered_tx.send(()).expect("signal first worker before freezing batch");
            release_batch_rx.recv().expect("wait until second waiter is queued");
        });

        let first_dir = dir.clone();
        let first = tokio::spawn(async move { fsync_dst_dir_group_commit_for_test(first_dir, true).await });
        tokio::task::spawn_blocking(move || batch_entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("batch hook waiter should run")
            .expect("first worker should reach the batch hook");

        let (second_enqueued_tx, second_enqueued_rx) = mpsc::channel();
        fsync_dir_recorder::set_after_group_enqueue(&dir, move || {
            second_enqueued_tx.send(()).expect("signal second waiter enqueue");
        });
        let second_dir = dir.clone();
        let second = tokio::spawn(async move { fsync_dst_dir_group_commit_for_test(second_dir, true).await });
        tokio::task::spawn_blocking(move || second_enqueued_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("enqueue hook waiter should run")
            .expect("second waiter should be enqueued");
        assert_eq!(
            dst_dir_fsync_group_commit_counts_for_test(),
            (1, 2),
            "second waiter must be queued before the first batch is released"
        );
        release_batch_tx.send(()).expect("release first batch");

        let (first_result, second_result) = tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(first, second) })
            .await
            .expect("same-directory fsync waiters should complete");
        first_result
            .expect("first waiter task should not panic")
            .expect("first waiter should observe successful fsync");
        second_result
            .expect("second waiter task should not panic")
            .expect("second waiter should observe successful fsync");

        assert_eq!(
            fsync_dir_recorder::grouped_batch_sizes(&dir),
            vec![2],
            "two waiters queued before the batch freezes must share exactly one dst dir fsync"
        );
        wait_for_dst_dir_fsync_group_commit_idle().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn dst_dir_fsync_group_commit_late_join_waits_for_next_fsync() {
        use std::sync::mpsc;
        let temp_dir = tempdir().expect("create temp dir");
        let dir = temp_dir.path().join("object");
        std::fs::create_dir(&dir).expect("create object dir");
        let (fsync_entered_tx, fsync_entered_rx) = mpsc::channel();
        let (release_fsync_tx, release_fsync_rx) = mpsc::channel();
        fsync_dir_recorder::set_before_grouped(&dir, move || {
            fsync_entered_tx.send(()).expect("signal first frozen batch");
            release_fsync_rx.recv().expect("wait until late waiter is queued");
        });

        let first_dir = dir.clone();
        let first = tokio::spawn(async move { fsync_dst_dir_group_commit_for_test(first_dir, true).await });
        tokio::task::spawn_blocking(move || fsync_entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("grouped fsync hook waiter should run")
            .expect("first batch should reach fsync");

        let second_dir = dir.clone();
        let second = tokio::spawn(async move { fsync_dst_dir_group_commit_for_test(second_dir, true).await });
        release_fsync_tx.send(()).expect("release first fsync");

        let (first_result, second_result) = tokio::time::timeout(Duration::from_secs(30), async { tokio::join!(first, second) })
            .await
            .expect("late waiter should complete after a second fsync");
        first_result
            .expect("first waiter task should not panic")
            .expect("first waiter should observe successful fsync");
        second_result
            .expect("second waiter task should not panic")
            .expect("late waiter should observe successful fsync");

        assert_eq!(
            fsync_dir_recorder::grouped_batch_sizes(&dir),
            vec![1, 1],
            "a waiter queued after the first batch is frozen must not be covered by the earlier fsync"
        );
        wait_for_dst_dir_fsync_group_commit_idle().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn dst_dir_fsync_group_commit_propagates_shared_fsync_failure() {
        let temp_dir = tempdir().expect("create temp dir");
        let dir = temp_dir.path().join("object");
        std::fs::create_dir(&dir).expect("create object dir");
        fsync_dir_recorder::set_grouped_failure(&dir, io::ErrorKind::Other);

        let err = fsync_dst_dir_group_commit_for_test(&dir, true)
            .await
            .expect_err("shared dst dir fsync failure must be returned to the waiter");

        assert_eq!(err.kind(), io::ErrorKind::Other);
        wait_for_dst_dir_fsync_group_commit_idle().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn grouped_fsync_physical_batch_keeps_all_owners_after_worker_cancellation() {
        use crate::disk::io_admission::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;
        let resources: [_; 3] = std::array::from_fn(|_| AdaptiveAdmission::new(NonZeroU16::new(1).expect("one unit"), 1));
        let temp_dir = tempdir().expect("fixture directory");
        let dir = temp_dir.path().canonicalize().expect("canonical fsync path");
        let first_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let second_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let first_owner = first_ctx.begin_namespace_commit();
        let second_owner = second_ctx.begin_namespace_commit();
        let first_probe = Arc::downgrade(&first_owner);
        let second_probe = Arc::downgrade(&second_owner);
        let disk_permits = Arc::new(Semaphore::new(2));
        let first_admission = acquire_file_sync_admission(disk_permits.clone())
            .await
            .expect("first disk slot");
        let second_admission = acquire_file_sync_admission(disk_permits.clone())
            .await
            .expect("second disk slot");
        let global_permits = Arc::new(Semaphore::new(1));
        let (first_rx, group) = with_background_resource_unit(resources[0].acquire().await, async {
            DST_DIR_FSYNC_GROUP_COMMIT
                .enqueue_opened(
                    OpenedDstDirFsyncGroup::open(&dir).expect("open first waiter directory"),
                    Some(first_owner),
                    Some(&first_admission),
                )
                .expect("queue first real waiter")
        })
        .await;
        let group = group.expect("first waiter starts the group");
        let (second_rx, second_worker) = with_background_resource_unit(resources[1].acquire().await, async {
            DST_DIR_FSYNC_GROUP_COMMIT
                .enqueue_opened(
                    OpenedDstDirFsyncGroup::open(&dir).expect("open second waiter directory"),
                    Some(second_owner),
                    Some(&second_admission),
                )
                .expect("queue second real waiter")
        })
        .await;
        assert!(second_worker.is_none(), "same directory must join the same batch");
        assert_eq!(group.inner.lock().pending.len(), 2);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let _hook =
            prepared_publication_test_hooks::install_at(prepared_publication_test_hooks::Stage::DirFsync, &dir, move || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv();
            });
        drop((first_admission, second_admission));
        let worker = tokio::spawn({
            let group = group.clone();
            let global_permits = global_permits.clone();
            async move { run_dst_dir_fsync_group_worker(group, &global_permits).await }
        });
        tokio::time::timeout(Duration::from_secs(5), entered_rx)
            .await
            .expect("batch must reach its physical fsync")
            .expect("physical fsync entry");
        assert_eq!(fsync_dir_recorder::grouped_batch_sizes(&dir), vec![2]);
        assert_eq!(global_permits.available_permits(), 0, "one physical sync must reserve the global slot");
        assert!(
            group.inner.lock().pending.is_empty(),
            "both waiters were transferred into the physical batch"
        );
        let queued_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let queued_owner = queued_ctx.begin_namespace_commit();
        let queued_probe = Arc::downgrade(&queued_owner);
        let queued_generation = queued_ctx.namespace_commit_generation();
        let (queued_rx, queued_worker) = with_background_resource_unit(resources[2].acquire().await, async {
            DST_DIR_FSYNC_GROUP_COMMIT
                .enqueue_opened(
                    OpenedDstDirFsyncGroup::open(&dir).expect("open queued waiter directory"),
                    Some(queued_owner),
                    None,
                )
                .expect("queue a waiter after the physical batch was frozen")
        })
        .await;
        assert!(queued_worker.is_none());
        assert_eq!(group.inner.lock().pending.len(), 1);
        drop((first_rx, second_rx));
        worker.abort();
        assert!(worker.await.expect_err("cancel the async batch owner").is_cancelled());
        assert!(queued_rx.await.is_err(), "an undispatched waiter must observe worker cancellation");
        assert!(queued_probe.upgrade().is_none());
        assert!(!queued_ctx.namespace_commits_pending());
        assert!(queued_ctx.namespace_commit_generation() > queued_generation);
        assert!(group.inner.lock().pending.is_empty());
        assert!(!group.inner.lock().worker_running);
        assert_eq!(DST_DIR_FSYNC_GROUP_COMMIT.counts_for_test(), (0, 0));
        let first_pending = first_ctx.namespace_commits_pending() && first_probe.upgrade().is_some();
        let second_pending = second_ctx.namespace_commits_pending() && second_probe.upgrade().is_some();
        let retained_resources = resources.each_ref().map(|gate| gate.snapshot().active);
        let retained_disk_permits = disk_permits.available_permits();
        let released_global_permits = global_permits.available_permits();
        let generations = (first_ctx.namespace_commit_generation(), second_ctx.namespace_commit_generation());
        drop(release_tx);
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&group.dir_file) != 1
                || first_probe.upgrade().is_some()
                || second_probe.upgrade().is_some()
                || first_ctx.namespace_commits_pending()
                || second_ctx.namespace_commits_pending()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("physical fsync must release every batch owner");
        assert_eq!(
            retained_resources,
            [1, 1, 0],
            "physical batch retains each producer; queued cancellation releases its unit"
        );
        assert_eq!(resources.each_ref().map(|gate| gate.snapshot().active), [0; 3]);
        assert!(fsync_dir_recorder::was_fsynced(&dir), "the detached syscall must really execute");
        assert!(
            first_pending && second_pending,
            "one physical batch must preserve both independent namespace owners"
        );
        assert!(!first_ctx.namespace_commits_pending());
        assert!(!second_ctx.namespace_commits_pending());
        assert!(first_ctx.namespace_commit_generation() > generations.0);
        assert!(second_ctx.namespace_commit_generation() > generations.1);
        assert_eq!(retained_disk_permits, 0, "both disk slots must survive abort while the syscall runs");
        assert_eq!(released_global_permits, 1, "abort must restore capacity for other disks");
        assert_eq!(disk_permits.available_permits(), 2, "both disk slots return after fsync");
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn grouped_fsync_propagates_closed_global_limit_without_syncing() {
        let directory = tempdir().expect("fixture directory");
        let disk_permits = Arc::new(Semaphore::new(1));
        let admission = acquire_file_sync_admission(disk_permits.clone()).await.expect("disk slot");
        let (result, worker) = DST_DIR_FSYNC_GROUP_COMMIT
            .enqueue_opened(
                OpenedDstDirFsyncGroup::open(directory.path()).expect("open fixture"),
                None,
                Some(&admission),
            )
            .expect("enqueue waiter");
        drop(admission);
        let global_permits = Semaphore::new(0);
        global_permits.close();
        run_dst_dir_fsync_group_worker(worker.expect("first waiter starts worker"), &global_permits).await;

        let error = result
            .await
            .expect("worker reports completion")
            .expect_err("closed limiter must reject fsync");
        assert_eq!(&*error.message, "global file sync concurrency limiter closed");
        assert!(!fsync_dir_recorder::was_fsynced(directory.path()));
        assert_eq!(disk_permits.available_permits(), 1);
        assert_eq!(DST_DIR_FSYNC_GROUP_COMMIT.counts_for_test(), (0, 0));
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn grouped_fsync_unpolled_worker_releases_queued_owner() {
        let temp_dir = tempdir().expect("fixture directory");
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let owner = ctx.begin_namespace_commit();
        let probe = Arc::downgrade(&owner);
        let generation = ctx.namespace_commit_generation();
        let (rx, group) = DST_DIR_FSYNC_GROUP_COMMIT
            .enqueue_opened(
                OpenedDstDirFsyncGroup::open(temp_dir.path()).expect("open queued waiter directory"),
                Some(owner),
                None,
            )
            .expect("queue a real waiter");
        let group = group.expect("first waiter starts the group");
        let worker = run_dst_dir_fsync_group_worker(group.clone(), &FILE_SYNC_PERMITS);
        assert!(ctx.namespace_commits_pending());
        drop(worker);
        assert!(rx.await.is_err(), "shutdown before first poll must release the waiter");
        assert!(probe.upgrade().is_none());
        assert!(!ctx.namespace_commits_pending());
        assert!(ctx.namespace_commit_generation() > generation);
        assert!(group.inner.lock().pending.is_empty());
        assert!(!group.inner.lock().worker_running);
        assert_eq!(DST_DIR_FSYNC_GROUP_COMMIT.counts_for_test(), (0, 0));
        assert!(
            fsync_dir_recorder::grouped_batch_sizes(temp_dir.path()).is_empty(),
            "the dropped future must not dispatch a physical batch"
        );
    }

    #[cfg(unix)]
    #[test]
    fn stale_idle_group_cleanup_preserves_successor_registration() {
        let temp_dir = tempdir().expect("fixture directory");
        let registry = DstDirFsyncGroupCommit::default();
        let (mut first_rx, first_worker) = registry.enqueue_for_test(temp_dir.path()).expect("enqueue first worker");
        let old_group = first_worker.expect("first waiter starts a worker");
        // W1 has completed its batch and marked G idle, but has not cleaned G up.
        let first_waiter = old_group.inner.lock().pending.pop_front().expect("first batch waiter");
        registry.complete_batch(1);
        old_group.inner.lock().worker_running = false;

        let (mut second_rx, second_worker) = registry.enqueue_for_test(temp_dir.path()).expect("enqueue second worker");
        let reused_group = second_worker.expect("idle G starts another worker");
        assert!(Arc::ptr_eq(&old_group, &reused_group));
        let second_waiter = reused_group.inner.lock().pending.pop_front().expect("second batch waiter");
        registry.complete_batch(1);
        reused_group.inner.lock().worker_running = false;
        registry.remove_idle_group(&reused_group);
        assert_eq!(registry.counts_for_test(), (0, 0), "normal idle cleanup must remove G");
        assert!(second_waiter.result_tx.send(Ok(())).is_ok());
        assert!(second_rx.try_recv().expect("second worker reports completion").is_ok());

        let (mut successor_rx, successor_worker) = registry.enqueue_for_test(temp_dir.path()).expect("enqueue successor");
        let successor = successor_worker.expect("successor starts a new group");
        assert!(!Arc::ptr_eq(&old_group, &successor));
        assert_eq!(registry.counts_for_test(), (1, 1));
        // W1 resumes with its old Arc after W2 removed G and W3 installed G2.
        registry.remove_idle_group(&old_group);
        assert!(first_waiter.result_tx.send(Ok(())).is_ok());
        assert!(first_rx.try_recv().expect("first worker reports completion").is_ok());
        assert!(
            registry
                .inner
                .lock()
                .groups
                .get(&successor.key)
                .is_some_and(|registered| Arc::ptr_eq(registered, &successor)),
            "stale cleanup must retain the exact successor Arc"
        );
        assert_eq!(registry.counts_for_test(), (1, 1));
        assert!(successor.inner.lock().worker_running);
        assert_eq!(successor.inner.lock().pending.len(), 1);
        assert!(matches!(successor_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)));

        let (_joined_rx, new_worker) = registry.enqueue_for_test(temp_dir.path()).expect("join successor");
        assert!(new_worker.is_none(), "a later waiter must join G2 instead of creating G3");
        assert_eq!(successor.inner.lock().pending.len(), 2);
        assert_eq!(registry.counts_for_test(), (1, 2));
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn stale_idle_cleanup_then_unpolled_worker_drop_releases_waiter_budget() {
        wait_for_dst_dir_fsync_group_commit_idle().await;
        let temp_dir = tempdir().expect("fixture directory");
        let (old_rx, old_worker) = DST_DIR_FSYNC_GROUP_COMMIT
            .enqueue_for_test(temp_dir.path())
            .expect("enqueue old group");
        let old_group = old_worker.expect("old group starts a worker");
        tokio::time::timeout(
            Duration::from_secs(5),
            run_dst_dir_fsync_group_worker(old_group.clone(), &FILE_SYNC_PERMITS),
        )
        .await
        .expect("old worker must finish its actual fsync");
        assert!(old_rx.await.expect("old worker reports completion").is_ok());
        assert!(fsync_dir_recorder::was_fsynced(temp_dir.path()));
        assert_eq!(fsync_dir_recorder::grouped_batch_sizes(temp_dir.path()), vec![1]);
        assert_eq!(DST_DIR_FSYNC_GROUP_COMMIT.counts_for_test(), (0, 0));

        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let owner = ctx.begin_namespace_commit();
        let probe = Arc::downgrade(&owner);
        let generation = ctx.namespace_commit_generation();
        let (rx, successor_worker) = DST_DIR_FSYNC_GROUP_COMMIT
            .enqueue_opened(
                OpenedDstDirFsyncGroup::open(temp_dir.path()).expect("open successor directory"),
                Some(owner),
                None,
            )
            .expect("enqueue successor owner");
        let successor = successor_worker.expect("successor starts a new group");
        assert!(!Arc::ptr_eq(&old_group, &successor));
        let worker = run_dst_dir_fsync_group_worker(successor.clone(), &FILE_SYNC_PERMITS);
        // The stale Arc represents W1 resuming after another worker removed G.
        DST_DIR_FSYNC_GROUP_COMMIT.remove_idle_group(&old_group);
        assert!(ctx.namespace_commits_pending());
        assert!(probe.upgrade().is_some());
        drop(worker);
        let channel_closed = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("dropping the unpolled worker must release its channel")
            .is_err();
        let counts_after_drop = DST_DIR_FSYNC_GROUP_COMMIT.counts_for_test();
        let owner_released = probe.upgrade().is_none();
        let namespace_pending = ctx.namespace_commits_pending();
        let generation_after_drop = ctx.namespace_commit_generation();
        let successor_pending = successor.inner.lock().pending.len();
        let worker_running = successor.inner.lock().worker_running;
        // Preserve the observed result before cleanup, so a RED run cannot leak
        // its phantom count into unrelated tests in the same process.
        clear_dst_dir_fsync_group_commit_for_test();
        assert!(channel_closed);
        assert!(owner_released);
        assert!(!namespace_pending);
        assert!(generation_after_drop > generation);
        assert_eq!(successor_pending, 0);
        assert!(!worker_running);
        assert_eq!(
            fsync_dir_recorder::grouped_batch_sizes(temp_dir.path()),
            vec![1],
            "dropping the successor before its first poll must not dispatch another fsync"
        );
        assert_eq!(counts_after_drop, (0, 0), "stale cleanup must not strand a phantom waiter");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn dst_dir_fsync_group_commit_cancellation_releases_waiter_state() {
        use std::sync::mpsc;
        let temp_dir = tempdir().expect("create temp dir");
        let dir = temp_dir.path().join("object");
        std::fs::create_dir(&dir).expect("create object dir");
        let (fsync_entered_tx, fsync_entered_rx) = mpsc::channel();
        let (release_fsync_tx, release_fsync_rx) = mpsc::channel();
        fsync_dir_recorder::set_before_grouped(&dir, move || {
            fsync_entered_tx.send(()).expect("signal grouped fsync");
            release_fsync_rx.recv().expect("wait for cancellation");
        });

        let cancelled_dir = dir.clone();
        let cancelled = tokio::spawn(async move { fsync_dst_dir_group_commit_for_test(cancelled_dir, true).await });
        tokio::task::spawn_blocking(move || fsync_entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("grouped fsync hook waiter should run")
            .expect("first grouped fsync should start");
        cancelled.abort();
        assert!(
            cancelled
                .await
                .expect_err("cancelled waiter task should abort")
                .is_cancelled(),
            "waiter cancellation must be observable"
        );
        release_fsync_tx.send(()).expect("release grouped fsync");

        fsync_dst_dir_group_commit_for_test(&dir, true)
            .await
            .expect("a later waiter should not be blocked by cancelled waiter state");
        wait_for_dst_dir_fsync_group_commit_idle().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn dst_dir_fsync_group_commit_recreated_directory_gets_new_group() {
        use std::sync::mpsc;
        let temp_dir = tempdir().expect("create temp dir");
        let dir = temp_dir.path().join("object");
        std::fs::create_dir(&dir).expect("create object dir");
        let (fsync_entered_tx, fsync_entered_rx) = mpsc::channel();
        let (release_fsync_tx, release_fsync_rx) = mpsc::channel();
        let dir_for_hook = dir.clone();
        fsync_dir_recorder::set_before_grouped(&dir, move || {
            std::fs::remove_dir(&dir_for_hook).expect("remove old object dir");
            std::fs::create_dir(&dir_for_hook).expect("recreate object dir at the same path");
            fsync_entered_tx.send(()).expect("signal grouped fsync");
            release_fsync_rx.recv().expect("wait until recreated dir is enqueued");
        });

        let first_dir = dir.clone();
        let first = tokio::spawn(async move { fsync_dst_dir_group_commit_for_test(first_dir, true).await });
        tokio::task::spawn_blocking(move || fsync_entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("grouped fsync hook waiter should run")
            .expect("first grouped fsync should start");

        let (_result_rx, worker) = DST_DIR_FSYNC_GROUP_COMMIT
            .enqueue_for_test(&dir)
            .expect("recreated dir should enqueue separately");
        assert!(worker.is_some(), "same path with a new inode must not join the stale in-flight group");
        assert_eq!(
            dst_dir_fsync_group_commit_counts_for_test().0,
            2,
            "old and recreated directory identities must be tracked as separate active groups"
        );

        release_fsync_tx.send(()).expect("release grouped fsync");
        first
            .await
            .expect("first waiter task should not panic")
            .expect("first stale directory fd should still fsync successfully");
        clear_dst_dir_fsync_group_commit_for_test();
        assert_eq!(
            dst_dir_fsync_group_commit_counts_for_test(),
            (0, 0),
            "test registry cleanup must release the unstarted recreated-directory waiter"
        );
    }

    #[test]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    fn dst_dir_fsync_group_commit_rejects_active_group_overflow() {
        let temp_dir = tempdir().expect("create temp dir");
        let mut receivers = Vec::new();
        for index in 0..MAX_DST_DIR_FSYNC_GROUPS {
            let dir = temp_dir.path().join(format!("object-{index}"));
            std::fs::create_dir(&dir).expect("create object dir");
            let (result_rx, _worker) = DST_DIR_FSYNC_GROUP_COMMIT
                .enqueue_for_test(&dir)
                .expect("group below cap should enqueue");
            receivers.push(result_rx);
        }
        let overflow_dir = temp_dir.path().join("overflow");
        std::fs::create_dir(&overflow_dir).expect("create overflow dir");

        let err = match DST_DIR_FSYNC_GROUP_COMMIT.enqueue_for_test(&overflow_dir) {
            Ok(_) => panic!("active group max+1 must fail closed"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        clear_dst_dir_fsync_group_commit_for_test();
        assert_eq!(dst_dir_fsync_group_commit_counts_for_test(), (0, 0));
        drop(receivers);
    }

    #[test]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    fn dst_dir_fsync_group_commit_rejects_waiter_overflow() {
        let temp_dir = tempdir().expect("create temp dir");
        let dir = temp_dir.path().join("object");
        std::fs::create_dir(&dir).expect("create object dir");
        let mut receivers = Vec::new();
        for _ in 0..MAX_DST_DIR_FSYNC_WAITERS {
            let (result_rx, _worker) = DST_DIR_FSYNC_GROUP_COMMIT
                .enqueue_for_test(&dir)
                .expect("waiter below cap should enqueue");
            receivers.push(result_rx);
        }

        let err = match DST_DIR_FSYNC_GROUP_COMMIT.enqueue_for_test(&dir) {
            Ok(_) => panic!("waiter max+1 must fail closed"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        clear_dst_dir_fsync_group_commit_for_test();
        assert_eq!(dst_dir_fsync_group_commit_counts_for_test(), (0, 0));
        drop(receivers);
    }

    #[tokio::test]
    async fn file_sync_admission_is_reused_across_commit_barriers() {
        let temp_dir = tempdir().expect("create temp dir");
        let limiter = Arc::new(Semaphore::new(1));
        let lease = acquire_namespace_mutation_lease(temp_dir.path()).await;
        let admission = acquire_file_sync_admission(limiter.clone())
            .await
            .expect("first commit should acquire admission");

        run_blocking_namespace_file_sync_operation(lease.clone(), &admission, || Ok(()))
            .await
            .expect("first barrier should complete under the admission");
        let mut waiting = Box::pin(acquire_file_sync_admission(limiter));
        assert!(
            futures::poll!(&mut waiting).is_pending(),
            "another commit must remain queued between durability barriers"
        );
        run_blocking_namespace_file_sync_operation(lease, &admission, || Ok(()))
            .await
            .expect("later barrier should reuse admission without requeuing");

        drop(admission);
        tokio::time::timeout(Duration::from_secs(30), waiting)
            .await
            .expect("queued commit should acquire admission after release")
            .expect("queued commit should acquire admission");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_file_sync_waiter_keeps_disk_admission_until_blocking_work_finishes() {
        use std::sync::mpsc;

        let temp_dir = tempdir().expect("create temp dir");
        let limiter = Arc::new(Semaphore::new(1));
        let global_permits = Arc::new(Semaphore::new(1));
        let lease = acquire_namespace_mutation_lease(temp_dir.path()).await;
        let admission = acquire_file_sync_admission(limiter.clone())
            .await
            .expect("file sync admission should be acquired");
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let waiter_global_permits = global_permits.clone();
        let waiter = tokio::spawn(async move {
            run_cancellable_blocking_namespace_file_sync_operation_with_global(
                lease,
                &admission,
                waiter_global_permits.as_ref(),
                move |_| {
                    entered_tx.send(()).expect("signal blocking work");
                    release_rx.recv().expect("wait for blocking work release");
                    Ok(())
                },
            )
            .await
        });

        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("blocking work waiter should run")
            .expect("blocking work should start");
        waiter.abort();
        assert!(waiter.await.expect_err("waiter should be cancelled").is_cancelled());
        let returned_global_permit = global_permits
            .try_acquire()
            .expect("cancelled waiter must return global capacity for healthy disks");
        assert!(
            limiter.clone().try_acquire_owned().is_err(),
            "cancelled waiter must not return disk capacity while blocking work is active"
        );

        release_tx.send(()).expect("release blocking work");
        let _returned_permit = tokio::time::timeout(Duration::from_secs(30), limiter.acquire_owned())
            .await
            .expect("disk capacity should return after blocking work finishes")
            .expect("disk limiter should remain open");
        drop(returned_global_permit);
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_syncs_regular_files_and_dir() {
        let temp_dir = tempdir().expect("create temp dir");
        std::fs::write(temp_dir.path().join("part.1"), b"shard-one").expect("write part.1");
        std::fs::write(temp_dir.path().join("part.2"), b"shard-two").expect("write part.2");
        std::fs::create_dir(temp_dir.path().join("subdir")).expect("create subdir");
        let _probe = file_sync_probe::set(temp_dir.path());

        sync_dir_files(temp_dir.path()).await.expect("sync dir files must succeed");

        assert_eq!(std::fs::read(temp_dir.path().join("part.1")).expect("read part.1"), b"shard-one");
        assert!(
            fsync_dir_recorder::was_fsynced(temp_dir.path()),
            "successful sequential sync must fsync the directory"
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn windows_sync_dir_files_opens_shards_for_flushing() {
        let temp_dir = tempdir().expect("create temp dir");
        std::fs::write(temp_dir.path().join("part.1"), b"shard").expect("write shard");
        let _probe = file_sync_probe::set(temp_dir.path());

        sync_dir_files(temp_dir.path())
            .await
            .expect("Windows shard handles must carry write access for FlushFileBuffers");
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_parallelizes_large_directories() {
        let temp_dir = tempdir().expect("create temp dir");
        for index in 0..PARALLEL_FILE_SYNC_THRESHOLD {
            std::fs::write(temp_dir.path().join(format!("part.{index}")), b"shard").expect("write part");
        }
        let _probe = file_sync_probe::set_blocking(temp_dir.path());
        let path = temp_dir.path().to_path_buf();
        let task = tokio::spawn(async move { sync_dir_files_with_limiter(path, file_sync_limiter()).await });
        file_sync_probe::wait_for_active(MAX_PARALLEL_FILE_SYNCS).await;

        assert!(file_sync_probe::peak() > 1, "large directories must sync more than one file concurrently");
        assert!(
            file_sync_probe::peak() <= MAX_PARALLEL_FILE_SYNCS.min(TEST_GLOBAL_FILE_SYNCS),
            "file sync concurrency must remain bounded"
        );
        file_sync_probe::release();
        task.await
            .expect("join parallel file sync")
            .expect("parallel file sync must succeed");
        assert!(
            fsync_dir_recorder::was_fsynced(temp_dir.path()),
            "successful parallel sync must fsync the directory"
        );
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_keeps_small_directories_sequential() {
        let temp_dir = tempdir().expect("create temp dir");
        for index in 0..(PARALLEL_FILE_SYNC_THRESHOLD - 1) {
            std::fs::write(temp_dir.path().join(format!("part.{index}")), b"shard").expect("write part");
        }
        let _probe = file_sync_probe::set_blocking(temp_dir.path());
        let path = temp_dir.path().to_path_buf();
        let task = tokio::spawn(async move { sync_dir_files_with_limiter(path, file_sync_limiter()).await });
        file_sync_probe::wait_for_active(1).await;

        assert_eq!(file_sync_probe::peak(), 1, "small directories must avoid parallel task overhead");
        file_sync_probe::release();
        task.await
            .expect("join sequential file sync")
            .expect("sequential file sync must succeed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(file_sync_probe)]
    async fn file_fdatasync_group_commit_default_off_keeps_small_directory_serial() {
        let _group_commit = set_file_fdatasync_group_commit_for_test(false);
        let temp_dir = tempdir().expect("create temp dir");
        std::fs::write(temp_dir.path().join("part.1"), b"shard").expect("write part");
        let _probe = file_sync_probe::set_blocking(temp_dir.path());
        let path = temp_dir.path().to_path_buf();
        let task = tokio::spawn(async move { sync_dir_files_with_limiter(path, file_sync_limiter()).await });
        file_sync_probe::wait_for_active(1).await;

        assert_eq!(
            file_sync_probe::group_batches(),
            Vec::<usize>::new(),
            "default-off small directory sync must not enter the file fdatasync group coordinator"
        );
        file_sync_probe::release();
        task.await
            .expect("join default-off file sync")
            .expect("default-off file sync must succeed");
        assert!(
            fsync_dir_recorder::was_fsynced(temp_dir.path()),
            "default-off successful sync must fsync the source directory"
        );
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (0, 0, 0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(file_sync_probe)]
    async fn file_fdatasync_group_commit_batches_same_disk_small_directories() {
        use std::sync::mpsc;

        let _group_commit = set_file_fdatasync_group_commit_for_test(true);
        set_file_fdatasync_group_commit_wait_for_test(0);
        clear_file_fdatasync_group_commit_for_test();
        let temp_dir = tempdir().expect("create temp dir");
        let first_dir = temp_dir.path().join("first");
        let second_dir = temp_dir.path().join("second");
        std::fs::create_dir(&first_dir).expect("create first dir");
        std::fs::create_dir(&second_dir).expect("create second dir");
        std::fs::write(first_dir.join("part.1"), b"first").expect("write first part");
        std::fs::write(second_dir.join("part.1"), b"second").expect("write second part");
        let _probe = file_sync_probe::set_blocking(temp_dir.path());
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_batch_tx, release_batch_rx) = mpsc::channel();
        file_sync_probe::set_before_group_batch(move || {
            entered_tx.send(()).expect("signal first file fdatasync group worker");
            release_batch_rx.recv().expect("wait until second waiter is queued");
        });

        let limiter = file_sync_limiter();
        let first_limiter = limiter.clone();
        let first_path = first_dir.clone();
        let first = tokio::spawn(async move { sync_dir_files_with_limiter(first_path, first_limiter).await });
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("group worker hook waiter should run")
            .expect("first file fdatasync group worker should start");

        let second_limiter = limiter.clone();
        let second_path = second_dir.clone();
        let second = tokio::spawn(async move { sync_dir_files_with_limiter(second_path, second_limiter).await });
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if file_fdatasync_group_commit_counts_for_test().1 == 2 {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second waiter should enqueue before releasing the grouped batch");
        release_batch_tx.send(()).expect("release group batch hook");
        file_sync_probe::wait_for_active(1).await;
        assert_eq!(file_sync_probe::attempts(), 1, "claimed files must not enter an independent sync");

        assert_eq!(
            file_sync_probe::group_batches(),
            vec![2],
            "same-disk small directory fdatasync waiters must share one observable batch"
        );
        file_sync_probe::release();
        first
            .await
            .expect("join first grouped file sync")
            .expect("first grouped file sync must succeed");
        second
            .await
            .expect("join second grouped file sync")
            .expect("second grouped file sync must succeed");
        assert!(
            fsync_dir_recorder::was_fsynced(&first_dir),
            "first source directory must still be fsynced"
        );
        assert!(
            fsync_dir_recorder::was_fsynced(&second_dir),
            "second source directory must still be fsynced"
        );
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (0, 0, 0));
    }

    async fn assert_file_fdatasync_follower_timeout_ownership(fail_sync: bool) {
        use std::sync::mpsc;

        let _group_commit = set_file_fdatasync_group_commit_for_test(true);
        set_file_fdatasync_group_commit_wait_for_test(0);
        file_fdatasync_group_commit_override::set_follower_timeout_micros(1_000);
        clear_file_fdatasync_group_commit_for_test();
        let temp_dir = tempdir().expect("create temp dir");
        let first_dir = temp_dir.path().join("first");
        let second_dir = temp_dir.path().join("second");
        std::fs::create_dir(&first_dir).expect("create leader dir");
        std::fs::create_dir(&second_dir).expect("create follower dir");
        std::fs::write(first_dir.join("part.1"), b"first").expect("write leader part");
        std::fs::write(second_dir.join("part.1"), b"second").expect("write follower part");
        let _probe = if fail_sync {
            file_sync_probe::set_failing_blocking(&second_dir)
        } else {
            file_sync_probe::set_blocking(&second_dir)
        };
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        file_sync_probe::set_before_group_batch(move || {
            entered_tx.send(()).expect("signal paused group worker");
            release_rx
                .recv_timeout(Duration::from_secs(30))
                .expect("release paused group worker");
        });
        let limiter = file_sync_limiter();
        let leader_limiter = limiter.clone();
        let leader_path = first_dir.clone();
        let leader = tokio::spawn(async move { sync_dir_files_with_limiter(leader_path, leader_limiter).await });
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("join group signal waiter")
            .expect("group worker paused before claiming files");
        let follower_path = second_dir.clone();
        let follower = tokio::spawn(async move { sync_dir_files_with_limiter(follower_path, limiter).await });
        if !fail_sync {
            file_sync_probe::wait_for_active(1).await;
            file_sync_probe::release();
        }
        let follower_result = tokio::time::timeout(Duration::from_secs(30), follower)
            .await
            .expect("follower completes while group worker is paused")
            .expect("join follower");
        let queued_counts = file_fdatasync_group_commit_counts_for_test();
        let follower_dir_synced = fsync_dir_recorder::was_fsynced(&second_dir);
        if follower_result.is_ok() {
            std::fs::rename(&second_dir, temp_dir.path().join("published")).expect("publish follower before group resumes");
        }
        release_tx.send(()).expect("resume original group worker");
        let leader_result = tokio::time::timeout(Duration::from_secs(30), leader)
            .await
            .expect("leader completes")
            .expect("join leader");
        assert_eq!(queued_counts, (1, 1, 1), "detached follower returns its group queue budget");
        assert!(
            leader_result.is_ok(),
            "original batch must never reopen the detached source: {leader_result:?}"
        );
        assert_eq!(file_sync_probe::group_batches(), vec![1], "only the leader remains in the original batch");
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (0, 0, 0));
        assert!(fsync_dir_recorder::was_fsynced(&first_dir));
        if fail_sync {
            assert!(follower_result.is_err(), "independent sync failure must reach the caller");
            assert!(!follower_dir_synced, "failed file sync must prevent directory fsync");
        } else {
            follower_result.expect("independent sync succeeds");
            assert!(follower_dir_synced, "follower must sync its source directory before publication");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(file_sync_probe)]
    async fn file_fdatasync_group_commit_follower_timeout_detaches_before_rename() {
        assert_file_fdatasync_follower_timeout_ownership(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(file_sync_probe)]
    async fn file_fdatasync_group_commit_follower_timeout_propagates_sync_failure() {
        assert_file_fdatasync_follower_timeout_ownership(true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(file_sync_probe)]
    async fn file_fdatasync_group_commit_empty_claim_preserves_successor_worker() {
        let _group_commit = set_file_fdatasync_group_commit_for_test(true);
        set_file_fdatasync_group_commit_wait_for_test(0);
        clear_file_fdatasync_group_commit_for_test();
        let root = tempdir().expect("create handoff root");
        let next_file = root.path().join("successor");
        std::fs::write(&next_file, b"successor").expect("stage successor file");
        let _probe = file_sync_probe::set(root.path());
        let limiter = file_sync_limiter();
        let first = FILE_FDATASYNC_GROUP_COMMIT
            .enqueue(limiter.clone(), vec![PathBuf::from("finished")], true)
            .expect("enqueue initial leader");
        let last = FILE_FDATASYNC_GROUP_COMMIT
            .enqueue(limiter.clone(), vec![PathBuf::from("detached")], true)
            .expect("enqueue last follower");
        let group = first.worker.expect("initial worker");
        let finished = {
            let mut state = group.inner.lock();
            let slot = state
                .pending
                .iter()
                .find(|(_, waiter)| waiter.wait_role == rustfs_io_metrics::PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_LEADER)
                .map(|(slot, _)| slot)
                .expect("leader slot");
            let finished = state.pending.remove(slot);
            state.pending_files -= finished.files.len();
            finished
        };
        FILE_FDATASYNC_GROUP_COMMIT.complete_batch(1, finished.files.len());
        drop(finished);
        let detached = FILE_FDATASYNC_GROUP_COMMIT
            .take_queued_follower(&last.follower.expect("last follower ticket"))
            .expect("last follower leaves before the next claim");
        drop(detached);
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (1, 0, 0));
        let (handoff_tx, handoff_rx) = oneshot::channel();
        let successor_limiter = limiter.clone();
        file_sync_probe::set_after_empty_group_batch(move || {
            let successor = FILE_FDATASYNC_GROUP_COMMIT
                .enqueue(successor_limiter, vec![next_file], false)
                .expect("enqueue during idle handoff");
            assert!(handoff_tx.send(successor).is_ok(), "deliver successor ownership");
        });
        tokio::spawn(run_file_fdatasync_group_worker(group))
            .await
            .expect("empty worker exits normally");
        let successor = tokio::time::timeout(Duration::from_secs(5), handoff_rx)
            .await
            .expect("idle hook must run")
            .expect("receive handoff");
        if successor.worker.is_none() {
            clear_file_fdatasync_group_commit_for_test();
            panic!("a request arriving after an empty claim must start a successor worker");
        }
        assert_eq!(
            file_fdatasync_group_commit_counts_for_test(),
            (1, 1, 1),
            "old idle cleanup preserves new work"
        );
        let worker = tokio::spawn(run_file_fdatasync_group_worker(successor.worker.expect("successor worker")));
        assert!(successor.result_rx.await.expect("successor response").is_ok());
        worker.await.expect("successor finishes");
        assert_eq!(file_sync_probe::attempts(), 1);
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (0, 0, 0));
    }

    #[tokio::test]
    async fn file_fdatasync_group_commit_follower_cannot_detach_claimed_batch() {
        let registry = FileFdatasyncGroupCommit::default();
        let limiter = Arc::new(Semaphore::new(1));
        let FileFdatasyncEnqueued {
            result_rx: _leader_rx,
            worker,
            follower: _,
        } = registry
            .enqueue(limiter.clone(), vec![PathBuf::from("leader")], true)
            .expect("enqueue leader");
        let FileFdatasyncEnqueued {
            result_rx: _follower_rx,
            worker: _,
            follower,
        } = registry
            .enqueue(limiter, vec![PathBuf::from("follower")], true)
            .expect("enqueue follower");
        let group = worker.expect("leader starts a worker");
        let follower = follower.expect("follower ticket");
        let batch = {
            let mut state = group.inner.lock();
            state.pending_files = 0;
            state.pending.drain().collect::<Vec<_>>()
        };
        assert!(
            registry.take_queued_follower(&follower).is_none(),
            "native batch has exclusive path ownership"
        );
        assert_eq!(registry.counts_for_test(), (1, 2, 2), "claimed work retains the registry budget");
        assert_eq!(batch.len(), 2);
    }

    #[tokio::test]
    async fn file_fdatasync_group_commit_disabled_timeout_has_no_follower_ticket() {
        let registry = FileFdatasyncGroupCommit::default();
        let limiter = Arc::new(Semaphore::new(1));
        let leader = registry
            .enqueue(limiter.clone(), vec![PathBuf::from("leader")], false)
            .expect("enqueue leader");
        let follower = registry
            .enqueue(limiter, vec![PathBuf::from("follower")], false)
            .expect("enqueue follower");
        assert!(leader.worker.is_some());
        assert!(follower.worker.is_none());
        assert!(
            follower.follower.is_none(),
            "disabled timeout avoids retaining a follower group reference"
        );
        assert_eq!(registry.counts_for_test(), (1, 2, 2));
    }

    #[tokio::test]
    async fn file_fdatasync_group_commit_stale_follower_cannot_take_reused_slot() {
        let registry = FileFdatasyncGroupCommit::default();
        let limiter = Arc::new(Semaphore::new(1));
        let first = registry
            .enqueue(limiter.clone(), vec![PathBuf::from("leader")], true)
            .expect("enqueue leader");
        let second = registry
            .enqueue(limiter.clone(), vec![PathBuf::from("claimed")], true)
            .expect("enqueue claimed follower");
        let group = first.worker.expect("leader starts worker");
        let stale = second.follower.expect("claimed follower ticket");
        let claimed = {
            let mut state = group.inner.lock();
            state.pending_files = 0;
            state.pending.drain().collect::<Vec<_>>()
        };
        let third = registry
            .enqueue(limiter.clone(), vec![PathBuf::from("next-first")], true)
            .expect("enqueue next batch");
        let fourth = registry
            .enqueue(limiter, vec![PathBuf::from("next-second")], true)
            .expect("reuse old slot");
        let current = fourth.follower.expect("current follower ticket");
        assert_eq!(stale.slot, current.slot, "fixture reuses the claimed follower's slab slot");
        assert_ne!(stale.id, current.id, "each enqueue has a distinct identity");
        assert!(
            registry.take_queued_follower(&stale).is_none(),
            "claimed follower cannot steal a later request"
        );
        let waiter = registry
            .take_queued_follower(&current)
            .expect("current ticket owns the queued work");
        assert_eq!(waiter.files, vec![PathBuf::from("next-second")]);
        assert_eq!(registry.counts_for_test(), (1, 3, 3), "only the current queued waiter returns its budget");
        drop((claimed, third, waiter));
    }

    #[test]
    fn file_fdatasync_group_commit_follower_timeout_duration_is_disabled_or_bounded() {
        assert_eq!(file_fdatasync_group_commit_follower_timeout_duration(0), Duration::ZERO);
        assert_eq!(file_fdatasync_group_commit_follower_timeout_duration(250), Duration::from_micros(250));
        assert_eq!(
            file_fdatasync_group_commit_follower_timeout_duration(u64::MAX),
            Duration::from_micros(1_000)
        );
    }

    #[test]
    fn file_fdatasync_group_commit_wait_duration_uses_default_and_cap() {
        assert_eq!(DEFAULT_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS, 0);
        assert_eq!(
            file_fdatasync_group_commit_wait_duration(DEFAULT_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS),
            Duration::ZERO
        );
        assert_eq!(file_fdatasync_group_commit_wait_duration(250), Duration::from_micros(250));
        assert_eq!(
            file_fdatasync_group_commit_wait_duration(MAX_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS),
            Duration::from_micros(MAX_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS)
        );
        assert_eq!(
            file_fdatasync_group_commit_wait_duration(u64::MAX),
            Duration::from_micros(MAX_FILE_FDATASYNC_GROUP_COMMIT_WAIT_MICROS)
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    #[serial_test::serial(file_sync_probe)]
    async fn file_fdatasync_group_commit_wait_budget_batches_late_follower() {
        use std::sync::mpsc;

        let _group_commit = set_file_fdatasync_group_commit_for_test(true);
        let wait_budget_micros = 1_000;
        let wait_budget = file_fdatasync_group_commit_wait_duration(wait_budget_micros);
        set_file_fdatasync_group_commit_wait_for_test(wait_budget_micros);
        clear_file_fdatasync_group_commit_for_test();
        let temp_dir = tempdir().expect("create temp dir");
        let first_dir = temp_dir.path().join("first");
        let second_dir = temp_dir.path().join("second");
        std::fs::create_dir(&first_dir).expect("create first dir");
        std::fs::create_dir(&second_dir).expect("create second dir");
        std::fs::write(first_dir.join("part.1"), b"first").expect("write first part");
        std::fs::write(second_dir.join("part.1"), b"second").expect("write second part");
        let _probe = file_sync_probe::set_blocking(temp_dir.path());
        let (entered_tx, entered_rx) = mpsc::channel();
        file_sync_probe::set_before_group_batch(move || {
            entered_tx.send(()).expect("signal first file fdatasync group worker");
        });

        let limiter = file_sync_limiter();
        let first_limiter = limiter.clone();
        let first_path = first_dir.clone();
        let first = tokio::spawn(async move { sync_dir_files_with_limiter(first_path, first_limiter).await });
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("group worker hook waiter should run")
            .expect("first file fdatasync group worker should start");

        let second_limiter = limiter.clone();
        let second_path = second_dir.clone();
        let second = tokio::spawn(async move { sync_dir_files_with_limiter(second_path, second_limiter).await });
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if file_fdatasync_group_commit_counts_for_test().1 == 2 {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second waiter should enqueue during the configured wait budget");
        tokio::time::advance(wait_budget).await;
        let batch_deadline = std::time::Instant::now() + Duration::from_secs(30);
        while file_sync_probe::group_batches().is_empty() {
            assert!(
                std::time::Instant::now() < batch_deadline,
                "timed out waiting for the wait-budget group batch; counts={:?}",
                file_fdatasync_group_commit_counts_for_test()
            );
            tokio::task::yield_now().await;
        }

        assert_eq!(
            file_sync_probe::group_batches(),
            vec![2],
            "configured wait budget should let a follower join the leader's batch"
        );
        file_sync_probe::release();
        first
            .await
            .expect("join first wait-budget file sync")
            .expect("first wait-budget file sync must succeed");
        second
            .await
            .expect("join second wait-budget file sync")
            .expect("second wait-budget file sync must succeed");
        assert!(
            fsync_dir_recorder::was_fsynced(&first_dir),
            "first source directory must still be fsynced"
        );
        assert!(
            fsync_dir_recorder::was_fsynced(&second_dir),
            "second source directory must still be fsynced"
        );
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (0, 0, 0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(file_sync_probe)]
    async fn file_fdatasync_group_commit_missing_source_does_not_skip_healthy_waiter() {
        use std::sync::mpsc;
        let _group_commit = set_file_fdatasync_group_commit_for_test(true);
        set_file_fdatasync_group_commit_wait_for_test(0);
        file_fdatasync_group_commit_override::set_follower_timeout_micros(0);
        clear_file_fdatasync_group_commit_for_test();
        let root = tempdir().expect("temporary batch root");
        let missing = root.path().join("missing");
        let healthy = root.path().join("healthy");
        std::fs::create_dir(&missing).expect("create missing source directory");
        std::fs::create_dir(&healthy).expect("create healthy source directory");
        std::fs::write(missing.join("part.1"), b"missing").expect("stage disappearing source");
        std::fs::write(healthy.join("part.1"), b"healthy").expect("stage healthy source");
        let _probe = file_sync_probe::set_blocking(root.path());
        file_sync_probe::release();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        file_sync_probe::set_before_group_batch(move || {
            entered_tx.send(()).expect("signal batch claim barrier");
            resume_rx.recv_timeout(Duration::from_secs(30)).expect("resume batch claim");
        });
        let limiter = file_sync_limiter();
        let first_limiter = limiter.clone();
        let first_path = missing.clone();
        let first = tokio::spawn(async move { sync_dir_files_with_limiter(first_path, first_limiter).await });
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("join claim barrier waiter")
            .expect("worker reaches claim barrier");
        let second_path = healthy.clone();
        let second = tokio::spawn(async move { sync_dir_files_with_limiter(second_path, limiter).await });
        tokio::time::timeout(Duration::from_secs(30), async {
            while file_fdatasync_group_commit_counts_for_test().1 != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both source directories enter the same batch");
        std::fs::remove_file(missing.join("part.1")).expect("remove queued source before native open");
        resume_tx.send(()).expect("resume physical batch");
        let first_result = tokio::time::timeout(Duration::from_secs(30), first)
            .await
            .expect("missing source finishes")
            .expect("join missing source");
        let second_result = tokio::time::timeout(Duration::from_secs(30), second)
            .await
            .expect("healthy source finishes")
            .expect("join healthy source");
        assert_eq!(first_result.expect_err("missing source must fail").kind(), io::ErrorKind::NotFound);
        assert!(second_result.is_ok(), "healthy waiter must run its own file sync: {second_result:?}");
        assert!(
            fsync_dir_recorder::was_fsynced(&healthy),
            "healthy source directory is synced before publication"
        );
        assert!(!fsync_dir_recorder::was_fsynced(&missing), "failed source must not reach directory fsync");
        assert_eq!(file_sync_probe::attempts(), 2, "every independent source receives a file-sync attempt");
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (0, 0, 0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(file_sync_probe)]
    async fn file_fdatasync_group_commit_failure_fails_all_waiters_before_dir_fsync() {
        use std::sync::mpsc;

        let _group_commit = set_file_fdatasync_group_commit_for_test(true);
        set_file_fdatasync_group_commit_wait_for_test(0);
        clear_file_fdatasync_group_commit_for_test();
        let temp_dir = tempdir().expect("create temp dir");
        let first_dir = temp_dir.path().join("first");
        let second_dir = temp_dir.path().join("second");
        std::fs::create_dir(&first_dir).expect("create first dir");
        std::fs::create_dir(&second_dir).expect("create second dir");
        std::fs::write(first_dir.join("part.1"), b"first").expect("write first part");
        std::fs::write(second_dir.join("part.1"), b"second").expect("write second part");
        let _probe = file_sync_probe::set_failing_blocking(temp_dir.path());
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_batch_tx, release_batch_rx) = mpsc::channel();
        file_sync_probe::set_before_group_batch(move || {
            entered_tx.send(()).expect("signal first file fdatasync group worker");
            release_batch_rx.recv().expect("wait until second waiter is queued");
        });

        let limiter = file_sync_limiter();
        let first_limiter = limiter.clone();
        let first_path = first_dir.clone();
        let first = tokio::spawn(async move { sync_dir_files_with_limiter(first_path, first_limiter).await });
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(30)))
            .await
            .expect("group worker hook waiter should run")
            .expect("first file fdatasync group worker should start");

        let second_limiter = limiter.clone();
        let second_path = second_dir.clone();
        let second = tokio::spawn(async move { sync_dir_files_with_limiter(second_path, second_limiter).await });
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if file_fdatasync_group_commit_counts_for_test().1 == 2 {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("second waiter should enqueue before releasing the grouped batch");
        release_batch_tx.send(()).expect("release group batch hook");

        let first_err = first
            .await
            .expect("join first grouped file sync")
            .expect_err("first grouped waiter must fail closed");
        let second_err = second
            .await
            .expect("join second grouped file sync")
            .expect_err("second grouped waiter must fail closed");

        assert_eq!(file_sync_probe::attempts(), 1, "a batch I/O failure stops additional disk work");
        assert_eq!(first_err.kind(), io::ErrorKind::Other);
        assert_eq!(second_err.kind(), io::ErrorKind::Other);
        assert_eq!(file_sync_probe::group_batches(), vec![2]);
        assert!(
            !fsync_dir_recorder::was_fsynced(&first_dir) && !fsync_dir_recorder::was_fsynced(&second_dir),
            "source directories must not be fsynced after grouped file fdatasync failure"
        );
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (0, 0, 0));
        file_sync_probe::release();
        file_sync_probe::wait_for_idle().await;
    }

    #[test]
    #[serial_test::serial(file_sync_probe)]
    fn file_fdatasync_group_commit_rejects_active_group_overflow() {
        let _group_commit = set_file_fdatasync_group_commit_for_test(true);
        clear_file_fdatasync_group_commit_for_test();
        let mut receivers = Vec::new();
        let mut limiters = Vec::new();
        for index in 0..MAX_FILE_FDATASYNC_GROUPS {
            let limiter = Arc::new(Semaphore::new(1));
            let FileFdatasyncEnqueued {
                result_rx,
                worker: _worker,
                follower: _follower,
            } = FILE_FDATASYNC_GROUP_COMMIT
                .enqueue(limiter.clone(), vec![PathBuf::from(format!("part-{index}"))], true)
                .expect("group below cap should enqueue");
            limiters.push(limiter);
            receivers.push(result_rx);
        }

        let overflow_limiter = Arc::new(Semaphore::new(1));
        let err = match FILE_FDATASYNC_GROUP_COMMIT.enqueue(overflow_limiter, vec![PathBuf::from("overflow")], true) {
            Ok(_) => panic!("active group max+1 must fail closed"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        clear_file_fdatasync_group_commit_for_test();
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (0, 0, 0));
        drop(receivers);
        drop(limiters);
    }

    #[test]
    #[serial_test::serial(file_sync_probe)]
    fn file_fdatasync_group_commit_rejects_waiter_and_file_overflow() {
        let _group_commit = set_file_fdatasync_group_commit_for_test(true);
        clear_file_fdatasync_group_commit_for_test();
        let limiter = Arc::new(Semaphore::new(1));
        let mut receivers = Vec::new();
        for index in 0..MAX_FILE_FDATASYNC_WAITERS {
            let FileFdatasyncEnqueued {
                result_rx,
                worker: _worker,
                follower: _follower,
            } = FILE_FDATASYNC_GROUP_COMMIT
                .enqueue(limiter.clone(), vec![PathBuf::from(format!("part-{index}"))], true)
                .expect("waiter below cap should enqueue");
            receivers.push(result_rx);
        }

        let waiter_err = match FILE_FDATASYNC_GROUP_COMMIT.enqueue(limiter, vec![PathBuf::from("overflow-waiter")], true) {
            Ok(_) => panic!("waiter max+1 must fail closed"),
            Err(err) => err,
        };

        assert_eq!(waiter_err.kind(), io::ErrorKind::WouldBlock);
        clear_file_fdatasync_group_commit_for_test();
        drop(receivers);

        let mut receivers = Vec::new();
        let file_limit_limiter = Arc::new(Semaphore::new(1));
        let FileFdatasyncEnqueued {
            result_rx,
            worker: _worker,
            follower: _follower,
        } = FILE_FDATASYNC_GROUP_COMMIT
            .enqueue(
                file_limit_limiter.clone(),
                (0..MAX_FILE_FDATASYNC_BATCH_FILES)
                    .map(|index| PathBuf::from(format!("part-{index}")))
                    .collect(),
                true,
            )
            .expect("file count up to cap should enqueue");
        receivers.push(result_rx);

        let file_err = match FILE_FDATASYNC_GROUP_COMMIT.enqueue(file_limit_limiter, vec![PathBuf::from("overflow-file")], true) {
            Ok(_) => panic!("file max+1 must fail closed"),
            Err(err) => err,
        };

        assert_eq!(file_err.kind(), io::ErrorKind::WouldBlock);
        clear_file_fdatasync_group_commit_for_test();
        assert_eq!(file_fdatasync_group_commit_counts_for_test(), (0, 0, 0));
        drop(receivers);
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_bounds_concurrency_across_directories() {
        let temp_dir = tempdir().expect("create temp dir");
        let directory_count = TEST_GLOBAL_FILE_SYNCS / MAX_PARALLEL_FILE_SYNCS + 1;
        let mut directories = Vec::with_capacity(directory_count);
        for directory_index in 0..directory_count {
            let directory = temp_dir.path().join(format!("disk.{directory_index}"));
            std::fs::create_dir(&directory).expect("create disk directory");
            for file_index in 0..PARALLEL_FILE_SYNC_THRESHOLD {
                std::fs::write(directory.join(format!("part.{file_index}")), b"shard").expect("write part");
            }
            directories.push(directory);
        }
        let _probe = file_sync_probe::set_blocking(temp_dir.path());
        let task = tokio::spawn(async move {
            futures::future::join_all(
                directories
                    .iter()
                    .map(|directory| sync_dir_files_with_limiter(directory, file_sync_limiter())),
            )
            .await
        });
        file_sync_probe::wait_for_active(TEST_GLOBAL_FILE_SYNCS).await;

        assert!(
            file_sync_probe::peak() > MAX_PARALLEL_FILE_SYNCS,
            "independent directories should share the global sync capacity"
        );
        assert!(
            file_sync_probe::peak() <= TEST_GLOBAL_FILE_SYNCS,
            "aggregate file sync concurrency must remain process-bounded"
        );
        file_sync_probe::release();
        let results = task.await.expect("join cross-directory file syncs");
        assert!(results.iter().all(std::result::Result::is_ok), "all directory syncs must succeed");
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_bounds_concurrency_per_disk() {
        let temp_dir = tempdir().expect("create temp dir");
        let mut directories = Vec::with_capacity(2);
        for directory_index in 0..2 {
            let directory = temp_dir.path().join(format!("disk.{directory_index}"));
            std::fs::create_dir(&directory).expect("create disk directory");
            for file_index in 0..PARALLEL_FILE_SYNC_THRESHOLD {
                std::fs::write(directory.join(format!("part.{file_index}")), b"shard").expect("write part");
            }
            directories.push(directory);
        }
        let _probe = file_sync_probe::set_blocking(temp_dir.path());
        let disk_permits = file_sync_limiter();
        let task = tokio::spawn(async move {
            futures::future::join_all(
                directories
                    .iter()
                    .map(|directory| sync_dir_files_with_limiter(directory, disk_permits.clone())),
            )
            .await
        });
        file_sync_probe::wait_for_active(MAX_PARALLEL_FILE_SYNCS).await;

        assert!(file_sync_probe::peak() > 1, "one disk should sync multiple files concurrently");
        assert!(
            file_sync_probe::peak() <= MAX_PARALLEL_FILE_SYNCS,
            "one disk must not exceed its own sync capacity"
        );
        file_sync_probe::release();
        let results = task.await.expect("join per-disk file syncs");
        assert!(results.iter().all(std::result::Result::is_ok), "all directory syncs must succeed");
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_acquires_disk_capacity_before_global_capacity() {
        let global_reservation = FILE_SYNC_PERMITS
            .acquire_many(TEST_GLOBAL_FILE_SYNCS as u32)
            .await
            .expect("global file sync limiter must remain open");
        let disk_permits = Arc::new(Semaphore::new(1));
        let mut acquisition = Box::pin(acquire_file_sync_permits(disk_permits.clone()));

        assert!(futures::poll!(&mut acquisition).is_pending());
        assert_eq!(
            disk_permits.available_permits(),
            0,
            "a waiter blocked on global capacity must already hold its disk permit"
        );

        drop(acquisition);
        assert_eq!(disk_permits.available_permits(), 1, "cancelling the waiter must return its disk permit");
        drop(global_reservation);
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_does_not_fsync_dir_after_sequential_file_failure() {
        let temp_dir = tempdir().expect("create temp dir");
        std::fs::write(temp_dir.path().join("part.1"), b"shard").expect("write part");
        let _probe = file_sync_probe::set_failing(temp_dir.path());

        let err = sync_dir_files_with_limiter(temp_dir.path(), file_sync_limiter())
            .await
            .expect_err("file sync failure must propagate");

        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(
            !fsync_dir_recorder::was_fsynced(temp_dir.path()),
            "directory must not be fsynced after a file sync failure"
        );
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_parallel_failure_stops_new_work_and_skips_dir_fsync() {
        let temp_dir = tempdir().expect("create temp dir");
        let file_count = TEST_GLOBAL_FILE_SYNCS * 16;
        for index in 0..file_count {
            std::fs::write(temp_dir.path().join(format!("part.{index}")), b"shard").expect("write part");
        }
        let _probe = file_sync_probe::set_failing_blocking(temp_dir.path());

        let err = sync_dir_files_with_limiter(temp_dir.path(), file_sync_limiter())
            .await
            .expect_err("parallel file sync failure must propagate");

        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(
            file_sync_probe::attempts() <= MAX_PARALLEL_FILE_SYNCS,
            "parallel sync must stop scheduling files after the first failure"
        );
        assert!(
            !fsync_dir_recorder::was_fsynced(temp_dir.path()),
            "directory must not be fsynced after a parallel file sync failure"
        );
        file_sync_probe::release();
        file_sync_probe::wait_for_idle().await;
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_cancellation_isolates_global_capacity_from_stuck_disk_work() {
        let temp_dir = tempdir().expect("create temp dir");
        for index in 0..PARALLEL_FILE_SYNC_THRESHOLD {
            std::fs::write(temp_dir.path().join(format!("part.{index}")), b"shard").expect("write part");
        }
        let _probe = file_sync_probe::set_blocking(temp_dir.path());
        let disk_permits = file_sync_limiter();
        let initial_disk_permits = disk_permits.available_permits();
        let global_reservation = FILE_SYNC_PERMITS
            .acquire_many((TEST_GLOBAL_FILE_SYNCS - MAX_PARALLEL_FILE_SYNCS) as u32)
            .await
            .expect("global file sync limiter must remain open");
        let path = temp_dir.path().to_path_buf();
        let task = tokio::spawn({
            let disk_permits = disk_permits.clone();
            async move { sync_dir_files_with_limiter(path, disk_permits).await }
        });
        file_sync_probe::wait_for_active(MAX_PARALLEL_FILE_SYNCS).await;

        task.abort();
        let join_err = task.await.expect_err("file sync task must be cancelled");

        assert!(join_err.is_cancelled(), "task abort must cancel the outer file sync future");
        assert_eq!(
            disk_permits.available_permits(),
            0,
            "detached blocking syncs must retain their per-disk permits"
        );
        let returned_global_permits = FILE_SYNC_PERMITS
            .try_acquire_many(MAX_PARALLEL_FILE_SYNCS as u32)
            .expect("cancelled work must return global capacity for healthy disks");
        file_sync_probe::release();
        file_sync_probe::wait_for_idle().await;
        let returned_disk_permits = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            disk_permits.clone().acquire_many_owned(initial_disk_permits as u32),
        )
        .await
        .expect("blocking syncs must return their per-disk permits")
        .expect("disk file sync limiter must remain open");
        drop(returned_disk_permits);
        drop(returned_global_permits);
        drop(global_reservation);
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn sync_dir_files_missing_dir_returns_not_found() {
        let temp_dir = tempdir().expect("create temp dir");
        let missing = temp_dir.path().join("missing");
        let _probe = file_sync_probe::set(temp_dir.path());

        let err = sync_dir_files(&missing).await.expect_err("missing dir must fail");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn has_non_data_dir_entry_lazy_skips_loader_when_only_xl_meta_exists() {
        let temp_dir = tempdir().expect("create temp dir");
        std::fs::write(temp_dir.path().join("xl.meta"), b"meta").expect("write xl.meta");
        let mut called = 0usize;
        let (dirs, has_child) = has_non_data_dir_entry_lazy(temp_dir.path(), || {
            called += 1;
            vec![uuid::Uuid::new_v4()]
        })
        .expect("lazy check must succeed");
        assert_eq!(called, 0, "inline object dir without subdirs must not invoke loader");
        assert!(dirs.is_empty());
        assert!(!has_child);

        #[cfg(target_os = "linux")]
        {
            let pub_root = PublicationRoot::new(temp_dir.path()).expect("open pub root");
            let (dir_fd, _meta) = pub_root
                .open_directory_and_readonly_child(temp_dir.path(), "xl.meta")
                .expect("open dir and child");
            let mut fd_called = 0usize;
            let (fd_dirs, fd_has_child) = has_non_data_dir_entry_lazy_from_fd(&dir_fd, || {
                fd_called += 1;
                vec![uuid::Uuid::new_v4()]
            })
            .expect("fd lazy check must succeed");
            assert_eq!(fd_called, 0);
            assert!(fd_dirs.is_empty());
            assert!(!fd_has_child);
        }

        let data_dir = uuid::Uuid::new_v4();
        std::fs::create_dir(temp_dir.path().join(data_dir.to_string())).expect("create data dir");
        let (dirs, has_child) = has_non_data_dir_entry_lazy(temp_dir.path(), || {
            called += 1;
            vec![data_dir]
        })
        .expect("lazy check with data dir must succeed");
        assert_eq!(called, 1, "data dir presence must invoke loader once");
        assert_eq!(dirs, vec![data_dir]);
        assert!(!has_child);

        std::fs::create_dir(temp_dir.path().join("nested-key")).expect("create nested child dir");
        let (dirs, has_child) = has_non_data_dir_entry_lazy(temp_dir.path(), || vec![data_dir]).expect("lazy check child");
        assert_eq!(dirs, vec![data_dir], "child presence must still return data_dirs for skip set");
        assert!(has_child);
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn resource_grouped_fdatasync_retired_limiter_keeps_its_budget_until_worker_cleanup() {
        use crate::disk::io_admission::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        let gate = AdaptiveAdmission::new(NonZeroU16::new(1).expect("one unit"), 1);
        let retired = Arc::new(Semaphore::new(1));
        let FileFdatasyncEnqueued {
            result_rx: old_rx,
            worker: old_group,
            follower: _follower,
        } = with_background_resource_unit(gate.acquire().await, async {
            FILE_FDATASYNC_GROUP_COMMIT.enqueue(retired.clone(), vec![PathBuf::from("retired")], true)
        })
        .await
        .expect("enqueue retiring producer");
        let old_worker = run_file_fdatasync_group_worker(old_group.expect("retiring group"));
        drop(retired);

        let live = Arc::new(Semaphore::new(1));
        let FileFdatasyncEnqueued {
            result_rx: new_rx,
            worker: new_group,
            follower: _follower,
        } = FILE_FDATASYNC_GROUP_COMMIT
            .enqueue(live, vec![PathBuf::from("successor")], true)
            .expect("enqueue new producer");
        let new_worker = run_file_fdatasync_group_worker(new_group.expect("new group"));
        let before_cleanup = FILE_FDATASYNC_GROUP_COMMIT.counts_for_test();
        drop(old_worker);
        let after_old = FILE_FDATASYNC_GROUP_COMMIT.counts_for_test();
        drop(new_worker);
        let after_both = FILE_FDATASYNC_GROUP_COMMIT.counts_for_test();
        clear_file_fdatasync_group_commit_for_test();
        assert!(old_rx.await.is_err());
        assert!(new_rx.await.is_err());
        assert_eq!(gate.snapshot().active, 0);
        assert_eq!(before_cleanup, (2, 2, 2), "retiring queued work still owns a registry budget");
        assert_eq!(after_old, (1, 1, 1), "old cleanup must return exactly its own budget");
        assert_eq!(after_both, (0, 0, 0), "no phantom waiters or files after cancellation");
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn resource_grouped_fdatasync_unpolled_worker_releases_its_producer() {
        use crate::disk::io_admission::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        let gate = AdaptiveAdmission::new(NonZeroU16::new(1).expect("one unit"), 1);
        let limiter = Arc::new(Semaphore::new(1));
        let FileFdatasyncEnqueued {
            result_rx: rx,
            worker: group,
            follower: _follower,
        } = with_background_resource_unit(gate.acquire().await, async {
            FILE_FDATASYNC_GROUP_COMMIT.enqueue(limiter, vec![PathBuf::from("never-dispatched")], true)
        })
        .await
        .expect("enqueue producer");
        let group = group.expect("first producer starts group");
        let held_before_drop = gate.snapshot().active;
        drop(run_file_fdatasync_group_worker(group.clone()));
        let counts = FILE_FDATASYNC_GROUP_COMMIT.counts_for_test();
        let held_after_drop = gate.snapshot().active;
        let pending = group.inner.lock().pending.len();
        let running = group.inner.lock().worker_running;
        // Also drain a failing implementation before making assertions.
        drop(std::mem::take(&mut group.inner.lock().pending));
        clear_file_fdatasync_group_commit_for_test();
        assert!(rx.await.is_err());
        assert_eq!((held_before_drop, held_after_drop), (1, 0));
        assert_eq!(counts, (0, 0, 0));
        assert_eq!((pending, running), (0, false));
    }

    #[tokio::test]
    async fn file_fdatasync_stale_idle_cleanup_preserves_the_successor_group() {
        let registry = FileFdatasyncGroupCommit::default();
        let limiter = Arc::new(Semaphore::new(1));
        let FileFdatasyncEnqueued {
            result_rx: first_rx,
            worker: old,
            follower: _follower,
        } = registry
            .enqueue(limiter.clone(), vec![PathBuf::from("old")], true)
            .expect("first group");
        let old = old.expect("first group starts worker");
        let first_waiter = {
            let mut state = old.inner.lock();
            let slot = state.pending.iter().next().map(|(slot, _)| slot).expect("queued first batch");
            state.pending.remove(slot)
        };
        old.inner.lock().pending_files = 0;
        registry.complete_batch(1, 1);
        old.inner.lock().worker_running = false;
        registry.remove_idle_group(&old);
        assert_eq!(registry.counts_for_test(), (0, 0, 0));
        let FileFdatasyncEnqueued {
            result_rx: mut next_rx,
            worker: next,
            follower: _follower,
        } = registry
            .enqueue(limiter, vec![PathBuf::from("new")], true)
            .expect("successor group");
        let next = next.expect("successor starts worker");
        assert!(!Arc::ptr_eq(&old, &next));
        // An older worker can resume cleanup after a successor was installed.
        registry.remove_idle_group(&old);
        assert_eq!(registry.counts_for_test(), (1, 1, 1));
        assert!(
            registry
                .inner
                .lock()
                .groups
                .get(&next.key)
                .is_some_and(|group| Arc::ptr_eq(group, &next))
        );
        assert!(matches!(next_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert!(next.inner.lock().worker_running);
        assert_eq!(next.inner.lock().pending.len(), 1);
        assert!(first_waiter.result_tx.send(Ok(())).is_ok());
        assert!(first_rx.await.expect("original result").is_ok());
    }

    #[tokio::test]
    #[serial_test::serial(file_sync_probe)]
    async fn resource_grouped_fdatasync_keeps_native_producers_and_releases_cancelled_queue() {
        use crate::disk::io_admission::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        let resources: [_; 3] = std::array::from_fn(|_| AdaptiveAdmission::new(NonZeroU16::new(1).expect("one unit"), 1));
        let root = tempdir().expect("file sync fixture");
        let files: [_; 3] = std::array::from_fn(|index| root.path().join(index.to_string()));
        for file in &files {
            std::fs::write(file, b"durable payload").expect("write real file");
        }
        let _probe = file_sync_probe::set_blocking(root.path());
        let limiter = Arc::new(Semaphore::new(1));
        let mut receivers = Vec::new();
        let mut group = None;
        for index in 0..2 {
            let FileFdatasyncEnqueued {
                result_rx: rx,
                worker,
                follower: _follower,
            } = with_background_resource_unit(resources[index].acquire().await, async {
                FILE_FDATASYNC_GROUP_COMMIT.enqueue(limiter.clone(), vec![files[index].clone()], true)
            })
            .await
            .expect("enqueue producer");
            receivers.push(rx);
            if index == 0 {
                group = worker;
            } else {
                assert!(worker.is_none(), "second producer joins the same batch");
            }
        }
        let group = group.expect("first producer starts worker");
        let worker = tokio::spawn(run_file_fdatasync_group_worker(group.clone()));
        file_sync_probe::wait_for_active(1).await;
        let FileFdatasyncEnqueued {
            result_rx: queued,
            worker: new_worker,
            follower: _follower,
        } = with_background_resource_unit(resources[2].acquire().await, async {
            FILE_FDATASYNC_GROUP_COMMIT.enqueue(limiter.clone(), vec![files[2].clone()], true)
        })
        .await
        .expect("enqueue after batch is frozen");
        assert!(new_worker.is_none());
        worker.abort();
        assert!(worker.await.expect_err("cancel group owner").is_cancelled());
        let retained = resources.each_ref().map(|gate| gate.snapshot().active);
        let counts = FILE_FDATASYNC_GROUP_COMMIT.counts_for_test();
        let (pending, running) = {
            let state = group.inner.lock();
            (state.pending.len(), state.worker_running)
        };
        // Preserve failure observations, then clean up even the old implementation.
        let remaining = std::mem::take(&mut group.inner.lock().pending);
        drop(remaining);
        clear_file_fdatasync_group_commit_for_test();
        assert!(queued.await.is_err());
        file_sync_probe::release();
        file_sync_probe::wait_for_idle().await;
        let permit = limiter.acquire().await.expect("native disk permit returned");
        drop(permit);
        drop(receivers);
        assert_eq!(retained, [1, 1, 0], "native owners survive, queued producer is released");
        tokio::time::timeout(Duration::from_secs(30), async {
            while resources.each_ref().map(|gate| gate.snapshot().active) != [0; 3] {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("native producer resource units must be released after blocking work finishes");
        assert_eq!(resources.each_ref().map(|gate| gate.snapshot().active), [0; 3]);
        assert_eq!(counts, (0, 0, 0), "cancelled worker clears its registry budget");
        assert_eq!((pending, running), (0, false));
        assert_eq!(file_sync_probe::attempts(), 2, "undispatched third file must not be synced");
    }

    #[tokio::test]
    async fn resource_native_dispatch_retains_each_unit_after_caller_cancellation() {
        use crate::disk::io_admission::{test_resource_units, with_optional_resource_unit};

        for physical_count in [1, 2] {
            for lane in [
                None,
                Some(DiskBlockingLane::Foreground),
                Some(DiskBlockingLane::LeasedMutation),
                Some(DiskBlockingLane::Isolated),
                Some(DiskBlockingLane::Fsync),
                Some(DiskBlockingLane::MetadataRead),
            ] {
                let (unit, gates) = test_resource_units(physical_count);
                let (started_tx, started_rx) = oneshot::channel();
                let (release_tx, release_rx) = oneshot::channel();
                let (finished_tx, finished_rx) = oneshot::channel();
                let worker = tokio::spawn(with_optional_resource_unit(Some(unit), async move {
                    let operation = move || {
                        started_tx.send(()).expect("native operation entered");
                        let _ = release_rx.blocking_recv();
                        let _ = finished_tx.send(());
                        Ok(())
                    };
                    match lane {
                        Some(lane) => {
                            DiskBlockingQueue::new()
                                .run_on_lane(
                                    lane,
                                    "native operation failed",
                                    DiskBlockingQueue::test_stages_for_lane(lane),
                                    move |_| operation(),
                                )
                                .await
                        }
                        None => fsync_spawn_blocking(operation).await.expect("native operation joined"),
                    }
                }));
                started_rx.await.expect("native operation started");
                worker.abort();
                assert!(worker.await.expect_err("caller cancelled").is_cancelled());
                let retained = gates.iter().map(|gate| gate.snapshot().active).collect::<Vec<_>>();
                // Drain native work before assertions, including in the negative control.
                release_tx.send(()).expect("release native operation");
                finished_rx.await.expect("native operation finished");
                tokio::time::timeout(Duration::from_secs(1), async {
                    while gates.iter().any(|gate| gate.snapshot().active != 0) {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("native completion returns the unit");
                assert_eq!(retained, vec![1; physical_count], "native dispatch must retain every producer unit");
            }
        }
    }

    #[tokio::test]
    async fn durable_cleanup_waits_on_fsync_without_blocking_foreground() {
        for sync in [false, true] {
            let root = tempdir().expect("disk root");
            let queue = register_disk_blocking_queue(root.path(), root.path());
            std::fs::write(root.path().join("intermediate"), b"backup").expect("backup");
            std::fs::write(root.path().join("receipt"), b"committed").expect("receipt");
            let mut release_txs = Vec::new();
            let mut blockers = Vec::new();
            for _ in 0..MAX_FSYNC_WORKERS_PER_DISK {
                let (started_tx, started_rx) = oneshot::channel();
                let (release_tx, release_rx) = oneshot::channel();
                let blocker_queue = Arc::clone(&queue);
                blockers.push(tokio::spawn(async move {
                    blocker_queue
                        .run_fsync_cancellable(move |_| {
                            let _ = started_tx.send(());
                            let _ = release_rx.blocking_recv();
                            Ok(())
                        })
                        .await
                }));
                started_rx.await.expect("fsync worker blocked");
                release_txs.push(release_tx);
            }
            let mut cleanup = std::pin::pin!(remove_files_and_fsync_with_owner(
                root.path(),
                &["intermediate"],
                sync,
                Some("receipt"),
                None,
            ));
            assert!(futures::FutureExt::now_or_never(&mut cleanup).is_none());
            let foreground = tokio::time::timeout(Duration::from_secs(5), queue.run(|| Ok(()))).await;
            let retained = root.path().join("receipt").exists();
            for release_tx in release_txs {
                release_tx.send(()).expect("release fsync worker");
            }
            for blocker in blockers {
                blocker.await.expect("blocker joined").expect("blocker completed");
            }
            cleanup.await.expect("cleanup completed");
            foreground.expect("foreground must progress").expect("foreground operation");
            assert_eq!(retained, sync, "only durable cleanup must wait for the fsync lane");
            assert!(!root.path().join("receipt").exists());
            assert!(!root.path().join("intermediate").exists());
        }
    }

    #[tokio::test]
    async fn disk_blocking_queue_rejected_worker_releases_jobs_and_resources() {
        use crate::disk::io_admission::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;
        use std::sync::atomic::{AtomicBool, Ordering};
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let handle = runtime.handle().clone();
        runtime.shutdown_background();
        let queue = DiskBlockingQueue::new();
        let owner = Arc::clone(&queue);
        let ran = Arc::new(AtomicBool::new(false));
        let operation_ran = Arc::clone(&ran);
        let gate = AdaptiveAdmission::new(NonZeroU16::new(1).expect("one unit"), 1);
        let mut operation = std::pin::pin!(queue.run_cancellable(move |_| {
            let _owner = owner;
            operation_ran.store(true, Ordering::Relaxed);
            Ok(())
        }));
        let result = with_background_resource_unit(gate.acquire().await, async {
            let _entered = handle.enter();
            futures::FutureExt::now_or_never(&mut operation)
        })
        .await;
        assert!(result.expect("rejected worker must complete its waiter").is_err());
        assert!(!ran.load(Ordering::Relaxed), "rejected work must not execute");
        assert_eq!(gate.snapshot().active, 0, "unstarted work must release its producer");
        {
            let state = queue.lane(DiskBlockingLane::Foreground).state.lock();
            assert_eq!(state.active_workers, 0);
            assert!(state.jobs.is_empty());
        }
        assert_eq!(queue.run(|| Ok(7)).await.expect("queue reusable on a live runtime"), 7);
    }

    #[tokio::test]
    async fn disk_blocking_queue_shutdown_during_batch_releases_pending_owners() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("runtime");
        let queue = DiskBlockingQueue::new();
        let weak = Arc::downgrade(&queue);
        let completed = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&completed);
        let queued = Arc::clone(&queue);
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        runtime
            .spawn(async move {
                let first_count = Arc::clone(&count);
                queued.enqueue_on_lane(
                    DiskBlockingLane::Foreground,
                    Box::new(move || {
                        let _ = started_tx.send(());
                        let _ = release_rx.blocking_recv();
                        first_count.fetch_add(1, Ordering::Relaxed);
                    }),
                );
                for _ in 0..256 {
                    let owner = Arc::clone(&queued);
                    let count = Arc::clone(&count);
                    queued.enqueue_on_lane(
                        DiskBlockingLane::Foreground,
                        Box::new(move || {
                            let _owner = owner;
                            count.fetch_add(1, Ordering::Relaxed);
                        }),
                    );
                }
            })
            .await
            .expect("all jobs queued");
        started_rx.await.expect("first worker started");
        drop(queue);
        runtime.shutdown_background();
        release_tx.send(()).expect("release started work");
        tokio::time::timeout(Duration::from_secs(5), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("unstarted successor must release queued self-owning jobs");
        assert_eq!(
            completed.load(Ordering::Relaxed),
            64,
            "shutdown may finish only the already-started batch"
        );
    }

    #[tokio::test]
    async fn disk_blocking_queue_yields_to_other_disks_in_shared_pool() {
        for lane in [DiskBlockingLane::Foreground, DiskBlockingLane::LeasedMutation] {
            assert_hot_lane_yields_to_other_disks(lane).await;
        }
    }

    async fn assert_hot_lane_yields_to_other_disks(lane: DiskBlockingLane) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("constrained blocking pool");
        let result = runtime
            .spawn(async move {
                let hot = DiskBlockingQueue::new();
                let cold = DiskBlockingQueue::new();
                let completed = Arc::new(AtomicUsize::new(0));
                let (started_tx, started_rx) = oneshot::channel();
                let (release_tx, release_rx) = oneshot::channel();
                let first_completed = Arc::clone(&completed);
                hot.enqueue_on_lane(
                    lane,
                    Box::new(move || {
                        let _ = started_tx.send(());
                        let _ = release_rx.blocking_recv();
                        first_completed.fetch_add(1, Ordering::Relaxed);
                    }),
                );
                started_rx.await.expect("hot worker occupies the only blocking thread");
                let (done_tx, done_rx) = oneshot::channel();
                let mut done_tx = Some(done_tx);
                for index in 0..256 {
                    let completed = Arc::clone(&completed);
                    let done = if index == 255 { done_tx.take() } else { None };
                    hot.enqueue_on_lane(
                        lane,
                        Box::new(move || {
                            completed.fetch_add(1, Ordering::Relaxed);
                            if let Some(done) = done {
                                let _ = done.send(());
                            }
                        }),
                    );
                }
                let observed = Arc::clone(&completed);
                let mut cold_job = std::pin::pin!(cold.run(move || Ok(observed.load(Ordering::Relaxed))));
                assert!(futures::FutureExt::now_or_never(&mut cold_job).is_none());
                release_tx.send(()).expect("release the hot worker");
                let before_cold = cold_job.await.expect("cold disk makes progress");
                done_rx.await.expect("hot disk still completes every queued operation");
                (before_cold, completed.load(Ordering::Relaxed))
            })
            .await;
        runtime.shutdown_background();
        let (before_cold, completed) = result.expect("fairness task joined");
        assert!(before_cold <= 64, "cold disk must run after one bounded hot-disk batch: {before_cold}");
        assert_eq!(completed, 257, "yielding must not discard hot-disk jobs");
    }

    fn fsync_idle_test_policies() -> impl Iterator<Item = FsyncWorkerPolicy> {
        [0, 256, 1024].into_iter().flat_map(|spin_iters| {
            [false, true].map(|keep_multiple_idle| FsyncWorkerPolicy {
                max_workers: MAX_FSYNC_WORKERS_PER_DISK,
                spin_iters,
                keep_multiple_idle,
            })
        })
    }

    #[test]
    fn disk_blocking_queue_fsync_idle_policy_parses_and_bounds_configuration() {
        for (spin_value, multiple_value, expected_spins, expected_multiple) in [
            (None, None, 256, true),
            (Some("256"), Some("false"), 256, false),
            (Some("1024"), Some("true"), 1024, true),
            (Some("0"), Some("false"), 0, false),
            (Some("1025"), Some("true"), 1024, true),
            (Some("invalid"), Some("invalid"), 256, true),
            (Some("-1"), None, 256, true),
            (Some("184467440737095516160"), None, 256, true),
        ] {
            temp_env::with_vars(
                [
                    (ENV_FSYNC_WORKERS_PER_DISK, None),
                    (ENV_FSYNC_WORKER_IDLE_SPIN_ITERS, spin_value),
                    (ENV_FSYNC_WORKER_KEEP_MULTIPLE_IDLE, multiple_value),
                ],
                || {
                    assert_eq!(
                        FsyncWorkerPolicy::from_env(),
                        FsyncWorkerPolicy {
                            max_workers: MAX_FSYNC_WORKERS_PER_DISK,
                            spin_iters: expected_spins,
                            keep_multiple_idle: expected_multiple,
                        },
                        "unexpected policy for spin={spin_value:?}, multiple={multiple_value:?}",
                    );
                },
            );
        }
    }

    #[test]
    fn disk_blocking_queue_fsync_worker_limit_is_configurable_within_bounds() {
        for (input, expected) in [
            (None, 8),
            (Some("4"), 4),
            (Some("32"), 32),
            (Some("128"), 128),
            (Some("0"), 8),
            (Some("129"), 8),
            (Some("invalid"), 8),
        ] {
            temp_env::with_var(ENV_FSYNC_WORKERS_PER_DISK, input, || {
                let queue = DiskBlockingQueue::with_fsync_worker_policy(FsyncWorkerPolicy::from_env());
                assert_eq!(queue.lane_max_workers(DiskBlockingLane::Fsync), expected, "input={input:?}");
                assert_eq!(queue.lane_max_workers(DiskBlockingLane::Foreground), 1);
                assert_eq!(queue.lane_max_workers(DiskBlockingLane::Isolated), 1);
                assert_eq!(queue.lane_max_workers(DiskBlockingLane::LeasedMutation), MAX_NAMESPACE_WORKERS_PER_DISK);
                assert_eq!(queue.lane_max_workers(DiskBlockingLane::MetadataRead), MAX_METADATA_READ_WORKERS_PER_DISK);
            });
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn disk_blocking_queue_drains_bursts_across_worker_retirement() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for policy in fsync_idle_test_policies() {
            for lane in [
                DiskBlockingLane::Foreground,
                DiskBlockingLane::Fsync,
                DiskBlockingLane::MetadataRead,
                DiskBlockingLane::LeasedMutation,
            ] {
                let queue = DiskBlockingQueue::with_fsync_worker_policy(policy);
                let completed = Arc::new(AtomicUsize::new(0));
                for _ in 0..8 {
                    let mut producers = tokio::task::JoinSet::new();
                    for _ in 0..8 {
                        let queue = Arc::clone(&queue);
                        let completed = Arc::clone(&completed);
                        producers.spawn(async move {
                            for _ in 0..64 {
                                let completed = Arc::clone(&completed);
                                queue
                                    .run_on_lane(
                                        lane,
                                        "burst dispatch failed",
                                        DiskBlockingQueue::test_stages_for_lane(lane),
                                        move |_| {
                                            completed.fetch_add(1, Ordering::Relaxed);
                                            Ok(())
                                        },
                                    )
                                    .await?;
                            }
                            Ok::<_, io::Error>(())
                        });
                    }
                    while let Some(result) = producers.join_next().await {
                        result.expect("producer joined").expect("all jobs drained");
                    }
                    tokio::time::timeout(Duration::from_secs(5), async {
                        loop {
                            {
                                let state = queue.lane(lane).state.lock();
                                if state.active_workers == 0 {
                                    assert!(state.jobs.is_empty());
                                    assert!(!queue.lane(lane).ready.load(Ordering::Relaxed));
                                    break;
                                }
                            }
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("idle worker retires without stranded jobs");
                }
                assert_eq!(completed.load(Ordering::Relaxed), 8 * 8 * 64);
            }
        }
    }

    #[tokio::test]
    async fn resource_disk_queue_releases_unit_before_publishing_completion() {
        use crate::disk::io_admission::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        for lane in [
            DiskBlockingLane::Foreground,
            DiskBlockingLane::Isolated,
            DiskBlockingLane::Fsync,
            DiskBlockingLane::MetadataRead,
            DiskBlockingLane::LeasedMutation,
        ] {
            for fail in [false, true] {
                let queue = DiskBlockingQueue::new();
                let gate = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
                let (paused_tx, paused_rx) = oneshot::channel();
                let (release_tx, release_rx) = oneshot::channel::<()>();
                let (finished_tx, finished_rx) = oneshot::channel();
                *queue.after_response_sent.lock() = Some(Box::new(move || {
                    let _ = paused_tx.send(());
                    let _ = release_rx.blocking_recv();
                    let _ = finished_tx.send(());
                }));
                let result = tokio::time::timeout(
                    Duration::from_secs(5),
                    with_background_resource_unit(
                        gate.acquire().await,
                        queue.run_on_lane(
                            lane,
                            "completion ordering test failed",
                            DiskBlockingQueue::test_stages_for_lane(lane),
                            move |_| {
                                if fail {
                                    Err(io::Error::other("expected native operation failure"))
                                } else {
                                    Ok(())
                                }
                            },
                        ),
                    ),
                )
                .await;
                let paused = tokio::time::timeout(Duration::from_secs(5), paused_rx).await;
                let retained_at_completion = gate.snapshot().active;
                // Always release the blocking worker before asserting, including in the negative control.
                drop(release_tx);
                let finished = tokio::time::timeout(Duration::from_secs(5), finished_rx).await;

                paused
                    .expect("worker reached completion pause")
                    .expect("worker reported completion pause");
                finished
                    .expect("worker cleanup completed")
                    .expect("worker reported cleanup completion");
                let result = result.expect("the response must arrive before worker cleanup");
                if fail {
                    assert_eq!(result.expect_err("native failure must reach its caller").kind(), io::ErrorKind::Other);
                } else {
                    result.expect("native success must reach its caller");
                }
                assert_eq!(
                    retained_at_completion, 0,
                    "completed native work must return its unit before notifying its waiter"
                );
                assert_eq!(gate.snapshot().active, 0, "the worker must not retain its producer after cleanup");
            }
        }
    }

    #[tokio::test]
    async fn resource_disk_queue_releases_completed_producer_while_worker_is_busy() {
        use crate::disk::io_admission::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        for lane in [DiskBlockingLane::Foreground, DiskBlockingLane::Fsync] {
            let queue = DiskBlockingQueue::new();
            let max_workers = queue.lane_max_workers(lane);
            let mut hold_txs = Vec::new();
            let mut hold_tasks = Vec::new();
            for _ in 1..max_workers {
                let (started_tx, started_rx) = oneshot::channel();
                let (release_tx, release_rx) = oneshot::channel();
                let hold_queue = Arc::clone(&queue);
                hold_tasks.push(tokio::spawn(async move {
                    hold_queue
                        .run_on_lane(lane, "hold operation failed", DiskBlockingQueue::test_stages_for_lane(lane), move |_| {
                            let _ = started_tx.send(());
                            let _ = release_rx.blocking_recv();
                            Ok(())
                        })
                        .await
                }));
                started_rx.await.expect("hold worker started");
                hold_txs.push(release_tx);
            }
            let gate = AdaptiveAdmission::new(NonZeroU16::new(1).expect("one unit"), 1);
            let (first_started_tx, first_started_rx) = oneshot::channel();
            let (first_release_tx, first_release_rx) = oneshot::channel();
            let first_queue = Arc::clone(&queue);
            let first = tokio::spawn(with_background_resource_unit(gate.acquire().await, async move {
                first_queue
                    .run_on_lane(lane, "first operation failed", DiskBlockingQueue::test_stages_for_lane(lane), move |_| {
                        let _ = first_started_tx.send(());
                        let _ = first_release_rx.blocking_recv();
                        Ok(())
                    })
                    .await
            }));
            first_started_rx.await.expect("first producer started");
            let (second_started_tx, second_started_rx) = oneshot::channel();
            let (second_release_tx, second_release_rx) = oneshot::channel();
            let mut second = std::pin::pin!(queue.run_on_lane(
                lane,
                "second operation failed",
                DiskBlockingQueue::test_stages_for_lane(lane),
                move |_| {
                    let _ = second_started_tx.send(());
                    let _ = second_release_rx.blocking_recv();
                    Ok(())
                }
            ));
            assert!(futures::FutureExt::now_or_never(&mut second).is_none());
            first_release_tx.send(()).expect("release first producer");
            first.await.expect("first producer joined").expect("first producer completed");
            second_started_rx.await.expect("worker started unrelated producer");
            let retained = gate.snapshot().active;
            second_release_tx.send(()).expect("release second producer");
            second.await.expect("second producer completed");
            for tx in hold_txs {
                let _ = tx.send(());
            }
            for task in hold_tasks {
                task.await.expect("hold task joined").expect("hold task completed");
            }
            assert_eq!(retained, 0, "shared worker must not retain a completed producer's unit");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn disk_blocking_queue_fsync_idle_policy_retains_selected_workers() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        for keep_multiple_idle in [false, true] {
            tokio::time::timeout(Duration::from_secs(5), async {
                let queue = DiskBlockingQueue::with_fsync_worker_policy(FsyncWorkerPolicy {
                    max_workers: MAX_FSYNC_WORKERS_PER_DISK,
                    spin_iters: 256,
                    keep_multiple_idle,
                });
                let idle_entries = Arc::new(AtomicUsize::new(0));
                let (idle_entered_tx, mut idle_entered_rx) = tokio::sync::mpsc::unbounded_channel();
                let mut idle_release_txs = Vec::new();
                let mut idle_release_rxs = VecDeque::new();
                for _ in 0..2 {
                    let (tx, rx) = oneshot::channel();
                    idle_release_txs.push(tx);
                    idle_release_rxs.push_back(rx);
                }
                let idle_release_rxs = Mutex::new(idle_release_rxs);
                *queue.before_idle_spin.lock() = Some(Arc::new({
                    let idle_entries = Arc::clone(&idle_entries);
                    move || {
                        let release = idle_release_rxs
                            .lock()
                            .expect("lock idle releases")
                            .pop_front()
                            .expect("only the two controlled workers enter idle");
                        idle_entries.fetch_add(1, Ordering::SeqCst);
                        let _ = idle_entered_tx.send(());
                        // Dropping the test future releases this worker on assertion or timeout.
                        let _ = release.blocking_recv();
                    }
                }));

                let mut job_releases = VecDeque::new();
                let mut jobs = VecDeque::new();
                for _ in 0..2 {
                    let (started_tx, started_rx) = oneshot::channel();
                    let (release_tx, release_rx) = oneshot::channel();
                    let worker_queue = Arc::clone(&queue);
                    jobs.push_back(tokio::spawn(async move {
                        worker_queue
                            .run_on_lane(
                                DiskBlockingLane::Fsync,
                                "controlled fsync job failed",
                                DiskBlockingQueue::test_stages_for_lane(DiskBlockingLane::Fsync),
                                move |_| {
                                    let _ = started_tx.send(());
                                    let _ = release_rx.blocking_recv();
                                    Ok(())
                                },
                            )
                            .await
                    }));
                    job_releases.push_back(release_tx);
                    started_rx.await.expect("controlled worker started");
                }

                job_releases
                    .pop_front()
                    .expect("first job release")
                    .send(())
                    .expect("release first job");
                idle_entered_rx.recv().await.expect("first worker entered idle");
                job_releases
                    .pop_front()
                    .expect("second job release")
                    .send(())
                    .expect("release second job");
                for job in jobs {
                    job.await
                        .expect("controlled worker joined")
                        .expect("controlled job completed");
                }

                let expected_idle = if keep_multiple_idle { 2 } else { 1 };
                loop {
                    {
                        let state = queue.lane(DiskBlockingLane::Fsync).state.lock();
                        if state.active_workers == expected_idle
                            && state.idle_workers == expected_idle
                            && idle_entries.load(Ordering::SeqCst) == expected_idle
                        {
                            assert!(state.jobs.is_empty());
                            break;
                        }
                    }
                    tokio::task::yield_now().await;
                }

                *queue.before_idle_spin.lock() = None;
                for release in idle_release_txs {
                    let _ = release.send(());
                }
                loop {
                    {
                        let state = queue.lane(DiskBlockingLane::Fsync).state.lock();
                        if state.active_workers == 0 {
                            assert_eq!(state.idle_workers, 0);
                            assert!(state.jobs.is_empty());
                            break;
                        }
                    }
                    tokio::task::yield_now().await;
                }
                assert_eq!(
                    queue
                        .run_on_lane(
                            DiskBlockingLane::Fsync,
                            "post-idle fsync job failed",
                            DiskBlockingQueue::test_stages_for_lane(DiskBlockingLane::Fsync),
                            |_| Ok(17),
                        )
                        .await
                        .expect("queue restarts after all workers retire"),
                    17,
                );
            })
            .await
            .expect("controlled idle policy and restart must complete");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn disk_blocking_queue_fsync_lane_scales_workers_and_retires_idle() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        for policy in fsync_idle_test_policies().flat_map(|idle_policy| {
            [4, MAX_FSYNC_WORKERS_PER_DISK].map(|max_workers| FsyncWorkerPolicy {
                max_workers,
                ..idle_policy
            })
        }) {
            let max_workers = policy.max_workers;
            let queue = DiskBlockingQueue::with_fsync_worker_policy(policy);
            let active = Arc::new(AtomicUsize::new(0));
            let max_seen = Arc::new(AtomicUsize::new(0));
            let entered = Arc::new(AtomicUsize::new(0));
            let (all_entered_tx, all_entered_rx) = oneshot::channel();
            let all_entered_tx = Arc::new(Mutex::new(Some(all_entered_tx)));
            let (release_tx, _) = tokio::sync::broadcast::channel::<()>(1);

            let mut handles = Vec::new();
            for i in 0..(max_workers + 4) {
                let q = Arc::clone(&queue);
                let active = Arc::clone(&active);
                let max_seen = Arc::clone(&max_seen);
                let entered = Arc::clone(&entered);
                let all_entered_tx = Arc::clone(&all_entered_tx);
                let mut release_rx = release_tx.subscribe();
                handles.push(tokio::spawn(async move {
                    use_current_runtime_for_fsync();
                    q.run_on_lane(
                        DiskBlockingLane::Fsync,
                        "fsync scale test failed",
                        DiskBlockingQueue::test_stages_for_lane(DiskBlockingLane::Fsync),
                        move |_| {
                            let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                            max_seen.fetch_max(cur, Ordering::SeqCst);
                            let ord = entered.fetch_add(1, Ordering::SeqCst) + 1;
                            if ord == max_workers
                                && let Some(tx) = all_entered_tx.lock().expect("lock completion sender").take()
                            {
                                let _ = tx.send(());
                            }
                            if ord <= max_workers {
                                let _ = release_rx.blocking_recv();
                            }
                            active.fetch_sub(1, Ordering::SeqCst);
                            Ok(i)
                        },
                    )
                    .await
                }));
            }

            tokio::time::timeout(std::time::Duration::from_secs(5), all_entered_rx)
                .await
                .expect("all fsync workers should enter within timeout")
                .expect("all_entered channel");
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    {
                        let state = queue.lane(DiskBlockingLane::Fsync).state.lock();
                        assert_eq!(state.active_workers, max_workers);
                        if state.jobs.len() == 4 {
                            break;
                        }
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("all excess jobs must queue while the fsync workers are busy");
            let _ = release_tx.send(());
            for (i, handle) in handles.into_iter().enumerate() {
                assert_eq!(handle.await.expect("task join").expect("fsync job"), i);
            }
            assert_eq!(
                max_seen.load(Ordering::SeqCst),
                max_workers,
                "fsync lane must run MAX_FSYNC_WORKERS_PER_DISK concurrent workers up to its configured bound"
            );
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    {
                        let state = queue.lane(DiskBlockingLane::Fsync).state.lock();
                        if state.active_workers == 0 && state.idle_workers == 0 {
                            assert!(state.jobs.is_empty());
                            break;
                        }
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("all fsync workers must retire with zero idle count");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn disk_blocking_queue_metadata_read_lane_does_not_block_behind_foreground_and_scales() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let queue = DiskBlockingQueue::new();
        let (fg_entered_tx, fg_entered_rx) = oneshot::channel();
        let (fg_release_tx, fg_release_rx) = std::sync::mpsc::channel::<()>();
        let q_fg = Arc::clone(&queue);
        let fg_handle = tokio::spawn(async move {
            q_fg.run_cancellable(move |_| {
                let _ = fg_entered_tx.send(());
                let _ = fg_release_rx.recv();
                Ok(())
            })
            .await
        });
        fg_entered_rx.await.expect("foreground worker entered");

        // While the single foreground namespace worker is occupied, metadata reads
        // must proceed concurrently up to MAX_METADATA_READ_WORKERS_PER_DISK.
        let active = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicUsize::new(0));
        let (all_entered_tx, all_entered_rx) = oneshot::channel();
        let all_entered_tx = Arc::new(Mutex::new(Some(all_entered_tx)));
        let (release_tx, _) = tokio::sync::broadcast::channel::<()>(1);

        let mut handles = Vec::new();
        for i in 0..(MAX_METADATA_READ_WORKERS_PER_DISK + 4) {
            let q = Arc::clone(&queue);
            let active = Arc::clone(&active);
            let max_seen = Arc::clone(&max_seen);
            let entered = Arc::clone(&entered);
            let all_entered_tx = Arc::clone(&all_entered_tx);
            let mut release_rx = release_tx.subscribe();
            handles.push(tokio::spawn(async move {
                q.run_metadata_read_cancellable(move |_| {
                    let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                    max_seen.fetch_max(cur, Ordering::SeqCst);
                    let ord = entered.fetch_add(1, Ordering::SeqCst) + 1;
                    if ord == MAX_METADATA_READ_WORKERS_PER_DISK
                        && let Some(tx) = all_entered_tx.lock().expect("lock completion sender").take()
                    {
                        let _ = tx.send(());
                    }
                    if ord <= MAX_METADATA_READ_WORKERS_PER_DISK {
                        let _ = release_rx.blocking_recv();
                    }
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok(i)
                })
                .await
            }));
        }

        tokio::time::timeout(Duration::from_secs(5), all_entered_rx)
            .await
            .expect("metadata read lane must scale while foreground lane is blocked")
            .expect("all_entered channel");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                {
                    let state = queue.lane(DiskBlockingLane::MetadataRead).state.lock();
                    assert_eq!(state.active_workers, MAX_METADATA_READ_WORKERS_PER_DISK);
                    if state.jobs.len() == 4 {
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("excess metadata reads must queue once MAX_METADATA_READ_WORKERS_PER_DISK are busy");

        let _ = release_tx.send(());
        for (i, handle) in handles.into_iter().enumerate() {
            assert_eq!(handle.await.expect("task join").expect("metadata read job"), i);
        }
        assert_eq!(
            max_seen.load(Ordering::SeqCst),
            MAX_METADATA_READ_WORKERS_PER_DISK,
            "metadata read lane must run up to MAX_METADATA_READ_WORKERS_PER_DISK workers concurrently"
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                {
                    let state = queue.lane(DiskBlockingLane::MetadataRead).state.lock();
                    if state.active_workers == 0 && state.idle_workers == 0 {
                        assert!(state.jobs.is_empty());
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all metadata read workers must retire when idle");

        fg_release_tx.send(()).expect("release foreground worker");
        fg_handle.await.expect("foreground join").expect("foreground ok");
    }

    #[tokio::test]
    async fn disjoint_namespace_mutations_progress_after_waiter_cancellation() {
        let queue = DiskBlockingQueue::new();
        let path = Path::new("namespace-cancellation/bucket-a/key");
        let lease = acquire_namespace_mutation_lease_with_queue(path, queue.clone(), None).await;
        let (started, entered) = oneshot::channel();
        let (release, blocked) = oneshot::channel();
        let waiter = tokio::spawn(run_blocking_namespace_operation(lease, move || {
            let _ = started.send(());
            let _ = blocked.blocking_recv();
            Ok(())
        }));
        entered.await.expect("first mutation entered");
        waiter.abort();
        assert!(waiter.await.expect_err("waiter cancelled").is_cancelled());
        let mut retry = std::pin::pin!(acquire_namespace_mutation_lease_with_queue(path, queue.clone(), None));
        assert!(futures::FutureExt::now_or_never(&mut retry).is_none());
        let other =
            acquire_namespace_mutation_lease_with_queue(Path::new("namespace-cancellation/bucket-b/key"), queue, None).await;
        tokio::time::timeout(Duration::from_secs(5), run_blocking_namespace_operation(other, || Ok(())))
            .await
            .expect("a different bucket must progress on the same disk")
            .expect("independent mutation");
        assert!(futures::FutureExt::now_or_never(&mut retry).is_none());
        release.send(()).expect("release first mutation");
        tokio::time::timeout(Duration::from_secs(5), retry)
            .await
            .expect("same path released");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn disk_blocking_queue_bounds_concurrency_and_recovers_from_panic() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let queue = DiskBlockingQueue::new();
        let active = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(std::sync::Barrier::new(MAX_NAMESPACE_WORKERS_PER_DISK + 1));

        let mut handles = Vec::new();
        for i in 0..8 {
            let q = Arc::clone(&queue);
            let active = Arc::clone(&active);
            let max_seen = Arc::clone(&max_seen);
            let entered = Arc::clone(&entered);
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                let lane = DiskBlockingLane::LeasedMutation;
                q.run_on_lane(lane, "leased mutation", DiskBlockingQueue::test_stages_for_lane(lane), move |_| {
                    let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                    max_seen.fetch_max(cur, Ordering::SeqCst);
                    if entered.fetch_add(1, Ordering::SeqCst) < MAX_NAMESPACE_WORKERS_PER_DISK {
                        barrier.wait();
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    active.fetch_sub(1, Ordering::SeqCst);
                    if i == 0 {
                        panic!("simulated worker panic");
                    }
                    Ok(i)
                })
                .await
            }));
        }

        tokio::task::spawn_blocking(move || barrier.wait())
            .await
            .expect("barrier join");
        for (i, handle) in handles.into_iter().enumerate() {
            let res = handle.await.expect("task join");
            if i == 0 {
                assert!(res.is_err(), "panicking worker must surface an error to its caller");
            } else {
                assert_eq!(res.expect("queued job must succeed after worker panic"), i);
            }
        }
        assert!(
            max_seen.load(Ordering::SeqCst) == MAX_NAMESPACE_WORKERS_PER_DISK,
            "leased mutations must reach the worker limit without exceeding it"
        );

        // Verify Foreground and Fsync lanes execute independently without blocking each other.
        let (fg_entered_tx, fg_entered_rx) = oneshot::channel();
        let (fg_release_tx, fg_release_rx) = std::sync::mpsc::channel::<()>();
        let q_fg = Arc::clone(&queue);
        let fg_handle = tokio::spawn(async move {
            q_fg.run_cancellable(move |_| {
                let _ = fg_entered_tx.send(());
                let _ = fg_release_rx.recv();
                Ok(())
            })
            .await
        });
        fg_entered_rx.await.expect("foreground worker entered");
        let q_fsync = Arc::clone(&queue);
        q_fsync
            .run_fsync_cancellable(|is_cancelled| {
                assert!(!is_cancelled());
                let blocking_threads = rustfs_utils::get_env_usize(
                    rustfs_config::ENV_FSYNC_BLOCKING_THREADS,
                    rustfs_config::DEFAULT_FSYNC_BLOCKING_THREADS,
                );
                if blocking_threads > 1 {
                    let runtime = FSYNC_RUNTIME.as_ref().expect("configured dedicated fsync runtime");
                    assert_eq!(std::thread::current().name(), Some("rustfs-fsync"));
                    let expected = std::thread::available_parallelism().map_or(1, usize::from).min(8);
                    assert_eq!(runtime.metrics().num_workers(), expected);
                } else {
                    assert!(FSYNC_RUNTIME.is_none());
                }
                Ok(())
            })
            .await
            .expect("fsync lane must make progress while foreground lane is blocked");
        fg_release_tx.send(()).expect("release foreground worker");
        fg_handle.await.expect("foreground join").expect("foreground ok");

        let isolated_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .thread_name("isolated-queue-test")
            .on_thread_start(use_current_runtime_for_fsync)
            .enable_all()
            .build()
            .expect("isolated runtime");
        let q_iso = Arc::clone(&queue);
        let iso_res = isolated_rt
            .spawn(async move {
                q_iso
                    .run(|| {
                        assert_eq!(std::thread::current().name(), Some("isolated-queue-test"));
                        Ok(())
                    })
                    .await?;
                q_iso
                    .run_fsync_cancellable(|_| {
                        assert_eq!(std::thread::current().name(), Some("isolated-queue-test"));
                        Ok(())
                    })
                    .await
            })
            .await;
        isolated_rt.shutdown_background();
        iso_res.expect("isolated task join").expect("isolated queue run");

        let temp_dir = tempdir().expect("tempdir");
        let file_a = temp_dir.path().join("a");
        let file_c = temp_dir.path().join("c");
        std::fs::write(&file_a, b"a").expect("write a");
        std::fs::write(&file_c, b"c").expect("write c");
        remove_files_and_fsync_with_owner(temp_dir.path(), &["a", "missing-b"], true, Some("c"), None)
            .await
            .expect("remove_files_and_fsync_with_owner must tolerate missing intermediates and remove final");
        assert!(!file_a.exists() && !file_c.exists());

        // Missing final_remove must propagate NotFound.
        let missing_final = remove_files_and_fsync_with_owner(temp_dir.path(), &["missing-a"], false, Some("missing-c"), None)
            .await
            .expect_err("missing final file must return an error");
        assert_eq!(missing_final.kind(), io::ErrorKind::NotFound);

        // Non-NotFound failure on an intermediate entry must abort before final_remove.
        let blocker_dir = temp_dir.path().join("blocker");
        let preserved_final = temp_dir.path().join("preserved-final");
        std::fs::create_dir(&blocker_dir).expect("create directory blocker");
        std::fs::write(&preserved_final, b"keep").expect("write preserved final");
        assert!(
            remove_files_and_fsync_with_owner(temp_dir.path(), &["blocker"], true, Some("preserved-final"), None)
                .await
                .is_err(),
            "directory in place of file must fail intermediate remove_file"
        );
        assert!(preserved_final.exists(), "final file must remain when intermediate removal fails");
    }

    #[cfg(unix)]
    #[test]
    fn canonical_unix_path_key_preserves_std_path_equality_and_prefix_semantics() {
        let samples = [
            "",
            "/",
            "///",
            "/.",
            "/./.",
            ".",
            "./",
            "./.",
            "./a",
            "././a/",
            ".//a/.",
            "a",
            "a/",
            "a/.",
            "a/b/c",
            "a/b/c/",
            "a//b/./c/.",
            "/tmp/d0/bucket/obj",
            "/tmp/d0/bucket/obj/",
            "/tmp/d0//bucket/./obj/.",
            "/tmp/d0/.rustfs.sys/multipart/sha/upload",
            "/proc/self/fd/12/.",
            "/proc/self/fd/12",
            "/proc/self/fd/12/./bucket/obj",
            "/proc/self/fd/12/bucket/obj",
            "/tmp/d1",
            "/tmp/d10",
            "a/../b",
            "a/../b/",
            "/utf8/\u{00af}/segment/",
        ];
        for s in samples {
            let p = Path::new(s);
            let fast = canonical_unix_path_key(p);
            let slow = canonical_unix_path_key_slow(p);
            assert_eq!(fast.as_ref(), slow.as_ref(), "fast and slow key mismatch for {s:?}");
        }
        for a in samples {
            for b in samples {
                let pa = Path::new(a);
                let pb = Path::new(b);
                let ka = canonical_unix_path_key(pa);
                let kb = canonical_unix_path_key(pb);
                assert_eq!(
                    pa == pb,
                    ka.as_ref() == kb.as_ref(),
                    "Path::eq vs canonical key mismatch for {a:?} and {b:?}"
                );
                assert_eq!(
                    pa.starts_with(pb),
                    unix_canonical_key_starts_with(ka.as_ref(), kb.as_ref()),
                    "Path::starts_with vs canonical key prefix mismatch for {a:?} and {b:?}"
                );
            }
        }

        let dir = tempdir().expect("tempdir");
        let p_clean = dir.path().join("bucket/object");
        let p_trailing = PathBuf::from(format!("{}/", p_clean.display()));
        let p_redundant = PathBuf::from(format!("{}//bucket/./object/.", dir.path().display()));
        let lock1 = disk_namespace_mutation_lock(&p_clean);
        let lock2 = disk_namespace_mutation_lock(&p_trailing);
        let lock3 = disk_namespace_mutation_lock(&p_redundant);
        assert!(Arc::ptr_eq(&lock1, &lock2));
        assert!(Arc::ptr_eq(&lock1, &lock3));

        let vlock1 = disk_volume_mutation_lock(dir.path(), "bucket");
        let vlock2 = disk_volume_mutation_lock(&PathBuf::from(format!("{}/.", dir.path().display())), "bucket/");
        assert!(Arc::ptr_eq(&vlock1, &vlock2));

        let io_root = dir.path().join("io_root/.");
        let q_reg = register_disk_blocking_queue(dir.path(), &io_root);
        let q_root = disk_blocking_queue_for_root(dir.path());
        let q_path = disk_blocking_queue_for_path(&dir.path().join("io_root/bucket/key"));
        assert!(Arc::ptr_eq(&q_reg, &q_root));
        assert!(Arc::ptr_eq(&q_reg, &q_path));
    }

    #[test]
    fn sharded_path_lock_registry_reuses_slots_and_bounds_dead_weak_entries() {
        let registry: ShardedPathLockRegistry<AsyncMutex<()>> = ShardedPathLockRegistry::new();
        let target = Path::new("/tmp/sharded-lock-test/persistent-key");
        let held = registry.get_or_create(target, || AsyncMutex::new(()));
        let held_again = registry.get_or_create(target, || AsyncMutex::new(()));
        assert!(Arc::ptr_eq(&held, &held_again), "live lock must be shared");

        // Re-acquiring a key after drop must reuse the existing slot in-place.
        let transient = Path::new("/tmp/sharded-lock-test/reused-slot");
        drop(registry.get_or_create(transient, || AsyncMutex::new(())));
        let reused = registry.get_or_create(transient, || AsyncMutex::new(()));
        drop(reused);

        // Flood transient keys across shards and verify `held` is never evicted
        // and total dead entries remain bounded by the amortized GC threshold.
        for i in 0..(PATH_LOCK_SHARDS * PATH_LOCK_INITIAL_GC_THRESHOLD * 3) {
            let p = PathBuf::from(format!("/tmp/sharded-lock-test/ephemeral-{i}"));
            drop(registry.get_or_create(&p, || AsyncMutex::new(())));
        }
        let still_held = registry.get_or_create(target, || AsyncMutex::new(()));
        assert!(Arc::ptr_eq(&held, &still_held), "GC must never evict a live lock");
        for shard in &registry.shards {
            let guard = shard.lock();
            assert!(
                guard.entries.len() <= guard.next_gc_threshold,
                "shard entries ({}) exceeded GC threshold ({})",
                guard.entries.len(),
                guard.next_gc_threshold
            );
        }
    }

    #[test]
    fn sharded_path_cache_normalizes_keys_reuses_slots_and_filters_prefixes() {
        let cache: ShardedPathCache<usize> = ShardedPathCache::new(2);
        let clean = Path::new("/tmp/sharded-cache-test/bucket/obj");
        let non_canonical = Path::new("/tmp/sharded-cache-test//bucket/./obj/.");

        cache.insert(clean, 10);
        assert_eq!(cache.with_get(non_canonical, |v| *v), Some(10));

        cache.with_get_mut(non_canonical, |v| *v += 5);
        assert_eq!(cache.with_get(clean, |v| *v), Some(15));

        cache.remove_if_mut(clean, |v| *v == 99);
        assert_eq!(cache.with_get(clean, |v| *v), Some(15));
        cache.remove_if_mut(non_canonical, |v| *v == 15);
        assert_eq!(cache.with_get(clean, |v| *v), None);

        cache.insert(Path::new("/tmp/sharded-cache-test/bucket/a"), 1);
        cache.insert(Path::new("/tmp/sharded-cache-test/bucket/b"), 2);
        cache.insert(Path::new("/tmp/sharded-cache-test/bucket-other/c"), 3);
        cache.retain_outside_prefix(Path::new("/tmp/sharded-cache-test//bucket/."));
        assert_eq!(cache.with_get(Path::new("/tmp/sharded-cache-test/bucket/a"), |v| *v), None);
        assert_eq!(cache.with_get(Path::new("/tmp/sharded-cache-test/bucket/b"), |v| *v), None);
        assert_eq!(cache.with_get(Path::new("/tmp/sharded-cache-test/bucket-other/c"), |v| *v), Some(3));

        for i in 0..512 {
            cache.insert(&PathBuf::from(format!("/tmp/sharded-cache-test/cap/{i}")), i);
        }
        for shard in &cache.shards {
            assert!(shard.lock().len() <= 2);
        }

        #[cfg(unix)]
        {
            let overwrite_cache: ShardedPathCache<usize> = ShardedPathCache::new(2);
            let target_shard = ShardedPathCache::<usize>::shard_index(b"/tmp/sharded-cache-test/same-0");
            let mut same_shard_paths = vec![PathBuf::from("/tmp/sharded-cache-test/same-0")];
            let mut candidate = 1usize;
            while same_shard_paths.len() < 2 {
                let p = PathBuf::from(format!("/tmp/sharded-cache-test/same-{candidate}"));
                if ShardedPathCache::<usize>::shard_index(canonical_unix_path_key(&p).as_ref()) == target_shard {
                    same_shard_paths.push(p);
                }
                candidate += 1;
            }
            overwrite_cache.insert(&same_shard_paths[0], 100);
            overwrite_cache.insert(&same_shard_paths[1], 200);
            overwrite_cache.insert(&same_shard_paths[0], 101);
            assert_eq!(overwrite_cache.with_get(&same_shard_paths[0], |v| *v), Some(101));
            assert_eq!(overwrite_cache.with_get(&same_shard_paths[1], |v| *v), Some(200));
        }
    }
}

#[cfg(all(test, unix))]
fn fresh_native_test_root(parent: &Path) -> PathBuf {
    // History outlives a TempDir. Keep reused inodes allocated under the
    // fixture parent so the next directory gets a different identity.
    let mut index = 0;
    loop {
        let root = parent.join(format!("root-{index}"));
        std::fs::create_dir(&root).expect("create native test root");
        let identity = native_root_identity(&root).expect("native root identity");
        if !NATIVE_PUBLICATION_HISTORY.lock().roots.contains_key(&identity) {
            return root;
        }
        index += 1;
    }
}

#[cfg(all(test, unix))]
mod native_creation_history_tests {
    use super::*;

    struct NativeFixture {
        _temp: tempfile::TempDir,
        root: PathBuf,
        registration: NativePublicationRegistration,
        backend: Arc<dyn super::super::local::LocalIoBackend>,
        disk_id: uuid::Uuid,
    }

    impl NativeFixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("native parent");
            let root = fresh_native_test_root(&std::fs::canonicalize(temp.path()).expect("canonical parent"));
            let registration = register_native_publication_root(&root, &root).expect("native registration");
            let backend = Arc::new(super::super::local::StdBackend::new(root.clone()));
            Self {
                _temp: temp,
                root,
                registration,
                backend,
                disk_id: uuid::Uuid::new_v4(),
            }
        }

        fn witness(&self, bucket: &str) -> Option<NativeBucketCreationWitness> {
            self.registration.witness(bucket, self.disk_id, Arc::clone(&self.backend))
        }
    }

    #[tokio::test]
    async fn every_native_directory_publication_entry_invalidates_retry() {
        let fixture = NativeFixture::new();
        for operation in [
            "recursive",
            "single",
            "open",
            "rename",
            "rename_std",
            "fallback",
            "owned_mkdir",
            "owned_rename",
            "handle_relative",
            "root_create",
            "root_create_with_parent",
            "guarded_rename",
            "guarded_prepared_rename",
        ] {
            let bucket = format!("native-{operation}-{}", uuid::Uuid::new_v4());
            let path = fixture.root.join(&bucket);
            let witness = fixture.witness(&bucket).expect("fresh native witness");
            match operation {
                "recursive" => super::super::fs::make_dir_all(path.join("object/child"))
                    .await
                    .expect("recursive mkdir"),
                "single" => super::super::fs::mkdir(&path).await.expect("single mkdir"),
                "open" => {
                    let file = super::super::fs::open_file(&path, super::super::fs::O_CREATE | super::super::fs::O_WRONLY)
                        .await
                        .expect("create file");
                    drop(file);
                }
                "rename" | "rename_std" | "owned_rename" => {
                    let source = fixture.root.join(format!("source-{}", uuid::Uuid::new_v4()));
                    std::fs::create_dir(&source).expect("rename source");
                    match operation {
                        "rename" => super::super::fs::rename(&source, &path).await.expect("async rename"),
                        "rename_std" => super::super::fs::rename_std(&source, &path).expect("sync rename"),
                        _ => rename_with_namespace_owner(&source, &path, Some(Arc::new(())))
                            .await
                            .expect("owned rename"),
                    }
                }
                "fallback" => make_dir_all(path.join("object/child"), &path)
                    .await
                    .expect("implicit volume fallback"),
                "owned_mkdir" => create_dir_all_with_namespace_owner(&path.join("child"), Some(Arc::new(())))
                    .await
                    .expect("owned recursive mkdir"),
                "handle_relative" => {
                    let publication_root = PublicationRoot::new(&fixture.root).expect("publication root");
                    let guard = mkdir_all_below_existing_base_std(&path.join("child"), &fixture.root, &publication_root)
                        .expect("first-level handle-relative mkdir");
                    drop(guard);
                }
                "root_create" | "root_create_with_parent" => {
                    let publication_root = PublicationRoot::new(&fixture.root).expect("publication root");
                    if operation == "root_create" {
                        drop(publication_root.create_truncate(&path).expect("root-relative creation"));
                    } else {
                        drop(
                            publication_root
                                .create_truncate_with_parent(&path)
                                .expect("root-relative creation with parent"),
                        );
                    }
                }
                "guarded_rename" | "guarded_prepared_rename" => {
                    let publication_root = PublicationRoot::new(&fixture.root).expect("publication root");
                    let source_parent = fixture.root.join(format!("source-{}", uuid::Uuid::new_v4()));
                    std::fs::create_dir(&source_parent).expect("source directory");
                    std::fs::create_dir(&path).expect("existing destination directory");
                    let guard = prepare_rename_commit_guard(&source_parent, &path, &fixture.root, &publication_root)
                        .expect("existing commit directories");
                    let source = source_parent.join("xl.meta");
                    let destination = path.join("xl.meta");
                    assert!(
                        validate_native_creation_witnesses(std::slice::from_ref(&witness)),
                        "preparing existing directories must not mask the publication entry"
                    );
                    let lease = acquire_namespace_mutation_lease(&destination).await;
                    if operation == "guarded_rename" {
                        std::fs::write(&source, b"metadata").expect("source metadata");
                        rename_all_with_commit_guard(&source, &destination, &fixture.root, &publication_root, &guard, lease)
                            .await
                            .expect("guarded publication");
                    } else {
                        let mut staged = create_prepared_rename_source_with_commit_guard(&source, &destination, &guard)
                            .expect("prepared source");
                        staged.write_all(b"metadata", false).expect("source metadata");
                        rename_all_with_prepared_source(
                            staged,
                            &source,
                            &destination,
                            &fixture.root,
                            &publication_root,
                            &guard,
                            lease,
                        )
                        .await
                        .expect("prepared guarded publication");
                    }
                    assert_eq!(std::fs::read(&destination).expect("published metadata"), b"metadata");
                }
                _ => unreachable!(),
            }
            assert!(
                !validate_native_creation_witnesses(std::slice::from_ref(&witness)),
                "{operation}: old proof remains live"
            );
            if path.is_dir() {
                std::fs::remove_dir_all(&path).expect("remove published directory");
            } else {
                std::fs::remove_file(&path).expect("remove published file");
            }
            assert!(fixture.witness(&bucket).is_none(), "{operation}: removal must not regrant proof");
        }
    }

    #[tokio::test]
    async fn cancelled_namespace_waiter_cannot_restore_native_proof() {
        let fixture = NativeFixture::new();
        let bucket = format!("native-cancel-{}", uuid::Uuid::new_v4());
        let path = fixture.root.join(&bucket);
        let witness = fixture.witness(&bucket).expect("fresh witness");
        let lease = acquire_namespace_mutation_lease(&path).await;
        let mut attempt = Box::pin(create_dir_all_with_namespace_owner(&path, Some(Arc::new(()))));
        assert!(matches!(futures::poll!(&mut attempt), std::task::Poll::Pending));
        assert!(
            !validate_native_creation_witnesses(std::slice::from_ref(&witness)),
            "Started must precede admission wait"
        );
        assert!(!path.exists(), "the namespace wait must still precede the syscall");
        drop(attempt);
        drop(lease);
        assert!(fixture.witness(&bucket).is_none(), "cancellation cannot undo an admitted attempt");
    }

    #[tokio::test]
    async fn queued_mkdir_cancellation_retains_lease_and_consumed_history() {
        use futures::FutureExt;
        use std::sync::mpsc;

        let fixture = NativeFixture::new();
        let bucket = format!("native-queued-cancel-{}", uuid::Uuid::new_v4());
        let path = fixture.root.join(&bucket);
        let witness = fixture.witness(&bucket).expect("fresh witness");
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let _hook = prepared_publication_test_hooks::install_at(
            prepared_publication_test_hooks::Stage::CreateDirectory,
            &path,
            move || {
                entered_tx.send(()).expect("signal real executor entry");
                let _ = release_rx.recv();
            },
        );
        let operation_path = path.clone();
        let operation =
            tokio::spawn(async move { create_dir_all_with_namespace_owner(&operation_path, Some(Arc::new(()))).await });
        tokio::task::spawn_blocking(move || entered_rx.recv_timeout(std::time::Duration::from_secs(30)))
            .await
            .expect("entry waiter")
            .expect("the real blocking executor must enter");
        operation.abort();
        assert!(operation.await.expect_err("cancel the async waiter").is_cancelled());
        assert!(
            !validate_native_creation_witnesses(std::slice::from_ref(&witness)),
            "queued publication is permanently Started"
        );
        assert!(
            acquire_namespace_mutation_lease(&path).now_or_never().is_none(),
            "the actual blocked executor must still own the namespace lease"
        );
        release_tx.send(()).expect("release the syscall");
        let drained = tokio::time::timeout(std::time::Duration::from_secs(30), acquire_namespace_mutation_lease(&path))
            .await
            .expect("the lease must drain with the syscall");
        drop(drained);
        assert!(path.is_dir(), "the cancelled waiter cannot discard the already queued syscall");
        std::fs::remove_dir_all(&path).expect("remove the published directory");
        assert!(fixture.witness(&bucket).is_none(), "drain and removal cannot restore proof");
    }

    #[tokio::test]
    async fn publication_detects_retargeted_physical_alias_without_registration() {
        let source = NativeFixture::new();
        let destination = NativeFixture::new();
        let bucket = format!("native-retarget-{}", uuid::Uuid::new_v4());
        let witness = destination.witness(&bucket).expect("destination witness");
        let retired = source.root.with_extension("retired");
        std::fs::rename(&source.root, &retired).expect("move the original physical root");
        std::os::unix::fs::symlink(&destination.root, &source.root).expect("retarget the registered alias");
        super::super::fs::mkdir(source.root.join(&bucket))
            .await
            .expect("publish through the changed alias");
        assert!(
            !validate_native_creation_witnesses(std::slice::from_ref(&witness)),
            "publication-time alias drift must invalidate the actual destination root"
        );
        std::fs::remove_dir(destination.root.join(&bucket)).expect("remove the published bucket");
        assert!(destination.witness(&bucket).is_none(), "removal must not undo alias uncertainty");
        std::fs::remove_file(&source.root).expect("remove the symlink");
        std::fs::rename(retired, &source.root).expect("restore the test root");
    }

    #[test]
    fn blocked_physical_identity_lookup_does_not_block_other_publication() {
        use std::sync::mpsc;
        let stalled = NativeFixture::new();
        let healthy = NativeFixture::new();
        let witness = stalled.witness("unpublished").expect("stalled root witness");
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let _hook = prepared_publication_test_hooks::install_at(
            prepared_publication_test_hooks::Stage::NativeRootIdentity,
            &stalled.root,
            move || {
                entered_tx.send(()).expect("signal physical lookup");
                let _ = release_rx.recv();
            },
        );
        let validator = std::thread::spawn(move || validate_native_creation_witnesses(&[witness]));
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("enter the actual identity lookup");
        let (published_tx, published_rx) = mpsc::channel();
        let path = healthy.root.join("published");
        let publisher = std::thread::spawn(move || {
            record_native_publication(&path);
            published_tx.send(()).expect("signal independent publication");
        });
        let published = published_rx.recv_timeout(std::time::Duration::from_secs(5));
        release_tx.send(()).expect("release the identity lookup");
        validator.join().expect("identity lookup thread");
        publisher.join().expect("publication thread");
        assert!(
            published.is_ok(),
            "a slow physical lookup must not retain the process-wide publication mutex"
        );
    }

    #[test]
    fn native_consume_is_atomic_and_history_survives_reconnect() {
        let fixture = NativeFixture::new();
        let first = format!("native-first-{}", uuid::Uuid::new_v4());
        let second = format!("native-second-{}", uuid::Uuid::new_v4());
        let first_witness = fixture.witness(&first).expect("first witness");
        let second_witness = fixture.witness(&second).expect("second witness");
        record_native_publication(&fixture.root.join(&second));
        assert!(!consume_native_creation_witnesses(&[first_witness.clone(), second_witness]));
        assert!(
            validate_native_creation_witnesses(std::slice::from_ref(&first_witness)),
            "failed cohort consume must be atomic"
        );
        assert!(consume_native_creation_witnesses(std::slice::from_ref(&first_witness)));
        assert!(!validate_native_creation_witnesses(std::slice::from_ref(&first_witness)));
        let reconnected = register_native_publication_root(&fixture.root, &fixture.root).expect("reconnected registration");
        let backend: Arc<dyn super::super::local::LocalIoBackend> =
            Arc::new(super::super::local::StdBackend::new(fixture.root.clone()));
        assert!(
            reconnected.witness(&first, fixture.disk_id, backend).is_none(),
            "reconnect must retain Started"
        );
    }

    #[test]
    fn physical_alias_reuse_is_unknown_and_backend_identity_is_real() {
        let temp = tempfile::tempdir().expect("alias parent");
        let root = fresh_native_test_root(temp.path());
        let old = register_native_publication_root(&root, &root).expect("first registration");
        let backend: Arc<dyn super::super::local::LocalIoBackend> = Arc::new(super::super::local::StdBackend::new(root.clone()));
        let id = uuid::Uuid::new_v4();
        let witness = old.witness("same-name", id, Arc::clone(&backend)).expect("old witness");
        let other_backend: Arc<dyn super::super::local::LocalIoBackend> =
            Arc::new(super::super::local::StdBackend::new(root.clone()));
        let other = old.witness("same-name", id, other_backend).expect("new backend witness");
        assert!(!witness.matches(&other), "a different actual backend cannot reuse a pending observation");
        std::fs::rename(&root, temp.path().join("retired-root")).expect("retire physical root");
        std::fs::create_dir(&root).expect("replacement root at the same alias");
        let replacement = register_native_publication_root(&root, &root).expect("replacement registration");
        assert!(replacement.witness("same-name", id, backend).is_none(), "alias reuse must remain Unknown");
        assert!(
            !validate_native_creation_witnesses(&[witness]),
            "old physical identity must not validate at a new root"
        );
    }
}

#[cfg(all(test, target_os = "linux"))]
mod fd_relative_tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn live_proc_root_fast_path_preserves_three_way_semantics_and_retires_on_drop() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let temp = tempfile::tempdir().expect("temporary disk");
        let path = fresh_native_test_root(temp.path());
        let root = PublicationRoot::new(&path).expect("pinned root");
        let io_path = root.io_path().to_path_buf();
        let proc_alias: PathBuf = io_path.components().collect();
        let reg = register_native_publication_root(&path, &io_path).expect("register root");
        let backend: Arc<dyn super::super::local::LocalIoBackend> = Arc::new(super::super::local::StdBackend::new(path));
        let disk_id = uuid::Uuid::new_v4();

        let bucket_a = format!("proc-fast-a-{}", uuid::Uuid::new_v4());
        let bucket_b = format!("proc-fast-b-{}", uuid::Uuid::new_v4());
        let witness_a = reg
            .witness(&bucket_a, disk_id, Arc::clone(&backend))
            .expect("witness a before publication");
        let witness_b = reg
            .witness(&bucket_b, disk_id, Arc::clone(&backend))
            .expect("witness b before publication");

        let stat_hits = Arc::new(AtomicUsize::new(0));
        let stat_hits_hook = Arc::clone(&stat_hits);
        let stat_guard = prepared_publication_test_hooks::install_at(
            prepared_publication_test_hooks::Stage::NativeRootIdentity,
            &proc_alias,
            move || {
                stat_hits_hook.fetch_add(1, Ordering::SeqCst);
            },
        );

        // Root-level path (`path == alias` or `alias/.`) must be a no-op and must not set `unknown` or stat.
        record_native_publication(&io_path);
        record_native_publication(&proc_alias);
        assert_eq!(stat_hits.load(Ordering::SeqCst), 0, "live proc fast path must skip stat");
        drop(stat_guard);
        assert!(validate_native_creation_witnesses(std::slice::from_ref(&witness_a)));
        assert!(validate_native_creation_witnesses(std::slice::from_ref(&witness_b)));

        // Publishing into `bucket_a` marks only `bucket_a` as started without statting or poisoning `bucket_b`.
        let stat_hits_hook = Arc::clone(&stat_hits);
        let stat_guard = prepared_publication_test_hooks::install_at(
            prepared_publication_test_hooks::Stage::NativeRootIdentity,
            &proc_alias,
            move || {
                stat_hits_hook.fetch_add(1, Ordering::SeqCst);
            },
        );
        record_native_publication(&io_path.join(&bucket_a).join("object/xl.meta"));
        assert_eq!(stat_hits.load(Ordering::SeqCst), 0, "live proc fast path must skip stat");
        drop(stat_guard);
        assert!(!validate_native_creation_witnesses(std::slice::from_ref(&witness_a)));
        assert!(validate_native_creation_witnesses(std::slice::from_ref(&witness_b)));

        // Non-Normal component (`..`) sets `unknown = true`, invalidating remaining witnesses on that root.
        let stat_hits_hook = Arc::clone(&stat_hits);
        let stat_guard = prepared_publication_test_hooks::install_at(
            prepared_publication_test_hooks::Stage::NativeRootIdentity,
            &proc_alias,
            move || {
                stat_hits_hook.fetch_add(1, Ordering::SeqCst);
            },
        );
        record_native_publication(&io_path.join(&bucket_b).join("../escape"));
        assert_eq!(stat_hits.load(Ordering::SeqCst), 0, "live proc fast path must skip stat");
        drop(stat_guard);
        assert!(!validate_native_creation_witnesses(std::slice::from_ref(&witness_b)));

        // Retire the last strong reference but keep the fd reserved. Otherwise
        // a concurrent root can claim the same proc alias before the assertion.
        assert!(NATIVE_PUBLICATION_HISTORY.lock().live_proc_roots.contains_key(&proc_alias));
        let _directory = Arc::try_unwrap(root.directory).expect("sole directory owner");
        let stat_hits_hook = Arc::clone(&stat_hits);
        let _stat_guard = prepared_publication_test_hooks::install_at(
            prepared_publication_test_hooks::Stage::NativeRootIdentity,
            &proc_alias,
            move || {
                stat_hits_hook.fetch_add(1, Ordering::SeqCst);
            },
        );
        record_native_publication(&io_path.join("after-drop"));
        assert!(!NATIVE_PUBLICATION_HISTORY.lock().live_proc_roots.contains_key(&proc_alias));
        assert_eq!(
            stat_hits.load(Ordering::SeqCst),
            1,
            "retired proc root must fall back to native_root_identity"
        );
    }

    #[tokio::test]
    async fn guarded_first_publication_recovers_from_a_concurrent_parent_prune() {
        let temp = tempfile::tempdir().expect("temporary disk");
        let root = PublicationRoot::new(temp.path()).expect("pinned root");
        let source = temp.path().join("tmp");
        let base = temp.path().join("bucket");
        let shared = base.join("prefix");
        let destination = shared.join("object");
        std::fs::create_dir(&source).expect("staging directory");
        std::fs::create_dir_all(&shared).expect("shared prefix");
        let guard = prepare_rename_commit_guard(&source, &destination, &base, &root).expect("commit directories");
        let src = source.join("xl.meta");
        let dst = destination.join("xl.meta");
        let mut staged = create_prepared_rename_source_with_commit_guard(&src, &dst, &guard).expect("staged metadata");
        staged.write_all(b"metadata", true).expect("write metadata");
        let pruned = shared.clone();
        prepare_rename_test_hooks::queue_after_component_opened(&shared, move || {
            std::fs::remove_dir(pruned).expect("prune empty prefix");
        });
        let lease = acquire_namespace_mutation_lease(&dst).await;
        rename_all_with_prepared_source(staged, &src, &dst, &base, &root, &guard, lease)
            .await
            .expect("publication must rebuild the pruned parent");
        assert_eq!(std::fs::read(dst).expect("published metadata"), b"metadata");
        assert!(!src.exists());
    }

    #[test]
    fn legacy_relative_open_rejects_symlinks_and_opens_existing_components() {
        use rustix::fs::{Mode, OFlags};
        let temp = tempfile::tempdir().expect("temporary disk");
        std::fs::create_dir(temp.path().join("parent")).expect("parent directory");
        std::fs::write(temp.path().join("parent/data"), b"data").expect("file data");
        std::os::unix::fs::symlink("parent", temp.path().join("link")).expect("directory link");
        std::os::unix::fs::symlink("data", temp.path().join("parent/link")).expect("file link");
        let root = PublicationRoot::new(temp.path()).expect("pinned root");
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut bytes = Vec::new();
        open_linux_relative_legacy(root.directory(), Path::new("parent/data"), flags, Mode::empty())
            .expect("legacy open")
            .read_to_end(&mut bytes)
            .expect("legacy read");
        assert_eq!(bytes, b"data");
        for relative in ["link/data", "parent/link"] {
            assert!(open_linux_relative_legacy(root.directory(), Path::new(relative), flags, Mode::empty()).is_err());
        }
        for relative in ["../data", "/parent/data", "parent/../data"] {
            let error = open_linux_relative_legacy(root.directory(), Path::new(relative), flags, Mode::empty())
                .expect_err("invalid relative component");
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }
    }

    #[test]
    fn root_relative_io_retains_mount_identity_after_path_replacement() {
        let temp = tempfile::tempdir().expect("temporary disk");
        let disk = temp.path().join("disk");
        std::fs::create_dir(&disk).expect("disk root");
        std::fs::write(disk.join("data"), b"original").expect("original data");
        let root = PublicationRoot::new(&disk).expect("pinned root");
        let original = temp.path().join("original");
        std::fs::rename(&disk, &original).expect("move root");
        std::fs::create_dir(&disk).expect("replacement root");
        std::fs::write(disk.join("data"), b"replacement").expect("replacement data");
        for path in [disk.join("data"), root.io_path().join("data")] {
            let mut actual = Vec::new();
            root.open_readonly(&path)
                .expect("pinned read")
                .read_to_end(&mut actual)
                .expect("read bytes");
            assert_eq!(actual, b"original");
        }
        let (mut file, parent) = root.create_truncate_with_parent(&disk.join("new")).expect("pinned creation");
        file.write_all(b"new").expect("write bytes");
        file.sync_data().expect("file sync");
        fsync_directory_handle_std(&disk, parent.as_ref()).expect("pinned parent sync");
        assert_eq!(std::fs::read(original.join("new")).expect("original disk file"), b"new");
        assert!(!disk.join("new").exists());
    }

    #[test]
    fn root_relative_io_rejects_links_and_parent_escape_without_truncation() {
        let temp = tempfile::tempdir().expect("temporary disk");
        let disk = temp.path().join("disk");
        std::fs::create_dir(&disk).expect("disk root");
        let outside = temp.path().join("outside");
        std::fs::write(&outside, b"preserved").expect("outside data");
        std::os::unix::fs::symlink(&outside, disk.join("link")).expect("file link");
        std::os::unix::fs::symlink(temp.path(), disk.join("parent")).expect("directory link");
        let root = PublicationRoot::new(&disk).expect("pinned root");
        for path in [disk.join("link"), disk.join("parent/outside"), disk.join("../outside")] {
            assert!(root.open_readonly(&path).is_err(), "unsafe read: {path:?}");
            assert!(root.create_truncate(&path).is_err(), "unsafe write: {path:?}");
        }
        assert_eq!(std::fs::read(&outside).expect("outside remains readable"), b"preserved");
    }

    #[tokio::test]
    #[serial_test::serial(dst_dir_fsync_group_commit)]
    async fn guarded_publication_reuses_parents_and_syncs_without_changing_bytes() {
        for grouped in [false, true] {
            let _grouping = set_dst_dir_fsync_group_commit_for_test(grouped);
            let temp = tempfile::tempdir().expect("temporary disk");
            let root = PublicationRoot::new(temp.path()).expect("pinned root");
            let source = temp.path().join("tmp");
            let destination = temp.path().join("bucket/object");
            let base = temp.path().join("bucket");
            std::fs::create_dir(&source).expect("staging directory");
            std::fs::create_dir(&base).expect("bucket directory");
            let guard = prepare_rename_commit_guard(&source, &destination, &base, &root).expect("commit directories");
            assert!(!destination.exists(), "preparation must not create the object directory");
            let src = source.join("xl.meta");
            let dst = destination.join("xl.meta");
            assert!(
                read_destination_file_with_commit_guard(&dst, &guard)
                    .expect("absent read")
                    .is_none()
            );
            let mut staged = create_prepared_rename_source_with_commit_guard(&src, &dst, &guard).expect("staged metadata");
            staged.write_all(b"metadata", true).expect("write metadata");
            let lease = acquire_namespace_mutation_lease(&dst).await;
            rename_all_with_prepared_source(staged, &src, &dst, &base, &root, &guard, lease.clone())
                .await
                .expect("publish");
            fsync_commit_directory(&destination, &guard, lease, None)
                .await
                .expect("directory sync");
            assert_eq!(
                read_destination_file_with_commit_guard(&dst, &guard).expect("committed read"),
                Some(b"metadata".to_vec())
            );
            assert!(!src.exists());
            assert_eq!(std::fs::read_dir(&destination).expect("object directory").count(), 1);
        }
    }

    #[tokio::test]
    async fn guarded_publication_rejects_replaced_directory_and_source() {
        for replace_directory in [false, true] {
            let temp = tempfile::tempdir().expect("temporary disk");
            let root = PublicationRoot::new(temp.path()).expect("pinned root");
            let source = temp.path().join("tmp");
            let destination = temp.path().join("object");
            std::fs::create_dir(&source).expect("staging directory");
            std::fs::create_dir(&destination).expect("existing object directory");
            let guard = prepare_rename_commit_guard(&source, &destination, temp.path(), &root).expect("commit directories");
            let src = source.join("xl.meta");
            let dst = destination.join("xl.meta");
            std::fs::write(&dst, b"old").expect("old metadata");
            let mut staged = create_prepared_rename_source_with_commit_guard(&src, &dst, &guard).expect("staged metadata");
            staged.write_all(b"new", false).expect("new metadata");
            if replace_directory {
                std::fs::rename(&destination, temp.path().join("detached")).expect("replace destination");
                std::fs::create_dir(&destination).expect("replacement directory");
                std::fs::write(&dst, b"old").expect("replacement metadata");
            } else {
                std::fs::rename(&src, source.join("detached")).expect("replace staged file");
                std::fs::write(&src, b"unrelated").expect("replacement file");
            }
            let lease = acquire_namespace_mutation_lease(&dst).await;
            assert!(
                rename_all_with_prepared_source(staged, &src, &dst, temp.path(), &root, &guard, lease)
                    .await
                    .is_err()
            );
            assert_eq!(std::fs::read(&dst).expect("old metadata survives"), b"old");
        }
    }
}

#[cfg(all(test, target_os = "macos"))]
mod macos_multipart_metadata_tests {
    use super::*;

    #[test]
    fn replace_multipart_source_metadata_macos_preserves_substituted_staged_inode() {
        use rustix::fs::{AtFlags, Dir, Mode, OFlags, fstat, openat, statat, unlinkat};
        use std::io::{Read, Write};
        use std::os::fd::AsFd as _;
        use std::sync::{Arc, Mutex};

        let temp = tempfile::tempdir().expect("tempdir");
        let root_path = temp.path().canonicalize().expect("canonical tempdir");
        let root = PublicationRoot::new(&root_path).expect("publication root");
        let base = root_path.join("bucket");
        std::fs::create_dir(&base).expect("bucket dir");

        // Build a parent dir whose `.mpu-record-<uuid>` child exceeds MACOS_PATH_LIMIT.
        let segment = "a".repeat(120);
        let mut parent = base.clone();
        while parent.as_os_str().len() + 1 + 48 <= MACOS_PATH_LIMIT {
            parent.push(&segment);
        }
        let parent_guard = mkdir_all_below_existing_base_std(&parent, &base, &root).expect("create deep parent");
        let parent_fd = parent_guard.last().expect("parent fd");
        let dst_name = ".mpu-source-retirement";
        let dst_path = parent.join(dst_name);
        assert!(
            parent
                .join(".mpu-record-00000000-0000-0000-0000-000000000000")
                .as_os_str()
                .len()
                > MACOS_PATH_LIMIT
        );
        {
            let mut f = std::fs::File::from(
                openat(
                    parent_fd,
                    dst_name,
                    OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o600),
                )
                .expect("create initial dst"),
            );
            f.write_all(b"original").expect("write initial dst");
        }

        // Case 1: Foreign file replaces staged_name before statat -> must fail with
        // InvalidData and must NOT unlink the substituted foreign file.
        let parent_fd_for_hook = parent_fd.as_fd().try_clone_to_owned().expect("clone parent fd");
        let substituted: Arc<Mutex<Option<(String, u64, u64)>>> = Arc::new(Mutex::new(None));
        let substituted_hook = Arc::clone(&substituted);
        let _hook = prepared_publication_test_hooks::install(&dst_path, move || {
            let mut entries = Dir::new(
                openat(
                    &parent_fd_for_hook,
                    ".",
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("reopen parent dir"),
            )
            .expect("open dir");
            let staged_name = entries
                .find_map(|entry| {
                    let name = entry.expect("dir entry").file_name().to_str().ok()?.to_owned();
                    name.starts_with(".mpu-record-").then_some(name)
                })
                .expect("staged .mpu-record-* file must exist before PreparedRename");
            unlinkat(&parent_fd_for_hook, staged_name.as_str(), AtFlags::empty()).expect("unlink original staged");
            let mut foreign = std::fs::File::from(
                openat(
                    &parent_fd_for_hook,
                    staged_name.as_str(),
                    OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o600),
                )
                .expect("create foreign file at staged_name"),
            );
            foreign.write_all(b"foreign-entry").expect("write foreign file");
            let st = fstat(&foreign).expect("fstat foreign file");
            *substituted_hook.lock().expect("lock") = Some((staged_name, st.st_dev as u64, st.st_ino as u64));
        });

        let err = replace_multipart_source_metadata_with_guard(&dst_path, b"replacement", &base, &root, None)
            .expect_err("inode mismatch must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let (foreign_name, foreign_dev, foreign_ino) = substituted
            .lock()
            .expect("lock")
            .take()
            .expect("hook must have substituted staged_name");
        let after = statat(parent_fd, foreign_name.as_str(), AtFlags::SYMLINK_NOFOLLOW)
            .expect("substituted foreign file must NOT be unlinked");
        assert_eq!(after.st_dev as u64, foreign_dev);
        assert_eq!(after.st_ino as u64, foreign_ino);
        let mut foreign_bytes = Vec::new();
        std::fs::File::from(
            openat(
                parent_fd,
                foreign_name.as_str(),
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .expect("open surviving foreign file"),
        )
        .read_to_end(&mut foreign_bytes)
        .expect("read foreign file");
        assert_eq!(foreign_bytes, b"foreign-entry");
        unlinkat(parent_fd, foreign_name.as_str(), AtFlags::empty()).expect("clean up foreign file");

        let mut dst_bytes = Vec::new();
        std::fs::File::from(
            openat(parent_fd, dst_name, OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC, Mode::empty()).expect("open dst"),
        )
        .read_to_end(&mut dst_bytes)
        .expect("read dst");
        assert_eq!(dst_bytes, b"original", "dst must remain untouched on mismatch");

        // Case 2: Unlinked staged_name (ENOENT) fails with NotFound without disturbing dst.
        let parent_fd_for_noent = parent_fd.as_fd().try_clone_to_owned().expect("clone parent fd");
        let _noent_hook = prepared_publication_test_hooks::install(&dst_path, move || {
            let mut entries = Dir::new(
                openat(
                    &parent_fd_for_noent,
                    ".",
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("reopen parent dir"),
            )
            .expect("open dir");
            let staged_name = entries
                .find_map(|entry| {
                    let name = entry.expect("dir entry").file_name().to_str().ok()?.to_owned();
                    name.starts_with(".mpu-record-").then_some(name)
                })
                .expect("staged file must exist");
            unlinkat(&parent_fd_for_noent, staged_name.as_str(), AtFlags::empty()).expect("unlink staged");
        });
        let err = replace_multipart_source_metadata_with_guard(&dst_path, b"replacement", &base, &root, None)
            .expect_err("missing staged file must fail");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);

        // Case 3: Failure while we still own staged_name must still clean it up.
        let _fail_guard = multipart_source_syscall_failures::fail_once(
            multipart_source_syscall_failures::Stage::Rename,
            &dst_path,
            io::ErrorKind::Other,
        );
        replace_multipart_source_metadata_with_guard(&dst_path, b"replacement", &base, &root, None)
            .expect_err("injected rename failure must fail");
        let mut remaining = Vec::new();
        for entry in Dir::new(
            openat(parent_fd, ".", OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty()).expect("reopen parent"),
        )
        .expect("list parent")
        {
            let name = entry.expect("entry").file_name().to_string_lossy().into_owned();
            if name != "." && name != ".." {
                remaining.push(name);
            }
        }
        assert_eq!(remaining, vec![dst_name.to_owned()], "owned staged file must be cleaned up on failure");
    }
}
