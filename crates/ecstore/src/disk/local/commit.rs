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

//! Single-disk object rename publication and rollback. The shared execution core
//! retains instrumentation, mutation leases, and commit guards through the syscall.

#[cfg(target_os = "linux")]
use super::has_rename_data_test_failpoints;
#[cfg(all(test, windows))]
use super::run_destination_commit_directory_preparation;
#[cfg(any(not(windows), test))]
use super::should_fail_local_inline_rollback_hardlink;
use super::{
    EVENT_DISK_LOCAL_ACCESS_FAILED, EVENT_DISK_LOCAL_HEAL_PURGE_FAILED, EVENT_DISK_LOCAL_RENAME_REJECTED, LOG_COMPONENT_ECSTORE,
    LOG_SUBSYSTEM_DISK_LOCAL, LocalDisk, SyncMode, effective_durability, has_inline_commit_test_failpoints,
    inline_metadata_rollback_dir, observe_old_current, remove_dir_all_if_exists, remove_dst_base_before_commit,
    remove_file_if_exists, rename_data_versions_signature, run_inline_preparation_before_backup,
    should_fail_after_metadata_commit, should_fail_before_old_metadata_backup, should_fail_commit_rename,
    should_remove_staged_meta_before_commit, skip_access_checks, tmp_staging_mutation_path,
};
#[cfg(test)]
use super::{run_inline_before_file_sync_admission, run_owned_file_before_open, run_rename_data_after_first_publication};
use crate::crash_inject::{self, CrashPoint};
use crate::disk::{
    QUOTA_MUTATION_FENCE_METADATA_SUFFIX, RenameDataResp, STORAGE_FORMAT_FILE, STORAGE_FORMAT_FILE_BACKUP, SnapshotLeaseToken,
    error::{DiskError, Result},
    error_conv::{to_access_error, to_file_error},
    os,
    os::check_path_length,
};
use bytes::Bytes;
use rustfs_filemeta::{FileInfo, FileMeta};
use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::fs;
use tracing::{info, warn};
use uuid::Uuid;

/// Hold later repair publications after admitting one baseline object. The
/// fixture arms this on one replacement disk before rejoining the cluster.
#[cfg(feature = "e2e-test-hooks")]
async fn wait_for_heal_commit_test_barrier(root: &Path, bucket: &str, object: &str) -> Result<()> {
    use tokio::io::AsyncWriteExt;

    let barrier = root.join(".rustfs.sys/e2e-heal-commit-barrier");
    let prefix = match fs::read_to_string(&barrier).await {
        Ok(prefix) => prefix,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let key = format!("{bucket}/{object}");
    if prefix.is_empty() || !key.starts_with(&prefix) {
        return Ok(());
    }
    let admitted = barrier.with_extension("admitted");
    match fs::OpenOptions::new().write(true).create_new(true).open(&admitted).await {
        Ok(mut file) => {
            file.write_all(key.as_bytes()).await?;
            return Ok(());
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    loop {
        if !fs::try_exists(&barrier).await? || fs::read_to_string(&admitted).await? == key {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(std::io::Error::new(ErrorKind::TimedOut, "heal commit test barrier was not released").into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

struct RenameCommitContext<'a> {
    // Drop the directory identity guard before releasing mutation ownership.
    directory_guard: os::RenameCommitGuard,
    publication_root: &'a os::PublicationRoot,
    mutation_lease: Arc<os::NamespaceMutationLease>,
    source_metadata: &'a Path,
    destination_metadata: &'a Path,
    source_volume_dir: &'a Path,
    data_paths: Option<&'a (PathBuf, PathBuf)>,
}

pub(super) struct StagedRollbackBackup(PathBuf);

impl StagedRollbackBackup {
    fn path(&self) -> &Path {
        &self.0
    }
}

impl RenameCommitContext<'_> {
    fn rollback_metadata_std(&self, rollback_data_dir: Option<Uuid>) -> std::io::Result<()> {
        rollback_metadata_std(self.destination_metadata, rollback_data_dir, self.publication_root.path())
    }

    fn rollback_non_inline_std(&self, rollback_data_dir: Option<Uuid>) -> std::io::Result<()> {
        self.rollback_metadata_std(rollback_data_dir)?;
        if let Some((_, new_data_path)) = self.data_paths {
            remove_new_data_dir_std(new_data_path, self.publication_root)?;
        }
        Ok(())
    }

    fn rollback_inline_std(
        &self,
        rollback_data_dir: Option<Uuid>,
        local_backup: Option<&StagedRollbackBackup>,
    ) -> std::io::Result<()> {
        rollback_inline_metadata_std(self.destination_metadata, rollback_data_dir, local_backup, self.publication_root.path())
    }

    async fn restore_published_data_source(&self) -> Result<()> {
        let Some((src_data_path, dst_data_path)) = self.data_paths else {
            return Ok(());
        };
        let src_volume_dir = self.source_volume_dir;
        let publication_root = self.publication_root;
        let mutation_lease = self.mutation_lease.clone();
        if fs::symlink_metadata(src_data_path).await.is_ok() {
            return Ok(());
        }
        #[cfg(target_os = "macos")]
        let result = if dst_data_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
            super::macos_rollback::restore_data_dir_to_source(
                dst_data_path,
                src_data_path,
                src_volume_dir,
                publication_root,
                mutation_lease,
            )
            .await
        } else {
            match os::rename_all_with_lease(dst_data_path, src_data_path, src_volume_dir, publication_root, mutation_lease).await
            {
                Ok(()) => Ok(()),
                Err(DiskError::FileNotFound) => {
                    let source_exists = fs::symlink_metadata(src_data_path).await.is_ok();
                    let destination_missing = matches!(
                        fs::symlink_metadata(dst_data_path).await,
                        Err(err) if err.kind() == ErrorKind::NotFound
                    );
                    if source_exists && destination_missing {
                        Ok(())
                    } else {
                        Err(DiskError::FileNotFound)
                    }
                }
                Err(err) => Err(err),
            }
        };
        #[cfg(not(target_os = "macos"))]
        let result =
            match os::rename_all_with_lease(dst_data_path, src_data_path, src_volume_dir, publication_root, mutation_lease).await
            {
                Ok(()) => Ok(()),
                Err(DiskError::FileNotFound) => {
                    let source_exists = fs::symlink_metadata(src_data_path).await.is_ok();
                    let destination_missing = matches!(
                        fs::symlink_metadata(dst_data_path).await,
                        Err(err) if err.kind() == ErrorKind::NotFound
                    );
                    if source_exists && destination_missing {
                        Ok(())
                    } else {
                        Err(DiskError::FileNotFound)
                    }
                }
                Err(err) => Err(err),
            };
        if let Err(err) = &result {
            warn!(
                target: "rustfs_ecstore::disk::local",
                event = EVENT_DISK_LOCAL_RENAME_REJECTED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                reason = "restore_staged_data_source_failed",
                src_path = ?src_data_path,
                dst_path = ?dst_data_path,
                error = ?err,
                "Failed to restore staged data after a metadata commit was rejected"
            );
        }
        result
    }
}

#[cfg(any(not(windows), test))]
fn inline_rollback_backup_path(staging_file_path: &Path) -> std::io::Result<PathBuf> {
    let Some(staging_parent) = staging_file_path.parent() else {
        return Err(std::io::Error::new(ErrorKind::InvalidInput, "missing staging metadata parent"));
    };
    let backup_path = if staging_file_path.file_name().and_then(|n| n.to_str()) == Some(STORAGE_FORMAT_FILE) {
        staging_parent.join(STORAGE_FORMAT_FILE_BACKUP)
    } else {
        staging_file_path.with_extension("meta.bkp")
    };
    remove_file_if_exists(&backup_path)?;
    Ok(backup_path)
}

#[cfg(any(not(windows), test))]
fn write_local_inline_rollback_backup_from_bytes(
    staging_file_path: &Path,
    old_metadata: &[u8],
    sync: bool,
) -> std::io::Result<PathBuf> {
    let backup_path = inline_rollback_backup_path(staging_file_path)?;
    let write_res = (|| -> std::io::Result<()> {
        #[cfg(test)]
        run_owned_file_before_open(&backup_path);
        let mut file = std::fs::File::create(&backup_path)?;
        std::io::Write::write_all(&mut file, old_metadata)?;
        if sync && !old_metadata.is_empty() {
            file.sync_data()?;
        }
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = remove_file_if_exists(&backup_path);
        return Err(err);
    }
    Ok(backup_path)
}

#[cfg(any(not(windows), test))]
pub(super) fn create_local_inline_rollback_backup(
    dst_file_path: &Path,
    staging_file_path: &Path,
    old_metadata: &[u8],
    sync: bool,
) -> std::io::Result<PathBuf> {
    let backup_path = inline_rollback_backup_path(staging_file_path)?;
    if should_fail_local_inline_rollback_hardlink(dst_file_path) || std::fs::hard_link(dst_file_path, &backup_path).is_err() {
        return write_local_inline_rollback_backup_from_bytes(staging_file_path, old_metadata, sync);
    } else if cfg!(test) && sync && !old_metadata.is_empty() {
        // Skip redundant fdatasync on hardlinked rollback backups in production;
        // keep a Windows-safe sync open in tests.
        os::open_file_for_sync_std(&backup_path)?.sync_data()?;
    }
    Ok(backup_path)
}

fn remove_new_data_dir_std(new_data_path: &Path, publication_root: &os::PublicationRoot) -> std::io::Result<()> {
    #[cfg(not(target_os = "macos"))]
    let _ = publication_root;
    #[cfg(target_os = "macos")]
    if new_data_path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
        return super::macos_rollback::remove_dir_all_if_exists(new_data_path, publication_root)
            .map_err(|err| std::io::Error::from(super::macos_rollback::map_io_error(err)));
    }
    remove_dir_all_if_exists(new_data_path)
}

fn rollback_metadata_std(destination_metadata: &Path, rollback_data_dir: Option<Uuid>, base: &Path) -> std::io::Result<()> {
    #[cfg(not(target_os = "macos"))]
    let _ = base;
    if let Some(old_data_dir) = rollback_data_dir {
        let Some(dst_parent) = destination_metadata.parent() else {
            return Err(std::io::Error::new(ErrorKind::InvalidInput, "missing object metadata parent"));
        };
        let rollback_parent = dst_parent.join(old_data_dir.to_string());
        let backup_path = rollback_parent.join(STORAGE_FORMAT_FILE_BACKUP);
        #[cfg(target_os = "macos")]
        if backup_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
            return super::dir_listing_cache::with_namespace_change([backup_path.as_path(), destination_metadata], || {
                super::macos_rollback::restore(&rollback_parent, base)
            })
            .map_err(|err| std::io::Error::from(super::macos_rollback::map_io_error(err)));
        }
        std::fs::rename(&backup_path, destination_metadata)?;
        let _ = remove_file_if_exists(&backup_path);
        let _ = std::fs::remove_dir(rollback_parent);
    } else {
        remove_file_if_exists(destination_metadata)?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn discard_staged_inline_rollback_backup_std(
    old_data_dir: Uuid,
    has_old_data_dir: Option<Uuid>,
    commit_guard: &os::RenameCommitGuard,
) {
    os::discard_inline_rollback_backup_with_commit_guard_std(&old_data_dir.to_string(), has_old_data_dir.is_none(), commit_guard);
}

fn rollback_inline_metadata_std(
    destination_metadata: &Path,
    rollback_data_dir: Option<Uuid>,
    local_backup: Option<&StagedRollbackBackup>,
    base: &Path,
) -> std::io::Result<()> {
    #[cfg(all(test, not(windows)))]
    os::prepared_publication_test_hooks::run(os::prepared_publication_test_hooks::Stage::Rollback, destination_metadata);
    if let Some(backup) = local_backup {
        // The preceding commit used this staged directory on the same
        // filesystem. Never unlink xl.meta before its atomic replacement.
        std::fs::rename(backup.path(), destination_metadata)?;
        Ok(())
    } else {
        rollback_metadata_std(destination_metadata, rollback_data_dir, base)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn fsync_inline_commit_std(
    dst: &Path,
    dst_volume_dir: &Path,
    publication_root: &os::PublicationRoot,
    destination_was_absent: bool,
    rollback_data_dir: Option<Uuid>,
    local_backup: Option<&StagedRollbackBackup>,
    new_data_dir: Option<&Path>,
    commit_guard: &os::RenameCommitGuard,
) -> std::io::Result<()> {
    if let Some(dst_parent) = dst.parent() {
        let fsync_started = rustfs_io_metrics::put_stage_timer();
        if let Err(err) = os::fsync_commit_directory_limited_std(dst_parent, commit_guard) {
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_DST_DIR_FSYNC,
                fsync_started,
            );
            rollback_inline_metadata_std(dst, rollback_data_dir, local_backup, publication_root.path())?;
            if let Some(new_data_path) = new_data_dir {
                remove_new_data_dir_std(new_data_path, publication_root)?;
            }
            return Err(err);
        }
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_DST_DIR_FSYNC,
            fsync_started,
        );
    }

    if destination_was_absent {
        let mut ancestor = dst.parent().and_then(Path::parent);
        let mut ancestor_step = 0usize;
        while let Some(ancestor_dir) = ancestor {
            if !ancestor_dir.starts_with(dst_volume_dir) {
                break;
            }
            let fsync_started = rustfs_io_metrics::put_stage_timer();
            if let Err(err) =
                os::fsync_commit_ancestor_directory_limited_std(ancestor_dir, dst_volume_dir, ancestor_step, commit_guard)
            {
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_ANCESTOR_DIR_FSYNC,
                    fsync_started,
                );
                rollback_inline_metadata_std(dst, rollback_data_dir, local_backup, publication_root.path())?;
                if let Some(new_data_path) = new_data_dir {
                    remove_new_data_dir_std(new_data_path, publication_root)?;
                }
                return Err(err);
            }
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_ANCESTOR_DIR_FSYNC,
                fsync_started,
            );
            if ancestor_dir == dst_volume_dir {
                break;
            }
            ancestor = ancestor_dir.parent();
            ancestor_step += 1;
        }
    }
    Ok(())
}

type PreparedInlineMetadata = (
    Option<Uuid>,
    Option<Uuid>,
    Option<Vec<u8>>,
    Option<crate::disk::OldCurrentSize>,
    bool,
    Option<FileInfo>,
    Option<StagedRollbackBackup>,
    bool,
    os::PreparedRenameSource,
    Option<Arc<os::PreparedPoolMetaBackup>>,
    Option<super::pool_meta_native::DurableHeadReceipt>,
);

enum InlinePreparationOutcome {
    Committed(RenameDataResp, Option<super::pool_meta_native::DurableHeadReceipt>),
    CommitErr(DiskError),
    Prepared(PreparedInlineMetadata),
}

#[cfg(test)]
pub(super) async fn lock_rename_commit_directories(
    source_parent: &Path,
    destination_parent: &Path,
    base_dir: &Path,
    publication_root: &os::PublicationRoot,
    mutation_lease: Arc<os::NamespaceMutationLease>,
) -> Result<os::RenameCommitGuard> {
    #[cfg(any(windows, target_os = "linux"))]
    let result = {
        let source_parent = source_parent.to_path_buf();
        let destination_parent = destination_parent.to_path_buf();
        let base_dir = base_dir.to_path_buf();
        let publication_root = publication_root.clone();
        os::run_blocking_namespace_operation(mutation_lease, move || {
            let result = os::prepare_rename_commit_guard(&source_parent, &destination_parent, &base_dir, &publication_root);
            #[cfg(all(test, windows))]
            if result.is_ok() {
                run_destination_commit_directory_preparation(&destination_parent);
            }
            result
        })
        .await
    };
    #[cfg(not(any(windows, target_os = "linux")))]
    let result = {
        let _ = mutation_lease;
        os::prepare_rename_commit_guard(source_parent, destination_parent, base_dir, publication_root)
    };

    let result = result.map_err(|err| match std::fs::symlink_metadata(base_dir) {
        Err(base_err) if base_err.kind() == ErrorKind::NotFound => base_err,
        _ => err,
    });

    result.map_err(to_file_error).map_err(DiskError::from)
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
enum SourcePreparationMode {
    CreateParent { defer_dst_preflight: bool },
    ExistingParent { defer_dst_preflight: bool },
    FlatInlineTmp { defer_dst_preflight: bool },
}

#[cfg(target_os = "linux")]
impl SourcePreparationMode {
    const fn defer_dst_preflight(self) -> bool {
        match self {
            Self::CreateParent { defer_dst_preflight }
            | Self::ExistingParent { defer_dst_preflight }
            | Self::FlatInlineTmp { defer_dst_preflight } => defer_dst_preflight,
        }
    }
}

#[cfg(target_os = "linux")]
enum PrepareCommitAndDestinationError {
    PreflightAccess(std::io::Error),
    Io(std::io::Error),
}

#[cfg(target_os = "linux")]
fn prepare_rename_commit_and_destination_metadata_std(
    mode: SourcePreparationMode,
    source_parent: &Path,
    destination_parent: &Path,
    destination_metadata: &Path,
    base_dir: &Path,
    publication_root: &os::PublicationRoot,
) -> core::result::Result<(os::RenameCommitGuard, Option<os::ReadDestinationFile>), PrepareCommitAndDestinationError> {
    if matches!(mode, SourcePreparationMode::CreateParent { .. }) {
        std::fs::create_dir_all(source_parent).map_err(PrepareCommitAndDestinationError::Io)?;
    }
    let defer_dst_preflight = mode.defer_dst_preflight();
    let guard_res = if matches!(mode, SourcePreparationMode::FlatInlineTmp { .. }) {
        os::prepare_rename_commit_guard_flat_inline(source_parent, destination_parent, base_dir, publication_root)
    } else {
        os::prepare_rename_commit_guard(source_parent, destination_parent, base_dir, publication_root)
    };
    let guard = match guard_res {
        Ok(guard) => guard,
        Err(err) => {
            if err
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<DiskError>())
                .is_some_and(|disk_err| matches!(disk_err, DiskError::InvalidPath))
            {
                return Err(PrepareCommitAndDestinationError::Io(err));
            }
            if defer_dst_preflight && let Err(access_err) = super::super::fs::access_std(base_dir) {
                return Err(PrepareCommitAndDestinationError::PreflightAccess(access_err));
            }
            return Err(PrepareCommitAndDestinationError::Io(match std::fs::symlink_metadata(base_dir) {
                Err(base_err) if base_err.kind() == ErrorKind::NotFound => base_err,
                _ => err,
            }));
        }
    };
    if defer_dst_preflight
        && !guard.has_prepared_destination()
        && let Err(access_err) = super::super::fs::access_std(base_dir)
    {
        return Err(PrepareCommitAndDestinationError::PreflightAccess(access_err));
    }
    let data = os::read_destination_file_handle_with_commit_guard(destination_metadata, &guard)
        .map_err(PrepareCommitAndDestinationError::Io)?;
    Ok((guard, data))
}

#[cfg(target_os = "linux")]
enum FusedCommitAttempt {
    Committed(Box<RenameDataResp>),
    PreflightAccessErr(std::io::Error),
    CheckpointRejected(DiskError),
    CommitErr(DiskError),
    RestoreDataSource(os::RenameCommitGuard, DiskError),
    Fallback(os::RenameCommitGuard, Option<Bytes>, Box<FileInfo>),
    #[cfg(test)]
    ResumePanic(Box<dyn std::any::Any + Send + 'static>),
}

/// File fdatasync grouping only owns staged shard files. Inline commits have
/// no shard directory, so the switch must not evict them from the flat/fused
/// metadata path where grouping can never run.
#[cfg(any(target_os = "linux", test))]
pub(super) fn file_fdatasync_grouping_requires_async_shard_sync(no_inline: bool) -> bool {
    no_inline && os::file_fdatasync_group_commit_enabled()
}

async fn prepare_rename_commit_and_destination_metadata(
    create_source_parent: bool,
    source_parent: &Path,
    destination_parent: &Path,
    destination_metadata: &Path,
    base_dir: &Path,
    publication_root: &os::PublicationRoot,
    mutation_lease: Arc<os::NamespaceMutationLease>,
) -> Result<(os::RenameCommitGuard, Option<Bytes>)> {
    #[cfg(any(windows, target_os = "linux"))]
    let result = {
        let source_parent = source_parent.to_path_buf();
        let destination_parent = destination_parent.to_path_buf();
        let destination_metadata = destination_metadata.to_path_buf();
        let base_dir = base_dir.to_path_buf();
        let publication_root = publication_root.clone();
        os::run_blocking_namespace_operation(mutation_lease, move || {
            if create_source_parent {
                std::fs::create_dir_all(&source_parent)?;
            }
            let guard = match os::prepare_rename_commit_guard(&source_parent, &destination_parent, &base_dir, &publication_root) {
                Ok(guard) => guard,
                Err(err) => {
                    return Err(match std::fs::symlink_metadata(&base_dir) {
                        Err(base_err) if base_err.kind() == ErrorKind::NotFound => base_err,
                        _ => err,
                    });
                }
            };
            #[cfg(all(test, windows))]
            run_destination_commit_directory_preparation(&destination_parent);
            let data = os::read_destination_file_with_commit_guard(&destination_metadata, &guard)?;
            Ok((guard, data.map(Bytes::from)))
        })
        .await
    };
    #[cfg(not(any(windows, target_os = "linux")))]
    let result = {
        let _ = mutation_lease;
        if create_source_parent {
            fs::create_dir_all(source_parent).await.map_err(to_file_error)?;
        }
        let guard =
            os::prepare_rename_commit_guard(source_parent, destination_parent, base_dir, publication_root).map_err(|err| {
                match std::fs::symlink_metadata(base_dir) {
                    Err(base_err) if base_err.kind() == ErrorKind::NotFound => base_err,
                    _ => err,
                }
            });
        match guard {
            Ok(guard) => match fs::read(destination_metadata).await {
                Ok(data) => Ok((guard, Some(Bytes::from(data)))),
                Err(err) if err.kind() == ErrorKind::NotFound => Ok((guard, None)),
                Err(err) => Err(err),
            },
            Err(err) => Err(err),
        }
    };

    result.map_err(to_file_error).map_err(DiskError::from)
}

/// Proof produced only when the local rename returns at an existing access
/// preflight, before metadata, backups, or object data can be published.
#[derive(Debug)]
struct LocalRenamePreflightRejection(());

#[derive(Default)]
pub(super) struct RenameDataState {
    namespace_owner: Option<Arc<dyn Send + Sync>>,
    preflight_rejection: Option<LocalRenamePreflightRejection>,
}

// Keep optional native MPU state machines out of ordinary rename frames.
// Construct the future here as well as pinning it, so its temporary stays off
// the caller's poll stack. Call only from the existing native MPU branches.
#[inline(never)]
fn pin_multipart_future<'a, F: std::future::Future + Send + 'a>(
    build: impl FnOnce() -> F,
) -> futures::future::BoxFuture<'a, F::Output> {
    Box::pin(build())
}

impl LocalDisk {
    #[tracing::instrument(name = "rename_data", target = "rustfs_ecstore::disk::local", level = "trace", skip_all)]
    pub(super) async fn rename_data_inner(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: FileInfo,
        dst_volume: &str,
        dst_path: &str,
        state: &mut RenameDataState,
    ) -> Result<RenameDataResp> {
        state.namespace_owner = self.usage_watch_binding.owner(dst_volume, state.namespace_owner.take());
        if src_volume != dst_volume {
            state.namespace_owner = self.usage_watch_binding.owner(src_volume, state.namespace_owner.take());
        }
        super::multipart_staging::reject_noncanonical_scope(&self.root, self.io_root(), src_volume, src_path).inspect_err(
            |_| {
                state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
            },
        )?;
        super::multipart_staging::reject_noncanonical_scope(&self.root, self.io_root(), dst_volume, dst_path).inspect_err(
            |_| {
                state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
            },
        )?;
        super::pool_meta_native::reject_raw_path(&self.root, src_volume, src_path).inspect_err(|_| {
            state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
        })?;
        super::pool_meta_native::reject_noncanonical_object(&self.root, dst_volume, dst_path).inspect_err(|_| {
            state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
        })?;
        crate::hp_guard!("LocalDisk::rename_data");
        if dst_volume == super::super::RUSTFS_META_MULTIPART_BUCKET
            && let Some(pin) = self.multipart_index.record_info(dst_path, &fi).await?
        {
            // The owner chain reaches every lease this rename publishes under,
            // so the index marker stays pinned until that work has returned.
            state.namespace_owner = Some(Arc::new((state.namespace_owner.take(), pin)));
        }
        #[cfg(feature = "e2e-test-hooks")]
        if fi.is_healing() {
            wait_for_heal_commit_test_barrier(&self.root, dst_volume, dst_path).await?;
        }
        let mut fi = fi;
        let version_owner = crate::disk::version_placement::take_owner(&mut fi).inspect_err(|_| {
            state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
        })?;
        let pool_meta_condition = if super::pool_meta_native::is_object(&self.root, dst_volume, dst_path) {
            Some(super::pool_meta_native::PoolMetaNativeCasCondition::take(&mut fi).inspect_err(|_| {
                state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
            })?)
        } else {
            None
        };
        let native_timing = pool_meta_condition.is_some();
        if pool_meta_condition
            .as_ref()
            .is_some_and(|condition| fi.data_dir == Some(condition.attempt_id))
        {
            state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
            return Err(DiskError::FileCorrupt);
        }
        if let Some(condition) = &pool_meta_condition {
            let new_identity = super::pool_meta_native::PoolMetaNativeFileIdentity::from_file_info(&fi)?;
            if condition
                .parent
                .as_ref()
                .is_some_and(|parent| new_identity.mod_time_unix_nanos <= parent.mod_time_unix_nanos)
            {
                state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
                return Err(DiskError::ConditionalDeleteConflict);
            }
        }
        // A non-force DeleteBucket must not remove a directory while a local
        // object commit is publishing into it. The peer's empty scan remains
        // optimistic; this lease establishes the local commit/delete order and
        // remains owned by any blocking syscall that outlives async cancellation.
        let dst_dir_group_commit = os::dst_dir_fsync_group_commit_enabled();
        #[cfg(target_os = "linux")]
        let can_defer_dst_preflight = src_volume == super::super::RUSTFS_META_TMP_BUCKET
            && pool_meta_condition.is_none()
            && !fi.is_healing()
            && !dst_dir_group_commit
            && !file_fdatasync_grouping_requires_async_shard_sync(fi.data.is_none() && fi.size > 0)
            && !has_rename_data_test_failpoints(dst_path);
        #[cfg(not(target_os = "linux"))]
        let can_defer_dst_preflight = false;
        let flat_inline_tmp = can_defer_dst_preflight && (fi.data.is_some() || fi.size <= 0);
        let defer_dst_preflight = can_defer_dst_preflight && !skip_access_checks(dst_volume);
        let (dst_volume_dir, destination_object_path) = if defer_dst_preflight {
            self.io_get_bucket_and_object_open_path(dst_volume, dst_path)?
        } else {
            self.io_get_bucket_and_object_path(dst_volume, dst_path)?
        };
        let quota_fence_token =
            match rustfs_utils::http::metadata_compat::get_consistent_str(&fi.metadata, QUOTA_MUTATION_FENCE_METADATA_SUFFIX) {
                Some(value) => {
                    let token = Uuid::parse_str(value).map_err(|_| DiskError::FileCorrupt)?;
                    Some(SnapshotLeaseToken::from_slice(token.as_bytes())?)
                }
                None if rustfs_utils::http::metadata_compat::contains_key_str(
                    &fi.metadata,
                    QUOTA_MUTATION_FENCE_METADATA_SUFFIX,
                ) =>
                {
                    return Err(DiskError::FileCorrupt);
                }
                None => None,
            };
        rustfs_utils::http::metadata_compat::remove_str(&mut fi.metadata, QUOTA_MUTATION_FENCE_METADATA_SUFFIX);
        let quota_fence_claim = match quota_fence_token {
            Some(token) => Some(self.claim_quota_mutation_fence(dst_volume, dst_path, token).await?),
            None => None,
        };
        // A failed fanout can undo the destination after this disk succeeded.
        // Keep the original upload authoritative until coordinator quorum: only
        // this private attempt's links and generated metadata may be consumed.
        let multipart_staging = if src_volume == super::super::RUSTFS_META_MULTIPART_BUCKET {
            Some(
                pin_multipart_future(|| {
                    self.prepare_multipart_commit_staging(src_path, &fi, dst_volume, state.namespace_owner.clone())
                })
                .await?,
            )
        } else {
            None
        };
        let multipart_publication = if let Some(staging) = multipart_staging.as_ref() {
            Some(Arc::new(
                pin_multipart_future(|| self.prepare_native_multipart_publication_deferred(src_path, &mut fi, staging)).await?,
            ))
        } else {
            None
        };
        let (src_volume, src_path) = match multipart_staging.as_ref() {
            Some(staging) => (super::super::RUSTFS_META_TMP_BUCKET, staging.path.as_str()),
            None => (src_volume, src_path),
        };
        // Quota admission -> metadata RMW -> namespace/volume publication.
        // MPU completion remains parts-backed even for a zero-byte part; its
        // version-owned retirement anchor is published with that same DD.
        let no_inline = fi.data.is_none() && (fi.size > 0 || multipart_publication.is_some());
        let fi_healing = fi.is_healing();
        let staging_prefix = if fi_healing && !no_inline && src_volume == super::super::RUSTFS_META_TMP_BUCKET {
            Some(tmp_staging_mutation_path(&self.root, src_path)?)
        } else {
            None
        };
        let root_destination_object_path = self.root.join(
            destination_object_path
                .strip_prefix(self.io_root())
                .map_err(|_| DiskError::InvalidPath)?,
        );
        let metadata_wait = os::StageTimer::new(native_timing, "pool_meta_native_metadata_lease_wait");
        let metadata_owner: Option<Arc<dyn Send + Sync>> = match multipart_staging.as_ref() {
            Some(staging) => Some(Arc::new((state.namespace_owner.take(), staging.lease.clone()))),
            None => state.namespace_owner.take(),
        };
        let metadata_owner = self
            .protect_data_dir_parents(dst_volume, &root_destination_object_path, metadata_owner)
            .await;
        let metadata_lease = os::acquire_metadata_mutation_lease(&root_destination_object_path, metadata_owner).await?;
        drop(metadata_wait);
        if dst_volume == super::RUSTFS_META_BUCKET && dst_path.starts_with("__rustfs_dir_internal__/") {
            // Removal revokes outstanding registrations under this same lease.
            if !fi_healing || super::express::valid_key(dst_path) {
                let ep = self.current_endpoint();
                let pool = usize::try_from(ep.pool_idx).map_err(|_| DiskError::InconsistentDisk)?;
                let set = usize::try_from(ep.set_idx).map_err(|_| DiskError::InconsistentDisk)?;
                if fi_healing {
                    super::express::permit::require_repair(dst_path, (pool, set))?;
                } else {
                    super::express::permit::require(dst_path, (pool, set))?;
                }
            }
        }
        #[cfg(unix)]
        let parent_receipt = if native_timing {
            self.pool_meta_durable_head.lock().take().filter(|receipt| {
                pool_meta_condition.as_ref().is_some_and(|condition| {
                    condition.parent_raw_sha256.is_none() && condition.parent.as_ref() == Some(&receipt.identity)
                })
            })
        } else {
            None
        };
        #[cfg(unix)]
        let mut receipt_mutation = native_timing
            .then(|| super::pool_meta_native::ReceiptMutationGuard::new(&self.pool_meta_durable_head, metadata_lease.clone()));
        let placement = crate::disk::version_placement::publication_guard(self, dst_volume, dst_path, &fi, version_owner)
            .await
            .inspect_err(|_| state.preflight_rejection = Some(LocalRenamePreflightRejection(())))?;
        let metadata_owner: Arc<dyn Send + Sync> = match placement {
            Some(guard) => Arc::new((metadata_lease, guard)),
            None => metadata_lease,
        };
        let namespace_wait = os::StageTimer::new(native_timing, "pool_meta_native_namespace_lease_wait");
        let mutation_lease = os::acquire_rename_data_mutation_lease_with_owner(
            &self.root,
            dst_volume,
            &root_destination_object_path,
            staging_prefix.as_deref(),
            Some(metadata_owner),
        )
        .await;
        drop(namespace_wait);
        if let Some(claim) = quota_fence_claim {
            mutation_lease.attach_external_guard(claim);
        }
        if let Some(condition) = &pool_meta_condition {
            let _parent_check = os::StageTimer::new(native_timing, "pool_meta_native_parent_check");
            if let Err(err) = self.check_pool_meta_parent(condition, &destination_object_path).await {
                state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
                return Err(err);
            }
        }
        let checkpoint = super::express_checkpoint::is_checkpoint(dst_volume, dst_path);
        #[cfg(target_os = "linux")]
        let inline_parent =
            if checkpoint && flat_inline_tmp && !defer_dst_preflight && fi.data.is_some() && fi.size > 0 && !fi.deleted {
                super::express_checkpoint::InlineParent::take(&mut fi).inspect_err(|_| {
                    state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
                })?
            } else {
                None
            };
        #[cfg(target_os = "linux")]
        let deferred_checkpoint = inline_parent.is_some();
        #[cfg(not(target_os = "linux"))]
        let deferred_checkpoint = false;
        if checkpoint
            && !deferred_checkpoint
            && let Err(err) = self.check_directory_checkpoint(&destination_object_path, &mut fi, None).await
        {
            state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
            return Err(err);
        }
        if dst_volume == crate::disk::RUSTFS_META_BUCKET && !deferred_checkpoint {
            crate::bucket::metadata_sys::maybe_bump_local_meta_mutation_gen_for_path(dst_volume, dst_path);
        }
        if fi.is_legacy_indexed_delete_marker() {
            fi.erasure.index = 0;
        }
        fi.validate_for_metadata_read()?;
        // Snapshot the destination part paths before `fi` is consumed below. These
        // are the descriptors a reader may hold for the version this call is about
        // to replace (backlog#1145); readers build the identical string in
        // `io_primitives`. An inline-data version has no parts and yields none.
        let invalidate_part_paths: Vec<String> = if no_inline {
            let data_dir = fi.data_dir.unwrap_or_default();
            fi.parts
                .iter()
                .flat_map(|part| {
                    std::iter::once(format!("{dst_path}/{data_dir}/part.{}", part.number)).chain(
                        part.integrity
                            .as_ref()
                            .map(|integrity| format!("{dst_path}/{data_dir}/{}", integrity.file_name())),
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let src_volume_dir = if cfg!(target_os = "linux")
            && src_volume == super::super::RUSTFS_META_TMP_BUCKET
            && skip_access_checks(src_volume)
        {
            self.io_root().join(src_volume)
        } else {
            self.io_get_bucket_path(src_volume)?
        };
        if !skip_access_checks(src_volume)
            && let Err(e) = super::super::fs::access_std(&src_volume_dir)
        {
            info!(
                target: "rustfs_ecstore::disk::local",
                event = EVENT_DISK_LOCAL_ACCESS_FAILED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                path = ?src_volume_dir,
                operation = "rename_data_src_access",
                error = %e,
                "Disk local access check failed"
            );
            state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
            return Err(to_access_error(e, DiskError::VolumeAccessDenied).into());
        }

        if !defer_dst_preflight
            && !skip_access_checks(dst_volume)
            && let Err(e) = super::super::fs::access_std(&dst_volume_dir)
        {
            info!(
                target: "rustfs_ecstore::disk::local",
                event = EVENT_DISK_LOCAL_ACCESS_FAILED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                path = ?dst_volume_dir,
                operation = "rename_data_dst_access",
                error = %e,
                "Disk local access check failed"
            );
            state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
            return Err(to_access_error(e, DiskError::VolumeAccessDenied).into());
        }

        // Native publication consumes its canonical head. The legacy path
        // keeps main's independent recovery authority and staging filename.
        let preserve_upload_metadata =
            multipart_publication.is_none() && src_volume == super::super::RUSTFS_META_MULTIPART_BUCKET;
        let source_metadata_name = if preserve_upload_metadata {
            super::super::MULTIPART_COMMIT_METADATA_FILE
        } else {
            STORAGE_FORMAT_FILE
        };
        let src_file_path = match multipart_publication.as_ref() {
            Some(publication) => publication.canonical_head(),
            None if flat_inline_tmp => {
                self.io_get_object_open_path(src_volume, format!("{src_path}.{source_metadata_name}").as_str())?
            }
            None if cfg!(target_os = "linux") => {
                self.io_get_object_open_path(src_volume, format!("{src_path}/{source_metadata_name}").as_str())?
            }
            None => self.io_get_object_path(src_volume, format!("{src_path}/{source_metadata_name}").as_str())?,
        };
        let dst_file_path = self.io_get_object_open_path(dst_volume, format!("{}/{}", dst_path, STORAGE_FORMAT_FILE).as_str())?;

        // Multipart restore completion has validated staged local parts,
        // while its public status stays pending until finalization.
        let pending_multipart_restore = src_volume == crate::disk::RUSTFS_META_MULTIPART_BUCKET
            && fi
                .metadata
                .get(rustfs_filemeta::metadata_keys::RESTORE)
                .and_then(|value| rustfs_filemeta::parse_restore_obj_status(value).ok())
                .is_some_and(|status| status.is_restore_in_progress == Some(true));
        if pending_multipart_restore && fi.data_dir.is_none_or(|dir| dir.is_nil()) {
            return Err(DiskError::FileCorrupt);
        }

        // data_dir path (only used by the non-inline commit branch)
        let has_data_dir_path = if no_inline && (!fi.is_remote() || pending_multipart_restore) {
            if let Some(data_dir) = fi
                .data_dir
                .map(|dir| rustfs_utils::path::retain_slash(dir.to_string().as_str()))
            {
                let src_rel = rustfs_utils::path::retain_slash(format!("{}/{}", src_path, data_dir).as_str());
                let src_data_path = if cfg!(target_os = "linux") && !fi_healing {
                    self.io_get_object_open_path(src_volume, src_rel.as_str())?
                } else {
                    self.io_get_object_path(src_volume, src_rel.as_str())?
                };
                let dst_data_path = destination_object_path.join(data_dir.trim_matches('/'));

                Some((src_data_path, dst_data_path))
            } else {
                None
            }
        } else {
            None
        };
        // A repair reuses its destination directory. Refuse a mixed prefix
        // before touching either the old shard or the staged replacement.
        // Child publishers hold this same parent metadata gate.
        if fi_healing
            && !crate::bucket::utils::is_meta_bucketname(dst_volume)
            && let Some((_, dst_data_path)) = &has_data_dir_path
        {
            let path = dst_data_path.clone();
            #[cfg(target_os = "macos")]
            let pub_root = self.publication_root.clone();
            os::run_blocking_namespace_operation(mutation_lease.clone(), move || {
                #[cfg(target_os = "macos")]
                if path.as_os_str().len() + 80 > os::MACOS_PATH_LIMIT {
                    return super::macos_rollback::validate_plain_orphan_or_missing_data_dir_std(&path, &pub_root);
                }
                match super::orphan_data_dir_parts(&path) {
                    Ok(_) => Ok(()),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound && !path.try_exists()? => Ok(()),
                    Err(err) => Err(err),
                }
            })
            .await
            .map_err(|err| {
                #[cfg(target_os = "macos")]
                if err.raw_os_error() == Some(libc::ELOOP) {
                    return DiskError::InvalidPath;
                }
                DiskError::from(to_file_error(err))
            })?;
        }
        // Healing a transitioned object stages no data dir, so nothing has created its tmp source parent.
        let remote_metadata_source = no_inline
            && fi.is_remote()
            && has_data_dir_path.is_none()
            && multipart_publication.is_none()
            && src_volume == super::super::RUSTFS_META_TMP_BUCKET;
        let create_source_parent = (!no_inline || remote_metadata_source) && !preserve_upload_metadata;

        // Resolved once for the whole commit so a concurrent configuration
        // change can never leave a single rename_data half-synced. The tier is
        // keyed on the destination volume: user data staged in scratch
        // namespaces follows the configured tier, while commits into
        // system-critical namespaces (IAM, config, bucket metadata) stay
        // pinned to strict.
        let durability = effective_durability(dst_volume);
        #[cfg(target_os = "linux")]
        let can_fuse_commit = flat_inline_tmp
            || (!preserve_upload_metadata
                && multipart_publication.is_none()
                && pool_meta_condition.is_none()
                && !fi_healing
                && !dst_dir_group_commit
                && !file_fdatasync_grouping_requires_async_shard_sync(no_inline));
        #[cfg(not(target_os = "linux"))]
        let can_fuse_commit = false;

        // A deferred condition may never reach an unchecked fallback,
        // even if future commit routing changes the flat-inline predicate.
        if deferred_checkpoint && !can_fuse_commit {
            state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
            return Err(DiskError::ConditionalDeleteConflict);
        }

        if multipart_publication.is_none()
            && !can_fuse_commit
            && let Some((source_directory, target_directory)) = has_data_dir_path.as_ref()
        {
            // Reject imported provenance before any DD purge or publication.
            // Same-disk heal copies only an already verified local anchor.
            self.retain_owned_multipart_anchor(
                &fi,
                dst_volume,
                dst_path,
                source_directory,
                target_directory,
                mutation_lease.clone(),
            )
            .await?;
        }

        check_path_length(src_file_path.to_string_lossy().as_ref())?;
        check_path_length(dst_file_path.to_string_lossy().as_ref())?;

        let src_file_parent = src_file_path
            .parent()
            .ok_or_else(|| DiskError::other("missing staged metadata parent"))?;
        let dst_file_parent = dst_file_path
            .parent()
            .ok_or_else(|| DiskError::other("missing object metadata parent"))?;

        #[cfg(target_os = "linux")]
        let (rename_commit_guard, has_dst_buf) = if can_fuse_commit {
            #[cfg(test)]
            if !no_inline {
                run_inline_before_file_sync_admission(dst_path);
            }
            let sync_data_shards = no_inline && durability.syncs_data_shards();
            let sync_metadata_files = durability.syncs_metadata_files();
            let sync_commit_directories = durability.syncs_commit_directories();
            let sync_recovery_protocol = durability.syncs_recovery_protocol_state();
            let file_sync_admission =
                if sync_data_shards || sync_metadata_files || sync_commit_directories || sync_recovery_protocol {
                    Some(
                        os::acquire_file_sync_admission(self.file_sync_permits.clone())
                            .await
                            .map_err(to_file_error)
                            .map_err(DiskError::from)?,
                    )
                } else {
                    None
                };
            let src_parent_owned = src_file_parent.to_path_buf();
            let dst_parent_owned = dst_file_parent.to_path_buf();
            let src_file_path_owned = src_file_path.clone();
            let dst_file_path_owned = dst_file_path.clone();
            let dst_volume_dir_owned = dst_volume_dir.clone();
            let publication_root_owned = self.publication_root.clone();
            let has_data_dir_path_owned = has_data_dir_path.clone();
            let dst_volume_str = dst_volume.to_string();
            let dst_path_str = dst_path.to_string();
            let fi_moved = fi;
            #[cfg(test)]
            let root_owned = self.root.clone();

            let inline_sync = self
                .inline_sync
                .as_ref()
                .filter(|_| flat_inline_tmp && !no_inline && sync_metadata_files && sync_commit_directories)
                .cloned();
            let fused_attempt = move |is_cancelled: &dyn Fn() -> bool| -> std::io::Result<FusedCommitAttempt> {
                if let Some((source_directory, _)) = has_data_dir_path_owned.as_ref()
                    && let Err(err) = Self::reject_imported_multipart_anchor_std(source_directory)
                {
                    return Ok(FusedCommitAttempt::CommitErr(DiskError::Io(err)));
                }
                let source_mode = if flat_inline_tmp {
                    SourcePreparationMode::FlatInlineTmp { defer_dst_preflight }
                } else if !no_inline || remote_metadata_source {
                    SourcePreparationMode::CreateParent { defer_dst_preflight }
                } else {
                    SourcePreparationMode::ExistingParent { defer_dst_preflight }
                };
                // Validate the CAS before any write, including cancellation
                // fallback. The rollback path receives exactly the checked FD.
                let (guard, old_destination_file) = if let Some(parent) = inline_parent {
                    let checked = match parent.prepare(
                        &src_parent_owned,
                        &dst_parent_owned,
                        &dst_file_path_owned,
                        &dst_volume_dir_owned,
                        &publication_root_owned,
                    ) {
                        Ok(value) => value,
                        Err(err) => return Ok(FusedCommitAttempt::CheckpointRejected(err)),
                    };
                    crate::bucket::metadata_sys::maybe_bump_local_meta_mutation_gen_for_path(&dst_volume_str, &dst_path_str);
                    checked
                } else {
                    match prepare_rename_commit_and_destination_metadata_std(
                        source_mode,
                        &src_parent_owned,
                        &dst_parent_owned,
                        &dst_file_path_owned,
                        &dst_volume_dir_owned,
                        &publication_root_owned,
                    ) {
                        Ok(res) => res,
                        Err(PrepareCommitAndDestinationError::PreflightAccess(err)) => {
                            return Ok(FusedCommitAttempt::PreflightAccessErr(err));
                        }
                        Err(PrepareCommitAndDestinationError::Io(err)) => return Err(err),
                    }
                };
                // An existing xl.meta that replaces an existing version slot
                // requires a rollback directory; appending a new version keeps
                // an inline rollback backup for post-rename directory sync errors.
                if is_cancelled() {
                    if flat_inline_tmp {
                        guard.ensure_source_pinned()?;
                    }
                    return Ok(FusedCommitAttempt::Fallback(
                        guard,
                        old_destination_file.map(|read| read.bytes),
                        Box::new(fi_moved),
                    ));
                }
                let version_id = fi_moved.version_id.unwrap_or_default();
                let mut xlmeta = FileMeta::new();
                let mut retained_inline = &[][..];
                let mut dst_meta_unparsable = false;
                if let Some(ref old_file) = old_destination_file {
                    if FileMeta::is_xl2_v1_format(&old_file.bytes)
                        && let Ok((nmeta, old_inline_buf)) = FileMeta::load_with_borrowed_inline_data(&old_file.bytes)
                    {
                        if !old_inline_buf.is_empty()
                            && nmeta
                                .versions
                                .iter()
                                .any(|v| v.header.version_id.unwrap_or_default() != version_id)
                        {
                            retained_inline = old_inline_buf;
                        }
                        xlmeta = nmeta;
                    } else {
                        dst_meta_unparsable = true;
                    }
                }
                let has_old_data_dir = xlmeta.find_unshared_data_dir_for_version(Some(version_id));
                let rollback_data_dir = has_old_data_dir.or_else(|| {
                    if old_destination_file.is_some() && xlmeta.has_decodable_version(Some(version_id)) {
                        Some(inline_metadata_rollback_dir(version_id, &xlmeta))
                    } else {
                        None
                    }
                });
                if rollback_data_dir.is_some() && has_rename_data_test_failpoints(&dst_path_str) {
                    if flat_inline_tmp {
                        guard.ensure_source_pinned()?;
                    }
                    return Ok(FusedCommitAttempt::Fallback(
                        guard,
                        old_destination_file.map(|read| read.bytes),
                        Box::new(fi_moved),
                    ));
                }
                #[cfg(test)]
                let probe_active = os::file_sync_probe::is_active();
                #[cfg(not(test))]
                let probe_active = false;
                if no_inline
                    && sync_data_shards
                    && let Some((src_data_path, _)) = has_data_dir_path_owned.as_ref()
                    && (probe_active || !super::is_presynced_tmp_data_dir(src_data_path))
                    && os::regular_files(src_data_path).is_ok_and(|files| files.len() >= os::PARALLEL_FILE_SYNC_THRESHOLD)
                {
                    if flat_inline_tmp {
                        guard.ensure_source_pinned()?;
                    }
                    return Ok(FusedCommitAttempt::Fallback(
                        guard,
                        old_destination_file.map(|read| read.bytes),
                        Box::new(fi_moved),
                    ));
                }
                super::admin_publication::protect(&publication_root_owned, &xlmeta, Some(version_id))?;
                let (old_current_size, old_current_source_checked, old_current_source) = observe_old_current(
                    old_destination_file.is_some(),
                    dst_meta_unparsable,
                    &xlmeta,
                    &dst_volume_str,
                    &dst_path_str,
                    version_id,
                );
                // Removing physical aliases and dropping stale inline data need
                // the full map. A single inline update can borrow it until encoding.
                if !retained_inline.is_empty() && (has_old_data_dir.is_some() || fi_moved.data.is_none()) {
                    xlmeta.data.update(retained_inline);
                    retained_inline = &[];
                }
                if let Some(old_data_dir) = has_old_data_dir.as_ref() {
                    let _ = xlmeta.data.remove_two(version_id, *old_data_dir);
                }
                xlmeta.add_version(fi_moved)?;
                let version_signature = rename_data_versions_signature(&xlmeta);
                let new_dst_buf = if retained_inline.is_empty() {
                    xlmeta.marshal_msg()
                } else {
                    xlmeta.marshal_msg_with_inline_replacement(retained_inline, version_id)
                }
                .map_err(std::io::Error::other)?;
                let destination_was_absent = old_destination_file.is_none();
                // Register before preparing the file so a lone write never
                // waits for potential future arrivals. Early returns drop both tickets.
                let sync = inline_sync.as_ref().filter(|_| destination_was_absent);
                let file_sync = sync.map(|stages| stages.file.enter());
                let directory_sync = sync.map(|stages| stages.directory.enter());
                let skip_parent = if destination_was_absent {
                    dst_volume_dir_owned.as_path()
                } else {
                    dst_parent_owned.as_path()
                };

                #[cfg(test)]
                run_owned_file_before_open(&src_file_path_owned);
                let mut prepared_metadata_source =
                    os::create_prepared_rename_source_with_commit_guard(&src_file_path_owned, &dst_file_path_owned, &guard)?;
                let cleanup_flat_tmp = || {
                    if flat_inline_tmp {
                        os::unlink_flat_tmp_source_std(&src_file_path_owned, &src_parent_owned, &publication_root_owned);
                    }
                };
                if let Err(err) = prepared_metadata_source.write_all(&new_dst_buf, false) {
                    drop(prepared_metadata_source);
                    cleanup_flat_tmp();
                    return Err(err);
                }
                if !no_inline {
                    run_inline_preparation_before_backup(&dst_path_str);
                }

                let mut staged_rollback_path = None;
                if rollback_data_dir.is_none()
                    && let Some(ref old_file) = old_destination_file
                    && cfg!(test)
                {
                    let backup_path = match create_local_inline_rollback_backup(
                        &dst_file_path_owned,
                        &src_file_path_owned,
                        &old_file.bytes,
                        sync_recovery_protocol,
                    ) {
                        Ok(path) => path,
                        Err(err) => {
                            drop(prepared_metadata_source);
                            cleanup_flat_tmp();
                            return Err(err);
                        }
                    };
                    staged_rollback_path = Some(StagedRollbackBackup(backup_path));
                }

                if let Some(pending) = file_sync {
                    pending.arrive();
                }
                if no_inline {
                    let presynced_data_dir = sync_data_shards
                        && !probe_active
                        && has_data_dir_path_owned
                            .as_ref()
                            .is_some_and(|(src_data_path, _)| super::take_presynced_tmp_data_dir(src_data_path));
                    if !presynced_data_dir
                        && sync_data_shards
                        && let Some((src_data_path, _)) = has_data_dir_path_owned.as_ref()
                        && let Err(err) = os::sync_dir_files_std(src_data_path)
                        && err.kind() != ErrorKind::NotFound
                    {
                        if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                            let _ = remove_file_if_exists(backup_path);
                        }
                        return Err(err);
                    }
                    if sync_metadata_files && let Err(err) = prepared_metadata_source.sync_data() {
                        if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                            let _ = remove_file_if_exists(backup_path);
                        }
                        return Err(err);
                    }
                    if presynced_data_dir && let Some((src_data_path, _)) = has_data_dir_path_owned.as_ref() {
                        // The payload was synced, and prepared_metadata_source.sync_data()
                        // committed the active journal transaction; persist src_data_path's
                        // directory entry before moving the data directory.
                        if let Err(err) = os::fsync_dir_std(src_data_path)
                            && err.kind() != ErrorKind::NotFound
                        {
                            if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                                let _ = remove_file_if_exists(backup_path);
                            }
                            return Err(err);
                        }
                    }
                } else if sync_metadata_files && let Err(err) = prepared_metadata_source.sync_data() {
                    drop(prepared_metadata_source);
                    cleanup_flat_tmp();
                    if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                        let _ = remove_file_if_exists(backup_path);
                    }
                    return Err(err);
                }

                if is_cancelled() {
                    drop(prepared_metadata_source);
                    cleanup_flat_tmp();
                    if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                        let _ = remove_file_if_exists(backup_path);
                    }
                    return Err(std::io::Error::new(ErrorKind::Interrupted, "commit cancelled"));
                }

                let guard = match super::remove_dst_base_before_commit_std(
                    &dst_path_str,
                    guard,
                    &src_parent_owned,
                    &dst_parent_owned,
                    &dst_volume_dir_owned,
                    &publication_root_owned,
                ) {
                    Ok(guard) => guard,
                    Err(err) => {
                        drop(prepared_metadata_source);
                        cleanup_flat_tmp();
                        if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                            let _ = remove_file_if_exists(backup_path);
                        }
                        return Ok(FusedCommitAttempt::CommitErr(err));
                    }
                };
                if should_remove_staged_meta_before_commit(&dst_path_str) {
                    drop(prepared_metadata_source);
                    if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                        let _ = remove_file_if_exists(backup_path);
                    }
                    std::fs::remove_file(&src_file_path_owned)?;
                    return Ok(FusedCommitAttempt::CommitErr(DiskError::FileNotFound));
                }

                if no_inline {
                    if let Some((src_data_path, dst_data_path)) = has_data_dir_path_owned.as_ref()
                        && let Err(err) = os::rename_all_with_commit_guard_on_thread(src_data_path, dst_data_path, &guard)
                    {
                        if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                            let _ = remove_file_if_exists(backup_path);
                        }
                        return Ok(FusedCommitAttempt::RestoreDataSource(guard, err));
                    }
                    #[cfg(test)]
                    if has_data_dir_path_owned.is_some()
                        && let Err(panic_payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            run_rename_data_after_first_publication(&root_owned, &dst_volume_str, &dst_path_str);
                        }))
                    {
                        return Ok(FusedCommitAttempt::ResumePanic(panic_payload));
                    }
                    if crash_inject::should_crash_at(CrashPoint::RenameAfterDataRename, &dst_path_str) {
                        return Ok(FusedCommitAttempt::CommitErr(DiskError::Unexpected));
                    }
                    if should_fail_before_old_metadata_backup(&dst_path_str) {
                        if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                            let _ = remove_file_if_exists(backup_path);
                        }
                        return Ok(FusedCommitAttempt::RestoreDataSource(guard, DiskError::Unexpected));
                    }
                    if let (Some(old_data_dir), Some(old_file)) = (rollback_data_dir, old_destination_file.as_ref()) {
                        let backup_parent = dst_parent_owned.join(old_data_dir.to_string());
                        let backup_path = backup_parent.join(STORAGE_FORMAT_FILE_BACKUP);
                        if let Err(err) = check_path_length(backup_path.to_string_lossy().as_ref()) {
                            return Ok(FusedCommitAttempt::RestoreDataSource(guard, err));
                        }
                        #[cfg(test)]
                        run_owned_file_before_open(&backup_path);
                        if let Err(err) = os::stage_inline_rollback_backup_in_dir_with_commit_guard_std(
                            &dst_file_path_owned,
                            &backup_parent,
                            &backup_path,
                            old_file,
                            sync_recovery_protocol,
                            !should_fail_local_inline_rollback_hardlink(&dst_file_path_owned),
                            has_old_data_dir.is_some(),
                            &guard,
                        ) {
                            return Ok(FusedCommitAttempt::RestoreDataSource(guard, to_file_error(err).into()));
                        }
                    }
                    if crash_inject::should_crash_at(CrashPoint::RenameAfterBackupBeforeMetaCommit, &dst_path_str) {
                        return Ok(FusedCommitAttempt::CommitErr(DiskError::Unexpected));
                    }
                } else if let (Some(old_data_dir), Some(old_file)) = (rollback_data_dir, old_destination_file.as_ref()) {
                    let backup_parent = dst_parent_owned.join(old_data_dir.to_string());
                    let backup_path = backup_parent.join(STORAGE_FORMAT_FILE_BACKUP);
                    if let Err(err) = check_path_length(backup_path.to_string_lossy().as_ref()) {
                        drop(prepared_metadata_source);
                        cleanup_flat_tmp();
                        return Ok(FusedCommitAttempt::CommitErr(err));
                    }
                    #[cfg(test)]
                    run_owned_file_before_open(&backup_path);
                    if let Err(err) = os::stage_inline_rollback_backup_in_dir_with_commit_guard_std(
                        &dst_file_path_owned,
                        &backup_parent,
                        &backup_path,
                        old_file,
                        sync_recovery_protocol,
                        !should_fail_local_inline_rollback_hardlink(&dst_file_path_owned),
                        has_old_data_dir.is_some(),
                        &guard,
                    ) {
                        drop(prepared_metadata_source);
                        cleanup_flat_tmp();
                        return Ok(FusedCommitAttempt::CommitErr(to_file_error(err).into()));
                    }
                    if crash_inject::should_crash_at(CrashPoint::RenameAfterBackupBeforeMetaCommit, &dst_path_str) {
                        return Ok(FusedCommitAttempt::CommitErr(DiskError::Unexpected));
                    }
                }

                let rename_res = if should_fail_commit_rename(&dst_path_str) {
                    drop(prepared_metadata_source);
                    Err(DiskError::other("test fail during metadata commit rename"))
                } else {
                    os::rename_prepared_source_on_thread(
                        prepared_metadata_source,
                        &src_file_path_owned,
                        &dst_file_path_owned,
                        skip_parent,
                        &publication_root_owned,
                        &guard,
                    )
                };
                if let Err(err) = rename_res {
                    cleanup_flat_tmp();
                    if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                        let _ = remove_file_if_exists(backup_path);
                    }
                    if let Some(old_data_dir) = rollback_data_dir {
                        discard_staged_inline_rollback_backup_std(old_data_dir, has_old_data_dir, &guard);
                    }
                    if no_inline {
                        return Ok(FusedCommitAttempt::RestoreDataSource(guard, err));
                    }
                    return Ok(FusedCommitAttempt::CommitErr(err));
                }

                if should_fail_after_metadata_commit(&dst_path_str) {
                    if no_inline {
                        rollback_inline_metadata_std(
                            &dst_file_path_owned,
                            rollback_data_dir,
                            staged_rollback_path.as_ref(),
                            publication_root_owned.path(),
                        )?;
                        if let Some((_, new_data_path)) = has_data_dir_path_owned.as_ref() {
                            remove_dir_all_if_exists(new_data_path)?;
                        }
                        return Ok(FusedCommitAttempt::CommitErr(DiskError::Unexpected));
                    }
                    let err = rollback_inline_metadata_std(
                        &dst_file_path_owned,
                        rollback_data_dir,
                        staged_rollback_path.as_ref(),
                        publication_root_owned.path(),
                    )
                    .err()
                    .unwrap_or_else(|| std::io::Error::other("test fail after metadata commit"));
                    return Ok(FusedCommitAttempt::CommitErr(DiskError::from(err)));
                }

                if crash_inject::should_crash_at(CrashPoint::RenameAfterMetaCommit, &dst_path_str) {
                    return Ok(FusedCommitAttempt::CommitErr(DiskError::Unexpected));
                }

                if let Some(pending) = directory_sync {
                    pending.arrive();
                }
                if durability.syncs_metadata_commit_directory(rollback_data_dir.is_some()) {
                    if staged_rollback_path.is_none()
                        && rollback_data_dir.is_none()
                        && let Some(ref old_file) = old_destination_file
                        && (!no_inline || rollback_data_dir.is_none())
                    {
                        let fsync_res = (|| -> std::io::Result<()> {
                            if let Some(dst_parent) = dst_file_path_owned.parent() {
                                os::fsync_commit_directory_limited_std(dst_parent, &guard)?;
                            }
                            Ok(())
                        })();
                        if let Err(err) = fsync_res {
                            let rollback_ok =
                                write_local_inline_rollback_backup_from_bytes(&src_file_path_owned, &old_file.bytes, true)
                                    .and_then(|backup_path| {
                                        let backup = StagedRollbackBackup(backup_path);
                                        let res = rollback_inline_metadata_std(
                                            &dst_file_path_owned,
                                            rollback_data_dir,
                                            Some(&backup),
                                            publication_root_owned.path(),
                                        );
                                        let _ = remove_file_if_exists(backup.path());
                                        res
                                    })
                                    .is_ok();
                            if no_inline {
                                if rollback_ok && let Some((_, new_data_path)) = has_data_dir_path_owned.as_ref() {
                                    let _ = remove_dir_all_if_exists(new_data_path);
                                }
                                return Ok(FusedCommitAttempt::CommitErr(to_file_error(err).into()));
                            }
                            return Ok(FusedCommitAttempt::CommitErr(DiskError::from(err)));
                        }
                    } else if let Err(err) = fsync_inline_commit_std(
                        &dst_file_path_owned,
                        &dst_volume_dir_owned,
                        &publication_root_owned,
                        destination_was_absent,
                        rollback_data_dir,
                        staged_rollback_path.as_ref(),
                        has_data_dir_path_owned
                            .as_ref()
                            .filter(|_| no_inline)
                            .map(|(_, new_data_path)| new_data_path.as_path()),
                        &guard,
                    ) {
                        if no_inline {
                            return Ok(FusedCommitAttempt::CommitErr(to_file_error(err).into()));
                        }
                        return Ok(FusedCommitAttempt::CommitErr(DiskError::from(err)));
                    }
                }

                if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                    let _ = remove_file_if_exists(backup_path);
                }

                if !flat_inline_tmp && let Some(parent) = src_file_path_owned.parent() {
                    let _ = std::fs::remove_dir(parent);
                }

                Ok(FusedCommitAttempt::Committed(Box::new(RenameDataResp {
                    multipart_source: None,
                    old_data_dir: has_old_data_dir,
                    rollback_data_dir,
                    cleanup_data_dir: has_old_data_dir,
                    sign: version_signature,
                    old_current_size,
                    old_current_source_checked,
                    old_current_source,
                })))
            };

            let attempt_res = if let Some(admission) = file_sync_admission.as_ref() {
                os::run_cancellable_blocking_namespace_file_sync_operation(mutation_lease.clone(), admission, fused_attempt).await
            } else {
                os::run_cancellable_blocking_namespace_operation(mutation_lease.clone(), fused_attempt).await
            }
            .map_err(to_file_error)
            .map_err(DiskError::from);
            drop(file_sync_admission);
            match attempt_res {
                Ok(FusedCommitAttempt::Committed(resp)) => {
                    for part_path in &invalidate_part_paths {
                        self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                    }
                    #[cfg(unix)]
                    if let Some(receipt_mutation) = receipt_mutation.as_mut() {
                        receipt_mutation.complete();
                    }
                    return Ok(*resp);
                }
                Ok(FusedCommitAttempt::CheckpointRejected(err)) => {
                    state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
                    return Err(err);
                }
                Ok(FusedCommitAttempt::PreflightAccessErr(e)) => {
                    info!(
                        target: "rustfs_ecstore::disk::local",
                        event = EVENT_DISK_LOCAL_ACCESS_FAILED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        path = ?dst_volume_dir,
                        operation = "rename_data_dst_access",
                        error = %e,
                        "Disk local access check failed"
                    );
                    state.preflight_rejection = Some(LocalRenamePreflightRejection(()));
                    return Err(to_access_error(e, DiskError::VolumeAccessDenied).into());
                }
                Ok(FusedCommitAttempt::RestoreDataSource(directory_guard, err)) => {
                    let commit = RenameCommitContext {
                        directory_guard,
                        publication_root: &self.publication_root,
                        mutation_lease,
                        source_metadata: &src_file_path,
                        destination_metadata: &dst_file_path,
                        source_volume_dir: &src_volume_dir,
                        data_paths: has_data_dir_path.as_ref(),
                    };
                    commit.restore_published_data_source().await?;
                    for part_path in &invalidate_part_paths {
                        self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                    }
                    return Err(err);
                }
                Ok(FusedCommitAttempt::CommitErr(err)) | Err(err) => {
                    for part_path in &invalidate_part_paths {
                        self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                    }
                    return Err(err);
                }
                #[cfg(test)]
                Ok(FusedCommitAttempt::ResumePanic(panic_payload)) => {
                    std::panic::resume_unwind(panic_payload);
                }
                Ok(FusedCommitAttempt::Fallback(guard, dst_buf, restored_fi)) => {
                    fi = *restored_fi;
                    (guard, dst_buf)
                }
            }
        } else if let Some(publication) = multipart_publication.as_ref()
            && no_inline
            && !preserve_upload_metadata
            && !publication.legacy
            && !fi_healing
            && !dst_dir_group_commit
        {
            enum MultipartFusedCommitOutcome {
                Committed(Box<RenameDataResp>),
                AbortBeforeDataRename(DiskError),
                RestoreDataSource(os::RenameCommitGuard, DiskError),
                RestoreTargetAfterError(DiskError, bool),
            }
            let publication_owned = Arc::clone(publication);
            let src_parent_owned = src_file_parent.to_path_buf();
            let dst_parent_owned = dst_file_parent.to_path_buf();
            let dst_file_path_owned = dst_file_path.clone();
            let src_file_path_owned = src_file_path.clone();
            let dst_volume_dir_owned = dst_volume_dir.clone();
            let publication_root_owned = self.publication_root.clone();
            let has_data_dir_path_owned = has_data_dir_path.clone();
            let sync_data_shards = durability.syncs_data_shards();
            let sync_commit_directories = durability.syncs_commit_directories();
            let sync_recovery_protocol = durability.syncs_recovery_protocol_state();
            let staging_cleanup = multipart_staging.as_ref().map(|s| s.cleanup_handle());
            let dst_volume_str = dst_volume.to_string();
            let dst_path_str = dst_path.to_string();
            let fi_moved = fi;
            #[cfg(test)]
            let root_owned = self.root.clone();

            let outcome = os::run_blocking_namespace_operation_with_sync(
                mutation_lease.clone(),
                true,
                move || -> std::io::Result<MultipartFusedCommitOutcome> {
                    let (directory_guard_owned, old_destination_file) = match prepare_rename_commit_and_destination_metadata_std(
                        SourcePreparationMode::ExistingParent {
                            defer_dst_preflight: false,
                        },
                        &src_parent_owned,
                        &dst_parent_owned,
                        &dst_file_path_owned,
                        &dst_volume_dir_owned,
                        &publication_root_owned,
                    ) {
                        Ok((guard, old_file)) => (guard, old_file),
                        Err(
                            PrepareCommitAndDestinationError::PreflightAccess(err) | PrepareCommitAndDestinationError::Io(err),
                        ) => {
                            return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(to_file_error(err).into()));
                        }
                    };
                    let destination_was_absent = old_destination_file.is_none();
                    let mut xlmeta = FileMeta::new();
                    let mut dst_meta_unparsable = false;
                    if let Some(old_file) = old_destination_file.as_ref() {
                        if FileMeta::is_xl2_v1_format(&old_file.bytes)
                            && let Ok(nmeta) = FileMeta::load(&old_file.bytes)
                        {
                            xlmeta = nmeta;
                        } else {
                            dst_meta_unparsable = true;
                        }
                    }
                    let skip_parent = if destination_was_absent {
                        dst_volume_dir_owned.as_path()
                    } else {
                        dst_parent_owned.as_path()
                    };
                    let version_id = fi_moved.version_id.unwrap_or_default();
                    super::admin_publication::protect(&publication_root_owned, &xlmeta, Some(version_id))?;
                    let (old_current_size, old_current_source_checked, old_current_source) = observe_old_current(
                        !destination_was_absent,
                        dst_meta_unparsable,
                        &xlmeta,
                        &dst_volume_str,
                        &dst_path_str,
                        version_id,
                    );
                    let has_old_data_dir = xlmeta.find_unshared_data_dir_for_version(Some(version_id));
                    let rollback_data_dir = has_old_data_dir.or_else(|| {
                        if !destination_was_absent && xlmeta.has_decodable_version(Some(version_id)) {
                            Some(inline_metadata_rollback_dir(version_id, &xlmeta))
                        } else {
                            None
                        }
                    });
                    if let Some(old_data_dir) = has_old_data_dir.as_ref() {
                        let _ = xlmeta.data.remove_two(version_id, *old_data_dir);
                    }
                    if let Err(err) = xlmeta.add_version(fi_moved) {
                        return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(err.into()));
                    }
                    let version_signature = rename_data_versions_signature(&xlmeta);
                    let new_dst_buf_owned = match xlmeta.marshal_msg() {
                        Ok(buf) => buf,
                        Err(err) => return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(err.into())),
                    };

                    let prepared_metadata_source = match publication_owned.prepare_and_install_head_on_thread(
                        &new_dst_buf_owned,
                        old_destination_file.as_ref().map(|read| read.bytes.as_ref()),
                        &dst_file_path_owned,
                        &directory_guard_owned,
                    ) {
                        Ok(source) => source,
                        Err(err) => return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(err)),
                    };
                    #[cfg(test)]
                    let probe_active = os::file_sync_probe::is_active();
                    #[cfg(not(test))]
                    let probe_active = false;
                    // When presynced, shard payloads were synced during UploadPart and
                    // prepare_and_install_head_on_thread just fsynced src_data_path after
                    // writing RETIREMENT_ANCHOR.
                    if sync_data_shards
                        && let Some((src_data_path, _)) = has_data_dir_path_owned.as_ref()
                        && (probe_active || !super::take_presynced_tmp_data_dir(src_data_path))
                        && let Err(err) = os::sync_dir_files_std(src_data_path)
                        && err.kind() != ErrorKind::NotFound
                    {
                        return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(to_file_error(err).into()));
                    }
                    let directory_guard_owned = match super::remove_dst_base_before_commit_std(
                        &dst_path_str,
                        directory_guard_owned,
                        &src_parent_owned,
                        &dst_parent_owned,
                        &dst_volume_dir_owned,
                        &publication_root_owned,
                    ) {
                        Ok(guard) => guard,
                        Err(err) => return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(err)),
                    };
                    if should_remove_staged_meta_before_commit(&dst_path_str) {
                        drop(prepared_metadata_source);
                        if let Err(err) = std::fs::remove_file(&src_file_path_owned) {
                            return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(to_file_error(err).into()));
                        }
                        return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(DiskError::FileNotFound));
                    }
                    if let Some((src_data_path, dst_data_path)) = has_data_dir_path_owned.as_ref() {
                        let Some(src_parent) = src_data_path.parent() else {
                            return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(DiskError::InvalidPath));
                        };
                        let payload_guard = match os::multipart_payload_commit_guard_std(&directory_guard_owned, src_parent) {
                            Ok(guard) => guard,
                            Err(err) => return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(to_file_error(err).into())),
                        };
                        if let Err(err) = os::rename_all_with_commit_guard_on_thread(src_data_path, dst_data_path, &payload_guard)
                        {
                            return Ok(MultipartFusedCommitOutcome::RestoreDataSource(directory_guard_owned, err));
                        }
                        #[cfg(test)]
                        run_rename_data_after_first_publication(&root_owned, &dst_volume_str, &dst_path_str);
                        if crash_inject::should_crash_at(CrashPoint::RenameAfterDataRename, &dst_path_str) {
                            return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(DiskError::Unexpected));
                        }
                        if should_fail_before_old_metadata_backup(&dst_path_str) {
                            return Ok(MultipartFusedCommitOutcome::RestoreDataSource(
                                directory_guard_owned,
                                DiskError::Unexpected,
                            ));
                        }
                    }
                    if let (Some(old_data_dir), Some(old_file)) = (rollback_data_dir, old_destination_file.as_ref()) {
                        let backup_parent = dst_parent_owned.join(old_data_dir.to_string());
                        let backup_path = backup_parent.join(STORAGE_FORMAT_FILE_BACKUP);
                        if let Err(err) = check_path_length(backup_path.to_string_lossy().as_ref()) {
                            return Ok(MultipartFusedCommitOutcome::RestoreDataSource(directory_guard_owned, err));
                        }
                        #[cfg(test)]
                        run_owned_file_before_open(&backup_path);
                        if let Err(err) = os::stage_inline_rollback_backup_in_dir_with_commit_guard_std(
                            &dst_file_path_owned,
                            &backup_parent,
                            &backup_path,
                            old_file,
                            sync_recovery_protocol,
                            !should_fail_local_inline_rollback_hardlink(&dst_file_path_owned),
                            has_old_data_dir.is_some(),
                            &directory_guard_owned,
                        ) {
                            return Ok(MultipartFusedCommitOutcome::RestoreDataSource(
                                directory_guard_owned,
                                to_file_error(err).into(),
                            ));
                        }
                    }
                    drop(old_destination_file);
                    if crash_inject::should_crash_at(CrashPoint::RenameAfterBackupBeforeMetaCommit, &dst_path_str) {
                        return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(DiskError::Unexpected));
                    }
                    let rename_res = if should_fail_commit_rename(&dst_path_str) {
                        drop(prepared_metadata_source);
                        Err(DiskError::other("test fail during metadata commit rename"))
                    } else {
                        os::rename_prepared_source_on_thread(
                            prepared_metadata_source,
                            &src_file_path_owned,
                            &dst_file_path_owned,
                            skip_parent,
                            &publication_root_owned,
                            &directory_guard_owned,
                        )
                    };
                    if let Err(err) = rename_res {
                        if let Some(old_data_dir) = rollback_data_dir {
                            discard_staged_inline_rollback_backup_std(old_data_dir, has_old_data_dir, &directory_guard_owned);
                        }
                        return Ok(MultipartFusedCommitOutcome::RestoreDataSource(directory_guard_owned, err));
                    }
                    if should_fail_after_metadata_commit(&dst_path_str) {
                        return Ok(MultipartFusedCommitOutcome::RestoreTargetAfterError(DiskError::Unexpected, false));
                    }
                    if crash_inject::should_crash_at(CrashPoint::RenameAfterMetaCommit, &dst_path_str) {
                        return Ok(MultipartFusedCommitOutcome::AbortBeforeDataRename(DiskError::Unexpected));
                    }
                    if durability.syncs_metadata_commit_directory(rollback_data_dir.is_some())
                        && let Some(parent) = dst_file_path_owned.parent()
                        && let Err(err) = os::fsync_commit_directory_limited_std(parent, &directory_guard_owned)
                    {
                        return Ok(MultipartFusedCommitOutcome::RestoreTargetAfterError(to_file_error(err).into(), true));
                    }
                    if sync_commit_directories && destination_was_absent {
                        let mut ancestor = dst_file_path_owned.parent().and_then(|object_dir| object_dir.parent());
                        let mut ancestor_step = 0usize;
                        while let Some(dir) = ancestor {
                            if !dir.starts_with(&dst_volume_dir_owned) {
                                break;
                            }
                            if let Err(err) = os::fsync_commit_ancestor_directory_limited_std(
                                dir,
                                &dst_volume_dir_owned,
                                ancestor_step,
                                &directory_guard_owned,
                            ) {
                                return Ok(MultipartFusedCommitOutcome::RestoreTargetAfterError(to_file_error(err).into(), true));
                            }
                            if dir == dst_volume_dir_owned.as_path() {
                                break;
                            }
                            ancestor = dir.parent();
                            ancestor_step += 1;
                        }
                    }
                    match publication_owned.finish_on_thread(
                        durability.fully_syncs_commit_target(),
                        !cfg!(test),
                        staging_cleanup,
                        Some(&directory_guard_owned),
                    ) {
                        Ok(result) => Ok(MultipartFusedCommitOutcome::Committed(Box::new(RenameDataResp {
                            multipart_source: Some(Box::new(result)),
                            old_data_dir: has_old_data_dir,
                            rollback_data_dir,
                            cleanup_data_dir: has_old_data_dir,
                            sign: version_signature,
                            old_current_size,
                            old_current_source_checked,
                            old_current_source,
                        }))),
                        Err(err) => Ok(MultipartFusedCommitOutcome::RestoreTargetAfterError(err, false)),
                    }
                },
            )
            .await
            .map_err(to_file_error)
            .map_err(DiskError::from)?;

            match outcome {
                MultipartFusedCommitOutcome::Committed(resp) => {
                    for part_path in &invalidate_part_paths {
                        self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                    }
                    return Ok(*resp);
                }
                MultipartFusedCommitOutcome::AbortBeforeDataRename(err) => return Err(err),
                MultipartFusedCommitOutcome::RestoreDataSource(directory_guard, err) => {
                    let commit = RenameCommitContext {
                        directory_guard,
                        publication_root: &self.publication_root,
                        mutation_lease,
                        source_metadata: &src_file_path,
                        destination_metadata: &dst_file_path,
                        source_volume_dir: &src_volume_dir,
                        data_paths: has_data_dir_path.as_ref(),
                    };
                    commit.restore_published_data_source().await?;
                    return Err(err);
                }
                MultipartFusedCommitOutcome::RestoreTargetAfterError(err, invalidate_before_return) => {
                    if !invalidate_before_return {
                        for part_path in &invalidate_part_paths {
                            self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                        }
                    }
                    pin_multipart_future(|| publication.restore_target_after_error(mutation_lease.clone())).await?;
                    if invalidate_before_return {
                        for part_path in &invalidate_part_paths {
                            self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                        }
                    }
                    return Err(err);
                }
            }
        } else {
            prepare_rename_commit_and_destination_metadata(
                create_source_parent,
                src_file_parent,
                dst_file_parent,
                &dst_file_path,
                &dst_volume_dir,
                &self.publication_root,
                mutation_lease.clone(),
            )
            .await?
        };
        #[cfg(not(target_os = "linux"))]
        // Acquire the common trees before reading destination metadata. On
        // Windows this pins the object directory identity across publication.
        // Multipart authority already created its source tree. Recreating it
        // here would resurrect staging retired before a delayed request arrived.
        let (rename_commit_guard, has_dst_buf) = prepare_rename_commit_and_destination_metadata(
            create_source_parent,
            src_file_parent,
            dst_file_parent,
            &dst_file_path,
            &dst_volume_dir,
            &self.publication_root,
            mutation_lease.clone(),
        )
        .await?;
        let mut commit = RenameCommitContext {
            directory_guard: rename_commit_guard,
            publication_root: &self.publication_root,
            mutation_lease,
            source_metadata: &src_file_path,
            destination_metadata: &dst_file_path,
            source_volume_dir: &src_volume_dir,
            data_paths: has_data_dir_path.as_ref(),
        };

        if preserve_upload_metadata {
            let source_object_path = self.get_object_path(src_volume, src_path)?;
            let authority_owner: Arc<dyn Send + Sync> = if source_object_path == root_destination_object_path {
                commit.mutation_lease.clone()
            } else {
                os::acquire_metadata_mutation_lease(&source_object_path, Some(commit.mutation_lease.clone())).await?
            };
            let authority = self.io_get_object_path(src_volume, &format!("{src_path}/{STORAGE_FORMAT_FILE}"))?;
            let recovery = self.io_get_object_path(
                src_volume,
                &format!("{src_path}/{}/{STORAGE_FORMAT_FILE}", super::super::MULTIPART_RECOVERY_DIR),
            )?;
            check_path_length(recovery.to_string_lossy().as_ref())?;
            os::rename_all_with_owner(
                &authority,
                &recovery,
                src_file_parent,
                commit.publication_root,
                Some(authority_owner.clone()),
            )
            .await?;
            // This is system metadata authority, so use its existing strict
            // durability policy even when the object payload is relaxed.
            if effective_durability(src_volume).syncs_recovery_protocol_state() {
                os::fsync_dir_with_owner(recovery.parent().ok_or(DiskError::InvalidPath)?, Some(authority_owner.clone()))
                    .await
                    .map_err(to_file_error)?;
                os::fsync_dir_with_owner(src_file_parent, Some(authority_owner.clone()))
                    .await
                    .map_err(to_file_error)?;
            }
        }

        if no_inline {
            // Non-inline: read xl.meta, parse, write, rename data dir, rename xl.meta
            let mut xlmeta = FileMeta::new();
            // An existing dst xl.meta that fails to parse leaves `xlmeta` empty
            // and gets overwritten by the commit below (pre-existing behavior);
            // track that so the old-size observation reports unknown instead of
            // a false `Absent` (rustfs/backlog#1009).
            let mut dst_meta_unparsable = false;
            if let Some(dst_buf) = has_dst_buf.as_ref() {
                if FileMeta::is_xl2_v1_format(dst_buf)
                    && let Ok(nmeta) = FileMeta::load(dst_buf)
                {
                    xlmeta = nmeta
                } else {
                    dst_meta_unparsable = true;
                }
            }

            let skip_parent = if has_dst_buf.is_some() {
                dst_file_path.parent().unwrap_or(&dst_volume_dir)
            } else {
                dst_volume_dir.as_path()
            };

            let version_id = fi.version_id.unwrap_or_default();
            super::admin_publication::protect_async(self, &xlmeta, Some(version_id)).await?;
            let (old_current_size, old_current_source_checked, old_current_source) =
                observe_old_current(has_dst_buf.is_some(), dst_meta_unparsable, &xlmeta, dst_volume, dst_path, version_id);
            let has_old_data_dir = xlmeta.find_unshared_data_dir_for_version(Some(version_id));
            let rollback_data_dir = if let Some(condition) = &pool_meta_condition {
                condition.has_parent().then_some(condition.attempt_id)
            } else {
                has_old_data_dir.or_else(|| {
                    if has_dst_buf.is_some() && xlmeta.has_decodable_version(Some(version_id)) {
                        Some(inline_metadata_rollback_dir(version_id, &xlmeta))
                    } else {
                        None
                    }
                })
            };
            if let Some(old_data_dir) = has_old_data_dir.as_ref() {
                let _ = xlmeta.data.remove_two(version_id, *old_data_dir);
            }
            xlmeta.add_version(fi)?;
            let version_signature = rename_data_versions_signature(&xlmeta);
            let new_dst_buf = xlmeta.marshal_msg()?;

            // This tmp xl.meta is renamed onto dst_file_path at the commit
            // point below, so only its contents must be durable before the
            // rename (SyncMode::FileOnly); the dst parent directory is fsynced
            // after the commit rename, and a crash before the rename means the
            // PUT was never acknowledged. A metadata commit: relaxed tiers
            // leave it to the page cache.
            #[cfg(all(test, target_os = "linux"))]
            let probe_active = os::file_sync_probe::is_active();
            #[cfg(all(not(test), target_os = "linux"))]
            let probe_active = false;
            let shard_sync = async {
                if durability.syncs_data_shards()
                    && let Some((src_data_path, _)) = has_data_dir_path.as_ref()
                {
                    #[cfg(target_os = "linux")]
                    if !probe_active && super::take_presynced_tmp_data_dir(src_data_path) {
                        if multipart_publication.is_none()
                            && let Err(err) = os::fsync_dir_with_owner(src_data_path, Some(commit.mutation_lease.clone())).await
                            && err.kind() != ErrorKind::NotFound
                        {
                            return Err::<(), DiskError>(to_file_error(err).into());
                        }
                        return Ok(());
                    }
                    if let Err(err) = os::sync_dir_files_with_limiter(src_data_path, self.file_sync_permits.clone()).await
                        && err.kind() != ErrorKind::NotFound
                    {
                        return Err::<(), DiskError>(to_file_error(err).into());
                    }
                }
                Ok(())
            };
            let prepared_metadata_source = if let Some(publication) = multipart_publication.as_ref() {
                let dst_file_path_ref = &dst_file_path;
                let dir_guard_ref = &commit.directory_guard;
                let lease_clone = commit.mutation_lease.clone();
                let prepare_fut = pin_multipart_future(|| {
                    publication.prepare_and_install_head(
                        &new_dst_buf,
                        has_dst_buf.as_deref(),
                        dst_file_path_ref,
                        dir_guard_ref,
                        lease_clone,
                    )
                });
                let (tmp_meta_res, shard_sync_res) = tokio::join!(prepare_fut, shard_sync);
                let prepared_metadata_source = tmp_meta_res?;
                shard_sync_res?;
                prepared_metadata_source
            } else {
                let tmp_meta_sync = if durability.syncs_metadata_files() {
                    SyncMode::FileOnly
                } else {
                    SyncMode::None
                };
                let tmp_meta_write = {
                    let src_file_path = commit.source_metadata.to_path_buf();
                    let dst_file_path = dst_file_path.clone();
                    let owned_directory_guard = commit.directory_guard.clone();
                    let owned_mutation_lease = commit.mutation_lease.clone();
                    let sync = tmp_meta_sync != SyncMode::None;
                    async move {
                        os::run_blocking_namespace_operation_with_sync(owned_mutation_lease, sync, move || {
                            #[cfg(test)]
                            run_owned_file_before_open(&src_file_path);
                            let mut prepared_metadata_source = os::create_prepared_rename_source_with_commit_guard(
                                &src_file_path,
                                &dst_file_path,
                                &owned_directory_guard,
                            )?;
                            prepared_metadata_source.write_all(&new_dst_buf, sync)?;
                            Ok(prepared_metadata_source)
                        })
                        .await
                        .map_err(to_file_error)
                        .map_err(DiskError::from)
                    }
                };
                let (tmp_meta_res, shard_sync_res) = tokio::join!(tmp_meta_write, shard_sync);
                let prepared_metadata_source = tmp_meta_res?;
                shard_sync_res?;
                prepared_metadata_source
            };
            commit.directory_guard = remove_dst_base_before_commit(
                dst_path,
                commit.directory_guard,
                src_file_parent,
                dst_file_parent,
                &dst_volume_dir,
                commit.publication_root,
                commit.mutation_lease.clone(),
            )
            .await?;
            if should_remove_staged_meta_before_commit(dst_path) {
                drop(prepared_metadata_source);
                std::fs::remove_file(&src_file_path).map_err(to_file_error)?;
                return Err(DiskError::FileNotFound);
            }

            // Heal reuses the version's data_dir, so for in-place corruption
            // the destination dir still exists — and rename(2) cannot replace
            // a non-empty directory (EEXIST on XFS, ENOTEMPTY on ext4). Purge
            // it first, healing commits only; fresh PUTs mint a new data_dir
            // and never collide. Best effort: a real failure surfaces in the
            // rename below.
            if fi_healing
                && let Some((_, dst_data_path)) = has_data_dir_path.as_ref()
                && let Err(err) = self
                    .move_to_trash_with_namespace_owner(dst_data_path, true, false, Some(commit.mutation_lease.clone()))
                    .await
            {
                warn!(
                    target: "rustfs_ecstore::disk::local",
                    event = EVENT_DISK_LOCAL_HEAL_PURGE_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    dst_path = ?dst_data_path,
                    error = ?err,
                    "Healing commit could not purge the stale destination data dir"
                );
            }
            if let Some((src_data_path, dst_data_path)) = has_data_dir_path.as_ref() {
                #[cfg(any(target_os = "linux", windows))]
                let payload_guard = if multipart_publication.is_some() {
                    Some(
                        os::multipart_payload_commit_guard(
                            &commit.directory_guard,
                            src_data_path.parent().ok_or(DiskError::InvalidPath)?,
                            commit.publication_root,
                            commit.mutation_lease.clone(),
                        )
                        .await
                        .map_err(to_file_error)?,
                    )
                } else {
                    None
                };
                #[cfg(any(target_os = "linux", windows))]
                let directory_guard = payload_guard.as_ref().unwrap_or(&commit.directory_guard);
                #[cfg(not(any(target_os = "linux", windows)))]
                let directory_guard = &commit.directory_guard;
                if let Err(err) = os::rename_all_with_commit_guard(
                    src_data_path,
                    dst_data_path,
                    skip_parent,
                    commit.publication_root,
                    directory_guard,
                    commit.mutation_lease.clone(),
                )
                .await
                {
                    info!(
                        target: "rustfs_ecstore::disk::local",
                        event = EVENT_DISK_LOCAL_RENAME_REJECTED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        reason = "rename_all_data_path_failed",
                        src_path = ?src_data_path,
                        dst_path = ?dst_data_path,
                        error = ?err,
                        "Disk local rename flow failed"
                    );
                    commit.restore_published_data_source().await?;
                    return Err(err);
                }
            }
            #[cfg(test)]
            if has_data_dir_path.is_some() {
                run_rename_data_after_first_publication(&self.root, dst_volume, dst_path);
            }

            // Crash-consistency injection: hard power loss after the data dir
            // is in place but before xl.meta commits. No cleanup — the harness
            // reopens the disk and asserts the object still reads as the old
            // version (the staged data dir is a harmless orphan for GC).
            if crash_inject::should_crash_at(CrashPoint::RenameAfterDataRename, dst_path) {
                return Err(DiskError::Unexpected);
            }

            if should_fail_before_old_metadata_backup(dst_path) {
                info!(
                    target: "rustfs_ecstore::disk::local",
                    event = EVENT_DISK_LOCAL_RENAME_REJECTED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    reason = "test_fail_before_old_metadata_backup",
                    "Disk local rename flow failed before metadata commit"
                );
                commit.restore_published_data_source().await?;
                return Err(DiskError::Unexpected);
            }

            // The rollback backup stays where it is written (no rename) and is
            // the sole restore source for a later undo_write, so under strict
            // it keeps SyncMode::FileAndDir: contents and directory entry both
            // durable. It is part of the metadata commit machinery, so relaxed
            // tiers leave it to the page cache like the xl.meta it mirrors.
            let backup_sync = durability.recovery_sync_mode();
            let recovery_backup = rollback_data_dir.zip(has_dst_buf.as_ref());
            if let Some((old_data_dir, dst_buf)) = recovery_backup {
                let backup_parent = dst_file_parent.join(old_data_dir.to_string());
                let backup_path = backup_parent.join(STORAGE_FORMAT_FILE_BACKUP);
                let backup_bytes = dst_buf.clone();
                let lease = commit.mutation_lease.clone();
                let sync = backup_sync != SyncMode::None;
                let sync_parent = backup_sync == SyncMode::FileAndDir;
                #[cfg(target_os = "macos")]
                let write_result = if backup_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                    super::macos_rollback::write_backup(
                        &backup_parent,
                        &backup_path,
                        backup_bytes,
                        sync,
                        sync_parent,
                        commit.publication_root,
                        lease,
                        sync_parent.then(|| self.file_sync_permits.clone()),
                    )
                    .await
                    .map_err(super::macos_rollback::map_io_error)
                } else {
                    if let Err(err) = os::make_dir_all(&backup_parent, skip_parent).await {
                        commit.restore_published_data_source().await?;
                        return Err(err);
                    }
                    let backup_path_guard = match commit
                        .directory_guard
                        .create_destination_directory_for_path_access(&backup_parent)
                    {
                        Ok(guard) => guard,
                        Err(err) => {
                            commit.restore_published_data_source().await?;
                            return Err(DiskError::from(to_file_error(err)));
                        }
                    };
                    if let Err(err) = check_path_length(backup_path.to_string_lossy().as_ref()) {
                        commit.restore_published_data_source().await?;
                        return Err(err);
                    }
                    os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                        #[cfg(test)]
                        run_owned_file_before_open(&backup_path);
                        backup_path_guard.write_file_for_path_access(&backup_path, backup_bytes.as_ref(), sync, sync_parent)
                    })
                    .await
                    .map_err(to_file_error)
                    .map_err(DiskError::from)
                };
                #[cfg(not(target_os = "macos"))]
                let write_result = {
                    #[cfg(not(windows))]
                    if let Err(err) = os::make_dir_all(&backup_parent, skip_parent).await {
                        commit.restore_published_data_source().await?;
                        return Err(err);
                    }
                    let backup_path_guard = match commit
                        .directory_guard
                        .create_destination_directory_for_path_access(&backup_parent)
                    {
                        Ok(guard) => guard,
                        Err(err) => {
                            commit.restore_published_data_source().await?;
                            return Err(DiskError::from(to_file_error(err)));
                        }
                    };
                    if let Err(err) = check_path_length(backup_path.to_string_lossy().as_ref()) {
                        #[cfg(windows)]
                        drop(backup_path_guard);
                        commit.restore_published_data_source().await?;
                        return Err(err);
                    }
                    // Keep the volume, commit-tree, and exact destination-path
                    // guards in this task until the backup write and durability
                    // sync finish. A detached spawn_blocking writer could survive
                    // cancellation and later truncate a newer transaction's
                    // deterministic rollback backup.
                    os::run_blocking_namespace_operation_with_sync(lease, sync, move || {
                        #[cfg(test)]
                        run_owned_file_before_open(&backup_path);
                        backup_path_guard.write_file_for_path_access(&backup_path, backup_bytes.as_ref(), sync, sync_parent)
                    })
                    .await
                    .map_err(to_file_error)
                    .map_err(DiskError::from)
                };
                if let Err(err) = write_result {
                    info!(
                        target: "rustfs_ecstore::disk::local",
                        event = EVENT_DISK_LOCAL_RENAME_REJECTED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                        reason = "write_old_metadata_backup_failed",
                        error = ?err,
                        "Disk local rename flow failed"
                    );
                    commit.restore_published_data_source().await?;
                    return Err(err);
                }
            }

            // Crash-consistency injection: hard power loss after the rollback
            // backup is durable but before the xl.meta commit rename. No
            // cleanup — the harness asserts the object still reads as the old
            // version, since the destination xl.meta is untouched here.
            if crash_inject::should_crash_at(CrashPoint::RenameAfterBackupBeforeMetaCommit, dst_path) {
                return Err(DiskError::Unexpected);
            }

            if let Err(err) = os::rename_all_with_prepared_source(
                prepared_metadata_source,
                &src_file_path,
                &dst_file_path,
                skip_parent,
                commit.publication_root,
                &commit.directory_guard,
                commit.mutation_lease.clone(),
            )
            .await
            {
                info!(
                    target: "rustfs_ecstore::disk::local",
                    event = EVENT_DISK_LOCAL_RENAME_REJECTED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK_LOCAL,
                    reason = "rename_all_metadata_failed",
                    src_path = ?src_file_path,
                    dst_path = ?dst_file_path,
                    error = ?err,
                    "Disk local rename flow failed"
                );
                if let Some((old_data_dir, _)) = recovery_backup {
                    #[cfg(target_os = "linux")]
                    discard_staged_inline_rollback_backup_std(old_data_dir, has_old_data_dir, &commit.directory_guard);
                    #[cfg(not(target_os = "linux"))]
                    {
                        let backup_parent = dst_file_parent.join(old_data_dir.to_string());
                        let backup_path = backup_parent.join(STORAGE_FORMAT_FILE_BACKUP);
                        #[cfg(target_os = "macos")]
                        if backup_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                            let _ = super::macos_rollback::discard_backup(
                                &backup_parent,
                                has_old_data_dir.is_none(),
                                false,
                                commit.publication_root,
                            );
                        } else {
                            let _ = remove_file_if_exists(&backup_path);
                            if has_old_data_dir.is_none() {
                                let _ = std::fs::remove_dir(&backup_parent);
                            }
                        }
                        #[cfg(not(target_os = "macos"))]
                        {
                            let _ = remove_file_if_exists(&backup_path);
                            if has_old_data_dir.is_none() {
                                let _ = std::fs::remove_dir(&backup_parent);
                            }
                        }
                    }
                }
                commit.restore_published_data_source().await?;
                return Err(err);
            }
            if should_fail_after_metadata_commit(dst_path) {
                if let Some(publication) = multipart_publication.as_ref() {
                    pin_multipart_future(|| publication.restore_target_after_error(commit.mutation_lease.clone())).await?;
                } else {
                    commit.rollback_non_inline_std(rollback_data_dir).map_err(to_file_error)?;
                }
                return Err(DiskError::Unexpected);
            }

            // Crash-consistency injection: hard power loss immediately after the
            // xl.meta commit rename but before the durability fsync. Unlike the
            // graceful failpoint above, no rollback runs — the commit rename is
            // already on disk, so the harness asserts the object reads back as
            // the new version.
            if crash_inject::should_crash_at(CrashPoint::RenameAfterMetaCommit, dst_path) {
                return Err(DiskError::Unexpected);
            }

            // Persist the directory entries for both the data dir and xl.meta renames;
            // without this the commit itself can vanish on power loss. Relaxed tiers
            // accept that window (documented in docs/operations/durability-modes.md).
            if durability.syncs_metadata_commit_directory(recovery_backup.is_some())
                && let Some(parent) = dst_file_path.parent()
            {
                let fsync_started = rustfs_io_metrics::put_stage_timer();
                let fsync_result = async {
                    let admission = if dst_dir_group_commit {
                        Some(os::acquire_file_sync_admission(self.file_sync_permits.clone()).await?)
                    } else {
                        None
                    };
                    os::fsync_commit_directory(parent, &commit.directory_guard, commit.mutation_lease.clone(), admission.as_ref())
                        .await
                }
                .await;
                if let Err(err) = fsync_result {
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_DST_DIR_FSYNC,
                        fsync_started,
                    );
                    if let Some(publication) = multipart_publication.as_ref() {
                        pin_multipart_future(|| publication.restore_target_after_error(commit.mutation_lease.clone())).await?;
                    } else {
                        commit.rollback_non_inline_std(rollback_data_dir).map_err(to_file_error)?;
                    }
                    // The commit rename changed the dst part inodes before this fsync
                    // failed and rolled them back; drop any fd cached during that
                    // window so readers re-open the restored inode (rustfs/backlog#1177).
                    for part_path in &invalidate_part_paths {
                        self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                    }
                    return Err(to_file_error(err).into());
                }
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_DST_DIR_FSYNC,
                    fsync_started,
                );
            }

            // First PUT of an object creates its directory (and any missing prefix
            // dirs) via reliable_mkdir_all, which never fsyncs the parent chain. The
            // commit fsync above persists the object dir's *contents*, not its own
            // entry in the bucket/prefix dir, so on power loss after ack the whole
            // object dir could vanish (rustfs/backlog#922 step 4). For a new object
            // (no prior xl.meta) fsync the ancestor chain from the object dir's
            // parent up to and including the bucket so those new directory entries
            // are durable. Overwrites already have a durable object dir. The
            // starts_with guard bounds the walk to the bucket subtree. Relaxed/none
            // accept the wider window, like the commit fsync above.
            if has_dst_buf.is_none() && durability.syncs_commit_directories() {
                let mut ancestor = dst_file_path.parent().and_then(|object_dir| object_dir.parent());
                while let Some(dir) = ancestor {
                    if !dir.starts_with(&dst_volume_dir) {
                        break;
                    }
                    let fsync_started = rustfs_io_metrics::put_stage_timer();
                    if let Err(err) = os::fsync_dir_with_owner(dir, Some(commit.mutation_lease.clone())).await {
                        rustfs_io_metrics::record_put_object_stage_duration_from(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_ANCESTOR_DIR_FSYNC,
                            fsync_started,
                        );
                        if let Some(publication) = multipart_publication.as_ref() {
                            pin_multipart_future(|| publication.restore_target_after_error(commit.mutation_lease.clone()))
                                .await?;
                        } else {
                            commit.rollback_non_inline_std(rollback_data_dir).map_err(to_file_error)?;
                        }
                        // Same post-commit rollback window as above — drop cached
                        // dst part fds so readers re-open the restored inode
                        // (rustfs/backlog#1177).
                        for part_path in &invalidate_part_paths {
                            self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                        }
                        return Err(to_file_error(err).into());
                    }
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_ANCESTOR_DIR_FSYNC,
                        fsync_started,
                    );
                    if dir == dst_volume_dir.as_path() {
                        break;
                    }
                    ancestor = dir.parent();
                }
            }

            // Publication and every rollback-capable durability step are now
            // complete. Do not retain the Windows object identity guard while
            // cleaning staging paths or invalidating cached descriptors.
            #[cfg(windows)]
            drop(commit.directory_guard);

            if multipart_publication.is_none()
                && !preserve_upload_metadata
                && let Some(parent) = src_file_path.parent()
            {
                let _ = std::fs::remove_dir(parent);
            }

            // Heal reuses a version's `data_dir` and lands the rebuilt shard on
            // the SAME `<object>/<data_dir>/part.N` path. Without this, a cached
            // descriptor would keep serving the pre-heal inode, defeating the heal
            // and eroding read quorum (backlog#1145).
            //
            // The exact keys are derivable here, and this runs on every write, so
            // use them rather than registering a predicate the read path would then
            // have to evaluate. Readers build the same string
            // (`{object}/{data_dir}/part.{n}`), and `fi.parts` enumerates every
            // part of the version now at `dst_path` — any part path absent from it
            // no longer exists for readers to ask for.
            for part_path in &invalidate_part_paths {
                self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
            }

            let multipart_source = match multipart_publication.as_ref() {
                Some(publication) => {
                    let target_already_synced = durability.fully_syncs_commit_target();
                    let staging_cleanup = multipart_staging.as_ref().map(|s| s.cleanup_handle());
                    match pin_multipart_future(|| {
                        publication.finish(commit.mutation_lease.clone(), target_already_synced, staging_cleanup)
                    })
                    .await
                    {
                        Ok(result) => Some(Box::new(result)),
                        Err(error) => {
                            pin_multipart_future(|| publication.restore_target_after_error(commit.mutation_lease.clone()))
                                .await?;
                            return Err(error);
                        }
                    }
                }
                None => None,
            };
            Ok(RenameDataResp {
                multipart_source,
                old_data_dir: has_old_data_dir,
                rollback_data_dir,
                cleanup_data_dir: has_old_data_dir,
                sign: version_signature,
                old_current_size,
                old_current_source_checked,
                old_current_source,
            })
        } else {
            // Inline metadata preparation is blocking. The transaction lease is
            // moved into that work so a timeout can release the async waiter without
            // allowing a retry to reuse the deterministic staging path too early.
            let src = src_file_path.clone();
            let dst = dst_file_path.clone();
            let dst_object = dst_path.to_owned();
            let dst_volume_for_source = dst_volume.to_string();
            let dst_volume_dir_for_commit = dst_volume_dir.clone();
            let publication_root_for_commit = self.publication_root.clone();
            let cleanup_src_parent = !flat_inline_tmp && multipart_publication.is_none() && !preserve_upload_metadata;
            #[cfg(windows)]
            let source_parent = src_file_parent.to_path_buf();
            let rename_commit_guard_for_preparation = commit.directory_guard.clone();
            let sync_metadata_files = durability.syncs_metadata_files();
            let sync_commit_directories = durability.syncs_commit_directories();
            let sync_recovery_protocol = durability.syncs_recovery_protocol_state();
            #[cfg(unix)]
            let receipt_identity = if sync_recovery_protocol
                && pool_meta_condition
                    .as_ref()
                    .is_some_and(|condition| condition.parent_raw_sha256.is_none())
            {
                Some(super::pool_meta_native::PoolMetaNativeFileIdentity::from_file_info(&fi)?)
            } else {
                None
            };
            #[cfg(unix)]
            let owned_backup_path = pool_meta_condition
                .as_ref()
                .filter(|condition| condition.has_parent())
                .map(|condition| {
                    destination_object_path
                        .join(condition.attempt_id.to_string())
                        .join(STORAGE_FORMAT_FILE_BACKUP)
                });
            #[cfg(unix)]
            if let Some(backup) = &owned_backup_path {
                let parent = backup
                    .parent()
                    .ok_or_else(|| DiskError::other("missing owned backup parent"))?;
                commit.mutation_lease =
                    os::acquire_namespace_mutation_lease_with_owner(parent, Some(commit.mutation_lease.clone())).await;
            }
            #[cfg(test)]
            run_inline_before_file_sync_admission(dst_path);
            let mut file_sync_admission = if sync_metadata_files || sync_commit_directories || sync_recovery_protocol {
                let _admission = os::StageTimer::new(native_timing, "pool_meta_native_file_sync_admission");
                Some(
                    os::acquire_file_sync_admission(self.file_sync_permits.clone())
                        .await
                        .map_err(to_file_error)
                        .map_err(DiskError::from)?,
                )
            } else {
                None
            };
            let preparation_dispatch = os::StageTimer::new(native_timing, "pool_meta_native_prepare_dispatch_wait");
            let prepare_inline_metadata = move |is_cancelled: &dyn Fn() -> bool| {
                drop(preparation_dispatch);
                let _preparation = os::StageTimer::new(native_timing, "pool_meta_native_prepare_execute");
                let mut prepared_metadata_source =
                    os::create_prepared_rename_source_with_commit_guard(&src, &dst, &rename_commit_guard_for_preparation)?;
                #[cfg(windows)]
                let source_metadata_guard =
                    rename_commit_guard_for_preparation.lock_source_directory_for_path_access(&source_parent)?;
                let mut xlmeta = FileMeta::new();
                // Same as the non-inline branch: an unparsable existing dst
                // xl.meta must surface as unknown, not `Absent`
                // (rustfs/backlog#1009).
                let mut dst_meta_unparsable = false;
                if let Some(ref buf) = has_dst_buf {
                    if FileMeta::is_xl2_v1_format(buf)
                        && let Ok(nmeta) = FileMeta::load_for_inline_replacement(buf, &fi)
                    {
                        xlmeta = nmeta
                    } else {
                        dst_meta_unparsable = true;
                    }
                }

                let version_id = fi.version_id.unwrap_or_default();
                super::admin_publication::protect(&publication_root_for_commit, &xlmeta, Some(version_id))?;
                let (old_current_size, old_current_source_checked, old_current_source) = observe_old_current(
                    has_dst_buf.is_some(),
                    dst_meta_unparsable,
                    &xlmeta,
                    &dst_volume_for_source,
                    &dst_object,
                    version_id,
                );
                let old_data_dir = xlmeta.find_unshared_data_dir_for_version(Some(version_id));
                // Healing commits never run set-level post-return rollback; keep
                // their intra-commit rollback backup in the staging directory so
                // `<object>/<rollback_data_dir>/xl.meta.bkp` is never stranded.
                let rollback_data_dir = if let Some(condition) = &pool_meta_condition {
                    condition.has_parent().then_some(condition.attempt_id)
                } else if fi_healing {
                    None
                } else {
                    old_data_dir.or_else(|| {
                        if has_dst_buf.is_some() && xlmeta.has_decodable_version(Some(version_id)) {
                            Some(inline_metadata_rollback_dir(version_id, &xlmeta))
                        } else {
                            None
                        }
                    })
                };
                let mut staged_rollback_path = None;
                if let Some(d) = old_data_dir.as_ref() {
                    let _ = xlmeta.data.remove_two(version_id, *d);
                }
                xlmeta.add_version(fi)?;
                let version_signature = rename_data_versions_signature(&xlmeta);
                let new_buf = xlmeta.marshal_msg()?;
                // Inline payload shares xl.meta's file synchronization policy.
                {
                    let _new_file = os::StageTimer::new(native_timing, "pool_meta_native_staged_write_sync");
                    prepared_metadata_source.write_all(&new_buf, sync_metadata_files)?;
                }
                run_inline_preparation_before_backup(&dst_object);
                #[cfg(unix)]
                let mut receipt_candidate = receipt_identity.and_then(|identity| {
                    os::DurableFileReceipt::capture(&publication_root_for_commit, &src, &new_buf)
                        .ok()
                        .map(|physical| super::pool_meta_native::DurableHeadReceipt { physical, identity })
                });
                #[cfg(not(unix))]
                let receipt_candidate = None;
                #[cfg(unix)]
                let owned_backup = match (owned_backup_path.as_ref(), has_dst_buf.as_ref()) {
                    (Some(backup_path), Some(old_metadata)) => {
                        let backup = {
                            let _create = os::StageTimer::new(native_timing, "pool_meta_native_backup_create");
                            Arc::new(os::prepare_pool_meta_owned_backup(
                                &dst,
                                backup_path,
                                &dst_volume_dir_for_commit,
                                &publication_root_for_commit,
                                old_metadata,
                                should_fail_local_inline_rollback_hardlink(&dst),
                            )?)
                        };
                        let reuses_durability = parent_receipt.as_ref().is_some_and(|receipt| {
                            backup.can_reuse_durability(&receipt.physical, &publication_root_for_commit, old_metadata)
                        });
                        if !backup.is_linked() {
                            receipt_candidate = None;
                        }
                        if sync_recovery_protocol && !reuses_durability {
                            let _backup_sync = os::StageTimer::new(native_timing, "pool_meta_native_backup_file_sync");
                            backup.sync_data()?;
                        } else if sync_recovery_protocol {
                            rustfs_io_metrics::record_put_object_stage_count("pool_meta_native_backup_sync_reused", 1);
                        }
                        Some(backup)
                    }
                    (Some(_), None) => {
                        return Err(std::io::Error::new(ErrorKind::InvalidData, "pool metadata predecessor disappeared"));
                    }
                    (None, _) => None,
                };
                #[cfg(not(unix))]
                let owned_backup = None;
                if let Some(ref old_metadata) = has_dst_buf
                    && owned_backup.is_none()
                    && (rollback_data_dir.is_some() || fi_healing || sync_recovery_protocol || cfg!(test))
                {
                    #[cfg(windows)]
                    let backup_path = {
                        let _backup = os::StageTimer::new(native_timing, "pool_meta_native_backup_create_sync");
                        let backup_path = src
                            .parent()
                            .ok_or_else(|| std::io::Error::new(ErrorKind::InvalidInput, "missing staging metadata parent"))?
                            .join(STORAGE_FORMAT_FILE_BACKUP);
                        source_metadata_guard.write_file_for_path_access(
                            &backup_path,
                            old_metadata,
                            sync_recovery_protocol,
                            false,
                        )?;
                        backup_path
                    };
                    #[cfg(not(windows))]
                    let backup_path = {
                        let _backup = os::StageTimer::new(native_timing, "pool_meta_native_backup_create");
                        create_local_inline_rollback_backup(&dst, &src, old_metadata, sync_recovery_protocol)?
                    };
                    staged_rollback_path = Some(StagedRollbackBackup(backup_path));
                }

                let destination_was_absent = has_dst_buf.is_none();
                if !is_cancelled()
                    && rollback_data_dir.is_none()
                    && (!sync_commit_directories || !os::dst_dir_fsync_group_commit_enabled())
                    && !has_inline_commit_test_failpoints(&dst_object)
                {
                    let rename_res = if should_fail_commit_rename(&dst_object) {
                        drop(prepared_metadata_source);
                        Err(DiskError::other("test fail during metadata commit rename"))
                    } else {
                        os::rename_prepared_source_on_thread(
                            prepared_metadata_source,
                            &src,
                            &dst,
                            &dst_volume_dir_for_commit,
                            &publication_root_for_commit,
                            &rename_commit_guard_for_preparation,
                        )
                    };
                    if let Err(err) = rename_res {
                        #[cfg(target_os = "linux")]
                        if flat_inline_tmp {
                            os::unlink_prepared_rename_source_with_commit_guard_std(&src, &rename_commit_guard_for_preparation);
                        }
                        if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                            let _ = remove_file_if_exists(backup_path);
                        }
                        return Ok(InlinePreparationOutcome::CommitErr(err));
                    }

                    if should_fail_after_metadata_commit(&dst_object) {
                        let err = rollback_inline_metadata_std(
                            &dst,
                            None,
                            staged_rollback_path.as_ref(),
                            publication_root_for_commit.path(),
                        )
                        .err()
                        .unwrap_or_else(|| std::io::Error::other("test fail after metadata commit"));
                        return Ok(InlinePreparationOutcome::CommitErr(DiskError::from(err)));
                    }

                    if sync_commit_directories
                        && let Err(err) = fsync_inline_commit_std(
                            &dst,
                            &dst_volume_dir_for_commit,
                            &publication_root_for_commit,
                            destination_was_absent,
                            rollback_data_dir,
                            staged_rollback_path.as_ref(),
                            None,
                            &rename_commit_guard_for_preparation,
                        )
                    {
                        return Ok(InlinePreparationOutcome::CommitErr(DiskError::from(err)));
                    }

                    if let Some(backup_path) = staged_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                        let _ = remove_file_if_exists(backup_path);
                    }
                    #[cfg(not(windows))]
                    if cleanup_src_parent && let Some(parent) = src.parent() {
                        let _ = std::fs::remove_dir(parent);
                    }

                    return Ok::<_, std::io::Error>(InlinePreparationOutcome::Committed(
                        RenameDataResp {
                            multipart_source: None,
                            old_data_dir,
                            rollback_data_dir,
                            cleanup_data_dir: old_data_dir,
                            sign: version_signature,
                            old_current_size,
                            old_current_source_checked,
                            old_current_source,
                        },
                        receipt_candidate,
                    ));
                }

                Ok::<_, std::io::Error>(InlinePreparationOutcome::Prepared((
                    rollback_data_dir,
                    old_data_dir,
                    version_signature,
                    old_current_size,
                    old_current_source_checked,
                    old_current_source,
                    staged_rollback_path,
                    destination_was_absent,
                    prepared_metadata_source,
                    owned_backup,
                    receipt_candidate,
                )))
            };
            let preparation_total = os::StageTimer::new(native_timing, "pool_meta_native_prepare_total");
            let inline_preparation = if let Some(admission) = file_sync_admission.as_ref() {
                os::run_cancellable_blocking_namespace_file_sync_operation(
                    commit.mutation_lease.clone(),
                    admission,
                    prepare_inline_metadata,
                )
                .await
            } else {
                os::run_cancellable_blocking_namespace_operation(commit.mutation_lease.clone(), prepare_inline_metadata).await
            }
            .map_err(to_file_error)
            .map_err(DiskError::from);
            drop(preparation_total);
            let (
                rollback_data_dir,
                cleanup_data_dir,
                version_signature,
                old_current_size,
                old_current_source_checked,
                old_current_source,
                mut local_rollback_path,
                destination_was_absent,
                prepared_metadata_source,
                owned_backup,
                receipt_candidate,
            ) = match inline_preparation {
                Ok(InlinePreparationOutcome::Committed(resp, receipt_candidate)) => {
                    drop(file_sync_admission.take());
                    #[cfg(unix)]
                    self.publish_pool_meta_durable_head(receipt_candidate, dst_file_path.clone(), commit.mutation_lease.clone())
                        .await;
                    #[cfg(not(unix))]
                    let _ = receipt_candidate;
                    #[cfg(windows)]
                    drop(commit.directory_guard);
                    #[cfg(windows)]
                    if cleanup_src_parent && let Some(parent) = src_file_path.parent() {
                        let _ = std::fs::remove_dir(parent);
                    }
                    for part_path in &invalidate_part_paths {
                        self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                    }
                    #[cfg(unix)]
                    if let Some(receipt_mutation) = receipt_mutation.as_mut() {
                        receipt_mutation.complete();
                    }
                    return Ok(resp);
                }
                Ok(InlinePreparationOutcome::CommitErr(err)) | Err(err) => {
                    drop(file_sync_admission.take());
                    #[cfg(target_os = "linux")]
                    if flat_inline_tmp {
                        os::unlink_prepared_rename_source_with_commit_guard_std(&src_file_path, &commit.directory_guard);
                    }
                    for part_path in &invalidate_part_paths {
                        self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                    }
                    return Err(err);
                }
                Ok(InlinePreparationOutcome::Prepared(prepared)) => prepared,
            };

            commit.directory_guard = remove_dst_base_before_commit(
                dst_path,
                commit.directory_guard,
                src_file_parent,
                dst_file_parent,
                &dst_volume_dir,
                commit.publication_root,
                commit.mutation_lease.clone(),
            )
            .await?;

            if should_remove_staged_meta_before_commit(dst_path) {
                drop(prepared_metadata_source);
                let remove_result = std::fs::remove_file(&src_file_path);
                if let Some(backup_path) = local_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                    let _ = remove_file_if_exists(backup_path);
                }
                remove_result.map_err(to_file_error)?;
                return Err(DiskError::FileNotFound);
            }

            #[cfg(unix)]
            if let Some(backup) = &owned_backup {
                // The backup namespace lease owns the head transaction; retain
                // its directory and inode guards in every later detached job.
                commit.mutation_lease.attach_external_guard(backup.clone());
                #[cfg(test)]
                run_rename_data_after_first_publication(&self.root, dst_volume, dst_path);
                let backup_base = dst_volume_dir.clone();
                let backup_root = commit.publication_root.clone();
                if let Some(admission) = file_sync_admission.as_ref() {
                    let _backup_dir = os::StageTimer::new(native_timing, "pool_meta_native_backup_dir_sync");
                    let fsync_started = rustfs_io_metrics::put_stage_timer();
                    let backup = backup.clone();
                    let result =
                        os::run_blocking_namespace_file_sync_operation(commit.mutation_lease.clone(), admission, move || {
                            backup.verify_paths(&backup_base, &backup_root)?;
                            backup.sync_directory()
                        })
                        .await;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_BACKUP_DIR_FSYNC,
                        fsync_started,
                    );
                    result.map_err(to_file_error)?;
                } else {
                    let backup = backup.clone();
                    os::run_blocking_namespace_operation(commit.mutation_lease.clone(), move || {
                        backup.verify_paths(&backup_base, &backup_root)
                    })
                    .await
                    .map_err(to_file_error)?;
                }
            }
            #[cfg(not(unix))]
            let _ = owned_backup;

            #[cfg(target_os = "macos")]
            let mut published_long_rollback_dir: Option<PathBuf> = None;
            if let (Some(rollback_data_dir), Some(staged_backup)) =
                (rollback_data_dir, local_rollback_path.as_ref().map(StagedRollbackBackup::path))
            {
                let Some(dst_parent) = dst_file_path.parent() else {
                    return Err(DiskError::other("missing object metadata parent"));
                };
                let backup_path = dst_parent
                    .join(rollback_data_dir.to_string())
                    .join(STORAGE_FORMAT_FILE_BACKUP);
                // rename_all acquires the backup path's namespace lease. Do not
                // hold a disk admission while acquiring another namespace lock.
                drop(file_sync_admission.take());
                let backup_publish = os::StageTimer::new(native_timing, "pool_meta_native_backup_publish");
                let backup_result = os::rename_all_with_owner(
                    staged_backup,
                    &backup_path,
                    &dst_volume_dir,
                    commit.publication_root,
                    Some(commit.mutation_lease.clone()),
                )
                .await;
                drop(backup_publish);
                if let Err(err) = backup_result {
                    let _ = remove_file_if_exists(staged_backup);
                    return Err(err);
                }
                #[cfg(target_os = "macos")]
                if backup_path.as_os_str().len() > os::MACOS_PATH_LIMIT {
                    published_long_rollback_dir = backup_path.parent().map(Path::to_path_buf);
                }
                #[cfg(test)]
                run_rename_data_after_first_publication(&self.root, dst_volume, dst_path);
                if sync_commit_directories || sync_recovery_protocol {
                    let _admission = os::StageTimer::new(native_timing, "pool_meta_native_file_sync_readmission");
                    file_sync_admission = match os::acquire_file_sync_admission(self.file_sync_permits.clone()).await {
                        Ok(admission) => Some(admission),
                        Err(err) => {
                            #[cfg(target_os = "macos")]
                            if let Some(backup_parent) = published_long_rollback_dir.as_deref() {
                                let _ = super::macos_rollback::discard_backup(
                                    backup_parent,
                                    cleanup_data_dir.is_none(),
                                    false,
                                    commit.publication_root,
                                );
                            }
                            return Err(DiskError::from(to_file_error(err)));
                        }
                    };
                }
                if let Some(admission) = file_sync_admission.as_ref()
                    && let Some(backup_parent) = backup_path.parent()
                {
                    let _backup_dir = os::StageTimer::new(native_timing, "pool_meta_native_backup_dir_sync");
                    let fsync_started = rustfs_io_metrics::put_stage_timer();
                    #[cfg(target_os = "macos")]
                    let backup_dir_sync = super::macos_rollback::sync_backup_dir(
                        backup_parent,
                        commit.publication_root,
                        commit.mutation_lease.clone(),
                        admission,
                    )
                    .await;
                    #[cfg(not(target_os = "macos"))]
                    let backup_dir_sync =
                        os::fsync_dir_with_namespace_file_sync_limit(backup_parent, commit.mutation_lease.clone(), admission)
                            .await;
                    if let Err(err) = backup_dir_sync {
                        rustfs_io_metrics::record_put_object_stage_duration_from(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_BACKUP_DIR_FSYNC,
                            fsync_started,
                        );
                        #[cfg(target_os = "macos")]
                        {
                            if let Some(backup_parent) = published_long_rollback_dir.as_deref() {
                                let _ = super::macos_rollback::discard_backup(
                                    backup_parent,
                                    cleanup_data_dir.is_none(),
                                    false,
                                    commit.publication_root,
                                );
                            }
                            return Err(super::macos_rollback::map_io_error(err));
                        }
                        #[cfg(not(target_os = "macos"))]
                        return Err(DiskError::from(to_file_error(err)));
                    }
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_BACKUP_DIR_FSYNC,
                        fsync_started,
                    );
                }
                local_rollback_path = None;
            }

            let head_publish = os::StageTimer::new(native_timing, "pool_meta_native_head_publish");
            let commit_result = if should_fail_commit_rename(dst_path) {
                Err(DiskError::other("test fail during metadata commit rename"))
            } else {
                os::rename_all_with_prepared_source(
                    prepared_metadata_source,
                    &src_file_path,
                    &dst_file_path,
                    &dst_volume_dir,
                    commit.publication_root,
                    &commit.directory_guard,
                    commit.mutation_lease.clone(),
                )
                .await
            };
            drop(head_publish);
            if let Err(err) = commit_result {
                #[cfg(target_os = "linux")]
                if flat_inline_tmp {
                    os::unlink_prepared_rename_source_with_commit_guard_std(&src_file_path, &commit.directory_guard);
                }
                if let Some(backup_path) = local_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                    let _ = remove_file_if_exists(backup_path);
                }
                #[cfg(target_os = "macos")]
                if let Some(backup_parent) = published_long_rollback_dir.as_deref() {
                    let _ = super::macos_rollback::discard_backup(
                        backup_parent,
                        cleanup_data_dir.is_none(),
                        false,
                        commit.publication_root,
                    );
                }
                for part_path in &invalidate_part_paths {
                    self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                }
                return Err(err);
            }

            let post_commit = async {
                if should_fail_after_metadata_commit(dst_path) {
                    commit.rollback_inline_std(rollback_data_dir, local_rollback_path.as_ref())?;
                    return Err(std::io::Error::other("test fail after metadata commit"));
                }

                // The object directory also publishes the recovery backup's
                // directory entry, which file-sync must keep durable.
                if durability.syncs_metadata_commit_directory(rollback_data_dir.is_some())
                    && let Some(admission) = file_sync_admission.as_ref()
                    && let Some(dst_parent) = dst_file_path.parent()
                {
                    let _head_dir = os::StageTimer::new(native_timing, "pool_meta_native_head_dir_sync");
                    let fsync_started = rustfs_io_metrics::put_stage_timer();
                    if let Err(err) = os::fsync_commit_directory(
                        dst_parent,
                        &commit.directory_guard,
                        commit.mutation_lease.clone(),
                        Some(admission),
                    )
                    .await
                    {
                        rustfs_io_metrics::record_put_object_stage_duration_from(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_DST_DIR_FSYNC,
                            fsync_started,
                        );
                        commit.rollback_inline_std(rollback_data_dir, local_rollback_path.as_ref())?;
                        return Err(err);
                    }
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_DST_DIR_FSYNC,
                        fsync_started,
                    );
                }

                // Same power-loss gap as the non-inline path (rustfs/backlog#922
                // step 4): a first PUT creates the object dir (and any missing
                // prefix dirs) whose entry in the bucket/prefix dir reliable_mkdir_all
                // never fsynced. The fsync above persists the object dir's contents,
                // not its own entry, so for a new inline object fsync the ancestor
                // chain up to and including the bucket. Overwrites already have a
                // durable object dir; the starts_with guard bounds the walk.
                if sync_commit_directories
                    && let Some(admission) = file_sync_admission.as_ref()
                    && destination_was_absent
                {
                    let mut ancestor = dst_file_path.parent().and_then(|object_dir| object_dir.parent());
                    while let Some(ancestor_dir) = ancestor {
                        if !ancestor_dir.starts_with(&dst_volume_dir) {
                            break;
                        }
                        let fsync_started = rustfs_io_metrics::put_stage_timer();
                        if let Err(err) =
                            os::fsync_dir_with_namespace_file_sync_limit(ancestor_dir, commit.mutation_lease.clone(), admission)
                                .await
                        {
                            rustfs_io_metrics::record_put_object_stage_duration_from(
                                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_ANCESTOR_DIR_FSYNC,
                                fsync_started,
                            );
                            commit.rollback_inline_std(rollback_data_dir, local_rollback_path.as_ref())?;
                            return Err(err);
                        }
                        rustfs_io_metrics::record_put_object_stage_duration_from(
                            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_ANCESTOR_DIR_FSYNC,
                            fsync_started,
                        );
                        if ancestor_dir == dst_volume_dir.as_path() {
                            break;
                        }
                        ancestor = ancestor_dir.parent();
                    }
                }

                Ok::<(), std::io::Error>(())
            }
            .await;

            // The disk admission protects the durability chain, not staging
            // cleanup or cache invalidation after that chain has completed.
            drop(file_sync_admission.take());

            // A post-commit rollback (for example, a commit-metadata fsync
            // failure under strict durability) restores the old metadata; drop any
            // descriptors cached during the committed window before propagating the
            // error (rustfs/backlog#1177). Inline objects carry data in xl.meta, so
            // this is mostly defensive and keeps both commit branches consistent.
            if let Err(err) = post_commit {
                for part_path in &invalidate_part_paths {
                    self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
                }
                return Err(DiskError::from(err));
            }

            #[cfg(unix)]
            self.publish_pool_meta_durable_head(receipt_candidate, dst_file_path.clone(), commit.mutation_lease.clone())
                .await;
            #[cfg(not(unix))]
            let _ = receipt_candidate;

            // The commit no longer has a rollback path. Release the Windows
            // object identity guard before best-effort staging cleanup.
            #[cfg(windows)]
            drop(commit.directory_guard);

            if let Some(backup_path) = local_rollback_path.as_ref().map(StagedRollbackBackup::path) {
                let _ = remove_file_if_exists(backup_path);
            }

            // Cleanup
            if cleanup_src_parent && let Some(parent) = src_file_path.parent() {
                let _ = std::fs::remove_dir(parent);
            }

            // Heal reuses a version's `data_dir` and lands the rebuilt shard on
            // the SAME `<object>/<data_dir>/part.N` path. Without this, a cached
            // descriptor would keep serving the pre-heal inode, defeating the heal
            // and eroding read quorum (backlog#1145).
            //
            // The exact keys are derivable here, and this runs on every write, so
            // use them rather than registering a predicate the read path would then
            // have to evaluate. Readers build the same string
            // (`{object}/{data_dir}/part.{n}`), and `fi.parts` enumerates every
            // part of the version now at `dst_path` — any part path absent from it
            // no longer exists for readers to ask for.
            for part_path in &invalidate_part_paths {
                self.io_backend.invalidate_cached_fd(dst_volume, part_path).await;
            }

            #[cfg(unix)]
            if let Some(receipt_mutation) = receipt_mutation.as_mut() {
                receipt_mutation.complete();
            }
            Ok(RenameDataResp {
                multipart_source: None,
                old_data_dir: cleanup_data_dir,
                rollback_data_dir,
                cleanup_data_dir,
                sign: version_signature,
                old_current_size,
                old_current_source_checked,
                old_current_source,
            })
        }
    }

    pub(in crate::disk) async fn rename_data_observed(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: FileInfo,
        dst_volume: &str,
        dst_path: &str,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> super::super::RenameDataObservation {
        let mut state = RenameDataState {
            namespace_owner,
            ..Default::default()
        };
        let result = self
            .rename_data_inner(src_volume, src_path, fi, dst_volume, dst_path, &mut state)
            .await;
        super::super::RenameDataObservation {
            result,
            rejected_before_publication: state.preflight_rejection.is_some(),
        }
    }
}

#[cfg(test)]
mod native_multipart_rollback_tests {
    use super::*;
    use crate::{
        disk::{
            DiskAPI, FORMAT_CONFIG_FILE, RUSTFS_META_BUCKET, RUSTFS_META_MULTIPART_BUCKET, RUSTFS_META_TMP_BUCKET,
            multipart_source::{
                MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartRecoveryRound, MultipartSourceOperation, MultipartSourceRequest,
                MultipartSourceResponse, ProofVerificationContext, SourceGeneration, capture_source_condition,
                mark_native_source, strip_native_controls,
            },
        },
        layout::{
            endpoint::Endpoint,
            endpoints::{EndpointServerPools, PoolEndpoints},
            format::FormatV3,
        },
        set_disk::{RUSTFS_MULTIPART_BUCKET_KEY, RUSTFS_MULTIPART_OBJECT_KEY},
    };
    use rustfs_filemeta::{FileInfoOpts, get_file_info};
    use sha2::{Digest, Sha256};

    async fn setup_native_disk_and_upload(root: &Path, bucket: &str, object: &str) -> (LocalDisk, String, FileInfo, Uuid) {
        let format = FormatV3::new(1, 4);
        let original_data_dir = Uuid::new_v4();
        let created = time::OffsetDateTime::now_utc();
        let object_hash =
            hex_simd::encode_to_string(Sha256::digest(format!("{bucket}/{object}").as_bytes()), hex_simd::AsciiCase::Lower);
        let upload_path = format!("{object_hash}/{}x{}", Uuid::new_v4(), created.unix_timestamp_nanos());
        let mut endpoints = Vec::with_capacity(4);
        for slot in 0..4 {
            let disk_root = root.join(slot.to_string());
            std::fs::create_dir_all(disk_root.join(RUSTFS_META_BUCKET)).expect("format dir");
            let mut local_format = format.clone();
            local_format.erasure.this = format.erasure.sets[0][slot];
            std::fs::write(
                disk_root.join(RUSTFS_META_BUCKET).join(FORMAT_CONFIG_FILE),
                local_format.to_json().expect("format json"),
            )
            .expect("write format json");
            let mut endpoint = Endpoint::try_from(disk_root.to_str().expect("utf8 disk root")).expect("endpoint");
            endpoint.set_pool_index(0);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(slot);
            endpoints.push(endpoint);
        }

        let topology = EndpointServerPools::from(vec![PoolEndpoints {
            legacy: true,
            set_count: 1,
            drives_per_set: 4,
            endpoints: endpoints.clone().into(),
            cmd_line: String::new(),
            platform: String::new(),
        }]);
        let (_, authority) = ProofVerificationContext::for_topology(&topology).expect("proof authority");
        let disk = LocalDisk::new(&endpoints[0], false).await.expect("local disk");
        disk.bind_multipart_proof_authority(&authority).expect("bind authority");
        for volume in [bucket, RUSTFS_META_TMP_BUCKET, RUSTFS_META_MULTIPART_BUCKET] {
            match disk.make_volume(volume).await {
                Ok(()) | Err(DiskError::VolumeExists) => {}
                Err(err) => panic!("make volume {volume}: {err}"),
            }
        }

        let mut source = FileInfo::new(object, 2, 2);
        source.erasure.distribution = vec![1, 2, 3, 4];
        source.erasure.index = 1;
        source.data_dir = Some(original_data_dir);
        source.mod_time = Some(created);
        source
            .metadata
            .insert(RUSTFS_MULTIPART_BUCKET_KEY.to_owned(), bucket.to_owned());
        source
            .metadata
            .insert(RUSTFS_MULTIPART_OBJECT_KEY.to_owned(), object.to_owned());
        mark_native_source(&mut source);
        let mut source_meta = FileMeta::new();
        source_meta.add_version(source).expect("add source version");
        let upload_root = disk.root.join(RUSTFS_META_MULTIPART_BUCKET).join(&upload_path);
        let source_data = upload_root.join(original_data_dir.to_string());
        std::fs::create_dir_all(&source_data).expect("source data dir");
        let source_raw = source_meta.marshal_msg().expect("marshal source meta");
        std::fs::write(upload_root.join(STORAGE_FORMAT_FILE), &source_raw).expect("write source head");

        let parsed_source = get_file_info(
            &source_raw,
            RUSTFS_META_MULTIPART_BUCKET,
            &upload_path,
            "",
            FileInfoOpts {
                data: false,
                include_free_versions: false,
                include_part_checksums: true,
            },
        )
        .expect("parse source fi");
        let final_data_dir = Uuid::new_v4();
        let modified = created + time::Duration::seconds(1);
        let condition = capture_source_condition(bucket, object, &upload_path, &parsed_source, final_data_dir)
            .expect("capture source condition");
        let mut completed = parsed_source;
        completed.size = 0;
        completed.data = None;
        completed.data_dir = Some(final_data_dir);
        completed.mod_time = Some(modified);
        completed.parts.clear();
        completed.add_object_part(1, "zero-part".to_owned(), 0, Some(modified), 0, None, None);
        std::fs::write(source_data.join("part.1"), b"").expect("write part.1");
        std::fs::write(
            source_data.join("part.1.meta"),
            completed.parts[0].marshal_msg().expect("marshal part.1.meta"),
        )
        .expect("write part.1.meta");
        strip_native_controls(&mut completed.metadata);
        completed.metadata.remove(RUSTFS_MULTIPART_BUCKET_KEY);
        completed.metadata.remove(RUSTFS_MULTIPART_OBJECT_KEY);
        condition.attach(&mut completed).expect("attach condition");

        (disk, upload_path, completed, final_data_dir)
    }

    #[tokio::test]
    async fn native_multipart_unversioned_overwrite_stages_and_cleans_rollback_backup() {
        let bucket = "bucket";
        let object = "mp-overwrite-object";

        // Case 1: Native multipart overwrites an existing non-inline null version.
        {
            let root = tempfile::tempdir().expect("tempdir");
            let (disk, upload_path, completed, v2_data_dir) = setup_native_disk_and_upload(root.path(), bucket, object).await;
            let v1_data_dir = Uuid::new_v4();
            let v1_stage = format!("v1-noninline-{}", Uuid::new_v4());
            let v1_stage_data = disk
                .root
                .join(RUSTFS_META_TMP_BUCKET)
                .join(&v1_stage)
                .join(v1_data_dir.to_string());
            std::fs::create_dir_all(&v1_stage_data).expect("stage v1 data dir");
            std::fs::write(v1_stage_data.join("part.1"), b"v1-shard").expect("write v1 part");

            let mut v1 = super::super::test::test_file_info(object, Uuid::nil(), Some(v1_data_dir), None);
            v1.volume = bucket.to_owned();
            v1.size = 8;
            v1.parts[0].size = 8;
            v1.parts[0].actual_size = 8;
            v1.erasure.data_blocks = 2;
            v1.erasure.parity_blocks = 2;
            v1.erasure.distribution = vec![1, 2, 3, 4];
            v1.erasure.index = 1;
            disk.rename_data(RUSTFS_META_TMP_BUCKET, &v1_stage, v1, bucket, object)
                .await
                .expect("commit non-inline V1");

            let object_dir = disk.root.join(bucket).join(object);
            let v1_xl_meta = std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("read V1 xl.meta");

            let resp = disk
                .rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload_path, completed, bucket, object)
                .await
                .expect("native multipart overwrite commits");
            assert_eq!(resp.old_data_dir, Some(v1_data_dir));
            assert_eq!(resp.rollback_data_dir, Some(v1_data_dir));
            assert_eq!(resp.cleanup_data_dir, Some(v1_data_dir));

            let backup_path = object_dir.join(v1_data_dir.to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
            assert_eq!(
                std::fs::read(&backup_path).expect("native multipart overwrite must write xl.meta.bkp"),
                v1_xl_meta
            );

            let pub_res = *resp.multipart_source.expect("multipart publication result");
            let round = MultipartRecoveryRound {
                lineage: pub_res.publication.lineage.clone(),
                from_generation: pub_res.publication.source_generation,
                old_attempt: pub_res.publication.attempt,
                generation: SourceGeneration {
                    epoch: pub_res.publication.source_generation.epoch + 1,
                    nonce: Uuid::new_v4(),
                },
                round: Uuid::new_v4(),
            };
            let undo_resp = disk
                .recover_multipart_source(MultipartSourceRequest {
                    protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                    path: upload_path,
                    operation: MultipartSourceOperation::UndoAndClaim {
                        expected: Box::new(pub_res.proof.snapshot),
                        publication: pub_res.publication,
                        capability: pub_res.undo_capability,
                        round,
                    },
                })
                .await
                .expect("owned undo succeeds");
            assert!(matches!(undo_resp, MultipartSourceResponse::Claimed(_)));
            assert_eq!(
                std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("restored V1 xl.meta"),
                v1_xl_meta
            );
            assert!(!backup_path.exists(), "owned undo must clean <old_data_dir>/xl.meta.bkp");
            assert_eq!(
                std::fs::read(object_dir.join(v1_data_dir.to_string()).join("part.1")).expect("preserved V1 shard"),
                b"v1-shard"
            );
            assert!(!object_dir.join(v2_data_dir.to_string()).exists(), "owned undo must reclaim V2 data dir");
        }

        // Case 2: Native multipart overwrites an existing inline null version.
        {
            let root = tempfile::tempdir().expect("tempdir");
            let (disk, upload_path, completed, v2_data_dir) = setup_native_disk_and_upload(root.path(), bucket, object).await;
            let v1_stage = format!("v1-inline-{}", Uuid::new_v4());
            let mut v1 = super::super::test::test_file_info(object, Uuid::nil(), None, Some(Bytes::from_static(b"v1-inline")));
            v1.volume = bucket.to_owned();
            v1.erasure.data_blocks = 2;
            v1.erasure.parity_blocks = 2;
            v1.erasure.distribution = vec![1, 2, 3, 4];
            v1.erasure.index = 1;
            disk.rename_data(RUSTFS_META_TMP_BUCKET, &v1_stage, v1, bucket, object)
                .await
                .expect("commit inline V1");

            let object_dir = disk.root.join(bucket).join(object);
            let v1_xl_meta = std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("read inline V1 xl.meta");
            let v1_fm = FileMeta::load(&v1_xl_meta).expect("parse inline V1 xl.meta");
            let expected_synthetic_dir = inline_metadata_rollback_dir(Uuid::nil(), &v1_fm);

            let resp = disk
                .rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload_path, completed, bucket, object)
                .await
                .expect("native multipart overwrite of inline V1 commits");
            assert_eq!(resp.old_data_dir, None);
            assert_eq!(resp.rollback_data_dir, Some(expected_synthetic_dir));
            assert_eq!(resp.cleanup_data_dir, None);

            let synthetic_dir_path = object_dir.join(expected_synthetic_dir.to_string());
            let backup_path = synthetic_dir_path.join(STORAGE_FORMAT_FILE_BACKUP);
            assert_eq!(
                std::fs::read(&backup_path).expect("native multipart overwrite of inline V1 must write xl.meta.bkp"),
                v1_xl_meta
            );

            let pub_res = *resp.multipart_source.expect("multipart publication result");
            let round = MultipartRecoveryRound {
                lineage: pub_res.publication.lineage.clone(),
                from_generation: pub_res.publication.source_generation,
                old_attempt: pub_res.publication.attempt,
                generation: SourceGeneration {
                    epoch: pub_res.publication.source_generation.epoch + 1,
                    nonce: Uuid::new_v4(),
                },
                round: Uuid::new_v4(),
            };
            let undo_resp = disk
                .recover_multipart_source(MultipartSourceRequest {
                    protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                    path: upload_path,
                    operation: MultipartSourceOperation::UndoAndClaim {
                        expected: Box::new(pub_res.proof.snapshot),
                        publication: pub_res.publication,
                        capability: pub_res.undo_capability,
                        round,
                    },
                })
                .await
                .expect("owned undo of inline V1 overwrite succeeds");
            assert!(matches!(undo_resp, MultipartSourceResponse::Claimed(_)));
            assert_eq!(
                std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("restored inline V1 xl.meta"),
                v1_xl_meta
            );
            assert!(!backup_path.exists(), "owned undo must clean synthetic xl.meta.bkp");
            assert!(!synthetic_dir_path.exists(), "owned undo must prune empty synthetic rollback dir");
            assert!(!object_dir.join(v2_data_dir.to_string()).exists(), "owned undo must reclaim V2 data dir");
        }
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn native_multipart_long_macos_overwrite_rollback_and_undo_reclaim() {
        use rustix::fs::{AtFlags, Mode, OFlags, open, openat, statat, unlinkat};
        use std::io::Write as _;

        let bucket = "bucket";
        let make_long_key = |temp_root: &Path, prefix: &str, target_backup_bytes: usize| -> String {
            let base = temp_root.canonicalize().expect("canonical tempdir").join("0").join(bucket);
            let template = base.join(Uuid::nil().to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
            let segment = format!("{}/", "é".repeat(48));
            let key_size = target_backup_bytes - template.as_os_str().len() - 1;
            let mut key = format!("{prefix}/");
            let remaining = key_size - key.len();
            key.push_str(&segment.repeat((remaining - 1) / segment.len()));
            key.push_str(&"k".repeat(key_size - key.len()));
            assert_eq!(
                base.join(&key)
                    .join(Uuid::nil().to_string())
                    .join(STORAGE_FORMAT_FILE_BACKUP)
                    .as_os_str()
                    .len(),
                target_backup_bytes
            );
            key
        };

        // Case 1: Inline V1 -> native multipart overwrite at >PATH_MAX backup & final_data_dir.
        // 1a: Post-commit failure invokes restore_target_after_error -> restore_exact_target_with_lease.
        {
            let root = tempfile::tempdir().expect("tempdir");
            let key = make_long_key(root.path(), "mp-postfail", libc::PATH_MAX as usize + 24);
            let (disk, upload_path, completed, v2_data_dir) = setup_native_disk_and_upload(root.path(), bucket, &key).await;
            let v1_stage = format!("v1-inline-{}", Uuid::new_v4());
            let mut v1 = super::super::test::test_file_info(&key, Uuid::nil(), None, Some(Bytes::from_static(b"v1-inline")));
            v1.volume = bucket.to_owned();
            v1.erasure.data_blocks = 2;
            v1.erasure.parity_blocks = 2;
            v1.erasure.distribution = vec![1, 2, 3, 4];
            v1.erasure.index = 1;
            disk.rename_data(RUSTFS_META_TMP_BUCKET, &v1_stage, v1, bucket, &key)
                .await
                .expect("commit inline V1");

            let object_dir = disk.root.join(bucket).join(&key);
            let v1_xl_meta = std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("read inline V1 xl.meta");
            let v1_fm = FileMeta::load(&v1_xl_meta).expect("parse inline V1 xl.meta");
            let expected_synthetic_dir = inline_metadata_rollback_dir(Uuid::nil(), &v1_fm);
            assert!(
                object_dir
                    .join(expected_synthetic_dir.to_string())
                    .join(STORAGE_FORMAT_FILE_BACKUP)
                    .as_os_str()
                    .len()
                    > libc::PATH_MAX as usize
            );
            assert!(object_dir.join(v2_data_dir.to_string()).as_os_str().len() > libc::PATH_MAX as usize);

            crate::disk::local::set_rename_data_fail_after_metadata_commit(&key);
            disk.rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload_path, completed, bucket, &key)
                .await
                .expect_err("injected post-commit failure");
            assert_eq!(
                std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("restored inline V1 xl.meta"),
                v1_xl_meta
            );
            let names = std::fs::read_dir(&object_dir)
                .expect("list object dir")
                .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            assert!(
                !names.contains(&expected_synthetic_dir.to_string()),
                "post-commit rollback must not leak synthetic rollback dir or xl.meta.bkp: {names:?}"
            );
        }

        // 1b: Successful commit followed by UndoAndClaim (with barrier retry + clean reclaim).
        {
            let root = tempfile::tempdir().expect("tempdir");
            let key = make_long_key(root.path(), "mp-inline-undo", libc::PATH_MAX as usize + 24);
            let (disk, upload_path, completed, v2_data_dir) = setup_native_disk_and_upload(root.path(), bucket, &key).await;
            let v1_stage = format!("v1-inline-{}", Uuid::new_v4());
            let mut v1 = super::super::test::test_file_info(&key, Uuid::nil(), None, Some(Bytes::from_static(b"v1-inline")));
            v1.volume = bucket.to_owned();
            v1.erasure.data_blocks = 2;
            v1.erasure.parity_blocks = 2;
            v1.erasure.distribution = vec![1, 2, 3, 4];
            v1.erasure.index = 1;
            disk.rename_data(RUSTFS_META_TMP_BUCKET, &v1_stage, v1, bucket, &key)
                .await
                .expect("commit inline V1");

            let object_dir = disk.root.join(bucket).join(&key);
            let v1_xl_meta = std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("read inline V1 xl.meta");
            let v1_fm = FileMeta::load(&v1_xl_meta).expect("parse inline V1 xl.meta");
            let expected_synthetic_dir = inline_metadata_rollback_dir(Uuid::nil(), &v1_fm);

            let resp = disk
                .rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload_path, completed, bucket, &key)
                .await
                .expect("native multipart overwrite of >PATH_MAX inline V1 commits");
            assert_eq!(resp.rollback_data_dir, Some(expected_synthetic_dir));
            assert_eq!(
                disk.read_all(bucket, &format!("{key}/{expected_synthetic_dir}/{STORAGE_FORMAT_FILE_BACKUP}"))
                    .await
                    .expect("read >PATH_MAX xl.meta.bkp")
                    .as_ref(),
                v1_xl_meta.as_slice()
            );
            let pre_undo_page = disk
                .discover_delete_transactions(bucket, Some(&key), None, 16)
                .await
                .expect("discovery handles >PATH_MAX rollback dir before UndoAndClaim");
            assert_eq!(
                pre_undo_page.transactions,
                vec![crate::disk::DeleteTransactionId {
                    object: key.clone(),
                    transaction: expected_synthetic_dir,
                }]
            );

            let pub_res = *resp.multipart_source.expect("multipart publication result");
            let capability_wire = rmp_serde::to_vec_named(&pub_res.undo_capability).expect("serialize capability");
            let round = MultipartRecoveryRound {
                lineage: pub_res.publication.lineage.clone(),
                from_generation: pub_res.publication.source_generation,
                old_attempt: pub_res.publication.attempt,
                generation: SourceGeneration {
                    epoch: pub_res.publication.source_generation.epoch + 1,
                    nonce: Uuid::new_v4(),
                },
                round: Uuid::new_v4(),
            };

            // Inject a directory fsync failure on the >PATH_MAX V2 data dir during payload barrier:
            // xl.meta + synthetic rollback dir must already be restored/cleaned, RETIREMENT_ANCHOR
            // must survive for retry, and replaying UndoAndClaim must finish reclaiming V2.
            let v2_dir = object_dir.join(v2_data_dir.to_string());
            os::fsync_dir_recorder::set_failure(&v2_dir, std::io::ErrorKind::Other);
            disk.recover_multipart_source(MultipartSourceRequest {
                protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                path: upload_path.clone(),
                operation: MultipartSourceOperation::UndoAndClaim {
                    expected: Box::new(pub_res.proof.snapshot.clone()),
                    publication: pub_res.publication.clone(),
                    capability: pub_res.undo_capability,
                    round: round.clone(),
                },
            })
            .await
            .expect_err("payload barrier fsync failure must abort first UndoAndClaim");
            assert!(os::fsync_dir_recorder::take_failure(&v2_dir).is_none());
            assert_eq!(
                std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("restored inline V1 xl.meta"),
                v1_xl_meta
            );
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                assert!(
                    statat(&obj_fd, expected_synthetic_dir.to_string(), AtFlags::SYMLINK_NOFOLLOW).is_err(),
                    "synthetic rollback dir must already be removed"
                );
                let v2_fd = openat(
                    &obj_fd,
                    v2_data_dir.to_string(),
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open >PATH_MAX V2 dir after barrier failure");
                assert!(statat(&v2_fd, "part.1", AtFlags::SYMLINK_NOFOLLOW).is_err());
                assert!(
                    statat(&v2_fd, super::super::multipart_source_state::RETIREMENT_ANCHOR, AtFlags::SYMLINK_NOFOLLOW,).is_ok(),
                    "retirement anchor must survive payload barrier failure for retry"
                );
            }

            let capability = rmp_serde::from_slice(&capability_wire).expect("deserialize capability for replay");
            let undo_resp = disk
                .recover_multipart_source(MultipartSourceRequest {
                    protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                    path: upload_path,
                    operation: MultipartSourceOperation::UndoAndClaim {
                        expected: Box::new(pub_res.proof.snapshot),
                        publication: pub_res.publication,
                        capability,
                        round,
                    },
                })
                .await
                .expect("replayed UndoAndClaim reclaims >PATH_MAX V2 dir");
            assert!(matches!(undo_resp, MultipartSourceResponse::Claimed(_)));
            let entries = std::fs::read_dir(&object_dir)
                .expect("list object dir after UndoAndClaim")
                .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            assert_eq!(
                entries,
                vec![STORAGE_FORMAT_FILE.to_owned()],
                "UndoAndClaim must leave zero leaked xl.meta.bkp, synthetic rollback dir, or V2 data dir"
            );
            assert!(
                !disk
                    .has_delete_transaction_evidence(bucket, &key)
                    .await
                    .expect("no delete evidence remains after UndoAndClaim")
            );
        }

        // Case 2: Non-inline V1 at MACOS_PATH_LIMIT (part.1 == 1016, xl.meta.bkp == 1021 > 1016,
        // V2/.mpu-source-retirement == 1032 > PATH_MAX): UndoAndClaim must clean xl.meta.bkp,
        // preserve V1 part.1, and reclaim V2 data dir.
        {
            let root = tempfile::tempdir().expect("tempdir");
            let key = make_long_key(root.path(), "mp-noninline-undo", os::MACOS_PATH_LIMIT + 5);
            let (disk, upload_path, completed, v2_data_dir) = setup_native_disk_and_upload(root.path(), bucket, &key).await;
            let v1_data_dir = Uuid::new_v4();
            let v1_stage = format!("v1-noninline-{}", Uuid::new_v4());
            let v1_stage_data = disk
                .root
                .join(RUSTFS_META_TMP_BUCKET)
                .join(&v1_stage)
                .join(v1_data_dir.to_string());
            std::fs::create_dir_all(&v1_stage_data).expect("stage v1 data dir");
            std::fs::write(v1_stage_data.join("part.1"), b"v1-shard").expect("write v1 part");

            let mut v1 = super::super::test::test_file_info(&key, Uuid::nil(), Some(v1_data_dir), None);
            v1.volume = bucket.to_owned();
            v1.size = 8;
            v1.parts[0].size = 8;
            v1.parts[0].actual_size = 8;
            v1.erasure.data_blocks = 2;
            v1.erasure.parity_blocks = 2;
            v1.erasure.distribution = vec![1, 2, 3, 4];
            v1.erasure.index = 1;
            disk.rename_data(RUSTFS_META_TMP_BUCKET, &v1_stage, v1, bucket, &key)
                .await
                .expect("commit non-inline V1");

            let object_dir = disk.root.join(bucket).join(&key);
            assert_eq!(
                object_dir.join(v1_data_dir.to_string()).join("part.1").as_os_str().len(),
                os::MACOS_PATH_LIMIT
            );
            assert!(
                object_dir
                    .join(v2_data_dir.to_string())
                    .join(super::super::multipart_source_state::RETIREMENT_ANCHOR)
                    .as_os_str()
                    .len()
                    > libc::PATH_MAX as usize
            );
            let v1_xl_meta = std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("read V1 xl.meta");

            let resp = disk
                .rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload_path, completed, bucket, &key)
                .await
                .expect("native multipart overwrite of non-inline V1 commits");
            assert_eq!(resp.rollback_data_dir, Some(v1_data_dir));

            let pub_res = *resp.multipart_source.expect("multipart publication result");
            let round = MultipartRecoveryRound {
                lineage: pub_res.publication.lineage.clone(),
                from_generation: pub_res.publication.source_generation,
                old_attempt: pub_res.publication.attempt,
                generation: SourceGeneration {
                    epoch: pub_res.publication.source_generation.epoch + 1,
                    nonce: Uuid::new_v4(),
                },
                round: Uuid::new_v4(),
            };
            let undo_resp = disk
                .recover_multipart_source(MultipartSourceRequest {
                    protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                    path: upload_path,
                    operation: MultipartSourceOperation::UndoAndClaim {
                        expected: Box::new(pub_res.proof.snapshot),
                        publication: pub_res.publication,
                        capability: pub_res.undo_capability,
                        round,
                    },
                })
                .await
                .expect("owned undo succeeds for non-inline V1 at MACOS_PATH_LIMIT");
            assert!(matches!(undo_resp, MultipartSourceResponse::Claimed(_)));
            assert_eq!(
                std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("restored V1 xl.meta"),
                v1_xl_meta
            );
            assert!(
                !object_dir
                    .join(v1_data_dir.to_string())
                    .join(STORAGE_FORMAT_FILE_BACKUP)
                    .exists(),
                "owned undo must remove >MACOS_PATH_LIMIT xl.meta.bkp"
            );
            assert_eq!(
                std::fs::read(object_dir.join(v1_data_dir.to_string()).join("part.1")).expect("preserved V1 shard"),
                b"v1-shard"
            );
            assert!(
                !object_dir.join(v2_data_dir.to_string()).exists(),
                "owned undo must reclaim V2 data dir with >PATH_MAX retirement anchor"
            );
        }

        // Case 3: Protected unknown entry inside >PATH_MAX V2 data dir must fail closed
        // without deleting payload or anchor until removed.
        {
            let root = tempfile::tempdir().expect("tempdir");
            let key = make_long_key(root.path(), "mp-protected", libc::PATH_MAX as usize + 24);
            let (disk, upload_path, completed, v2_data_dir) = setup_native_disk_and_upload(root.path(), bucket, &key).await;
            let resp = disk
                .rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload_path, completed, bucket, &key)
                .await
                .expect("initial >PATH_MAX native multipart commit");
            let object_dir = disk.root.join(bucket).join(&key);
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                let v2_fd = openat(
                    &obj_fd,
                    v2_data_dir.to_string(),
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open >PATH_MAX V2 dir");
                let mut f = std::fs::File::from(
                    openat(
                        &v2_fd,
                        "unknown",
                        OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                        Mode::from_raw_mode(0o600),
                    )
                    .expect("create protected entry"),
                );
                f.write_all(b"protected").expect("write protected entry");
            }
            let pub_res = *resp.multipart_source.expect("multipart publication result");
            let capability_wire = rmp_serde::to_vec_named(&pub_res.undo_capability).expect("serialize capability");
            let round = MultipartRecoveryRound {
                lineage: pub_res.publication.lineage.clone(),
                from_generation: pub_res.publication.source_generation,
                old_attempt: pub_res.publication.attempt,
                generation: SourceGeneration {
                    epoch: pub_res.publication.source_generation.epoch + 1,
                    nonce: Uuid::new_v4(),
                },
                round: Uuid::new_v4(),
            };
            let undo_resp = disk
                .recover_multipart_source(MultipartSourceRequest {
                    protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                    path: upload_path.clone(),
                    operation: MultipartSourceOperation::UndoAndClaim {
                        expected: Box::new(pub_res.proof.snapshot.clone()),
                        publication: pub_res.publication.clone(),
                        capability: pub_res.undo_capability,
                        round: round.clone(),
                    },
                })
                .await
                .expect("UndoAndClaim succeeds while preserving protected >PATH_MAX V2 dir");
            assert!(matches!(undo_resp, MultipartSourceResponse::Claimed(_)));
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                let v2_fd = openat(
                    &obj_fd,
                    v2_data_dir.to_string(),
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("protected >PATH_MAX V2 dir must remain intact");
                assert!(statat(&v2_fd, "part.1", AtFlags::SYMLINK_NOFOLLOW).is_ok());
                assert!(statat(&v2_fd, "unknown", AtFlags::SYMLINK_NOFOLLOW).is_ok());
                assert!(
                    statat(&v2_fd, super::super::multipart_source_state::RETIREMENT_ANCHOR, AtFlags::SYMLINK_NOFOLLOW,).is_ok()
                );
                unlinkat(&v2_fd, "unknown", AtFlags::empty()).expect("remove protected entry");
            }
            let capability = rmp_serde::from_slice(&capability_wire).expect("deserialize capability");
            disk.recover_multipart_source(MultipartSourceRequest {
                protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                path: upload_path,
                operation: MultipartSourceOperation::UndoAndClaim {
                    expected: Box::new(pub_res.proof.snapshot),
                    publication: pub_res.publication,
                    capability,
                    round,
                },
            })
            .await
            .expect("replay after removing protected entry cleanly reclaims >PATH_MAX V2 dir");
            let entries = std::fs::read_dir(&object_dir)
                .expect("list object dir after protected cleanup")
                .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
                .collect::<Vec<_>>();
            assert!(entries.is_empty(), "object dir must be empty after V2 reclaim: {entries:?}");
        }
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn long_rollback_native_multipart_post_overwrite_retirement_and_orphan_reclaim() {
        use crate::disk::DeleteOptions;
        use rustix::fs::{AtFlags, Mode, OFlags, mkdirat, open, openat, statat, symlinkat, unlinkat};
        use std::io::Write as _;

        let bucket = "bucket";
        let make_long_key = |temp_root: &Path, prefix: &str, target_backup_bytes: usize| -> String {
            let base = temp_root.canonicalize().expect("canonical tempdir").join("0").join(bucket);
            let template = base.join(Uuid::nil().to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
            let segment = format!("{}/", "é".repeat(48));
            let key_size = target_backup_bytes - template.as_os_str().len() - 1;
            let mut key = format!("{prefix}/");
            let remaining = key_size - key.len();
            key.push_str(&segment.repeat((remaining - 1) / segment.len()));
            key.push_str(&"k".repeat(key_size - key.len()));
            key
        };

        // Case 1: Valid readable MACOS_PATH_LIMIT native multipart V2 (part.1 == 1016 B,
        // .mpu-source-retirement == 1032 B > PATH_MAX, integrity sidecar == 1063 B > PATH_MAX,
        // OLD_DATA_CLEANUP_RECEIPT_FILE == 1047 B > PATH_MAX) overwritten by V3, then retired
        // via delete_data_dir_with_namespace_owner -> reclaim_data_dir_unleased -> remove_user_data_dir.
        {
            let root = tempfile::tempdir().expect("tempdir");
            let key = make_long_key(root.path(), "mp-retire", os::MACOS_PATH_LIMIT + 5);
            let (disk, upload_path, completed, v2_data_dir) = setup_native_disk_and_upload(root.path(), bucket, &key).await;
            disk.rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload_path, completed, bucket, &key)
                .await
                .expect("commit native multipart V2 at MACOS_PATH_LIMIT");

            let object_dir = disk.root.join(bucket).join(&key);
            let v2_name = v2_data_dir.to_string();
            let v2_dir = object_dir.join(&v2_name);
            let integrity_name = format!("part.1.integrity.{}", Uuid::new_v4());
            let receipt_name = crate::disk::cleanup_runtime::OLD_DATA_CLEANUP_RECEIPT_FILE;
            assert_eq!(v2_dir.join("part.1").as_os_str().len(), os::MACOS_PATH_LIMIT);
            assert!(
                v2_dir
                    .join(super::super::multipart_source_state::RETIREMENT_ANCHOR)
                    .as_os_str()
                    .len()
                    > libc::PATH_MAX as usize
            );
            assert!(v2_dir.join(&integrity_name).as_os_str().len() > libc::PATH_MAX as usize);
            assert!(v2_dir.join(receipt_name).as_os_str().len() > libc::PATH_MAX as usize);

            // Add >PATH_MAX integrity sidecar and old-data cleanup receipt into V2 data dir.
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                let v2_fd = openat(
                    &obj_fd,
                    v2_name.as_str(),
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open V2 data dir");
                for (name, bytes) in [(integrity_name.as_str(), &b"idx"[..]), (receipt_name, &b"{}"[..])] {
                    let mut f = std::fs::File::from(
                        openat(
                            &v2_fd,
                            name,
                            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                            Mode::from_raw_mode(0o600),
                        )
                        .expect("create >PATH_MAX child in V2 dir"),
                    );
                    f.write_all(bytes).expect("write child");
                }
            }

            // Overwrite V2 with V3 (inline) so V2 is now retired.
            let v3_stage = format!("v3-inline-{}", Uuid::new_v4());
            let mut v3 = super::super::test::test_file_info(&key, Uuid::nil(), None, Some(Bytes::from_static(b"v3-inline")));
            v3.volume = bucket.to_owned();
            v3.erasure.data_blocks = 2;
            v3.erasure.parity_blocks = 2;
            v3.erasure.distribution = vec![1, 2, 3, 4];
            v3.erasure.index = 1;
            let v3_commit = disk
                .rename_data(RUSTFS_META_TMP_BUCKET, &v3_stage, v3, bucket, &key)
                .await
                .expect("overwrite V2 with V3");
            assert_eq!(v3_commit.old_data_dir, Some(v2_data_dir));
            let v3_meta = std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("read V3 xl.meta");

            let rel_v2 = format!("{key}/{v2_data_dir}");
            // Cleanup receipt is not part of a plain orphan dir.
            assert!(
                !disk
                    .is_plain_orphan_data_dir(bucket, &rel_v2)
                    .await
                    .expect("is_plain_orphan_data_dir with >PATH_MAX receipt")
            );
            // Post-overwrite retirement via delete_data_dir_with_namespace_owner must succeed
            // without ENAMETOOLONG and leave zero leaked payloads or dirs.
            let status = disk
                .delete_data_dir_with_namespace_owner(
                    bucket,
                    &rel_v2,
                    DeleteOptions {
                        recursive: true,
                        ..Default::default()
                    },
                    None,
                )
                .await
                .expect("retire >PATH_MAX native multipart V2 data dir");
            assert_eq!(status, super::super::DataDirDeleteStatus::Deleted);
            assert!(!v2_dir.exists(), "retired V2 data dir must be completely removed");
            assert_eq!(std::fs::read(object_dir.join(STORAGE_FORMAT_FILE)).expect("V3 xl.meta intact"), v3_meta);
        }

        // Case 2: >PATH_MAX data dir (<object>/<v2_dd> > PATH_MAX):
        // - is_plain_orphan_data_dir + orphan_data_dir reclaim succeeds
        // - symlink entry inside V2 fails closed without deleting payloads or external target
        // - symlink AT >PATH_MAX data dir itself fails closed with InvalidPath
        // - opt.old_data_dir reclaim with >PATH_MAX delete-data marker succeeds
        {
            let root = tempfile::tempdir().expect("tempdir");
            let key = make_long_key(root.path(), "mp-over-max", libc::PATH_MAX as usize + 24);
            let (disk, upload_path, completed, v2_data_dir) = setup_native_disk_and_upload(root.path(), bucket, &key).await;
            disk.rename_data(RUSTFS_META_MULTIPART_BUCKET, &upload_path, completed, bucket, &key)
                .await
                .expect("commit >PATH_MAX native multipart V2");

            let v3_stage = format!("v3-inline-{}", Uuid::new_v4());
            let mut v3 = super::super::test::test_file_info(&key, Uuid::nil(), None, Some(Bytes::from_static(b"v3-inline")));
            v3.volume = bucket.to_owned();
            v3.erasure.data_blocks = 2;
            v3.erasure.parity_blocks = 2;
            v3.erasure.distribution = vec![1, 2, 3, 4];
            v3.erasure.index = 1;
            let v3_commit = disk
                .rename_data(RUSTFS_META_TMP_BUCKET, &v3_stage, v3, bucket, &key)
                .await
                .expect("overwrite with V3");
            let rollback_dir = v3_commit.rollback_data_dir.expect("rollback dir");
            // Remove V3's overwrite backup so no delete evidence blocks orphan_data_dir reclaim.
            disk.delete(
                bucket,
                &format!("{key}/{rollback_dir}/{STORAGE_FORMAT_FILE_BACKUP}"),
                DeleteOptions::default(),
            )
            .await
            .expect("reclaim overwrite backup");

            let object_dir = disk.root.join(bucket).join(&key);
            let v2_name = v2_data_dir.to_string();
            let v2_dir = object_dir.join(&v2_name);
            assert!(v2_dir.as_os_str().len() > libc::PATH_MAX as usize);
            let rel_v2 = format!("{key}/{v2_data_dir}");
            let outside = tempfile::tempdir().expect("outside dir");
            let outside_file = outside.path().join("external");
            std::fs::write(&outside_file, b"keep-me").expect("write external");

            // 2a: Symlink entry inside >PATH_MAX V2 data dir must fail closed.
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                let v2_fd = openat(
                    &obj_fd,
                    v2_name.as_str(),
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open >PATH_MAX V2 dir");
                symlinkat(&outside_file, &v2_fd, "part.2").expect("symlink part.2 inside V2");
            }
            assert!(
                !disk
                    .is_plain_orphan_data_dir(bucket, &rel_v2)
                    .await
                    .expect("is_plain_orphan_data_dir rejects symlink entry")
            );
            assert_eq!(
                disk.delete_data_dir_with_namespace_owner(
                    bucket,
                    &rel_v2,
                    DeleteOptions {
                        recursive: true,
                        ..Default::default()
                    },
                    None,
                )
                .await
                .expect_err("retired reclaim must reject symlink entry in >PATH_MAX V2 dir"),
                DiskError::ConditionalDeleteConflict
            );
            assert_eq!(
                disk.delete(
                    bucket,
                    &rel_v2,
                    DeleteOptions {
                        orphan_data_dir: true,
                        ..Default::default()
                    },
                )
                .await
                .expect_err("orphan reclaim must reject symlink entry in >PATH_MAX V2 dir"),
                DiskError::FileCorrupt
            );
            assert_eq!(std::fs::read(&outside_file).expect("external untouched"), b"keep-me");

            // Remove symlink entry and add an integrity sidecar; now plain orphan reclaim succeeds!
            let integrity_name = format!("part.1.integrity.{}", Uuid::new_v4());
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                let v2_fd = openat(
                    &obj_fd,
                    v2_name.as_str(),
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open >PATH_MAX V2 dir");
                assert!(
                    statat(&v2_fd, "part.1", AtFlags::SYMLINK_NOFOLLOW).is_ok(),
                    "part.1 must survive rejected reclaim"
                );
                unlinkat(&v2_fd, "part.2", AtFlags::empty()).expect("unlink symlink part.2");
                let mut f = std::fs::File::from(
                    openat(
                        &v2_fd,
                        integrity_name.as_str(),
                        OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                        Mode::from_raw_mode(0o600),
                    )
                    .expect("create integrity sidecar"),
                );
                f.write_all(b"idx").expect("write integrity sidecar");
            }
            assert!(
                disk.is_plain_orphan_data_dir(bucket, &rel_v2)
                    .await
                    .expect("is_plain_orphan_data_dir on >PATH_MAX V2 dir")
            );
            disk.delete(
                bucket,
                &rel_v2,
                DeleteOptions {
                    orphan_data_dir: true,
                    ..Default::default()
                },
            )
            .await
            .expect("orphan_data_dir reclaim on >PATH_MAX V2 dir");
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                assert!(statat(&obj_fd, v2_name.as_str(), AtFlags::SYMLINK_NOFOLLOW).is_err());
            }

            // 2b: Symlink at >PATH_MAX data dir itself fails closed with InvalidPath.
            let sym_dd = Uuid::new_v4();
            let sym_rel = format!("{key}/{sym_dd}");
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                symlinkat(outside.path(), &obj_fd, sym_dd.to_string()).expect("symlink data dir");
            }
            assert_eq!(
                disk.is_plain_orphan_data_dir(bucket, &sym_rel)
                    .await
                    .expect_err("symlink >PATH_MAX data dir must fail closed"),
                DiskError::InvalidPath
            );
            assert_eq!(
                disk.delete_data_dir_with_namespace_owner(
                    bucket,
                    &sym_rel,
                    DeleteOptions {
                        recursive: true,
                        ..Default::default()
                    },
                    None,
                )
                .await
                .expect_err("reclaim of symlink >PATH_MAX data dir must fail closed"),
                DiskError::InvalidPath
            );
            assert_eq!(std::fs::read(&outside_file).expect("external untouched"), b"keep-me");
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                unlinkat(&obj_fd, sym_dd.to_string(), AtFlags::empty()).expect("unlink symlink data dir");
            }

            // 2c: opt.old_data_dir reclaim on >PATH_MAX data dir with delete-data marker succeeds.
            let old_dd = Uuid::new_v4();
            let old_tx = Uuid::new_v4();
            let old_dd_name = old_dd.to_string();
            let committed_marker = format!("{}{old_tx}", super::super::DELETE_DATA_DIR_MARKER_PREFIX);
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                mkdirat(&obj_fd, old_dd_name.as_str(), Mode::RWXU).expect("mkdir >PATH_MAX old_dd");
                let dd_fd = openat(
                    &obj_fd,
                    old_dd_name.as_str(),
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open >PATH_MAX old_dd");
                for (name, bytes) in [
                    ("part.1", &b"shard"[..]),
                    (super::super::multipart_source_state::RETIREMENT_ANCHOR, &b"anchor"[..]),
                    (committed_marker.as_str(), &b""[..]),
                ] {
                    let mut f = std::fs::File::from(
                        openat(
                            &dd_fd,
                            name,
                            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                            Mode::from_raw_mode(0o600),
                        )
                        .expect("create entry in old_dd"),
                    );
                    f.write_all(bytes).expect("write entry");
                }
            }
            let status = disk
                .delete_data_dir_with_namespace_owner(
                    bucket,
                    &format!("{key}/{old_dd}"),
                    DeleteOptions {
                        recursive: true,
                        old_data_dir: Some(old_tx),
                        ..Default::default()
                    },
                    None,
                )
                .await
                .expect("old_data_dir reclaim on >PATH_MAX dir");
            assert_eq!(status, super::super::DataDirDeleteStatus::Deleted);
            {
                let obj_fd = open(
                    &object_dir,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .expect("open object dir");
                assert!(statat(&obj_fd, old_dd_name.as_str(), AtFlags::SYMLINK_NOFOLLOW).is_err());
            }
        }
    }
}
