// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Background Worker for Automatic Object Expiration Cleanup
//!
//! This module implements a background worker that periodically scans for and
//! deletes expired objects based on their X-Delete-At metadata.
//!
//! # Architecture
//!
//! The worker uses a priority queue to efficiently track objects nearing expiration:
//! - Objects with expiration timestamps are added to a min-heap
//! - Worker periodically checks the heap for expired objects
//! - Expired objects are deleted and removed from the heap
//! - Incremental scanning prevents full table scans on each iteration
//!
//! # Configuration
//!
//! ```rust
//! use rustfs_protocols::swift::expiration_worker::*;
//!
//! let config = ExpirationWorkerConfig {
//!     scan_interval_secs: 300,      // Scan every 5 minutes
//!     batch_size: 100,               // Process 100 objects per batch
//!     max_workers: 4,                // Support distributed scanning
//!     worker_id: 0,                  // This worker's ID (0-3)
//! };
//!
//! let worker = ExpirationWorker::new(config);
//! worker.start().await;
//! ```
//!
//! # Distributed Scanning
//!
//! Multiple workers can scan in parallel using consistent hashing:
//! - Each worker is assigned a worker_id (0 to max_workers-1)
//! - Objects are assigned to workers based on hash(account + container + object) % max_workers
//! - This prevents duplicate deletions and distributes load

use super::container::ContainerMapper;
use super::object::ObjectKeyMapper;
use super::storage_api::container::ListOperations as _;
use super::storage_api::error::{SwiftStorageError, is_swift_object_not_found, is_swift_version_not_found};
use super::storage_api::object::{
    BucketOperations as _, BucketOptions, HTTPPreconditions, ObjectOperations as _, SwiftExpirationTarget,
};
use super::{
    SwiftError, SwiftObjectOptions, SwiftResult, get_authoritative_swift_bucket_tagging,
    record_swift_bucket_object_delete_memory, resolve_swift_object_store_handle,
};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use time::OffsetDateTime;
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;
use tokio::time::interval;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

const LOG_COMPONENT_PROTOCOLS: &str = "protocols";
const LOG_SUBSYSTEM_SWIFT_EXPIRATION: &str = "swift_expiration_worker";
const EVENT_SWIFT_EXPIRATION_WORKER_STATE: &str = "swift_expiration_worker_state";
const EVENT_SWIFT_EXPIRATION_OBJECT_TRACKING: &str = "swift_expiration_object_tracking";
const EVENT_SWIFT_EXPIRATION_ITERATION_SUMMARY: &str = "swift_expiration_iteration_summary";
const EVENT_SWIFT_EXPIRATION_DELETE_STATE: &str = "swift_expiration_delete_state";
const EVENT_SWIFT_EXPIRATION_SCAN_STATE: &str = "swift_expiration_scan_state";
const SWIFT_DELETE_AT_METADATA: &str = "x-delete-at";
const SWIFT_VERSIONS_LOCATION_TAG: &str = "swift-versions-location";
const MAX_DISCOVERY_BUCKETS: usize = 1024;
const MAX_DISCOVERY_OBJECTS: usize = 10_000;
const MAX_DISCOVERY_PAGES: usize = 1024;
const DISCOVERY_PAGE_SIZE: i32 = 1000;

struct RuntimeExpirationOwner {
    watcher: Option<JoinHandle<()>>,
}

impl Drop for RuntimeExpirationOwner {
    fn drop(&mut self) {
        if let Some(watcher) = self.watcher.take() {
            watcher.abort();
        }
    }
}

struct RuntimeExpirationWorker {
    owners: HashMap<u64, RuntimeExpirationOwner>,
    generation: u64,
    cancel: CancellationToken,
    completion: watch::Receiver<bool>,
}

struct GlobalExpirationWorker {
    worker: Arc<ExpirationWorker>,
    runtime_workers: std::sync::Mutex<HashMap<tokio::runtime::Id, RuntimeExpirationWorker>>,
    next_generation: AtomicU64,
    next_owner: AtomicU64,
}

static GLOBAL_EXPIRATION_WORKER: OnceLock<Arc<GlobalExpirationWorker>> = OnceLock::new();

fn global_expiration_worker_state() -> Arc<GlobalExpirationWorker> {
    Arc::clone(GLOBAL_EXPIRATION_WORKER.get_or_init(|| {
        Arc::new(GlobalExpirationWorker {
            worker: Arc::new(ExpirationWorker::new(ExpirationWorkerConfig::default())),
            runtime_workers: std::sync::Mutex::new(HashMap::new()),
            next_generation: AtomicU64::new(0),
            next_owner: AtomicU64::new(0),
        })
    }))
}

fn global_expiration_worker() -> Arc<ExpirationWorker> {
    Arc::clone(&global_expiration_worker_state().worker)
}

fn remove_runtime_owner(entry: &mut RuntimeExpirationWorker, owner_id: u64, abort_watcher: bool) -> bool {
    let Some(mut owner) = entry.owners.remove(&owner_id) else {
        return false;
    };
    if let Some(watcher) = owner.watcher.take()
        && abort_watcher
    {
        watcher.abort();
    }
    true
}

fn worker_completion_finished(completion: &watch::Receiver<bool>) -> bool {
    *completion.borrow() || completion.has_changed().is_err()
}

async fn wait_for_worker_completion(mut completion: watch::Receiver<bool>) {
    let _ = completion.wait_for(|done| *done).await;
}

fn spawn_owner_cancellation_watcher(
    global: Arc<GlobalExpirationWorker>,
    runtime_id: tokio::runtime::Id,
    generation: u64,
    owner_id: u64,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        shutdown.cancelled().await;
        remove_cancelled_owner(global, runtime_id, generation, owner_id);
    })
}

fn remove_cancelled_owner(global: Arc<GlobalExpirationWorker>, runtime_id: tokio::runtime::Id, generation: u64, owner_id: u64) {
    let mut workers = global.runtime_workers.lock().unwrap_or_else(|error| error.into_inner());
    let Some(entry) = workers.get_mut(&runtime_id) else {
        return;
    };
    if entry.generation != generation {
        return;
    }
    if !remove_runtime_owner(entry, owner_id, false) || !entry.owners.is_empty() {
        return;
    }
    // Cancel under the registry lock so a concurrent start cannot attach to
    // this emptying entry before observing the cancellation.
    entry.cancel.cancel();
}

/// Per-runtime ownership handle for the process-wide Swift expiration worker.
///
/// Each runtime owns its own worker task. Dropping a handle releases only that
/// owner's reference and cancels the shared task when no live owner remains;
/// runtime teardown also removes the entry through the task's RAII cleanup guard.
pub struct GlobalExpirationWorkerHandle {
    runtime_id: tokio::runtime::Id,
    generation: u64,
    owner_id: u64,
    active: bool,
}

impl GlobalExpirationWorkerHandle {
    fn inactive(runtime_id: tokio::runtime::Id) -> Self {
        Self {
            runtime_id,
            generation: 0,
            owner_id: 0,
            active: false,
        }
    }

    /// Release this owner's reference and join the runtime's worker only when
    /// this was the last active owner.
    pub async fn stop(mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let completion = {
            let Some(global) = GLOBAL_EXPIRATION_WORKER.get() else {
                return;
            };
            let mut workers = global.runtime_workers.lock().unwrap_or_else(|error| error.into_inner());
            let Some(entry) = workers.get_mut(&self.runtime_id) else {
                return;
            };
            if entry.generation != self.generation {
                return;
            }
            remove_runtime_owner(entry, self.owner_id, true);
            if !entry.owners.is_empty() {
                return;
            }
            entry.cancel.cancel();
            Some(entry.completion.clone())
        };
        if let Some(completion) = completion {
            wait_for_worker_completion(completion).await;
        }
    }
}

impl Drop for GlobalExpirationWorkerHandle {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let Some(global) = GLOBAL_EXPIRATION_WORKER.get() else {
            return;
        };
        let mut workers = global.runtime_workers.lock().unwrap_or_else(|error| error.into_inner());
        let Some(entry) = workers.get_mut(&self.runtime_id) else {
            return;
        };
        if entry.generation != self.generation {
            return;
        }
        remove_runtime_owner(entry, self.owner_id, true);
        if entry.owners.is_empty() {
            // Never remove an unfinished entry from Drop; the worker's cleanup
            // guard removes it after the task has drained and exited.
            entry.cancel.cancel();
        }
    }
}

/// Cleans the per-runtime registry slot when its task exits or its runtime
/// drops without an explicit stop, then wakes every completion waiter.
struct RuntimeExpirationWorkerCleanup {
    runtime_id: tokio::runtime::Id,
    generation: u64,
    done: Option<watch::Sender<bool>>,
}

impl Drop for RuntimeExpirationWorkerCleanup {
    fn drop(&mut self) {
        if let Some(global) = GLOBAL_EXPIRATION_WORKER.get() {
            let mut workers = global.runtime_workers.lock().unwrap_or_else(|error| error.into_inner());
            if workers
                .get(&self.runtime_id)
                .is_some_and(|entry| entry.generation == self.generation)
            {
                workers.remove(&self.runtime_id);
            }
        }
        if let Some(done) = self.done.take() {
            let _ = done.send(true);
        }
    }
}

struct PendingRuntimeExpirationWorker {
    runtime_id: tokio::runtime::Id,
    generation: u64,
    cancel: CancellationToken,
    done: watch::Sender<bool>,
}

fn register_runtime_expiration_worker(
    global: &Arc<GlobalExpirationWorker>,
    runtime_id: tokio::runtime::Id,
    shutdown: &CancellationToken,
    workers: &mut HashMap<tokio::runtime::Id, RuntimeExpirationWorker>,
) -> (GlobalExpirationWorkerHandle, PendingRuntimeExpirationWorker) {
    let generation = global.next_generation.fetch_add(1, Ordering::Relaxed).saturating_add(1);
    let owner_id = global.next_owner.fetch_add(1, Ordering::Relaxed).saturating_add(1);
    // The shared worker has an independent cancellation token; owner shutdown
    // tokens are watched per owner and only cancel this token when no owners remain.
    let cancel = CancellationToken::new();
    let (done_tx, done_rx) = watch::channel(false);
    let watcher = spawn_owner_cancellation_watcher(Arc::clone(global), runtime_id, generation, owner_id, shutdown.child_token());
    workers.insert(
        runtime_id,
        RuntimeExpirationWorker {
            owners: HashMap::from([(owner_id, RuntimeExpirationOwner { watcher: Some(watcher) })]),
            generation,
            cancel: cancel.clone(),
            completion: done_rx,
        },
    );
    (
        GlobalExpirationWorkerHandle {
            runtime_id,
            generation,
            owner_id,
            active: true,
        },
        PendingRuntimeExpirationWorker {
            runtime_id,
            generation,
            cancel,
            done: done_tx,
        },
    )
}

fn spawn_runtime_expiration_worker(global: &Arc<GlobalExpirationWorker>, pending: PendingRuntimeExpirationWorker) {
    let PendingRuntimeExpirationWorker {
        runtime_id,
        generation,
        cancel,
        done,
    } = pending;
    let cleanup = RuntimeExpirationWorkerCleanup {
        runtime_id,
        generation,
        done: Some(done),
    };
    let worker = Arc::clone(&global.worker);
    // Spawn only after the runtime registry lock is released: on a closing
    // runtime, spawn drops the future synchronously and the cleanup guard
    // re-locks the registry.
    drop(tokio::spawn(async move {
        let _cleanup = cleanup;
        ExpirationWorker::run_loop(
            worker.config.clone(),
            Arc::clone(&worker.priority_queue),
            Arc::clone(&worker.tracked),
            Arc::clone(&worker.metrics),
            Arc::clone(&worker.discovery_cursor),
            cancel,
        )
        .await;
    }));
}

enum GlobalWorkerStartAction {
    Attach(GlobalExpirationWorkerHandle),
    Create(GlobalExpirationWorkerHandle, PendingRuntimeExpirationWorker),
    Wait(watch::Receiver<bool>),
}

/// Start this runtime's process-wide Swift expiration worker without waiting
/// for an expiration-bearing write. Server startup uses this to discover
/// objects that already carry `X-Delete-At` after a restart or from another
/// node.
///
/// The returned RAII handle owns one reference for this runtime. Dropping a
/// runtime tears down its task and clears the registry slot even if the handle
/// was never stopped, and runtimes do not share a task handle. Each owner's
/// `shutdown` token cancels only that owner; the shared worker is cancelled
/// once all active owners have stopped, dropped, or been cancelled.
pub async fn start_global_expiration_worker(shutdown: CancellationToken) -> GlobalExpirationWorkerHandle {
    let runtime_id = tokio::runtime::Handle::current().id();
    if shutdown.is_cancelled() {
        return GlobalExpirationWorkerHandle::inactive(runtime_id);
    }
    let global = global_expiration_worker_state();
    loop {
        if shutdown.is_cancelled() {
            return GlobalExpirationWorkerHandle::inactive(runtime_id);
        }
        let action = {
            let mut workers = global.runtime_workers.lock().unwrap_or_else(|error| error.into_inner());
            let stale_entry = workers
                .get(&runtime_id)
                .is_some_and(|entry| worker_completion_finished(&entry.completion));
            if stale_entry {
                // A finished worker is stale even when it still has owners;
                // waiting for its already-completed completion signal would spin.
                workers.remove(&runtime_id);
                let (handle, pending) = register_runtime_expiration_worker(&global, runtime_id, &shutdown, &mut workers);
                GlobalWorkerStartAction::Create(handle, pending)
            } else if let Some(entry) = workers.get_mut(&runtime_id) {
                if !entry.cancel.is_cancelled() && !entry.owners.is_empty() {
                    let owner_id = global.next_owner.fetch_add(1, Ordering::Relaxed).saturating_add(1);
                    let generation = entry.generation;
                    let watcher = spawn_owner_cancellation_watcher(
                        Arc::clone(&global),
                        runtime_id,
                        generation,
                        owner_id,
                        shutdown.child_token(),
                    );
                    entry
                        .owners
                        .insert(owner_id, RuntimeExpirationOwner { watcher: Some(watcher) });
                    GlobalWorkerStartAction::Attach(GlobalExpirationWorkerHandle {
                        runtime_id,
                        generation,
                        owner_id,
                        active: true,
                    })
                } else {
                    // Cancel while holding the registry lock so no concurrent start
                    // can attach to an emptying entry before cancellation is visible.
                    entry.cancel.cancel();
                    GlobalWorkerStartAction::Wait(entry.completion.clone())
                }
            } else {
                let (handle, pending) = register_runtime_expiration_worker(&global, runtime_id, &shutdown, &mut workers);
                GlobalWorkerStartAction::Create(handle, pending)
            }
        };
        match action {
            GlobalWorkerStartAction::Attach(handle) => return handle,
            GlobalWorkerStartAction::Create(handle, pending) => {
                spawn_runtime_expiration_worker(&global, pending);
                let registered = {
                    let workers = global.runtime_workers.lock().unwrap_or_else(|error| error.into_inner());
                    workers.get(&runtime_id).is_some_and(|entry| {
                        entry.generation == handle.generation && !worker_completion_finished(&entry.completion)
                    })
                };
                if registered {
                    return handle;
                }
                return GlobalExpirationWorkerHandle::inactive(runtime_id);
            }
            GlobalWorkerStartAction::Wait(completion) => wait_for_worker_completion(completion).await,
        }
    }
}

/// Release a runtime's ownership handle, cancelling and joining its worker
/// when it was the last owner.
pub async fn stop_global_expiration_worker(handle: GlobalExpirationWorkerHandle) {
    handle.stop().await;
}

pub async fn track_object_expiration(account: &str, container: &str, object: &str, expires_at: u64) {
    global_expiration_worker()
        .track_object(account, container, object, expires_at)
        .await;
}

pub async fn untrack_object_expiration(account: &str, container: &str, object: &str) {
    if let Some(global) = GLOBAL_EXPIRATION_WORKER.get() {
        global.worker.untrack_object(account, container, object).await;
    }
}

#[cfg(test)]
fn global_worker_running_for_current_runtime() -> bool {
    let global = global_expiration_worker_state();
    let runtime_id = tokio::runtime::Handle::current().id();
    let workers = global.runtime_workers.lock().unwrap_or_else(|error| error.into_inner());
    workers.get(&runtime_id).is_some_and(|entry| {
        !entry.cancel.is_cancelled() && !entry.owners.is_empty() && !worker_completion_finished(&entry.completion)
    })
}

/// Canonical expiration identity shared by live write tracking and persisted
/// metadata discovery: the mapped Swift bucket plus its S3 object key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ExpirationIdentity {
    bucket: String,
    object_key: String,
}

impl ExpirationIdentity {
    fn new(bucket: impl Into<String>, object_key: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            object_key: object_key.into(),
        }
    }

    fn canonical_path(&self) -> String {
        format!("{}/{}", self.bucket, self.object_key)
    }
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
struct ExpiringObjectSnapshot {
    metadata: HashMap<String, String>,
    etag: String,
    version_id: Option<Uuid>,
    data_dir: Option<Uuid>,
    mod_time: Option<OffsetDateTime>,
}

/// Incremental discovery progress kept between worker iterations. The cursor
/// is in-memory worker state: it survives ticks, not process restarts, so each
/// discovery pass resumes where the previous bounded pass stopped instead of
/// rescanning the same first page forever.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct DiscoveryCursor {
    next_bucket: Option<String>,
    continuation_token: Option<String>,
}

#[async_trait::async_trait]
trait ExpirationObjectBackend: Send + Sync {
    async fn expiring_objects(
        &self,
        cursor: &mut DiscoveryCursor,
        cancel: &CancellationToken,
    ) -> SwiftResult<Vec<ExpirationCandidate>>;

    async fn object_metadata(&self, bucket: &str, object_key: &str) -> SwiftResult<Option<ExpiringObjectSnapshot>>;

    async fn delete_object(&self, bucket: &str, object_key: &str, target: &SwiftExpirationTarget) -> SwiftResult<bool>;
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct ExpirationCandidate {
    bucket: String,
    object_key: String,
    expires_at: u64,
}

#[derive(Debug, Default)]
struct SwiftStorageExpirationBackend;

fn swift_container_from_bucket(bucket: &str) -> Option<&str> {
    let (prefix, container) = bucket.split_once('-')?;
    let is_tenant_hash = prefix.len() == 16
        && prefix
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    (is_tenant_hash && !container.is_empty()).then_some(container)
}

fn swift_archive_bucket_name(bucket: &str, archive_container: &str) -> Option<String> {
    let (prefix, _) = bucket.split_once('-')?;
    (!archive_container.is_empty()).then(|| format!("{prefix}-{archive_container}"))
}

fn discovery_cancelled_error() -> SwiftError {
    SwiftError::ServiceUnavailable("Expiration discovery cancelled".to_string())
}

impl SwiftStorageExpirationBackend {
    async fn list_discovered_candidates(
        &self,
        cursor: &mut DiscoveryCursor,
        cancel: &CancellationToken,
    ) -> SwiftResult<(Vec<ExpirationCandidate>, usize, usize, usize, usize, usize, usize)> {
        if cancel.is_cancelled() {
            return Err(discovery_cancelled_error());
        }
        let Some(store) = resolve_swift_object_store_handle() else {
            return Err(SwiftError::InternalServerError("Storage layer not initialized".to_string()));
        };

        let bucket_opts = BucketOptions::default();
        let listed_buckets = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(discovery_cancelled_error()),
            result = store.list_bucket(&bucket_opts) => {
                result.map_err(|err| storage_error("Expiration discovery bucket listing", err))?
            }
        };
        if cancel.is_cancelled() {
            return Err(discovery_cancelled_error());
        }
        let total_buckets = listed_buckets.len();

        // Filter to Swift containers before ordering and applying the bound:
        // non-Swift buckets must not consume the per-scan bucket budget.
        let mut swift_buckets: Vec<_> = listed_buckets
            .into_iter()
            .filter(|bucket| swift_container_from_bucket(&bucket.name).is_some())
            .collect();
        swift_buckets.sort_by(|left, right| left.name.cmp(&right.name));
        let mut archive_buckets = HashSet::new();
        let mut unresolved_prefixes = HashSet::new();
        for bucket_info in &swift_buckets {
            let tagging = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(discovery_cancelled_error()),
                result = get_authoritative_swift_bucket_tagging(&bucket_info.name) => result,
            };
            let tagging = match tagging {
                Ok(tagging) => tagging,
                Err(err) => {
                    if let Some((prefix, _)) = bucket_info.name.split_once('-') {
                        unresolved_prefixes.insert(prefix.to_string());
                    }
                    warn!(
                        event = EVENT_SWIFT_EXPIRATION_SCAN_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                        result = "tagging_unresolved",
                        bucket = %bucket_info.name,
                        error = %err,
                        "swift expiration discovery skipped tenant prefix with unresolved bucket tagging"
                    );
                    continue;
                }
            };
            let Some(tagging) = tagging else {
                continue;
            };
            for tag in &tagging.tag_set {
                if tag.key.as_deref() == Some(SWIFT_VERSIONS_LOCATION_TAG)
                    && let Some(archive_container) = tag.value.as_deref().filter(|value| !value.is_empty())
                    && let Some(archive_bucket) = swift_archive_bucket_name(&bucket_info.name, archive_container)
                {
                    archive_buckets.insert(archive_bucket);
                }
            }
        }
        if !archive_buckets.is_empty() || !unresolved_prefixes.is_empty() {
            // Archived versions inherit object metadata including x-delete-at;
            // they are version history, not live containers to expire. A bucket
            // whose tagging cannot be authoritatively resolved skips its whole
            // tenant prefix for this pass instead of risking an archive scan.
            swift_buckets.retain(|bucket| {
                !archive_buckets.contains(&bucket.name)
                    && bucket
                        .name
                        .split_once('-')
                        .is_none_or(|(prefix, _)| !unresolved_prefixes.contains(prefix))
            });
        }
        let swift_bucket_count = swift_buckets.len();

        if swift_buckets.is_empty() {
            *cursor = DiscoveryCursor::default();
            return Ok((Vec::new(), total_buckets, 0, 0, 0, 0, 0));
        }

        let exact_start = cursor
            .next_bucket
            .as_deref()
            .and_then(|name| swift_buckets.iter().position(|bucket| bucket.name == name));
        let (mut index, mut pending_token) = match (cursor.next_bucket.as_deref(), exact_start) {
            (Some(_), Some(index)) => (index, cursor.continuation_token.take()),
            (Some(name), None) => (
                swift_buckets
                    .iter()
                    .position(|bucket| bucket.name.as_str() > name)
                    .unwrap_or(0),
                None,
            ),
            (None, _) => (0, None),
        };

        let mut candidates = Vec::new();
        let mut scanned_objects = 0usize;
        let mut scanned_pages = 0usize;
        let mut visited_buckets = 0usize;
        let mut bucket_errors = 0usize;
        let mut next_cursor = DiscoveryCursor::default();

        while index < swift_buckets.len() {
            let bucket_info = &swift_buckets[index];
            if scanned_objects >= MAX_DISCOVERY_OBJECTS
                || scanned_pages >= MAX_DISCOVERY_PAGES
                || visited_buckets >= MAX_DISCOVERY_BUCKETS
            {
                next_cursor = DiscoveryCursor {
                    next_bucket: Some(bucket_info.name.clone()),
                    continuation_token: pending_token.take(),
                };
                break;
            }

            visited_buckets += 1;
            let mut continuation_token = pending_token.take();
            let mut seen_tokens = HashSet::new();
            if let Some(token) = continuation_token.as_ref() {
                seen_tokens.insert(token.clone());
            }
            let mut stopped_mid_bucket = false;

            loop {
                if cancel.is_cancelled() {
                    return Err(discovery_cancelled_error());
                }
                if scanned_objects >= MAX_DISCOVERY_OBJECTS || scanned_pages >= MAX_DISCOVERY_PAGES {
                    next_cursor = DiscoveryCursor {
                        next_bucket: Some(bucket_info.name.clone()),
                        continuation_token: continuation_token.clone(),
                    };
                    stopped_mid_bucket = true;
                    break;
                }
                let page_result = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(discovery_cancelled_error()),
                    result = Arc::clone(&store).list_objects_v2(
                        &bucket_info.name,
                        "",
                        continuation_token.clone(),
                        None,
                        DISCOVERY_PAGE_SIZE,
                        false,
                        None,
                        false,
                    ) => result,
                };
                let page = match page_result {
                    Ok(page) => page,
                    Err(err) => {
                        // A single deleted or unhealthy bucket must not abort
                        // discovery for every other Swift container.
                        warn!(
                            event = EVENT_SWIFT_EXPIRATION_SCAN_STATE,
                            component = LOG_COMPONENT_PROTOCOLS,
                            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                            result = "bucket_list_failed",
                            bucket = %bucket_info.name,
                            error = %err,
                            "swift expiration discovery skipped bucket"
                        );
                        bucket_errors += 1;
                        break;
                    }
                };
                scanned_pages += 1;
                // Count each page against the object budget, including empty
                // truncated pages produced by delete-marker runs, so they cannot
                // bypass MAX_DISCOVERY_OBJECTS.
                scanned_objects = scanned_objects.saturating_add(page.objects.len().max(1));

                for object_info in page.objects {
                    if !object_info.delete_marker
                        && let Some(expires_at) = object_info
                            .user_defined
                            .get(SWIFT_DELETE_AT_METADATA)
                            .and_then(|value| value.parse::<u64>().ok())
                    {
                        candidates.push(ExpirationCandidate {
                            bucket: bucket_info.name.clone(),
                            object_key: object_info.name.clone(),
                            expires_at,
                        });
                    }
                }

                if !page.is_truncated {
                    break;
                }
                let Some(next_token) = page.next_continuation_token.filter(|token| !token.is_empty()) else {
                    break;
                };
                if !seen_tokens.insert(next_token.clone()) {
                    warn!(
                        event = EVENT_SWIFT_EXPIRATION_SCAN_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                        result = "repeated_continuation_token",
                        bucket = %bucket_info.name,
                        "swift expiration discovery stopped repeated bucket page"
                    );
                    break;
                }
                continuation_token = Some(next_token);
            }

            if stopped_mid_bucket {
                break;
            }

            index += 1;
        }

        *cursor = next_cursor;
        Ok((
            candidates,
            total_buckets,
            swift_bucket_count,
            visited_buckets,
            scanned_objects,
            scanned_pages,
            bucket_errors,
        ))
    }
}

#[async_trait::async_trait]
impl ExpirationObjectBackend for SwiftStorageExpirationBackend {
    async fn expiring_objects(
        &self,
        cursor: &mut DiscoveryCursor,
        cancel: &CancellationToken,
    ) -> SwiftResult<Vec<ExpirationCandidate>> {
        let (candidates, total_buckets, swift_buckets, scanned_buckets, scanned_objects, scanned_pages, bucket_errors) =
            self.list_discovered_candidates(cursor, cancel).await?;

        info!(
            event = EVENT_SWIFT_EXPIRATION_SCAN_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            result = "discovery_completed",
            total_buckets,
            swift_buckets,
            scanned_buckets,
            scanned_objects,
            scanned_pages,
            candidates = candidates.len(),
            bucket_errors,
            bucket_limit = MAX_DISCOVERY_BUCKETS,
            object_limit = MAX_DISCOVERY_OBJECTS,
            page_limit = MAX_DISCOVERY_PAGES,
            resume_bucket = cursor.next_bucket.as_deref().unwrap_or(""),
            has_continuation_token = cursor.continuation_token.is_some(),
            "swift expiration discovery scan completed"
        );

        Ok(candidates)
    }

    async fn object_metadata(&self, bucket: &str, object_key: &str) -> SwiftResult<Option<ExpiringObjectSnapshot>> {
        let Some(store) = resolve_swift_object_store_handle() else {
            return Err(SwiftError::InternalServerError("Storage layer not initialized".to_string()));
        };

        let opts = SwiftObjectOptions::default();
        match store.get_object_info(bucket, object_key, &opts).await {
            Ok(info) if info.delete_marker => Ok(None),
            Ok(info) => Ok(Some(ExpiringObjectSnapshot {
                metadata: info.user_defined.as_ref().clone(),
                etag: info.etag.clone().unwrap_or_default(),
                version_id: info.version_id.filter(|version_id| !version_id.is_nil()),
                data_dir: info.data_dir,
                mod_time: info.mod_time,
            })),
            Err(err) if storage_error_is_not_found(&err) => Ok(None),
            Err(err) => Err(storage_error("Object expiration metadata retrieval", err)),
        }
    }

    async fn delete_object(&self, bucket: &str, object_key: &str, target: &SwiftExpirationTarget) -> SwiftResult<bool> {
        let Some(store) = resolve_swift_object_store_handle() else {
            return Err(SwiftError::InternalServerError("Storage layer not initialized".to_string()));
        };

        // Compare-and-delete under the storage write lock: the observed
        // generation and current x-delete-at are rechecked after the write lock
        // is acquired so same-ETag overwrites and metadata updates invalidate
        // stale expiration deletions instead of deleting the renewed object.
        let expected_etag = target.etag().unwrap_or_default();
        let target_version_id = target.version_id();
        let opts = SwiftObjectOptions {
            http_preconditions: (!expected_etag.is_empty()).then(|| HTTPPreconditions {
                if_match: Some(expected_etag.to_string()),
                ..Default::default()
            }),
            swift_expiration_target: Some(Arc::new(target.clone())),
            versioned: target_version_id.is_some(),
            version_id: target_version_id.map(|version_id| version_id.to_string()),
            ..Default::default()
        };

        match store.delete_object(bucket, object_key, opts).await {
            Ok(deleted_info) => {
                let deleted_size = u64::try_from(deleted_info.get_actual_size().unwrap_or(deleted_info.size)).unwrap_or(0);
                record_swift_bucket_object_delete_memory(bucket, deleted_size, !deleted_info.delete_marker).await;
                Ok(true)
            }
            Err(err)
                if matches!(&err, SwiftStorageError::PreconditionFailed | SwiftStorageError::NotModified)
                    || storage_error_is_not_found(&err) =>
            {
                debug!(
                    event = EVENT_SWIFT_EXPIRATION_DELETE_STATE,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                    result = "not_deleted",
                    reason = "precondition_or_missing",
                    bucket = %bucket,
                    object_key = %object_key,
                    expected_etag = %expected_etag,
                    expected_expires_at = target.expires_at(),
                    error = %err,
                    "swift expiration delete skipped changed or missing object"
                );
                Ok(false)
            }
            Err(err) => Err(storage_error("Object expiration deletion", err)),
        }
    }
}

fn swift_storage_location(account: &str, container: &str, object: &str) -> SwiftResult<(String, String)> {
    let project_id = account
        .strip_prefix("AUTH_")
        .ok_or_else(|| SwiftError::Unauthorized("Invalid account format".to_string()))?;
    let object_key = ObjectKeyMapper::swift_to_s3_key(object)?;
    let bucket = ContainerMapper::default().swift_to_s3_bucket(container, project_id);
    Ok((bucket, object_key))
}

fn storage_error_is_not_found(err: &SwiftStorageError) -> bool {
    is_swift_object_not_found(err) || is_swift_version_not_found(err)
}

fn storage_error<E: std::fmt::Display>(operation: &str, error: E) -> SwiftError {
    error!(
        event = EVENT_SWIFT_EXPIRATION_DELETE_STATE,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
        operation = %operation,
        error = %error,
        result = "failed",
        "swift expiration delete state changed"
    );
    SwiftError::InternalServerError(format!("{operation} operation failed"))
}

/// Configuration for expiration worker
#[derive(Debug, Clone)]
pub struct ExpirationWorkerConfig {
    /// Scan interval in seconds (default: 300 = 5 minutes)
    pub scan_interval_secs: u64,

    /// Batch size for processing objects (default: 100)
    pub batch_size: usize,

    /// Maximum number of distributed workers (default: 1)
    pub max_workers: u32,

    /// This worker's ID (0 to max_workers-1)
    pub worker_id: u32,
}

impl Default for ExpirationWorkerConfig {
    fn default() -> Self {
        Self {
            scan_interval_secs: 300, // 5 minutes
            batch_size: 100,
            max_workers: 1,
            worker_id: 0,
        }
    }
}

/// Object expiration entry in priority queue
#[derive(Debug, Clone, Eq, PartialEq)]
struct ExpirationEntry {
    /// Unix timestamp when object expires
    expires_at: u64,

    /// Canonical bucket + S3 object key identity
    identity: ExpirationIdentity,
}

impl Ord for ExpirationEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Min-heap: earliest expiration first
        self.expires_at
            .cmp(&other.expires_at)
            .then_with(|| self.identity.bucket.cmp(&other.identity.bucket))
            .then_with(|| self.identity.object_key.cmp(&other.identity.object_key))
    }
}

impl PartialOrd for ExpirationEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Metrics for expiration worker
#[derive(Debug, Clone, Default)]
pub struct ExpirationMetrics {
    /// Total objects scanned
    pub objects_scanned: u64,

    /// Total objects deleted
    pub objects_deleted: u64,

    /// Total scan iterations
    pub scan_iterations: u64,

    /// Last scan duration in milliseconds
    pub last_scan_duration_ms: u64,

    /// Objects currently in priority queue
    pub queue_size: usize,

    /// Errors encountered
    pub error_count: u64,
}

struct WorkerTask {
    cancel: CancellationToken,
    handle: JoinHandle<()>,
}

/// Background worker for object expiration cleanup
pub struct ExpirationWorker {
    config: ExpirationWorkerConfig,
    priority_queue: Arc<RwLock<BinaryHeap<Reverse<ExpirationEntry>>>>,
    tracked: Arc<RwLock<HashMap<ExpirationIdentity, u64>>>,
    metrics: Arc<RwLock<ExpirationMetrics>>,
    discovery_cursor: Arc<Mutex<DiscoveryCursor>>,
    task: Mutex<Option<WorkerTask>>,
}

impl ExpirationWorker {
    /// Create new expiration worker
    pub fn new(config: ExpirationWorkerConfig) -> Self {
        Self {
            config,
            priority_queue: Arc::new(RwLock::new(BinaryHeap::new())),
            tracked: Arc::new(RwLock::new(HashMap::new())),
            metrics: Arc::new(RwLock::new(ExpirationMetrics::default())),
            discovery_cursor: Arc::new(Mutex::new(DiscoveryCursor::default())),
            task: Mutex::new(None),
        }
    }

    /// Start the background worker
    ///
    /// This spawns a tokio task that runs the cleanup loop. A finished or
    /// runtime-aborted task handle is replaced; a live loop is never duplicated.
    pub async fn start(&self) {
        let mut task_slot = self.task.lock().await;
        if let Some(existing) = task_slot.as_ref() {
            if !existing.handle.is_finished() {
                warn!(
                    event = EVENT_SWIFT_EXPIRATION_WORKER_STATE,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                    result = "already_running",
                    worker_id = self.config.worker_id,
                    max_workers = self.config.max_workers,
                    "swift expiration worker state changed"
                );
                return;
            }
            // The previous runtime dropped the task or the loop exited. Clear
            // the stale handle so a new runtime can start a fresh loop.
            if let Some(stale) = task_slot.take() {
                stale.cancel.cancel();
                let _ = stale.handle.await;
            }
        }

        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let config = self.config.clone();
        let priority_queue = Arc::clone(&self.priority_queue);
        let tracked = Arc::clone(&self.tracked);
        let metrics = Arc::clone(&self.metrics);
        let discovery_cursor = Arc::clone(&self.discovery_cursor);

        let handle = tokio::spawn(Self::run_loop(config, priority_queue, tracked, metrics, discovery_cursor, task_cancel));

        *task_slot = Some(WorkerTask { cancel, handle });
        info!(
            event = EVENT_SWIFT_EXPIRATION_WORKER_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "started",
            scan_interval_secs = self.config.scan_interval_secs,
            worker_id = self.config.worker_id,
            max_workers = self.config.max_workers,
            "swift expiration worker state changed"
        );
    }

    async fn run_loop(
        config: ExpirationWorkerConfig,
        priority_queue: Arc<RwLock<BinaryHeap<Reverse<ExpirationEntry>>>>,
        tracked: Arc<RwLock<HashMap<ExpirationIdentity, u64>>>,
        metrics: Arc<RwLock<ExpirationMetrics>>,
        discovery_cursor: Arc<Mutex<DiscoveryCursor>>,
        cancel: CancellationToken,
    ) {
        let mut ticker = interval(Duration::from_secs(config.scan_interval_secs));

        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = ticker.tick() => {}
            }

            if cancel.is_cancelled() {
                break;
            }

            if let Err(e) =
                Self::cleanup_iteration(&config, &priority_queue, &tracked, &metrics, &discovery_cursor, &cancel).await
            {
                error!(
                    event = EVENT_SWIFT_EXPIRATION_ITERATION_SUMMARY,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                    result = "error",
                    worker_id = config.worker_id,
                    error = %e,
                    "swift expiration iteration summary"
                );
                metrics.write().await.error_count += 1;
            }
        }

        info!(
            event = EVENT_SWIFT_EXPIRATION_WORKER_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "stopped",
            worker_id = config.worker_id,
            "swift expiration worker state changed"
        );
    }

    pub async fn ensure_started(&self) {
        let running = self.task.lock().await.as_ref().is_some_and(|task| !task.handle.is_finished());
        if !running {
            self.start().await;
        }
    }

    /// Stop the background worker, cancelling and joining its task
    pub async fn stop(&self) {
        let mut task_slot = self.task.lock().await;
        let Some(task) = task_slot.take() else {
            return;
        };
        info!(
            event = EVENT_SWIFT_EXPIRATION_WORKER_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "stopping",
            worker_id = self.config.worker_id,
            "swift expiration worker state changed"
        );
        task.cancel.cancel();
        if let Err(err) = task.handle.await
            && !err.is_cancelled()
        {
            warn!(
                event = EVENT_SWIFT_EXPIRATION_WORKER_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                result = "join_failed",
                worker_id = self.config.worker_id,
                error = %err,
                "swift expiration worker state changed"
            );
        }
    }

    #[cfg(test)]
    async fn is_running(&self) -> bool {
        self.task.lock().await.as_ref().is_some_and(|task| !task.handle.is_finished())
    }

    /// Get current metrics
    pub async fn get_metrics(&self) -> ExpirationMetrics {
        self.metrics.read().await.clone()
    }

    /// Add object to expiration tracking
    ///
    /// Called when an object with X-Delete-At is created or updated
    pub async fn track_object(&self, account: &str, container: &str, object: &str, expires_at: u64) {
        let (bucket, object_key) = match swift_storage_location(account, container, object) {
            Ok(location) => location,
            Err(err) => {
                warn!(
                    event = EVENT_SWIFT_EXPIRATION_OBJECT_TRACKING,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                    result = "invalid_location",
                    account = %account,
                    container = %container,
                    object = %object,
                    error = %err,
                    "swift expiration object tracking skipped invalid location"
                );
                return;
            }
        };
        let identity = ExpirationIdentity::new(bucket, object_key);
        self.enqueue_identity(&identity, expires_at).await;
    }

    async fn enqueue_identity(&self, identity: &ExpirationIdentity, expires_at: u64) -> bool {
        Self::enqueue_object(&self.config, &self.priority_queue, &self.tracked, identity, expires_at).await
    }

    async fn enqueue_object(
        config: &ExpirationWorkerConfig,
        priority_queue: &Arc<RwLock<BinaryHeap<Reverse<ExpirationEntry>>>>,
        tracked: &Arc<RwLock<HashMap<ExpirationIdentity, u64>>>,
        identity: &ExpirationIdentity,
        expires_at: u64,
    ) -> bool {
        let path = identity.canonical_path();

        // Check if this worker should handle this object (distributed hashing)
        if !Self::should_handle_object_for(config, &path) {
            debug!(
                event = EVENT_SWIFT_EXPIRATION_OBJECT_TRACKING,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                state = "skipped",
                reason = "assigned_to_other_worker",
                path = %path,
                worker_id = config.worker_id,
                max_workers = config.max_workers,
                "swift expiration object tracking changed"
            );
            return false;
        }

        let mut tracked_guard = tracked.write().await;
        if tracked_guard.get(identity) == Some(&expires_at) {
            debug!(
                event = EVENT_SWIFT_EXPIRATION_OBJECT_TRACKING,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                state = "skipped",
                reason = "already_tracked",
                path = %path,
                expires_at,
                worker_id = config.worker_id,
                "swift expiration object tracking changed"
            );
            return false;
        }
        tracked_guard.insert(identity.clone(), expires_at);
        drop(tracked_guard);

        let entry = ExpirationEntry {
            expires_at,
            identity: identity.clone(),
        };

        let mut queue = priority_queue.write().await;
        queue.push(Reverse(entry));
        drop(queue);

        debug!(
            event = EVENT_SWIFT_EXPIRATION_OBJECT_TRACKING,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "tracked",
            path = %path,
            expires_at,
            worker_id = config.worker_id,
            "swift expiration object tracking changed"
        );
        true
    }

    /// Remove object from expiration tracking
    ///
    /// Called when an object is deleted or expiration is removed
    pub async fn untrack_object(&self, account: &str, container: &str, object: &str) {
        let (bucket, object_key) = match swift_storage_location(account, container, object) {
            Ok(location) => location,
            Err(err) => {
                warn!(
                    event = EVENT_SWIFT_EXPIRATION_OBJECT_TRACKING,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                    state = "untrack_skipped",
                    account = %account,
                    container = %container,
                    object = %object,
                    error = %err,
                    "swift expiration object untracking skipped invalid location"
                );
                return;
            }
        };
        let identity = ExpirationIdentity::new(bucket, object_key);
        self.tracked.write().await.remove(&identity);
        let path = identity.canonical_path();

        // Note: We can't efficiently remove from BinaryHeap, so we rely on
        // the cleanup iteration to skip objects whose tracked state changed.
        debug!(
            event = EVENT_SWIFT_EXPIRATION_OBJECT_TRACKING,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "untracked",
            path = %path,
            worker_id = self.config.worker_id,
            "swift expiration object tracking changed"
        );
    }

    /// Check if this worker should handle the given object (consistent hashing)
    #[cfg(test)]
    fn should_handle_object(&self, path: &str) -> bool {
        Self::should_handle_object_for(&self.config, path)
    }

    fn should_handle_object_for(config: &ExpirationWorkerConfig, path: &str) -> bool {
        if config.max_workers == 1 {
            return true; // Single worker handles everything
        }

        // Hash the path and mod by max_workers
        let hash = Self::hash_path(path);
        let assigned_worker = (hash % config.max_workers as u64) as u32;

        assigned_worker == config.worker_id
    }

    /// Simple hash function for consistent hashing
    fn hash_path(path: &str) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        path.hash(&mut hasher);
        hasher.finish()
    }

    /// Run one cleanup iteration
    async fn cleanup_iteration(
        config: &ExpirationWorkerConfig,
        priority_queue: &Arc<RwLock<BinaryHeap<Reverse<ExpirationEntry>>>>,
        tracked: &Arc<RwLock<HashMap<ExpirationIdentity, u64>>>,
        metrics: &Arc<RwLock<ExpirationMetrics>>,
        discovery_cursor: &Arc<Mutex<DiscoveryCursor>>,
        cancel: &CancellationToken,
    ) -> SwiftResult<()> {
        if cancel.is_cancelled() {
            return Ok(());
        }
        let start_time = tokio::time::Instant::now();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_secs());

        debug!(
            event = EVENT_SWIFT_EXPIRATION_ITERATION_SUMMARY,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "started",
            worker_id = config.worker_id,
            batch_size = config.batch_size,
            "swift expiration iteration summary"
        );

        let mut deleted_count = 0;
        let mut scanned_count = 0;

        if !cancel.is_cancelled() {
            // Discover persisted expirations that were set before a restart, by
            // another node, or outside this process's write path. Discovery is
            // bounded and resumable per scan and deduplicated against the
            // canonical tracked map.
            match Self::discover_from_backend(
                config,
                priority_queue,
                tracked,
                discovery_cursor,
                &SwiftStorageExpirationBackend,
                cancel,
            )
            .await
            {
                Ok(discovered) if discovered > 0 => {
                    debug!(
                        event = EVENT_SWIFT_EXPIRATION_SCAN_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                        state = "discovered",
                        worker_id = config.worker_id,
                        discovered,
                        "swift expiration scan state changed"
                    );
                }
                Ok(_) => {}
                Err(_) if cancel.is_cancelled() => {
                    debug!(
                        event = EVENT_SWIFT_EXPIRATION_SCAN_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                        result = "cancelled",
                        worker_id = config.worker_id,
                        "swift expiration scan state changed"
                    );
                    return Ok(());
                }
                Err(e) => {
                    error!(
                        event = EVENT_SWIFT_EXPIRATION_SCAN_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                        result = "error",
                        worker_id = config.worker_id,
                        error = %e,
                        "swift expiration scan state changed"
                    );
                    metrics.write().await.error_count += 1;
                }
            }
        }
        if cancel.is_cancelled() {
            return Ok(());
        }

        let mut batch = Vec::new();

        // Process expired objects from priority queue
        loop {
            if cancel.is_cancelled() {
                break;
            }
            // Check if we have a batch to process
            if batch.len() >= config.batch_size {
                break;
            }

            // Peek at next expired object
            let mut queue = priority_queue.write().await;

            if let Some(Reverse(entry)) = queue.peek() {
                if entry.expires_at > now {
                    // No more expired objects
                    break;
                }

                // Remove from queue and add to batch
                let entry = queue.pop().expect("operation should succeed").0;
                drop(queue); // Release lock

                // Skip stale heap entries whose tracked state was replaced or
                // explicitly untracked.
                if tracked.read().await.get(&entry.identity) != Some(&entry.expires_at) {
                    continue;
                }

                batch.push(entry);
            } else {
                // Queue is empty
                break;
            }
        }

        // Process batch; cancellation requeues the remaining entries while
        // their tracked state stays intact so a restarted loop picks them up.
        while let Some(entry) = batch.pop() {
            if cancel.is_cancelled() {
                let mut queue = priority_queue.write().await;
                queue.push(Reverse(entry));
                for remaining in batch.drain(..) {
                    queue.push(Reverse(remaining));
                }
                break;
            }

            scanned_count += 1;
            let path = entry.identity.canonical_path();

            match Self::delete_expired_object(&entry.identity.bucket, &entry.identity.object_key, entry.expires_at, cancel).await
            {
                Ok(true) => {
                    deleted_count += 1;
                    debug!(
                        event = EVENT_SWIFT_EXPIRATION_DELETE_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                        result = "deleted",
                        path = %path,
                        expires_at = entry.expires_at,
                        worker_id = config.worker_id,
                        "swift expiration delete state changed"
                    );
                }
                Ok(false) => {
                    debug!(
                        event = EVENT_SWIFT_EXPIRATION_DELETE_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                        result = "not_deleted",
                        reason = "missing_expiration_changed_or_precondition_failed",
                        path = %path,
                        expires_at = entry.expires_at,
                        worker_id = config.worker_id,
                        "swift expiration delete state changed"
                    );
                }
                Err(e) => {
                    error!(
                        event = EVENT_SWIFT_EXPIRATION_DELETE_STATE,
                        component = LOG_COMPONENT_PROTOCOLS,
                        subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                        result = "delete_failed",
                        path = %path,
                        expires_at = entry.expires_at,
                        worker_id = config.worker_id,
                        error = %e,
                        "swift expiration delete state changed"
                    );
                    metrics.write().await.error_count += 1;
                }
            }

            // Untrack after the attempt: a failed or precondition-skipped
            // deletion can be rediscovered on a later pass, while a successful
            // deletion is removed from live tracking too.
            let mut tracked_guard = tracked.write().await;
            if tracked_guard.get(&entry.identity) == Some(&entry.expires_at) {
                tracked_guard.remove(&entry.identity);
            }
        }

        // Update metrics using a monotonic clock so a wall-clock step cannot
        // panic the shared expiration worker.
        let duration = start_time.elapsed();
        let mut m = metrics.write().await;
        m.objects_scanned += scanned_count;
        m.objects_deleted += deleted_count;
        m.scan_iterations += 1;
        m.last_scan_duration_ms = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
        m.queue_size = priority_queue.read().await.len();

        info!(
            event = EVENT_SWIFT_EXPIRATION_ITERATION_SUMMARY,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "completed",
            worker_id = config.worker_id,
            scanned_count,
            deleted_count,
            duration_ms = m.last_scan_duration_ms,
            queue_size = m.queue_size,
            error_count = m.error_count,
            "swift expiration iteration summary"
        );

        Ok(())
    }

    /// Delete an expired object
    ///
    /// Returns:
    /// - Ok(true) if object was deleted
    /// - Ok(false) if object doesn't exist, expiration was removed, or the
    ///   conditional delete lost a race with a concurrent update
    /// - Err if deletion failed
    async fn delete_expired_object(
        bucket: &str,
        object_key: &str,
        expected_expires_at: u64,
        cancel: &CancellationToken,
    ) -> SwiftResult<bool> {
        Self::delete_expired_object_with_backend(&SwiftStorageExpirationBackend, bucket, object_key, expected_expires_at, cancel)
            .await
    }

    async fn delete_expired_object_with_backend<B>(
        backend: &B,
        bucket: &str,
        object_key: &str,
        expected_expires_at: u64,
        cancel: &CancellationToken,
    ) -> SwiftResult<bool>
    where
        B: ExpirationObjectBackend + ?Sized,
    {
        if cancel.is_cancelled() {
            return Ok(false);
        }
        debug!(
            event = EVENT_SWIFT_EXPIRATION_DELETE_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "delete_candidate",
            bucket = %bucket,
            object_key = %object_key,
            expires_at = expected_expires_at,
            "swift expiration delete state changed"
        );

        let Some(snapshot) = backend.object_metadata(bucket, object_key).await? else {
            return Ok(false);
        };
        if cancel.is_cancelled() {
            return Ok(false);
        }

        let Some(delete_at) = snapshot
            .metadata
            .get(SWIFT_DELETE_AT_METADATA)
            .and_then(|value| value.parse::<u64>().ok())
        else {
            return Ok(false);
        };

        if delete_at != expected_expires_at || !super::expiration::is_expired(delete_at) {
            return Ok(false);
        }

        // Conditional deletion requires an ETag identity. Without one, fail
        // closed rather than deleting an object that may have been replaced.
        if snapshot.etag.trim_matches('"').is_empty() {
            debug!(
                event = EVENT_SWIFT_EXPIRATION_DELETE_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
                result = "skipped",
                reason = "missing_etag_precondition",
                bucket = %bucket,
                object_key = %object_key,
                expires_at = expected_expires_at,
                "swift expiration delete state changed"
            );
            return Ok(false);
        }
        if cancel.is_cancelled() {
            return Ok(false);
        }

        let target = SwiftExpirationTarget::new(
            snapshot.version_id,
            snapshot.data_dir,
            snapshot.mod_time,
            Some(snapshot.etag),
            expected_expires_at,
        );
        backend.delete_object(bucket, object_key, &target).await
    }

    async fn discover_from_backend<B>(
        config: &ExpirationWorkerConfig,
        priority_queue: &Arc<RwLock<BinaryHeap<Reverse<ExpirationEntry>>>>,
        tracked: &Arc<RwLock<HashMap<ExpirationIdentity, u64>>>,
        discovery_cursor: &Arc<Mutex<DiscoveryCursor>>,
        backend: &B,
        cancel: &CancellationToken,
    ) -> SwiftResult<usize>
    where
        B: ExpirationObjectBackend + ?Sized,
    {
        let mut cursor = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(discovery_cancelled_error()),
            cursor = discovery_cursor.lock() => cursor,
        };
        if cancel.is_cancelled() {
            return Err(discovery_cancelled_error());
        }
        let candidates = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(discovery_cancelled_error()),
            result = backend.expiring_objects(&mut cursor, cancel) => result?,
        };
        let mut tracked_count = 0;
        for candidate in candidates {
            if cancel.is_cancelled() {
                return Err(discovery_cancelled_error());
            }
            let identity = ExpirationIdentity::new(candidate.bucket, candidate.object_key);
            if Self::enqueue_object(config, priority_queue, tracked, &identity, candidate.expires_at).await {
                tracked_count += 1;
            }
        }
        Ok(tracked_count)
    }

    /// Scan all objects and add those with expiration to tracking
    ///
    /// This is used for initial population or recovery after restart.
    /// In production, objects should be tracked incrementally via track_object().
    pub async fn scan_all_objects(&self) -> SwiftResult<()> {
        self.scan_all_objects_with_backend(&SwiftStorageExpirationBackend).await?;
        Ok(())
    }

    async fn scan_all_objects_with_backend<B>(&self, backend: &B) -> SwiftResult<usize>
    where
        B: ExpirationObjectBackend + ?Sized,
    {
        info!(
            event = EVENT_SWIFT_EXPIRATION_SCAN_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "started",
            worker_id = self.config.worker_id,
            max_workers = self.config.max_workers,
            "swift expiration scan state changed"
        );

        let cancel = CancellationToken::new();
        let tracked_count = Self::discover_from_backend(
            &self.config,
            &self.priority_queue,
            &self.tracked,
            &self.discovery_cursor,
            backend,
            &cancel,
        )
        .await?;

        let queue_size = self.priority_queue.read().await.len();
        self.metrics.write().await.queue_size = queue_size;

        info!(
            event = EVENT_SWIFT_EXPIRATION_SCAN_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_EXPIRATION,
            state = "completed",
            worker_id = self.config.worker_id,
            tracked_count,
            queue_size,
            "swift expiration scan state changed"
        );

        Ok(tracked_count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    type MetadataResult = SwiftResult<Option<ExpiringObjectSnapshot>>;
    type ResultQueue<T> = Mutex<VecDeque<T>>;

    #[derive(Default)]
    struct MockExpirationObjectBackend {
        expiring_objects: Mutex<Vec<ExpirationCandidate>>,
        metadata_results: ResultQueue<MetadataResult>,
        delete_results: ResultQueue<SwiftResult<bool>>,
        deleted_objects: Mutex<Vec<(String, String, String)>>,
    }

    impl MockExpirationObjectBackend {
        fn with_metadata_result(result: MetadataResult) -> Self {
            Self {
                metadata_results: Mutex::new(VecDeque::from([result])),
                ..Default::default()
            }
        }

        fn with_expiring_objects(objects: Vec<ExpirationCandidate>) -> Self {
            Self {
                expiring_objects: Mutex::new(objects),
                ..Default::default()
            }
        }

        fn with_delete_result(self, result: SwiftResult<bool>) -> Self {
            self.delete_results
                .lock()
                .expect("delete results mutex should not be poisoned")
                .push_back(result);
            self
        }

        fn deleted_objects(&self) -> Vec<(String, String, String)> {
            self.deleted_objects
                .lock()
                .expect("deleted objects mutex should not be poisoned")
                .clone()
        }
    }

    #[async_trait::async_trait]
    impl ExpirationObjectBackend for MockExpirationObjectBackend {
        async fn expiring_objects(
            &self,
            _cursor: &mut DiscoveryCursor,
            _cancel: &CancellationToken,
        ) -> SwiftResult<Vec<ExpirationCandidate>> {
            let objects = match self.expiring_objects.lock() {
                Ok(objects) => objects,
                Err(err) => err.into_inner(),
            };
            Ok(objects.clone())
        }

        async fn object_metadata(&self, _bucket: &str, _object_key: &str) -> SwiftResult<Option<ExpiringObjectSnapshot>> {
            self.metadata_results
                .lock()
                .expect("metadata results mutex should not be poisoned")
                .pop_front()
                .expect("metadata result should be queued")
        }

        async fn delete_object(&self, bucket: &str, object_key: &str, target: &SwiftExpirationTarget) -> SwiftResult<bool> {
            self.deleted_objects
                .lock()
                .expect("deleted objects mutex should not be poisoned")
                .push((bucket.to_string(), object_key.to_string(), target.etag().unwrap_or_default().to_string()));

            self.delete_results
                .lock()
                .expect("delete results mutex should not be poisoned")
                .pop_front()
                .unwrap_or(Ok(true))
        }
    }

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_secs())
    }

    fn metadata_with_delete_at(delete_at: u64) -> ExpiringObjectSnapshot {
        ExpiringObjectSnapshot {
            metadata: HashMap::from([(SWIFT_DELETE_AT_METADATA.to_string(), delete_at.to_string())]),
            etag: "\"etag\"".to_string(),
            ..Default::default()
        }
    }

    async fn delete_expired_with_backend<B>(
        backend: &B,
        bucket: &str,
        object_key: &str,
        expected_expires_at: u64,
    ) -> SwiftResult<bool>
    where
        B: ExpirationObjectBackend + ?Sized,
    {
        let cancel = CancellationToken::new();
        ExpirationWorker::delete_expired_object_with_backend(backend, bucket, object_key, expected_expires_at, &cancel).await
    }

    #[test]
    fn test_swift_container_from_bucket() {
        assert_eq!(swift_container_from_bucket("0123456789abcdef-photos-2024"), Some("photos-2024"));
        assert_eq!(swift_container_from_bucket("swift-account-0123456789abcdef"), None);
        assert_eq!(swift_container_from_bucket("0123456789ABCDEF-photos"), None);
        assert_eq!(swift_container_from_bucket("0123456789abcdef-"), None);
        assert_eq!(swift_container_from_bucket("photos"), None);
    }

    #[test]
    fn test_canonical_storage_location() {
        let expected_bucket = ContainerMapper::default().swift_to_s3_bucket("photos", "project");
        assert_eq!(
            swift_storage_location("AUTH_project", "photos", "dir/file.txt").expect("live location should resolve"),
            (expected_bucket, "dir/file.txt".to_string())
        );
        assert!(swift_storage_location("invalid", "photos", "file.txt").is_err());
    }

    #[tokio::test]
    async fn test_scan_all_objects_deduplicates_repeated_scans() {
        let worker = ExpirationWorker::new(ExpirationWorkerConfig::default());
        let backend = MockExpirationObjectBackend::with_expiring_objects(vec![ExpirationCandidate {
            bucket: "0123456789abcdef-container".to_string(),
            object_key: "object".to_string(),
            expires_at: 1000,
        }]);

        assert_eq!(worker.scan_all_objects_with_backend(&backend).await.expect("first scan"), 1);
        assert_eq!(worker.scan_all_objects_with_backend(&backend).await.expect("second scan"), 0);
        assert_eq!(worker.priority_queue.read().await.len(), 1);
    }

    #[test]
    fn test_expiration_entry_ordering() {
        let entry1 = ExpirationEntry {
            expires_at: 1000,
            identity: ExpirationIdentity::new("bucket", "obj1"),
        };

        let entry2 = ExpirationEntry {
            expires_at: 2000,
            identity: ExpirationIdentity::new("bucket", "obj2"),
        };

        // Earlier expiration should be "less than" for min-heap
        assert!(entry1 < entry2);
    }

    #[test]
    fn test_priority_queue_ordering() {
        let mut heap = BinaryHeap::new();

        heap.push(Reverse(ExpirationEntry {
            expires_at: 2000,
            identity: ExpirationIdentity::new("bucket", "obj2"),
        }));

        heap.push(Reverse(ExpirationEntry {
            expires_at: 1000,
            identity: ExpirationIdentity::new("bucket", "obj1"),
        }));

        heap.push(Reverse(ExpirationEntry {
            expires_at: 3000,
            identity: ExpirationIdentity::new("bucket", "obj3"),
        }));

        // Should pop in order: 1000, 2000, 3000
        assert_eq!(heap.pop().expect("operation should succeed").0.expires_at, 1000);
        assert_eq!(heap.pop().expect("operation should succeed").0.expires_at, 2000);
        assert_eq!(heap.pop().expect("operation should succeed").0.expires_at, 3000);
    }

    #[test]
    fn test_should_handle_object_single_worker() {
        let config = ExpirationWorkerConfig {
            max_workers: 1,
            worker_id: 0,
            ..Default::default()
        };

        let worker = ExpirationWorker::new(config);

        // Single worker handles everything
        assert!(worker.should_handle_object("account/container/obj1"));
        assert!(worker.should_handle_object("account/container/obj2"));
    }

    #[test]
    fn test_should_handle_object_distributed() {
        let config1 = ExpirationWorkerConfig {
            max_workers: 4,
            worker_id: 0,
            ..Default::default()
        };

        let config2 = ExpirationWorkerConfig {
            max_workers: 4,
            worker_id: 1,
            ..Default::default()
        };

        let worker1 = ExpirationWorker::new(config1);
        let worker2 = ExpirationWorker::new(config2);

        // Each worker handles a subset based on consistent hashing
        let path = "account/container/obj1";

        let handled_by_1 = worker1.should_handle_object(path);
        let handled_by_2 = worker2.should_handle_object(path);

        // Exactly one worker should handle this path
        assert!(handled_by_1 ^ handled_by_2); // XOR: one true, one false
    }

    #[test]
    fn test_hash_path_deterministic() {
        let path = "account/container/object";

        let hash1 = ExpirationWorker::hash_path(path);
        let hash2 = ExpirationWorker::hash_path(path);

        // Same path should produce same hash
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_hash_path_distribution() {
        let paths = [
            "account/container/obj1",
            "account/container/obj2",
            "account/container/obj3",
            "account/container/obj4",
        ];

        let hashes: Vec<u64> = paths.iter().map(|p| ExpirationWorker::hash_path(p)).collect();

        // Different paths should produce different hashes
        for i in 0..hashes.len() {
            for j in (i + 1)..hashes.len() {
                assert_ne!(hashes[i], hashes[j]);
            }
        }
    }

    #[tokio::test]
    async fn test_worker_lifecycle() {
        let config = ExpirationWorkerConfig {
            scan_interval_secs: 1, // Fast for testing
            ..Default::default()
        };

        let worker = ExpirationWorker::new(config);

        // Start worker
        worker.start().await;

        // Should be running
        assert!(worker.is_running().await);

        // Stop worker
        worker.stop().await;

        // Should be stopped
        assert!(!worker.is_running().await);
    }

    #[tokio::test]
    async fn test_track_and_metrics() {
        let worker = ExpirationWorker::new(ExpirationWorkerConfig::default());

        // Track some objects
        worker.track_object("AUTH_test", "container1", "obj1", 2000).await;
        worker.track_object("AUTH_test", "container1", "obj2", 3000).await;

        // Check queue size directly
        assert_eq!(worker.priority_queue.read().await.len(), 2);

        // Update metrics to reflect current queue size
        {
            let mut m = worker.metrics.write().await;
            m.queue_size = worker.priority_queue.read().await.len();
        }

        // Check metrics
        let metrics = worker.get_metrics().await;
        assert_eq!(metrics.queue_size, 2);
    }

    #[tokio::test]
    async fn test_scan_all_objects_tracks_backend_candidates() {
        let worker = ExpirationWorker::new(ExpirationWorkerConfig::default());
        let backend = MockExpirationObjectBackend::with_expiring_objects(vec![
            ExpirationCandidate {
                bucket: "0123456789abcdef-container".to_string(),
                object_key: "object-a".to_string(),
                expires_at: 1000,
            },
            ExpirationCandidate {
                bucket: "0123456789abcdef-container".to_string(),
                object_key: "object-b".to_string(),
                expires_at: 2000,
            },
        ]);

        let tracked = match worker.scan_all_objects_with_backend(&backend).await {
            Ok(tracked) => tracked,
            Err(err) => panic!("scan candidates should be tracked: {err}"),
        };

        assert_eq!(tracked, 2);
        assert_eq!(worker.priority_queue.read().await.len(), 2);
        assert_eq!(worker.get_metrics().await.queue_size, 2);
    }

    #[tokio::test]
    async fn test_delete_expired_object_deletes_when_expired_metadata_matches() {
        let expires_at = now_secs().saturating_sub(1);
        let backend = MockExpirationObjectBackend::with_metadata_result(Ok(Some(metadata_with_delete_at(expires_at))));

        let deleted = delete_expired_with_backend(&backend, "bucket", "object", expires_at)
            .await
            .expect("matching expired object should delete successfully");

        assert!(deleted);
        assert_eq!(
            backend.deleted_objects(),
            vec![("bucket".to_string(), "object".to_string(), "\"etag\"".to_string())]
        );
    }

    #[tokio::test]
    async fn test_delete_expired_object_skips_when_metadata_changed() {
        let expires_at = now_secs().saturating_sub(1);
        let backend =
            MockExpirationObjectBackend::with_metadata_result(Ok(Some(metadata_with_delete_at(expires_at.saturating_sub(1)))));

        let deleted = delete_expired_with_backend(&backend, "bucket", "object", expires_at)
            .await
            .expect("changed expiration metadata should skip deletion");

        assert!(!deleted);
        assert!(backend.deleted_objects().is_empty());
    }

    #[tokio::test]
    async fn test_delete_expired_object_skips_when_not_expired() {
        let expires_at = now_secs() + 3600;
        let backend = MockExpirationObjectBackend::with_metadata_result(Ok(Some(metadata_with_delete_at(expires_at))));

        let deleted = delete_expired_with_backend(&backend, "bucket", "object", expires_at)
            .await
            .expect("future expiration should skip deletion");

        assert!(!deleted);
        assert!(backend.deleted_objects().is_empty());
    }

    #[tokio::test]
    async fn test_delete_expired_object_skips_when_object_missing() {
        let expires_at = now_secs().saturating_sub(1);
        let backend = MockExpirationObjectBackend::with_metadata_result(Ok(None));

        let deleted = delete_expired_with_backend(&backend, "bucket", "object", expires_at)
            .await
            .expect("missing object should skip deletion");

        assert!(!deleted);
        assert!(backend.deleted_objects().is_empty());
    }

    #[tokio::test]
    async fn test_delete_expired_object_returns_error_when_delete_fails() {
        let expires_at = now_secs().saturating_sub(1);
        let backend = MockExpirationObjectBackend::with_metadata_result(Ok(Some(metadata_with_delete_at(expires_at))))
            .with_delete_result(Err(SwiftError::InternalServerError("delete failed".to_string())));

        let result = delete_expired_with_backend(&backend, "bucket", "object", expires_at).await;

        assert!(matches!(result, Err(SwiftError::InternalServerError(_))));
        assert_eq!(
            backend.deleted_objects(),
            vec![("bucket".to_string(), "object".to_string(), "\"etag\"".to_string())]
        );
    }

    #[tokio::test]
    async fn test_worker_restart_joins_previous_loop() {
        let worker = ExpirationWorker::new(ExpirationWorkerConfig {
            scan_interval_secs: 3600,
            ..Default::default()
        });

        worker.start().await;
        assert!(worker.is_running().await);
        worker.start().await;
        assert!(worker.is_running().await, "duplicate start must keep the single live loop");

        worker.stop().await;
        assert!(!worker.is_running().await, "stop joins the running loop");

        worker.start().await;
        assert!(worker.is_running().await, "worker can restart after stop");
        worker.stop().await;
        assert!(!worker.is_running().await);
    }

    struct PagedExpirationBackend;

    #[async_trait::async_trait]
    impl ExpirationObjectBackend for PagedExpirationBackend {
        async fn expiring_objects(
            &self,
            cursor: &mut DiscoveryCursor,
            _cancel: &CancellationToken,
        ) -> SwiftResult<Vec<ExpirationCandidate>> {
            match cursor.next_bucket.as_deref() {
                None => {
                    cursor.next_bucket = Some("0123456789abcdef-second".to_string());
                    cursor.continuation_token = Some("page-2".to_string());
                    Ok(vec![ExpirationCandidate {
                        bucket: "0123456789abcdef-first".to_string(),
                        object_key: "a".to_string(),
                        expires_at: 1000,
                    }])
                }
                Some("0123456789abcdef-second") => {
                    assert_eq!(cursor.continuation_token.as_deref(), Some("page-2"));
                    *cursor = DiscoveryCursor::default();
                    Ok(vec![ExpirationCandidate {
                        bucket: "0123456789abcdef-second".to_string(),
                        object_key: "b".to_string(),
                        expires_at: 2000,
                    }])
                }
                other => panic!("unexpected discovery cursor bucket {other:?}"),
            }
        }

        async fn object_metadata(&self, _bucket: &str, _object_key: &str) -> SwiftResult<Option<ExpiringObjectSnapshot>> {
            Ok(None)
        }

        async fn delete_object(&self, _bucket: &str, _object_key: &str, _target: &SwiftExpirationTarget) -> SwiftResult<bool> {
            Ok(false)
        }
    }

    #[tokio::test]
    async fn test_discovery_cursor_persists_between_scans() {
        let worker = ExpirationWorker::new(ExpirationWorkerConfig::default());

        assert_eq!(
            worker
                .scan_all_objects_with_backend(&PagedExpirationBackend)
                .await
                .expect("first discovery page"),
            1
        );
        assert_eq!(
            worker
                .scan_all_objects_with_backend(&PagedExpirationBackend)
                .await
                .expect("resumed discovery page"),
            1
        );
        assert_eq!(worker.priority_queue.read().await.len(), 2);
        assert_eq!(*worker.discovery_cursor.lock().await, DiscoveryCursor::default());
    }

    #[tokio::test]
    async fn test_live_tracking_uses_canonical_bucket_key_identity() {
        let worker = ExpirationWorker::new(ExpirationWorkerConfig::default());
        worker.track_object("AUTH_test", "container", "dir/obj", 2000).await;

        let (bucket, object_key) = swift_storage_location("AUTH_test", "container", "dir/obj").expect("canonical location");
        let identity = ExpirationIdentity::new(bucket, object_key);
        assert_eq!(worker.tracked.read().await.get(&identity), Some(&2000));

        worker.untrack_object("AUTH_test", "container", "dir/obj").await;
        assert!(worker.tracked.read().await.get(&identity).is_none());
    }

    #[tokio::test]
    async fn test_delete_expired_object_skips_missing_etag_precondition() {
        let expires_at = now_secs().saturating_sub(1);
        let snapshot = ExpiringObjectSnapshot {
            metadata: HashMap::from([(SWIFT_DELETE_AT_METADATA.to_string(), expires_at.to_string())]),
            etag: String::new(),
            ..Default::default()
        };
        let backend = MockExpirationObjectBackend::with_metadata_result(Ok(Some(snapshot)));

        let deleted = delete_expired_with_backend(&backend, "bucket", "object", expires_at)
            .await
            .expect("missing ETag must skip deletion without error");

        assert!(!deleted);
        assert!(backend.deleted_objects().is_empty());
    }

    #[tokio::test]
    async fn test_delete_expired_object_reports_precondition_failure_as_not_deleted() {
        let expires_at = now_secs().saturating_sub(1);
        let backend = MockExpirationObjectBackend::with_metadata_result(Ok(Some(metadata_with_delete_at(expires_at))))
            .with_delete_result(Ok(false));

        let deleted = delete_expired_with_backend(&backend, "bucket", "object", expires_at)
            .await
            .expect("precondition failure is not an error");

        assert!(!deleted);
        assert_eq!(
            backend.deleted_objects(),
            vec![("bucket".to_string(), "object".to_string(), "\"etag\"".to_string())]
        );
    }

    struct PendingExpirationBackend;

    #[async_trait::async_trait]
    impl ExpirationObjectBackend for PendingExpirationBackend {
        async fn expiring_objects(
            &self,
            _cursor: &mut DiscoveryCursor,
            _cancel: &CancellationToken,
        ) -> SwiftResult<Vec<ExpirationCandidate>> {
            std::future::pending().await
        }

        async fn object_metadata(&self, _bucket: &str, _object_key: &str) -> SwiftResult<Option<ExpiringObjectSnapshot>> {
            Ok(None)
        }

        async fn delete_object(&self, _bucket: &str, _object_key: &str, _target: &SwiftExpirationTarget) -> SwiftResult<bool> {
            Ok(false)
        }
    }

    #[tokio::test]
    async fn test_discovery_cancellation_stops_pending_backend() {
        let worker = ExpirationWorker::new(ExpirationWorkerConfig::default());
        let backend = PendingExpirationBackend;
        let cancel = CancellationToken::new();
        let cancel_after = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cancel_after.cancel();
        });

        let result = tokio::time::timeout(
            Duration::from_secs(1),
            ExpirationWorker::discover_from_backend(
                &worker.config,
                &worker.priority_queue,
                &worker.tracked,
                &worker.discovery_cursor,
                &backend,
                &cancel,
            ),
        )
        .await
        .expect("cancelled discovery must resolve promptly");
        assert!(matches!(result, Err(SwiftError::ServiceUnavailable(_))));
    }

    struct CancelOnMetadataBackend {
        cancel: CancellationToken,
        snapshot: ExpiringObjectSnapshot,
        deleted: Mutex<bool>,
    }

    #[async_trait::async_trait]
    impl ExpirationObjectBackend for CancelOnMetadataBackend {
        async fn expiring_objects(
            &self,
            _cursor: &mut DiscoveryCursor,
            _cancel: &CancellationToken,
        ) -> SwiftResult<Vec<ExpirationCandidate>> {
            Ok(Vec::new())
        }

        async fn object_metadata(&self, _bucket: &str, _object_key: &str) -> SwiftResult<Option<ExpiringObjectSnapshot>> {
            self.cancel.cancel();
            Ok(Some(self.snapshot.clone()))
        }

        async fn delete_object(&self, _bucket: &str, _object_key: &str, _target: &SwiftExpirationTarget) -> SwiftResult<bool> {
            *self.deleted.lock().expect("deleted lock") = true;
            Ok(true)
        }
    }

    #[tokio::test]
    async fn test_delete_expired_object_cancelled_before_mutation_skips_delete() {
        let expires_at = now_secs().saturating_sub(1);
        let backend = CancelOnMetadataBackend {
            cancel: CancellationToken::new(),
            snapshot: metadata_with_delete_at(expires_at),
            deleted: Mutex::new(false),
        };

        let deleted =
            ExpirationWorker::delete_expired_object_with_backend(&backend, "bucket", "object", expires_at, &backend.cancel)
                .await
                .expect("cancelled deletion is not an error");

        assert!(!deleted);
        assert!(!*backend.deleted.lock().expect("deleted lock"), "cancelled cleanup must not delete");
    }

    static GLOBAL_WORKER_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn test_global_worker_restarts_after_runtime_drop() {
        let _serial = GLOBAL_WORKER_TEST_LOCK.lock().expect("global worker test lock");
        let runtime1 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build first runtime");
        let handle1 = runtime1.block_on(async {
            let handle = start_global_expiration_worker(CancellationToken::new()).await;
            assert!(global_worker_running_for_current_runtime());
            handle
        });
        // Drop the runtime without calling stop: the task's RAII guard clears
        // the per-runtime entry instead of leaking an owner.
        drop(runtime1);
        drop(handle1);

        let runtime2 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build second runtime");
        runtime2.block_on(async {
            let handle = start_global_expiration_worker(CancellationToken::new()).await;
            assert!(
                global_worker_running_for_current_runtime(),
                "a new runtime starts its own worker after the previous runtime dropped"
            );
            stop_global_expiration_worker(handle).await;
            assert!(
                !global_worker_running_for_current_runtime(),
                "one stop joins the sole remaining runtime owner"
            );
        });
    }

    #[test]
    fn test_global_worker_tracks_owners_per_runtime() {
        let _serial = GLOBAL_WORKER_TEST_LOCK.lock().expect("global worker test lock");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build owner runtime");
        runtime.block_on(async {
            let first = start_global_expiration_worker(CancellationToken::new()).await;
            let second = start_global_expiration_worker(CancellationToken::new()).await;
            assert!(global_worker_running_for_current_runtime());
            stop_global_expiration_worker(first).await;
            assert!(
                global_worker_running_for_current_runtime(),
                "another owner on the same runtime keeps the worker running"
            );
            stop_global_expiration_worker(second).await;
            assert!(!global_worker_running_for_current_runtime(), "the last owner stops and joins the worker");
        });
    }

    #[test]
    fn test_global_worker_same_runtime_owners_cancel_independently() {
        let _serial = GLOBAL_WORKER_TEST_LOCK.lock().expect("global worker test lock");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build shared owner runtime");
        runtime.block_on(async {
            let ctx1 = CancellationToken::new();
            let ctx2 = CancellationToken::new();
            let first = start_global_expiration_worker(ctx1.clone()).await;
            let second = start_global_expiration_worker(ctx2.clone()).await;
            assert!(global_worker_running_for_current_runtime());

            ctx1.cancel();
            stop_global_expiration_worker(first).await;
            assert!(
                global_worker_running_for_current_runtime(),
                "cancelling and stopping one owner must not stop a sibling owner's worker"
            );

            ctx2.cancel();
            tokio::time::timeout(Duration::from_secs(1), async {
                while global_worker_running_for_current_runtime() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the last owner's context cancellation must stop the worker");

            let replacement = start_global_expiration_worker(CancellationToken::new()).await;
            assert!(
                global_worker_running_for_current_runtime(),
                "a new owner must start a fresh worker instead of reusing a cancelled entry"
            );
            stop_global_expiration_worker(replacement).await;
            stop_global_expiration_worker(second).await;
            assert!(!global_worker_running_for_current_runtime());
        });
    }

    #[test]
    fn test_global_worker_survives_other_runtime_drop() {
        let _serial = GLOBAL_WORKER_TEST_LOCK.lock().expect("global worker test lock");
        let runtime1 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build first runtime");
        let runtime2 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build second runtime");
        let handle1 = runtime1.block_on(async { start_global_expiration_worker(CancellationToken::new()).await });
        let handle2 = runtime2.block_on(async {
            let handle = start_global_expiration_worker(CancellationToken::new()).await;
            assert!(global_worker_running_for_current_runtime());
            handle
        });
        drop(runtime1);
        drop(handle1);

        runtime2.block_on(async {
            assert!(
                global_worker_running_for_current_runtime(),
                "dropping one runtime must not stop another runtime's worker"
            );
            stop_global_expiration_worker(handle2).await;
            assert!(!global_worker_running_for_current_runtime());
        });
    }

    #[test]
    fn test_global_worker_skips_cancelled_shutdown_token() {
        let _serial = GLOBAL_WORKER_TEST_LOCK.lock().expect("global worker test lock");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build cancelled owner runtime");
        runtime.block_on(async {
            let cancelled = CancellationToken::new();
            cancelled.cancel();
            let inactive = start_global_expiration_worker(cancelled).await;
            assert!(
                !global_worker_running_for_current_runtime(),
                "an already-cancelled shutdown token must not start a worker"
            );
            stop_global_expiration_worker(inactive).await;

            let sibling = start_global_expiration_worker(CancellationToken::new()).await;
            assert!(global_worker_running_for_current_runtime());
            let cancelled_second = CancellationToken::new();
            cancelled_second.cancel();
            let second = start_global_expiration_worker(cancelled_second).await;
            stop_global_expiration_worker(sibling).await;
            assert!(
                !global_worker_running_for_current_runtime(),
                "a cancelled second owner must not prevent the live sibling's stop from joining"
            );
            stop_global_expiration_worker(second).await;
            assert!(!global_worker_running_for_current_runtime());
        });
    }

    #[test]
    fn test_global_worker_replaces_finished_entry_with_owners() {
        let _serial = GLOBAL_WORKER_TEST_LOCK.lock().expect("global worker test lock");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build stale entry runtime");
        runtime.block_on(async {
            let runtime_id = tokio::runtime::Handle::current().id();
            let global = global_expiration_worker_state();
            let (_done_tx, done_rx) = watch::channel(true);
            {
                let mut workers = global.runtime_workers.lock().expect("runtime workers lock");
                workers.insert(
                    runtime_id,
                    RuntimeExpirationWorker {
                        owners: HashMap::from([(u64::MAX, RuntimeExpirationOwner { watcher: None })]),
                        generation: u64::MAX,
                        cancel: CancellationToken::new(),
                        completion: done_rx,
                    },
                );
            }

            let started =
                tokio::time::timeout(Duration::from_secs(1), start_global_expiration_worker(CancellationToken::new())).await;
            match started {
                Ok(handle) => {
                    assert!(
                        global_worker_running_for_current_runtime(),
                        "a finished stale entry must be replaced by a live worker"
                    );
                    stop_global_expiration_worker(handle).await;
                    assert!(!global_worker_running_for_current_runtime());
                }
                Err(_) => {
                    global
                        .runtime_workers
                        .lock()
                        .expect("runtime workers lock")
                        .remove(&runtime_id);
                    panic!("finished stale entry with owners caused start_global_expiration_worker to spin");
                }
            }
        });
    }

    #[test]
    fn test_global_worker_cancels_with_runtime_context() {
        let _serial = GLOBAL_WORKER_TEST_LOCK.lock().expect("global worker test lock");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build context runtime");
        runtime.block_on(async {
            let ctx = CancellationToken::new();
            let handle = start_global_expiration_worker(ctx.clone()).await;
            assert!(global_worker_running_for_current_runtime());
            ctx.cancel();
            tokio::time::timeout(Duration::from_secs(1), async {
                while global_worker_running_for_current_runtime() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("cancelling the runtime context stops the worker immediately");
            stop_global_expiration_worker(handle).await;
            assert!(!global_worker_running_for_current_runtime());
        });
    }

    #[test]
    fn test_track_object_expiration_is_enqueue_only() {
        let _serial = GLOBAL_WORKER_TEST_LOCK.lock().expect("global worker test lock");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build enqueue runtime");
        runtime.block_on(async {
            assert!(!global_worker_running_for_current_runtime());
            track_object_expiration("AUTH_test", "container", "enqueue-only", 2000).await;
            assert!(
                !global_worker_running_for_current_runtime(),
                "tracking must not respawn an unowned worker"
            );
            let (bucket, object_key) =
                swift_storage_location("AUTH_test", "container", "enqueue-only").expect("canonical location");
            let identity = ExpirationIdentity::new(bucket, object_key);
            assert_eq!(global_expiration_worker().tracked.read().await.get(&identity), Some(&2000));
            untrack_object_expiration("AUTH_test", "container", "enqueue-only").await;
            assert!(global_expiration_worker().tracked.read().await.get(&identity).is_none());
            global_expiration_worker().priority_queue.write().await.clear();
        });
    }
}
