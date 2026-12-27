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

//! Bulk DEK rekey sweep: walk stored objects and rewrap their KMS-wrapped
//! data keys onto current master key versions, touching only `xl.meta`.
//!
//! The sweep is convergent rather than checkpointed: every step is idempotent
//! (an already-current envelope costs one describe-shaped KMS call and no
//! write), so recovery from a crash, a cancel, or partial failure is simply
//! running the sweep again. Failures are counted and logged per object, never
//! silently dropped, and never abort the sweep — a sweep that stopped at the
//! first unreadable object would hide every object behind it.
//!
//! One sweep runs at a time. Concurrent sweeps would double every KMS
//! round-trip for zero extra coverage and interleave their metadata writes.
//!
//! Cross-site note: replication strips encryption metadata in transit, so a
//! rewrap here never propagates to a replica site — each site runs its own
//! sweep.

use crate::storage::storage_api::InstanceContext;
use crate::storage_api::kms::contract::bucket::{BucketOperations, BucketOptions};
use crate::storage_api::kms::contract::list::ListOperations;
use crate::storage_api::kms::contract::object::ObjectOperations;
use crate::storage_api::kms::{
    BucketKeyRewrapCache, ECStore, ObjectDekRewrapOutcome, StorageObjectOptions, rewrap_object_encryption_metadata,
};
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const LOG_COMPONENT: &str = "kms";
const LOG_SUBSYSTEM: &str = "rekey";

/// Terminal and non-terminal states of a sweep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum RekeyJobState {
    Running,
    Completed,
    Cancelled,
}

/// Wire shape of the status response; also the internal progress record.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct RekeyJobSnapshot {
    pub job_id: String,
    pub state: RekeyJobState,
    /// Buckets the sweep covers, in sweep order.
    pub buckets: Vec<String>,
    /// Bucket currently being walked; `None` before the first and after the last.
    pub current_bucket: Option<String>,
    /// Object versions the walk yielded.
    pub scanned: u64,
    /// Envelopes rewrapped and persisted.
    pub rewrapped: u64,
    /// Envelopes already on the current version and format.
    pub already_current: u64,
    /// Versions with nothing to rewrap (plaintext, SSE-C, MinIO-sealed).
    pub not_applicable: u64,
    /// Versions whose rewrap or metadata write failed; details are in the log.
    /// A re-run retries exactly these, because everything else converges to
    /// `already_current`.
    pub failed: u64,
}

struct RekeyJob {
    id: String,
    instance: Weak<InstanceContext>,
    cancel: CancellationToken,
    buckets: Vec<String>,
    scanned: AtomicU64,
    rewrapped: AtomicU64,
    already_current: AtomicU64,
    not_applicable: AtomicU64,
    failed: AtomicU64,
    /// `(state, current_bucket)` under one lock so a snapshot never pairs a
    /// terminal state with a bucket still marked in progress.
    progress: Mutex<(RekeyJobState, Option<String>)>,
}

impl RekeyJob {
    fn new(store: &ECStore, buckets: Vec<String>, id: uuid::Uuid) -> Self {
        Self {
            id: id.to_string(),
            instance: store.weak_instance_ctx(),
            cancel: CancellationToken::new(),
            buckets,
            scanned: AtomicU64::new(0),
            rewrapped: AtomicU64::new(0),
            already_current: AtomicU64::new(0),
            not_applicable: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            progress: Mutex::new((RekeyJobState::Running, None)),
        }
    }

    fn matches(&self, store: &ECStore, expected_id: Option<&str>) -> bool {
        self.instance.ptr_eq(&store.weak_instance_ctx()) && expected_id.is_none_or(|id| id == self.id)
    }

    fn snapshot(&self) -> RekeyJobSnapshot {
        let (state, current_bucket) = self.progress.lock().expect("rekey progress lock").clone();
        RekeyJobSnapshot {
            job_id: self.id.clone(),
            state,
            buckets: self.buckets.clone(),
            current_bucket,
            scanned: self.scanned.load(Ordering::Relaxed),
            rewrapped: self.rewrapped.load(Ordering::Relaxed),
            already_current: self.already_current.load(Ordering::Relaxed),
            not_applicable: self.not_applicable.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
        }
    }

    fn set_current_bucket(&self, bucket: String) {
        self.progress.lock().expect("rekey progress lock").1 = Some(bucket);
    }

    fn request_cancel(&self, store: &ECStore, expected_id: Option<&str>) -> Option<RekeyJobSnapshot> {
        if !self.matches(store, expected_id) {
            return None;
        }
        let progress = self.progress.lock().expect("rekey progress lock");
        if progress.0 == RekeyJobState::Running {
            self.cancel.cancel();
        }
        drop(progress);
        Some(self.snapshot())
    }

    fn finish(&self) {
        let mut progress = self.progress.lock().expect("rekey progress lock");
        let state = if self.cancel.is_cancelled() {
            RekeyJobState::Cancelled
        } else {
            RekeyJobState::Completed
        };
        *progress = (state, None);
    }
}

/// The single sweep slot. Holding the finished job (rather than clearing it)
/// keeps the final counters queryable until the next sweep starts.
/// Lock order is the slot followed by the selected job's progress.
static ACTIVE_JOB: LazyLock<Mutex<Option<Arc<RekeyJob>>>> = LazyLock::new(|| Mutex::new(None));

/// Why a sweep could not be started.
#[derive(Debug)]
pub(crate) enum RekeyStartError {
    /// A sweep is already running; its id is carried for the error message.
    AlreadyRunning(String),
    /// The requested bucket list could not be resolved.
    Storage(String),
}

/// Start a sweep over `buckets` (all buckets when `None`) under `prefix`.
///
/// Returns the job id. The sweep runs on a background task; progress and the
/// terminal state are read through [`status`].
pub(crate) async fn start(
    store: Arc<ECStore>,
    buckets: Option<Vec<String>>,
    prefix: String,
) -> Result<RekeyJobSnapshot, RekeyStartError> {
    let buckets = match buckets {
        Some(buckets) if !buckets.is_empty() => buckets,
        _ => all_buckets(&store).await?,
    };
    let (snapshot, run) = admit().await?.launch(store, uuid::Uuid::new_v4(), buckets, prefix);
    tokio::spawn(run);
    Ok(snapshot)
}

pub(crate) async fn all_buckets(store: &ECStore) -> Result<Vec<String>, RekeyStartError> {
    Ok(store
        .list_bucket(&BucketOptions::default())
        .await
        .map_err(|e| RekeyStartError::Storage(format!("failed to list buckets: {e}")))?
        .into_iter()
        .map(|bucket| bucket.name)
        .collect())
}

/// Both protocols use the same short admission lock. Persisting a v5 claim
/// must exclude another launch, but must not block status or cancellation.
pub(crate) struct SweepAdmission {
    _guard: tokio::sync::MutexGuard<'static, ()>,
}

pub(crate) async fn admit() -> Result<SweepAdmission, RekeyStartError> {
    static ADMISSION: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let guard = ADMISSION.lock().await;
    let slot = ACTIVE_JOB.lock().expect("rekey job slot lock");
    if let Some(existing) = slot.as_ref()
        && existing.progress.lock().expect("rekey progress lock").0 == RekeyJobState::Running
    {
        return Err(RekeyStartError::AlreadyRunning(existing.id.clone()));
    }
    Ok(SweepAdmission { _guard: guard })
}

impl SweepAdmission {
    /// A resolved empty list is a no-op, never a second all-buckets lookup.
    pub(crate) fn launch(
        self,
        store: Arc<ECStore>,
        id: uuid::Uuid,
        buckets: Vec<String>,
        prefix: String,
    ) -> (RekeyJobSnapshot, impl Future<Output = RekeyJobSnapshot> + Send + 'static) {
        let job = Arc::new(RekeyJob::new(&store, buckets, id));
        *ACTIVE_JOB.lock().expect("rekey job slot lock") = Some(job.clone());
        info!(
            component = LOG_COMPONENT,
            subsystem = LOG_SUBSYSTEM,
            event = "kms_rekey_started",
            job_id = %job.id,
            buckets = job.buckets.len(),
            "KMS rekey sweep started"
        );
        (job.snapshot(), run_sweep(store, job, prefix))
    }
}

/// Read progress for this instance, optionally pinned to a specific sweep.
pub(crate) fn status(store: &ECStore, expected_id: Option<&str>) -> Option<RekeyJobSnapshot> {
    ACTIVE_JOB
        .lock()
        .expect("rekey job slot lock")
        .as_ref()
        .filter(|job| job.matches(store, expected_id))
        .map(|job| job.snapshot())
}

/// Request cancellation of this instance's sweep while holding the generation slot.
/// A completed sweep keeps its terminal state.
pub(crate) fn cancel(store: &ECStore, expected_id: Option<&str>) -> Option<RekeyJobSnapshot> {
    let slot = ACTIVE_JOB.lock().expect("rekey job slot lock");
    slot.as_ref()?.request_cancel(store, expected_id)
}

async fn run_sweep(store: Arc<ECStore>, job: Arc<RekeyJob>, prefix: String) -> RekeyJobSnapshot {
    for bucket in job.buckets.clone() {
        if job.cancel.is_cancelled() {
            break;
        }
        job.set_current_bucket(bucket.clone());
        sweep_bucket(&store, &job, &bucket, &prefix).await;
    }

    job.finish();
    let snapshot = job.snapshot();
    info!(
        component = LOG_COMPONENT,
        subsystem = LOG_SUBSYSTEM,
        event = "kms_rekey_finished",
        job_id = %job.id,
        state = ?snapshot.state,
        scanned = snapshot.scanned,
        rewrapped = snapshot.rewrapped,
        already_current = snapshot.already_current,
        not_applicable = snapshot.not_applicable,
        failed = snapshot.failed,
        "KMS rekey sweep finished"
    );
    snapshot
}

async fn sweep_bucket(store: &Arc<ECStore>, job: &Arc<RekeyJob>, bucket: &str, prefix: &str) {
    let (tx, mut rx) = tokio::sync::mpsc::channel(256);
    let walk_cancel = job.cancel.child_token();
    // Every version's envelope needs rewrapping, not just the latest.
    type WalkOptionsOf = <ECStore as ListOperations>::WalkOptions;
    let walk_options = WalkOptionsOf {
        latest_only: false,
        ..Default::default()
    };
    let walk_store = store.clone();
    let walk_bucket = bucket.to_string();
    let walk_prefix = prefix.to_string();
    let walk_task = tokio::spawn(async move {
        walk_store
            .walk(walk_cancel, &walk_bucket, &walk_prefix, tx, walk_options)
            .await
    });

    let mut bucket_keys = BucketKeyRewrapCache::default();
    while let Some(entry) = rx.recv().await {
        if job.cancel.is_cancelled() {
            break;
        }
        if let Some(error) = entry.err {
            job.failed.fetch_add(1, Ordering::Relaxed);
            warn!(
                component = LOG_COMPONENT,
                subsystem = LOG_SUBSYSTEM,
                event = "kms_rekey_walk_entry_failed",
                job_id = %job.id,
                bucket,
                error = %error,
                "KMS rekey sweep could not list an object"
            );
            continue;
        }
        let Some(object_info) = entry.item else {
            continue;
        };
        if object_info.delete_marker || object_info.is_dir {
            continue;
        }
        job.scanned.fetch_add(1, Ordering::Relaxed);

        let object = object_info.name.clone();
        match rewrap_object_encryption_metadata(bucket, &object, object_info.user_defined.as_ref(), &mut bucket_keys).await {
            Ok(ObjectDekRewrapOutcome::NotApplicable) => {
                job.not_applicable.fetch_add(1, Ordering::Relaxed);
            }
            Ok(ObjectDekRewrapOutcome::AlreadyCurrent) => {
                job.already_current.fetch_add(1, Ordering::Relaxed);
            }
            Ok(ObjectDekRewrapOutcome::Rewrapped { metadata }) => {
                let options = StorageObjectOptions {
                    version_id: object_info.version_id.map(|version| version.to_string()),
                    eval_metadata: Some(metadata),
                    ..Default::default()
                };
                match store.put_object_metadata(bucket, &object, &options).await {
                    Ok(_) => {
                        job.rewrapped.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(error) => {
                        job.failed.fetch_add(1, Ordering::Relaxed);
                        warn!(
                            component = LOG_COMPONENT,
                            subsystem = LOG_SUBSYSTEM,
                            event = "kms_rekey_persist_failed",
                            job_id = %job.id,
                            bucket,
                            object = %object,
                            error = %error,
                            "KMS rekey sweep rewrapped an envelope but could not persist it; the object keeps its \
                             previous (still valid) wrapping and a re-run retries it"
                        );
                    }
                }
            }
            Err(error) => {
                job.failed.fetch_add(1, Ordering::Relaxed);
                warn!(
                    component = LOG_COMPONENT,
                    subsystem = LOG_SUBSYSTEM,
                    event = "kms_rekey_object_failed",
                    job_id = %job.id,
                    bucket,
                    object = %object,
                    error = %error,
                    "KMS rekey sweep could not rewrap an object's data key; a re-run retries it"
                );
            }
        }
    }
    // Dropping the receiver ends the walk on early break; a cancelled walk is
    // not a sweep failure.
    drop(rx);
    match walk_task.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            if !job.cancel.is_cancelled() {
                job.failed.fetch_add(1, Ordering::Relaxed);
                warn!(
                    component = LOG_COMPONENT,
                    subsystem = LOG_SUBSYSTEM,
                    event = "kms_rekey_walk_failed",
                    job_id = %job.id,
                    bucket,
                    error = %error,
                    "KMS rekey sweep walk ended with an error; coverage of this bucket is incomplete"
                );
            }
        }
        Err(error) => {
            job.failed.fetch_add(1, Ordering::Relaxed);
            warn!(
                component = LOG_COMPONENT,
                subsystem = LOG_SUBSYSTEM,
                event = "kms_rekey_walk_failed",
                job_id = %job.id,
                bucket,
                error = %error,
                "KMS rekey sweep walk task failed; coverage of this bucket is incomplete"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::{
        isolated_store_over_temp_disks, open_store_over_temp_disks,
    };

    #[tokio::test]
    async fn managed_rekey_and_legacy_start_share_the_same_generation_slot() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let id = uuid::Uuid::new_v4();
        let admitter = admit().await.expect("idle");
        let (accepted, run) = admitter.launch(store.clone(), id, Vec::new(), String::new());
        assert_eq!(accepted.job_id, id.to_string());
        let busy = start(store.clone(), Some(vec!["next".into()]), String::new()).await;
        assert!(matches!(busy,Err(RekeyStartError::AlreadyRunning(other)) if other==id.to_string()));
        assert!(cancel(&store, Some(&uuid::Uuid::new_v4().to_string())).is_none());
        assert_eq!(cancel(&store, None).expect("legacy cancel").job_id, id.to_string());
        assert_eq!(run.await.state, RekeyJobState::Cancelled);
        let (next, run) =
            admit()
                .await
                .expect("slot returned")
                .launch(store.clone(), uuid::Uuid::new_v4(), Vec::new(), String::new());
        assert_ne!(next.job_id, accepted.job_id);
        assert!(cancel(&store, Some(&accepted.job_id)).is_none());
        assert_eq!(run.await.state, RekeyJobState::Completed);
    }

    #[tokio::test]
    async fn rekey_cancel_checks_the_store_and_the_run() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let reopened = open_store_over_temp_disks(&dirs).await;
        let finished = RekeyJob::new(&store, Vec::new(), uuid::Uuid::new_v4());
        finished.finish();
        let current = RekeyJob::new(&store, Vec::new(), uuid::Uuid::new_v4());

        assert!(current.request_cancel(&store, Some(&finished.id)).is_none());
        assert!(current.request_cancel(&reopened, Some(&current.id)).is_none());
        assert!(!current.cancel.is_cancelled());
        assert_eq!(
            finished.request_cancel(&store, Some(&finished.id)).unwrap().state,
            RekeyJobState::Completed
        );
        assert!(!finished.cancel.is_cancelled());

        assert_eq!(current.request_cancel(&store, Some(&current.id)).unwrap().state, RekeyJobState::Running);
        current.finish();
        assert_eq!(current.request_cancel(&store, Some(&current.id)).unwrap().state, RekeyJobState::Cancelled);
    }
}
