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

use super::replication_bandwidth_boundary;
use super::replication_config_boundary::{ObjectOpts, ReplicationConfigurationExt as _, effective_role_target_arn};
use super::replication_config_store::ReplicationConfigStore;
use super::replication_delete_retry::DeleteRetryFence;
use super::replication_error_boundary::{Error, Result, is_err_object_not_found, is_err_version_not_found};
use super::replication_event_sink::{EventArgs, send_event, send_local_event};
use super::replication_filemeta_boundary::metadata_keys;
use super::replication_filemeta_boundary::{
    PendingReplicationStatusWriteback, REPLICATE_EXISTING, ReplicateDecision, ReplicateObjectInfo, ReplicatedInfos,
    ReplicatedTargetInfo, ReplicationAction, ReplicationGenerationSnapshot, ReplicationState, ReplicationStatusType,
    ReplicationType, ResyncDecision, VersionPurgeStatusType, get_replication_state, parse_replicate_decision,
    replicate_decision_for_admitted_targets, replication_statuses_map,
};
use super::replication_lock_boundary::{ReplicationLockTiming, acquire_object_write_lock};
use super::replication_logging::{EVENT_RESYNC_CONFIG_LOOKUP_SKIPPED, LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_REPLICATION_RESYNC};
use super::replication_metadata_boundary::ReplicationMetadataStore;
#[cfg(test)]
use super::replication_msgp_boundary::ReplicationMsgpCodec;
use super::replication_object_config::{ReplicationConfig, get_replication_config, must_replicate};
use super::replication_object_decision_boundary::{
    MustReplicateOptions, ReplicationMultipartPartInput, delete_marker_purge_mrf_entry, delete_marker_purge_version_id,
    delete_replication_creates_marker, delete_replication_target_version_id, expired_retention_rejection,
    heal_uses_delete_replication_path, is_object_lock_denied_delete, is_retryable_delete_replication_head_error,
    is_version_delete_replication, replicate_delete_outcome, replication_multipart_complete_actual_size,
    replication_multipart_part_plan, replication_single_put_size_error, resync_existing_delete_replication_info,
    should_retry_delete_marker_purge, single_part_replica_etag_mismatch,
};
use super::replication_queue_boundary::{DeletedObjectReplicationInfo, ReplicationQueueAdmission};
use super::replication_resync_boundary::ResyncStatusType;
#[cfg(test)]
use super::replication_resync_boundary::should_count_head_proxy_failure;
use super::replication_resync_boundary::{
    BucketReplicationResyncStatus, DeleteRetryTarget, RESYNC_SCAN_INCOMPLETE_ERROR, ResyncOpts, TargetReplicationResyncStatus,
    decode_resync_file, encode_resync_file, is_version_id_mismatch, resync_state_accepts_update, resync_status_duration,
    sanitize_resync_error_detail, should_auto_resume_resync,
};
#[cfg(test)]
use super::replication_resync_boundary::{RESYNC_META_FORMAT, RESYNC_META_VERSION, WIRE_ZERO_TIME_UNIX};
use super::replication_storage_boundary::{
    EcstoreObjectOperations, GetObjectReader, HTTPPreconditions, HTTPRangeSpec, ObjectInfo, ObjectOptions, ObjectToDelete,
    ReplicationDeletedObject, ReplicationObjectIO, ReplicationStamp, ReplicationStatusWritebackCondition,
    ReplicationStatusWritebackMode, ReplicationStorage, ReplicationTargetValue, ReplicationWritebackStateExpectation,
    StorageObjectInfoOrErr, WalkOptions, merge_replication_target_statuses, replication_result_superseded,
};
#[cfg(test)]
use super::replication_storage_boundary::{NamespaceLockFence, NamespaceLockSignalTestFence};
use super::replication_tagging_boundary::ReplicationTagFilter;
use super::replication_target_boundary::{
    ERR_REPLICATION_SSEC_PASSTHROUGH_UNSUPPORTED, EncryptedReplicaShape, HeadObjectSdkError, ListObjectVersionsSdkError,
    PutObjectOptions, PutObjectPartOptions, REPLICA_ORIGIN_INDETERMINATE, RemotePutObjectResponse, ReplicaCandidates,
    ReplicaEvidence, ReplicaIdentity, ReplicaLocation, ReplicaOriginIndeterminate, ReplicationTargetStore, S3ClientError,
    SsecPassthroughCapability, SsecPassthroughGate, TargetClient, VersionIdentityCapability, delete_retry_target_matches,
    is_replication_target_offline_error, replication_action_for_target_head, replication_complete_multipart_options,
    replication_delete_marker_purge_remove_options, replication_delete_remove_options, replication_destination_fingerprint,
    replication_destination_matches, replication_force_delete_remove_options, replication_multipart_checksums,
    replication_object_is_ssec_encrypted, replication_put_object_header_size, replication_put_object_options_for_target,
    replication_source_etag_is_comparable, replication_target_head_is_newer_null_version, resolve_read_api_version_id,
    ssec_passthrough_evidence_present, ssec_passthrough_gate, version_identity_capability_from_put, version_identity_drifted,
};
use super::replication_target_config_bridge::ReplicationTargetConfigBridge;
use super::replication_versioning_boundary::ReplicationVersioningStore;
use super::runtime_boundary as runtime_sources;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::head_object::{HeadObjectError, HeadObjectOutput};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedPart, ObjectLockLegalHoldStatus, ObjectLockRetentionMode, Tag, Tagging};
use aws_smithy_types::body::SdkBody;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use futures::stream::StreamExt;
use http::HeaderMap;
use http_body::Frame;
use http_body_util::StreamBody;
use metrics::counter;
#[cfg(test)]
use rmp_serde;
#[cfg(test)]
use rustfs_gateway_types::persistence::PersistedReplicationConfiguration;
use rustfs_s3_types::EventName;
use rustfs_utils::http::{
    AMZ_CHECKSUM_ALGO, AMZ_CHECKSUM_TYPE, AMZ_CHECKSUM_TYPE_COMPOSITE, AMZ_OBJECT_LOCK_LEGAL_HOLD, AMZ_OBJECT_LOCK_MODE,
    AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX,
    SUFFIX_REPLICATION_RESET_ARN_PREFIX, SUFFIX_REPLICATION_STATUS, SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX,
    contains_key_str, get_consistent_str, insert_str, replication_target_versions, strip_internal_prefix_preserving_case,
};
use rustfs_utils::{DEFAULT_SIP_HASH_KEY, get_env_usize, sip_hash};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::pin::Pin;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex as StdMutex};
use std::task::{Context, Poll};
use std::time::Instant;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Duration as TokioDuration;
use tokio_util::io::ReaderStream;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use tracing::{debug, error, info, trace, warn};

/// Longest a single drive read of the resync bucket walk may go unanswered.
const BACKGROUND_WALKDIR_STALL_TIMEOUT: TokioDuration = TokioDuration::from_secs(60);
const RESYNC_WORKER_COUNT: usize = 10;
const RESYNC_WORKER_QUEUE_DEPTH: usize = 100;
const RESYNC_RESULTS_CAPACITY: usize = RESYNC_WORKER_COUNT * 4;
const ENV_REPL_RESYNC_MAX_JOBS: &str = "RUSTFS_REPL_RESYNC_MAX_JOBS";
const DEFAULT_REPL_RESYNC_MAX_JOBS: usize = 2;
const MAX_REPL_RESYNC_MAX_JOBS: usize = 32;
const TARGET_CLIENT_UNAVAILABLE_ERROR: &str = "replication target client is unavailable";
const TARGET_OFFLINE_ERROR: &str = "replication target is offline";
use uuid::Uuid;

pub(crate) fn replication_lock_key(object: &str, version_id: Option<Uuid>) -> String {
    match version_id.filter(|vid| !vid.is_nil()) {
        Some(vid) => format!("/[replicate]/{object}/{vid}"),
        None => format!("/[replicate]/{object}"),
    }
}

fn target_requires_mrf_retry(target: &ReplicatedTargetInfo) -> bool {
    !target.is_empty()
        && target.replication_status == ReplicationStatusType::Failed
        && target.error.as_deref().is_some_and(|err| {
            matches!(err, TARGET_OFFLINE_ERROR | REPLICA_ORIGIN_INDETERMINATE) || is_replication_target_offline_error(err)
        })
}

const EVENT_RESYNC_STATUS_UPDATE_SKIPPED: &str = "replication_resync_status_update_skipped";
const EVENT_RESYNC_OBJECT_PROCESSED: &str = "replication_resync_object_processed";
const EVENT_RESYNC_RUNTIME_SKIPPED: &str = "replication_resync_runtime_skipped";
const EVENT_REPLICATION_DELETE_SKIPPED: &str = "replication_delete_skipped";
const EVENT_REPLICATION_FORCE_DELETE_SKIPPED: &str = "replication_force_delete_skipped";
const EVENT_RESYNC_TASK_FAILED: &str = "replication_resync_task_failed";
const EVENT_RESYNC_TARGET_OPERATION_FAILED: &str = "replication_resync_target_operation_failed";
const EVENT_REPLICATION_ABORT_RETRY_RESOLVED: &str = "replication_abort_retry_resolved";
const EVENT_RESYNC_RUNTIME_CHANNEL_FAILED: &str = "replication_resync_runtime_channel_failed";
const EVENT_DELETE_MARKER_PURGE_FAILED: &str = "replication_delete_marker_purge_failed";
const EVENT_DELETE_MARKER_PURGE_MRF: &str = "replication_delete_marker_purge_mrf";
const METRIC_DELETE_MARKER_PURGE_TOTAL: &str = "rustfs_replication_delete_marker_purge_total";
const EVENT_REPLICATION_VERSION_IDENTITY_DRIFT: &str = "replication_version_identity_drift";
const EVENT_REPLICATION_DRIFTED_REPLICA_LOCATED: &str = "replication_drifted_replica_located";
const EVENT_REPLICATION_OBJECT_FAILED: &str = "replication_object_failed";
const EVENT_REPLICATION_PURGE_OBJECT_LOCK_DENIED: &str = "replication_purge_object_lock_denied";
const EVENT_REPLICATION_PURGE_REPLICA_UNRESOLVED: &str = "replication_purge_replica_unresolved";
const EVENT_REPLICATION_PURGE_ABANDONED: &str = "replication_purge_abandoned";
const METRIC_VERSION_PURGE_ABANDONED_TOTAL: &str = "rustfs_replication_version_purge_abandoned_total";
const EVENT_REPLICATION_DRIFTED_REPLICA_METADATA_SYNCED: &str = "replication_drifted_replica_metadata_synced";
const METRIC_VERSION_PURGE_REPLICA_TOTAL: &str = "rustfs_replication_version_purge_replica_total";

#[allow(dead_code, reason = "interval for persisting resync state (backlog#1823)")]
const RESYNC_TIME_INTERVAL: TokioDuration = TokioDuration::from_secs(60);

static WARNED_MONITOR_UNINIT: std::sync::Once = std::sync::Once::new();

fn resync_target_error_detail<E, R>(error: &SdkError<E, R>) -> Option<String>
where
    E: ProvideErrorMetadata,
{
    sanitize_resync_error_detail(error.code().unwrap_or(match error {
        SdkError::ConstructionFailure(_) => "failed to construct target request",
        SdkError::TimeoutError(_) => "target request timed out",
        SdkError::DispatchFailure(_) => "target dispatch failed",
        SdkError::ResponseError(_) => "invalid target response",
        SdkError::ServiceError(_) => "target service error",
        _ => "target request failed",
    }))
}

async fn finish_resync_workers(
    worker_txs: Vec<tokio::sync::mpsc::Sender<ReplicateObjectInfo>>,
    results_tx: tokio::sync::mpsc::Sender<TargetReplicationResyncStatus>,
    mut workers: JoinSet<()>,
    collector: JoinHandle<()>,
    cancellation_token: &CancellationToken,
) -> bool {
    drop(worker_txs);
    drop(results_tx);

    let mut aborted = false;
    let mut failed = false;
    loop {
        let result = tokio::select! {
            biased;
            () = cancellation_token.cancelled(), if !aborted => {
                workers.abort_all();
                aborted = true;
                continue;
            }
            result = workers.join_next() => result,
        };
        let Some(result) = result else {
            break;
        };
        if let Err(err) = result
            && !(aborted && err.is_cancelled())
        {
            failed = true;
            error!(
                event = EVENT_RESYNC_TASK_FAILED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                error = %err,
                "Replication resync worker failed"
            );
        }
    }

    // Results accepted before cancellation still contribute to the terminal snapshot.
    if let Err(err) = collector.await {
        error!(
            event = EVENT_RESYNC_TASK_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            error = %err,
            "Replication resync result collector failed"
        );
        return true;
    }
    failed
}

fn has_raw_status(err: &SdkError<HeadObjectError>, status: u16) -> bool {
    err.raw_response().is_some_and(|r| r.status().as_u16() == status)
}

fn is_head_405_error(err: &SdkError<HeadObjectError>) -> bool {
    has_raw_status(err, 405)
        || err
            .as_service_error()
            .and_then(|se| se.code())
            .is_some_and(|code| code.eq_ignore_ascii_case("MethodNotAllowed") || code == "405")
}

fn record_head405_retry_if_applicable<'a>(bucket: &'a str, err: &'a SdkError<HeadObjectError>) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        if is_head_405_error(err)
            && let Some(stats) = runtime_sources::replication_stats()
        {
            stats.inc_head405_retries(bucket).await;
        }
    })
}

fn record_replication_scanner_work_outcome_to(
    metrics: &rustfs_scanner_metrics::metrics::Metrics,
    is_site_peer: bool,
    status: &ReplicationStatusType,
) {
    let source = if is_site_peer {
        rustfs_scanner_metrics::metrics::ScannerWorkSource::SiteReplication
    } else {
        rustfs_scanner_metrics::metrics::ScannerWorkSource::BucketReplication
    };
    match status {
        ReplicationStatusType::Completed | ReplicationStatusType::CompletedLegacy => {
            metrics.record_scanner_source_executed(source, 1);
        }
        _ => {}
    }
}

fn raw_header_value(err: &SdkError<HeadObjectError>, name: &str) -> Option<String> {
    err.raw_response()
        .and_then(|response| response.headers().get(name))
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeleteMarkerHeadOutcome {
    Missing,
    Exists,
    Ambiguous,
}

fn classify_delete_marker_head_error(err: &SdkError<HeadObjectError>) -> DeleteMarkerHeadOutcome {
    let (is_not_found, code) = err
        .as_service_error()
        .map(|service_err| (service_err.is_not_found(), service_err.code()))
        .unwrap_or((false, None));

    // Prefer the raw HTTP status when present. HEAD responses commonly have no
    // body, and a contradictory XML code must not turn a 403/5xx into success.
    match err.raw_response().map(|response| response.status().as_u16()) {
        Some(404) => DeleteMarkerHeadOutcome::Missing,
        Some(405) => DeleteMarkerHeadOutcome::Exists,
        Some(_) => DeleteMarkerHeadOutcome::Ambiguous,
        None if is_not_found => DeleteMarkerHeadOutcome::Missing,
        None if !is_retryable_delete_replication_head_error(false, code) => DeleteMarkerHeadOutcome::Exists,
        None => DeleteMarkerHeadOutcome::Ambiguous,
    }
}

fn metadata_requires_existing_target(op_type: ReplicationType, object_info: &ObjectInfo) -> bool {
    op_type == ReplicationType::Metadata
        && object_info
            .user_defined
            .get(metadata_keys::REPLICATION_STATUS)
            .is_some_and(|status| status.eq_ignore_ascii_case(ReplicationStatusType::Replica.as_str()))
}

const METRIC_VERSION_IDENTITY_DRIFT_TOTAL: &str = "rustfs_replication_version_identity_drift_total";

/// How long a target stays quiet after reporting version-identity drift.
///
/// This used to be a plain "once per ARN per process": one line ever, which on
/// a long-lived server meant the single most important diagnostic for a
/// non-converging generic S3 target scrolled away hours before anyone looked
/// (rustfs#6822). Re-arming on an interval keeps the log bounded while leaving
/// the condition discoverable in any recent window.
const VERSION_IDENTITY_DRIFT_LOG_INTERVAL: TokioDuration = TokioDuration::from_secs(600);

/// When each source bucket and ARN last reported version-identity drift. Throttling is
/// advisory only — the metric still counts every drifting PUT.
type SourceTargetDriftTimes = HashMap<String, HashMap<String, Instant>>;
static VERSION_IDENTITY_WARNED_ARNS: LazyLock<StdMutex<SourceTargetDriftTimes>> = LazyLock::new(|| StdMutex::new(HashMap::new()));

/// Version purges a target refused for a reason a retry cannot change on its
/// own. Two shapes today:
///
/// - the peer denied the purge under object lock (#6850). A RustFS peer lets
///   a replicated purge through GOVERNANCE retention only when the
///   replication credentials hold `s3:BypassGovernanceRetention`, and never
///   through COMPLIANCE retention or legal hold; a generic S3 target applies
///   its own rules. Such a purge cannot succeed until the lock on the
///   replica lapses or the credentials gain the permission;
/// - the replica cannot be identified on a target that mints its own
///   version ids (rustfs/backlog#2340): no ledger entry and more than one
///   target version carries the source ETag, so any pick could destroy a
///   live generation. Only an operator (or the ledger catching up through
///   heal) changes that.
///
/// Retrying either every heal cycle only burns bandwidth and failure
/// counters. Entries suppress heal requeues for the backoff window; after it
/// expires one probe runs again, so the purge still converges on its own
/// once the condition lifts. In-process only: a restart costs at most one
/// extra probe per entry.
const PURGE_BACKOFF: std::time::Duration = std::time::Duration::from_secs(60 * 60);
const PURGE_BACKOFF_CACHE_MAX: usize = 4096;
type PurgeBackoffKey = (String, String, String);

struct DeferredPurge {
    deferred_at: std::time::Instant,
    deferred_arns: HashSet<String>,
}

static DEFERRED_PURGES: LazyLock<StdMutex<HashMap<PurgeBackoffKey, DeferredPurge>>> =
    LazyLock::new(|| StdMutex::new(HashMap::new()));

fn purge_backoff_key(dobj: &DeletedObjectReplicationInfo) -> PurgeBackoffKey {
    let version_id = dobj
        .delete_object
        .delete_marker_version_id
        .or(dobj.delete_object.version_id)
        .unwrap_or_default();
    (dobj.bucket.clone(), dobj.delete_object.object_name.clone(), version_id.to_string())
}

fn record_purge_backoff(dobj: &DeletedObjectReplicationInfo, arn: &str) {
    let mut deferred = DEFERRED_PURGES.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if deferred.len() >= PURGE_BACKOFF_CACHE_MAX {
        deferred.retain(|_, entry| entry.deferred_at.elapsed() < PURGE_BACKOFF);
    }
    let key = purge_backoff_key(dobj);
    if deferred.len() < PURGE_BACKOFF_CACHE_MAX || deferred.contains_key(&key) {
        let entry = deferred.entry(key).or_insert_with(|| DeferredPurge {
            deferred_at: std::time::Instant::now(),
            deferred_arns: HashSet::new(),
        });
        entry.deferred_at = std::time::Instant::now();
        entry.deferred_arns.insert(arn.to_string());
    }
    // Still full after dropping expired entries: skip recording — the purge
    // then simply keeps retrying, which is the pre-#6850 behavior.
}

/// Whether a heal requeue of this delete can only reach targets that
/// deferred it within the backoff window. A target the entry does not cover
/// (another peer, or one whose deferral expired) keeps the requeue flowing —
/// suppressing it would delay a purge that could succeed there.
pub(crate) fn purge_backoff_active(dobj: &DeletedObjectReplicationInfo) -> bool {
    let key = purge_backoff_key(dobj);
    let mut deferred = DEFERRED_PURGES.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    match deferred.get(&key) {
        Some(entry) if entry.deferred_at.elapsed() < PURGE_BACKOFF => {
            let admitted = dobj.admitted_target_arns();
            !admitted.is_empty() && admitted.iter().all(|arn| entry.deferred_arns.contains(arn))
        }
        Some(_) => {
            deferred.remove(&key);
            false
        }
        None => false,
    }
}

const REPLICA_ETAG_VERIFY_ENV: &str = "RUSTFS_REPLICATION_REPLICA_ETAG_VERIFY";

/// Escape hatch for a target whose 32-hex ETags are legitimately not the
/// content MD5 (e.g. a gateway hashing its own ciphertext without announcing
/// SSE in the response) — such a target would otherwise fail every object.
fn replica_etag_verification_enabled() -> bool {
    std::env::var(REPLICA_ETAG_VERIFY_ENV)
        .map(|v| !(v.eq_ignore_ascii_case("false") || v == "0"))
        .unwrap_or(true)
}

/// A 200 from the target is not proof the replica holds the source bytes: a
/// target that stores a transformed payload (e.g. undecoded `aws-chunked`
/// frames, #6853) returns the ETag of what it actually wrote. Reporting
/// COMPLETED over such a replica is silent corruption, so a decidable
/// mismatch fails the replication instead. Encrypted sources are exempt: an
/// SSE-C ciphertext passthrough sends ciphertext while the source ETag is the
/// plaintext MD5 (that path has its own HEAD-back audit), and a managed-SSE
/// source can carry either a content MD5 or an opaque fingerprint depending
/// on its scheme and writer version. A target can assign its own ETag. A managed-SSE source forwards no checksum either
/// (`replication_put_object_options`), so its replica has no post-PUT
/// content audit.
fn verify_single_part_replica(
    object_info: &ObjectInfo,
    response: &RemotePutObjectResponse,
    ciphertext_passthrough: bool,
) -> std::result::Result<(), std::io::Error> {
    if ciphertext_passthrough
        || !replication_source_etag_is_comparable(&object_info.user_defined)
        || !replica_etag_verification_enabled()
    {
        return Ok(());
    }
    if single_part_replica_etag_mismatch(object_info.etag.as_deref(), response.etag.as_deref()) {
        // The differing ETags go into the structured log; the error message
        // stays constant so same-cause failures bucket together downstream.
        warn!(
            event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            bucket = %object_info.bucket,
            object = %object_info.name,
            source_etag = ?object_info.etag,
            replica_etag = ?response.etag,
            operation = "verify_replica_etag",
            "Replication target operation failed"
        );
        return Err(std::io::Error::other(REPLICA_ETAG_MISMATCH_ERROR));
    }
    Ok(())
}

const REPLICA_ETAG_MISMATCH_ERROR: &str = "replica etag mismatch: the target persisted different bytes than were sent";

fn audit_target_version_identity(tgt_client: &TargetClient, source_version_id: &str, assigned_version_id: Option<&str>) {
    // Every write refreshes the cached verdict, so the convergence fallback
    // below (`replica_head_fallback`) knows whether a 404 on a
    // version-addressed HEAD can mean "replica missing" on this target.
    if let Some(capability) = version_identity_capability_from_put(source_version_id, assigned_version_id) {
        tgt_client.record_version_identity_capability(capability);
    }
    if !version_identity_drifted(source_version_id, assigned_version_id) {
        return;
    }
    counter!(METRIC_VERSION_IDENTITY_DRIFT_TOTAL).increment(1);
    if !version_identity_drift_log_due(&tgt_client.source_bucket, &tgt_client.arn, Instant::now()) {
        return;
    }
    // `error`, not `warn`: the target silently refuses the addressing scheme
    // every version-addressed delete and heal on it depends on, so replication
    // to it can never converge. At `warn` this sat below `DEFAULT_LOG_LEVEL`
    // and no default deployment ever saw the one line that explains why a
    // purged version is still on the target (rustfs#6822).
    error!(
        event = EVENT_REPLICATION_VERSION_IDENTITY_DRIFT,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
        arn = %tgt_client.arn,
        endpoint = %tgt_client.endpoint,
        sent_version_id = %source_version_id,
        assigned_version_id = assigned_version_id.unwrap_or("<none>"),
        "Replication target does not adopt source version ids; version-addressed replication cannot converge (run ?replication-check for details)"
    );
}

/// Whether this ARN's version-identity drift is due to be logged again at
/// `now`, re-arming the throttle when it is. Split out from the audit so the
/// interval policy is testable without a target client.
fn version_identity_drift_log_due(bucket: &str, arn: &str, now: Instant) -> bool {
    let mut warned = VERSION_IDENTITY_WARNED_ARNS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match warned.get(bucket).and_then(|entries| entries.get(arn)) {
        Some(last) if now.duration_since(*last) < VERSION_IDENTITY_DRIFT_LOG_INTERVAL => false,
        _ => {
            warned.entry(bucket.to_owned()).or_default().insert(arn.to_owned(), now);
            true
        }
    }
}

/// HEAD against a replication target on behalf of the replication worker
/// (resync/heal/delete convergence checks). This is NOT a client read proxy:
/// it must not touch the proxy metrics — those count only real GET/HEAD/
/// Tagging requests proxied for clients (see `replication_proxy.rs` /
/// `TargetClient::head_object_for_proxy`).
fn head_object_for_worker<'a>(
    target_client: &'a TargetClient,
    target_bucket: &'a str,
    object: &'a str,
    version_id: Option<String>,
) -> BoxFuture<'a, std::result::Result<HeadObjectOutput, HeadObjectSdkError>> {
    Box::pin(async move { target_client.head_object(target_bucket, object, version_id).await })
}

fn is_version_id_format_mismatch(err: &SdkError<HeadObjectError>) -> bool {
    let code = err.as_service_error().and_then(|se| se.code());
    let raw_status = err.raw_response().map(|r| r.status().as_u16());
    is_version_id_mismatch(code, raw_status)
}

/// A version-addressed HEAD rejected because the target cannot address the
/// source version id (AWS S3: bodiless 400). Narrower than
/// [`is_version_id_format_mismatch`]: a bodiless 403 may be a genuine
/// `s3:GetObjectVersion` denial, so it is not accepted where a mutation or a
/// completion verdict follows instead of another non-destructive HEAD.
fn rejects_source_version_id(err: &SdkError<HeadObjectError>) -> bool {
    is_version_id_format_mismatch(err) && !has_raw_status(err, 403)
}

/// S3 reports a current delete marker with a 404 and an explicit marker header.
fn latest_head_is_delete_marker(result: &std::result::Result<HeadObjectOutput, HeadObjectSdkError>) -> bool {
    match result {
        Ok(head) => head.delete_marker == Some(true),
        Err(err) => {
            matches!(
                classify_delete_marker_head_error(err),
                DeleteMarkerHeadOutcome::Missing | DeleteMarkerHeadOutcome::Exists
            ) && raw_header_value(err, "x-amz-delete-marker").as_deref() == Some("true")
        }
    }
}

fn mark_replication_target_offline_if_needed<'a>(
    target_client: &'a Arc<TargetClient>,
    err: &'a (impl Display + Sync + ?Sized),
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        if is_replication_target_offline_error(err) {
            ReplicationTargetStore::mark_target_offline_if_unreachable(target_client).await;
        }
    })
}

fn head_object_fallback<'a>(
    tgt_client: &'a TargetClient,
    object: &'a str,
) -> BoxFuture<'a, std::result::Result<Option<LocatedReplica>, HeadObjectSdkError>> {
    Box::pin(async move {
        match head_object_for_worker(tgt_client, &tgt_client.bucket, object, None).await {
            Ok(head) => Ok(Some(LocatedReplica {
                version_id: head.version_id.clone(),
                head,
                by: LocatedBy::CurrentVersion,
            })),
            Err(e) if head_object_not_found(&e) => Ok(None),
            Err(e) => Err(e),
        }
    })
}

/// A replica reached through [`replica_head_fallback`], with the version id
/// it was addressed by: the ledger or located id on a drifting target, or
/// whatever the current-version HEAD reported. Kept apart from the HEAD
/// output because a target may withhold `x-amz-version-id` on HEAD.
struct LocatedReplica {
    head: HeadObjectOutput,
    version_id: Option<String>,
    by: LocatedBy,
}

/// How [`replica_head_fallback`] reached a replica, which decides what may
/// confirm it (see [`located_replica_matches`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocatedBy {
    /// The target version the source ledger recorded for this version.
    Ledger { source_size: Option<i64> },
    /// A persisted per-write marker identifies the uploaded generation.
    SourceVersion { source_size: Option<i64> },
    /// The one candidate content identity left (`ListObjectVersions`).
    ContentIdentity,
    /// Several unclaimed versions carry the source ETag: the bytes are on the
    /// target, but which generation belongs to this source version is
    /// unknown, so the replica carries no version id to record or mutate.
    AmbiguousContent,
    /// Whatever version is current under the key (AWS-style fallback):
    /// nothing ties it to this source version but an ETag match.
    CurrentVersion,
}

/// How this source version recognises its replica on a target. `None` when
/// the source carries nothing to compare (no ETag on a plaintext source).
pub(super) fn replica_identity(object_info: &ObjectInfo) -> Option<ReplicaIdentity<'_>> {
    let etag = object_info.etag.as_deref().filter(|etag| !etag.trim().is_empty());
    if replication_source_etag_is_comparable(&object_info.user_defined) {
        return etag.map(ReplicaIdentity::Etag);
    }
    // Same byte count the replication PUT sends: SSE-C passes the stored
    // ciphertext through, managed SSE sends the decrypted plaintext.
    let size = if replication_object_is_ssec_encrypted(&object_info.user_defined) {
        object_info.size
    } else {
        object_info.get_actual_size().ok()?
    };
    match object_info.mod_time {
        Some(mod_time) if size >= 0 => Some(ReplicaIdentity::Encrypted {
            etag,
            shape: EncryptedReplicaShape {
                size,
                not_before_secs: mod_time.unix_timestamp(),
            },
        }),
        _ => etag.map(ReplicaIdentity::Etag),
    }
}

/// Whether a replica reached through [`replica_head_fallback`] holds this
/// source version. An ETag match always does. For an encrypted source on a
/// target that computes its own ETag, the shape does too — but only for a
/// replica the ledger or content identity singled out, never for whichever
/// version happens to be current. A destination using KMS can replace a
/// plaintext ETag. Require a confirmed write marker or ledger id and the
/// exact source size in that case.
fn located_replica_matches(identity: Option<&ReplicaIdentity<'_>>, located: &LocatedReplica) -> bool {
    let Some(identity) = identity else {
        return false;
    };
    let head = &located.head;
    if matches!(located.by, LocatedBy::SourceVersion { .. })
        && let ReplicaIdentity::Encrypted { shape, .. } = identity
    {
        return head.content_length() == Some(shape.size);
    }
    if let LocatedBy::SourceVersion { source_size: Some(size) } | LocatedBy::Ledger { source_size: Some(size) } = located.by
        && matches!(identity, ReplicaIdentity::Etag(_))
        && head
            .server_side_encryption()
            .is_some_and(|sse| matches!(sse.as_str(), "aws:kms" | "aws:kms:dsse"))
    {
        return size >= 0 && head.content_length() == Some(size);
    }
    match identity.evidence(head.e_tag(), head.content_length(), head.last_modified()) {
        Some(ReplicaEvidence::Etag) => true,
        Some(ReplicaEvidence::Shape) => located.by != LocatedBy::CurrentVersion,
        None => recorded_replica_size_matches(identity, located),
    }
}

/// The ledger names a replica by the id the target assigned when it was
/// uploaded, so only proof of different bytes refutes it: two plain MD5 ETags
/// that differ. A replica uploaded in a part layout the source ETag does not
/// describe reports another ETag for the same bytes; its exact size confirms
/// it instead.
fn recorded_replica_size_matches(identity: &ReplicaIdentity<'_>, located: &LocatedReplica) -> bool {
    let (LocatedBy::Ledger { source_size: Some(size) }, ReplicaIdentity::Etag(source_etag)) = (located.by, identity) else {
        return false;
    };
    size >= 0
        && located.head.content_length() == Some(size)
        && !single_part_replica_etag_mismatch(Some(source_etag), located.head.e_tag())
}

/// A definite permission denial of `ListObjectVersions`, as opposed to a
/// failure that says nothing about the replica (throttling, 5xx, transport).
fn listing_denied(err: &ListObjectVersionsSdkError) -> bool {
    err.raw_response().is_some_and(|response| response.status().as_u16() == 403)
        || err
            .as_service_error()
            .and_then(|se| se.code())
            .is_some_and(|code| code == "AccessDenied")
}

pub(super) fn head_object_not_found(err: &HeadObjectSdkError) -> bool {
    err.as_service_error().is_some_and(|se| se.is_not_found()) || has_raw_status(err, 404)
}

/// Target version ids other versions of the same source key already claim
/// through their ledgers, for one target. Content identity alone cannot tell
/// two same-bytes generations apart on a target that mints its own ids; the
/// sibling ledgers can — a candidate a sibling recorded is that sibling's
/// replica, never this version's.
#[async_trait::async_trait]
pub(crate) trait SiblingLedger: Send + Sync {
    async fn claimed_target_versions(&self, bucket: &str, object: &str, exclude: Option<Uuid>, arn: &str) -> HashSet<String>;
}

/// No sibling knowledge: every content match stays a candidate. For paths
/// that only count replicas and never mutate them (resync verification), and
/// for tests.
pub(crate) struct NoSiblingLedger;

#[async_trait::async_trait]
impl SiblingLedger for NoSiblingLedger {
    async fn claimed_target_versions(&self, _bucket: &str, _object: &str, _exclude: Option<Uuid>, _arn: &str) -> HashSet<String> {
        HashSet::new()
    }
}

/// Source-side sibling ledgers: one listing of the exact key. Bounded to a
/// page; a key with more generations than that keeps every candidate, which
/// only ever makes the caller refuse (ambiguous), never guess.
const SIBLING_LEDGER_MAX_VERSIONS: i32 = 1000;

#[async_trait::async_trait]
impl<S: ReplicationStorage> SiblingLedger for Arc<S> {
    async fn claimed_target_versions(&self, bucket: &str, object: &str, exclude: Option<Uuid>, arn: &str) -> HashSet<String> {
        let listed = match self
            .clone()
            .list_object_versions(bucket, object, None, None, None, SIBLING_LEDGER_MAX_VERSIONS)
            .await
        {
            Ok(listed) => listed,
            Err(error) => {
                debug!(
                    event = EVENT_RESYNC_RUNTIME_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket,
                    object,
                    error = %error,
                    reason = "sibling_ledger_listing_failed",
                    "Could not list sibling versions for the target-version ledger"
                );
                return HashSet::new();
            }
        };
        listed
            .objects
            .iter()
            .filter(|info| info.name == object && info.version_id != exclude)
            .filter_map(|info| ledger_target_version_id(&info.user_defined, arn))
            .collect()
    }
}

/// The version id a drifting target assigned to this object version, as the
/// source's persisted ledger records it for `arn` (see
/// `SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX`). `None` when nothing is
/// recorded or the record is inconsistent across the dual internal prefixes
/// (callers then fall back to content identity, never to a guess).
fn ledger_target_version_id(user_defined: &HashMap<String, String>, arn: &str) -> Option<String> {
    let (ledger, corrupt) = replication_target_versions(user_defined);
    if corrupt {
        return None;
    }
    ledger.get(arn).cloned()
}

/// How many former targets' recorded ids one lookup tries.
const FORMER_TARGET_VERSION_IDS_MAX: usize = 4;

/// Target version ids the ledger recorded for this object version under
/// targets the bucket no longer has. A target that is removed and added again
/// gets a new ARN, while the id its bucket assigned to the replica stays
/// recorded under the former one; on that bucket the id still addresses the
/// replica exactly, whatever its ETag. Ids recorded for targets the bucket
/// still publishes a client for belong to other buckets and are skipped; the
/// cache alone is read, because reloading the bucket's targets for an ARN
/// that is gone would replace every client in use. Empty when the ledger is
/// inconsistent.
async fn former_target_version_ids(bucket: &str, user_defined: &HashMap<String, String>, arn: &str) -> Vec<String> {
    let (ledger, corrupt) = replication_target_versions(user_defined);
    if corrupt {
        return Vec::new();
    }
    let mut recorded: Vec<_> = ledger
        .into_iter()
        .filter(|(recorded_arn, version_id)| recorded_arn != arn && version_id != "null")
        .collect();
    recorded.sort();
    let mut former = Vec::new();
    for (recorded_arn, version_id) in recorded {
        if former.len() == FORMER_TARGET_VERSION_IDS_MAX {
            break;
        }
        if former.contains(&version_id)
            || ReplicationTargetStore::published_target_client(bucket, &recorded_arn)
                .await
                .is_some()
        {
            continue;
        }
        former.push(version_id);
    }
    former
}

/// Whether the target stored `head` no earlier than the source version was
/// written, as every replica of it is. A record carried over from the version
/// this one was copied from names a replica that is older.
fn replica_not_older_than_source(head: &HeadObjectOutput, source: &ObjectInfo) -> bool {
    match (head.last_modified(), source.mod_time) {
        (Some(written), Some(mod_time)) => written.secs() >= mod_time.unix_timestamp(),
        _ => false,
    }
}

/// The source side of a replica lookup: which version is being matched and
/// what the source already recorded about it on this target.
struct ReplicaSource<'a> {
    bucket: &'a str,
    object: &'a str,
    version_id: Option<Uuid>,
    identity: Option<ReplicaIdentity<'a>>,
    ledger_version_id: Option<&'a str>,
    /// The source version as stored, when the caller has read it: its size
    /// and the ids recorded for former targets.
    source_object: Option<&'a ObjectInfo>,
    origin_replay_object: Option<&'a ObjectInfo>,
}

const REPLICA_WRITE_DEFERRED: &str = "unattempted";

const AMBIGUOUS_REPLICA_ERROR: &str =
    "replica identity is ambiguous on the target: several versions carry the source content and no target version is recorded";

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplicaWrite {
    Initial,
    Deferred,
    Replay,
}

// After a successful marker lookup, only a saved baseline or a per-write
// id can distinguish a replica from user metadata containing the public UUID.
fn has_replica_write_record(history: Option<&str>) -> bool {
    !matches!(history, None | Some("unknown"))
}

fn replica_write_unsettled(info: &ObjectInfo, arn: &str) -> bool {
    matches!(
        info.target_replication_status(arn),
        ReplicationStatusType::Pending | ReplicationStatusType::Failed
    )
}

fn replica_lookup_error(error: &HeadObjectSdkError) -> String {
    if std::error::Error::source(error.as_ref()).is_some_and(|cause| cause.is::<ReplicaOriginIndeterminate>()) {
        return REPLICA_ORIGIN_INDETERMINATE.to_string();
    }
    error.to_string()
}

/// Second look at a replica whose version-addressed HEAD failed, for the two
/// target shapes where that failure is not a verdict on the replica:
///
/// - AWS-style 400/403 (the RustFS uuid is rejected as malformed) and
/// - 404 on a target that mints its own version ids (the Wasabi shape,
///   rustfs/backlog#2340): the source id never existed there.
///
/// Both HEAD the id the source ledger recorded for this target first. Without
/// one, both locate the replica by exact key and content identity through
/// ListObjectVersions and HEAD the id the target assigned — the Wasabi shape
/// once the target is known to mint ids, the AWS shape always, since a target
/// that rejects the source id mints its own. An encrypted source's ETag never
/// matches a target-computed one (docs/operations/encrypted-etags.md), so
/// only a unique shape match can stand in for it. Without this, every heal,
/// MRF retry and existing-object resync re-drive PUTs the object again and
/// mints one more target version; re-driving the noncurrent versions of a key
/// that way also leaves an older generation current on the target. The AWS
/// shape still HEADs the current version without a version id (callers
/// compare ETags) when content identity is disabled, there is no source
/// identity, or the target denies the listing or the located version's HEAD
/// (403); any other listing failure is returned as an error (retry later).
///
/// Several same-ETag candidates prove the bytes are on the target but not
/// which generation is this version's: the replica is returned as
/// [`LocatedBy::AmbiguousContent`] without a version id, so no caller records
/// it in the ledger or writes metadata onto a sibling's replica.
///
/// `content_identity` is the sibling-ledger view used to disown candidates
/// other source versions already claim; `None` disables content identity
/// altogether — a fresh write (`ReplicationType::Object`) has no replica to
/// find, and a same-bytes older generation would be mistaken for one.
///
/// `None` when the error stands as-is: a real miss on an adopting target, or
/// a target whose identity contract is still unknown. A failed lookup is
/// returned as a HEAD-shaped error so callers keep their "target operation
/// failed" handling (retry later) instead of re-driving the PUT.
fn replica_head_fallback<'a>(
    tgt_client: &'a TargetClient,
    source: ReplicaSource<'a>,
    content_identity: Option<&'a dyn SiblingLedger>,
    err: &'a HeadObjectSdkError,
) -> BoxFuture<'a, Option<std::result::Result<Option<LocatedReplica>, HeadObjectSdkError>>> {
    Box::pin(async move {
        let ReplicaSource {
            bucket: source_bucket,
            object,
            version_id: source_version_id,
            identity,
            ledger_version_id,
            source_object,
            origin_replay_object,
        } = source;
        let source_size = source_object.and_then(|info| info.get_actual_size().ok());
        let format_mismatch = is_version_id_format_mismatch(err);
        if !format_mismatch && !head_object_not_found(err) {
            return None;
        }
        // A target that rejects the source id cannot address it: it mints its
        // own ids. Learn it here too, so a later purge on this client
        // addresses the replica it locates instead of the source id.
        if rejects_source_version_id(err) {
            tgt_client.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        }
        if let Some(ledger_version_id) = ledger_version_id {
            // A ledger entry is direct evidence of the identity contract; it
            // survives a restart while the runtime verdict cache does not.
            tgt_client.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
            match head_object_for_worker(tgt_client, &tgt_client.bucket, object, Some(ledger_version_id.to_string())).await {
                Ok(head) => {
                    return Some(Ok(Some(LocatedReplica {
                        head,
                        version_id: Some(ledger_version_id.to_string()),
                        by: LocatedBy::Ledger { source_size },
                    })));
                }
                // The recorded version is gone: fall through to content identity
                // before concluding that the replica is missing.
                Err(e) if head_object_not_found(&e) || is_version_id_format_mismatch(&e) => {}
                Err(e) => return Some(Err(e)),
            }
        }
        // A target that adopts source ids would have answered the source id,
        // and a fresh write has no replica to find (`content_identity`).
        if tgt_client.uses_replica_source_version_marker()
            && let Some(siblings) = content_identity
            && let Some(source_object) = source_object
        {
            // A target added again after its removal has no ledger entry of
            // its own yet, but its bucket still holds the replica under the
            // id recorded for the former target. That id is exact where
            // content identity is not: same-size encrypted generations share
            // a shape, and some replicas report another ETag than the source.
            let former = former_target_version_ids(source_bucket, &source_object.user_defined, &tgt_client.arn).await;
            // A same-content sibling without a record of its own may already
            // have adopted this replica for this target by content; a second
            // owner would let either one's permanent delete remove it.
            let claimed = if former.is_empty() {
                HashSet::new()
            } else {
                siblings
                    .claimed_target_versions(source_bucket, object, source_version_id, &tgt_client.arn)
                    .await
            };
            for former_version_id in former.into_iter().filter(|id| !claimed.contains(id)) {
                match head_object_for_worker(tgt_client, &tgt_client.bucket, object, Some(former_version_id.clone())).await {
                    Ok(head) => {
                        let written_for_this_version = replica_not_older_than_source(&head, source_object);
                        let located = LocatedReplica {
                            head,
                            version_id: Some(former_version_id),
                            by: LocatedBy::Ledger { source_size },
                        };
                        if written_for_this_version && located_replica_matches(identity.as_ref(), &located) {
                            tgt_client.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
                            return Some(Ok(Some(located)));
                        }
                    }
                    // Recorded on another bucket: unknown here.
                    Err(e) if head_object_not_found(&e) || is_version_id_format_mismatch(&e) => {}
                    Err(e) => return Some(Err(e)),
                }
            }
        }
        if tgt_client.uses_replica_source_version_marker()
            && let Some(version) = source_version_id.filter(|id| !id.is_nil())
        {
            if let Some(source_object) = origin_replay_object {
                let suffix = tgt_client.replica_history_suffix(version);
                let history = get_consistent_str(&source_object.user_defined, &suffix);
                if contains_key_str(&source_object.user_defined, &suffix) && history.is_none() {
                    return Some(Err(Box::new(SdkError::construction_failure(
                        ReplicaOriginIndeterminate::IncompleteHistory,
                    ))));
                }
                let claimed = match content_identity {
                    Some(siblings) => {
                        siblings
                            .claimed_target_versions(source_bucket, object, Some(version), &tgt_client.arn)
                            .await
                    }
                    None => HashSet::new(),
                };
                return Some(
                    tgt_client
                        .replica_with_source_version(object, version, identity, history, &claimed)
                        .await
                        .and_then(|result| {
                            result
                                .map(|(assigned, head)| {
                                    if !has_replica_write_record(history) {
                                        return Err(Box::new(SdkError::construction_failure(
                                            ReplicaOriginIndeterminate::IncompleteHistory,
                                        )));
                                    }
                                    let located = LocatedReplica {
                                        head,
                                        version_id: Some(assigned),
                                        by: LocatedBy::SourceVersion {
                                            source_size: source_object.get_actual_size().ok(),
                                        },
                                    };
                                    if !located_replica_matches(identity.as_ref(), &located) {
                                        return Err(Box::new(SdkError::construction_failure(
                                            ReplicaOriginIndeterminate::UnexpectedContent,
                                        )));
                                    }
                                    Ok(located)
                                })
                                .transpose()
                        }),
                );
            }
            // An initial object transfer already knows it has not sent this
            // version. A current-version HEAD by content can find a sibling.
            if content_identity.is_none() {
                return Some(if format_mismatch {
                    head_object_fallback(tgt_client, object).await.map(|_| None)
                } else {
                    Ok(None)
                });
            }
        }
        if format_mismatch {
            // The current version is one generation of the key, not this
            // one's replica: matching against it reads every noncurrent
            // version as missing, and each re-PUT becomes the target's
            // current version. Only a lookup without content identity, or
            // without anything to identify, settles for it.
            if content_identity.is_none() || identity.is_none() {
                return Some(head_object_fallback(tgt_client, object).await);
            }
        } else if !tgt_client.version_identity_capability().version_addressing_unreliable() {
            return None;
        }
        let siblings = content_identity?;
        let identity = identity?;
        let candidates = match tgt_client.replica_candidates(&tgt_client.bucket, object, &identity).await {
            Ok(candidates) => Ok(candidates),
            // A target that refused the version-addressed HEAD (a bodiless 403
            // can be a permission denial) may deny the listing too: keep the
            // current-version fallback, which re-PUTs, instead of stalling.
            // Any other failure (throttling, 5xx, timeout) says nothing about
            // the replica and is retried later: a re-PUT here would make an
            // older generation current on a target that orders by upload time.
            Err(list_err) if format_mismatch && listing_denied(&list_err) => {
                return Some(head_object_fallback(tgt_client, object).await);
            }
            Err(list_err) => Err(list_err),
        };
        Some(match candidates {
            Ok(candidates) => {
                let (location, evidence) =
                    disowned_replica_location(siblings, &tgt_client.arn, source_bucket, object, source_version_id, candidates)
                        .await;
                // Several same-ETag versions all hold the source bytes, so any of
                // them proves the replica exists. Several same-shape versions do
                // not: re-PUT rather than adopt the wrong generation.
                let assigned_version_id = match (&location, evidence) {
                    (ReplicaLocation::Ambiguous { .. }, ReplicaEvidence::Shape) => None,
                    _ => location.any_version_id(),
                };
                let ambiguous = matches!(location, ReplicaLocation::Ambiguous { .. });
                if let Some(assigned_version_id) = assigned_version_id
                    && source_version_id.is_none_or(|source| source.to_string() != assigned_version_id)
                {
                    // The replica carries an id the target assigned.
                    tgt_client.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
                }
                match assigned_version_id {
                    Some(assigned_version_id) => {
                        debug!(
                            event = EVENT_REPLICATION_DRIFTED_REPLICA_LOCATED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %tgt_client.bucket,
                            object = %object,
                            arn = %tgt_client.arn,
                            assigned_version_id = %assigned_version_id,
                            ambiguous,
                            evidence = ?evidence,
                            "Located replica by content identity on a target that mints its own version ids"
                        );
                        match head_object_for_worker(
                            tgt_client,
                            &tgt_client.bucket,
                            object,
                            Some(assigned_version_id.to_string()),
                        )
                        .await
                        {
                            Ok(head) if ambiguous => Ok(Some(LocatedReplica {
                                head,
                                version_id: None,
                                by: LocatedBy::AmbiguousContent,
                            })),
                            Ok(head) => Ok(Some(LocatedReplica {
                                head,
                                version_id: Some(assigned_version_id.to_string()),
                                by: LocatedBy::ContentIdentity,
                            })),
                            // The located version disappeared between LIST and HEAD.
                            Err(e) if head_object_not_found(&e) => Ok(None),
                            // Listing allowed but GetObjectVersion denied: same
                            // denial rule as a denied listing above.
                            Err(e) if format_mismatch && has_raw_status(&e, 403) => {
                                return Some(head_object_fallback(tgt_client, object).await);
                            }
                            Err(e) => Err(e),
                        }
                    }
                    None => Ok(None),
                }
            }
            Err(list_err) => Err(Box::new(SdkError::construction_failure(*list_err))),
        })
    })
}

/// Content-identity candidates minus those other source versions of the key
/// already claim through their ledgers. The sibling listing is only paid for
/// when there is a candidate to disown.
fn disowned_replica_location<'a>(
    siblings: &'a dyn SiblingLedger,
    arn: &'a str,
    source_bucket: &'a str,
    object: &'a str,
    source_version_id: Option<Uuid>,
    candidates: ReplicaCandidates,
) -> BoxFuture<'a, (ReplicaLocation, ReplicaEvidence)> {
    Box::pin(async move {
        if candidates.is_empty() {
            return (ReplicaLocation::Missing, ReplicaEvidence::Etag);
        }
        let claimed = siblings
            .claimed_target_versions(source_bucket, object, source_version_id, arn)
            .await;
        candidates.locate(&claimed)
    })
}

/// The id the target assigned to a located replica when it is not the source
/// id, i.e. the ledger entry this replica needs. `None` on an adopting target
/// (nothing to record) or when no version id is known.
fn drifted_replica_version_id(replica: &LocatedReplica, source_version_id: Option<Uuid>) -> Option<&str> {
    let assigned = replica.version_id.as_deref().filter(|id| !id.is_empty())?;
    let source_version_id = source_version_id.map(|version_id| version_id.to_string());
    (source_version_id.as_deref() != Some(assigned)).then_some(assigned)
}

/// One failed metadata-only operation against a located replica, named by
/// the S3 operation so same-cause failures bucket together downstream.
#[derive(Debug)]
struct ReplicaMetadataSyncError {
    operation: &'static str,
    source: String,
}

impl ReplicaMetadataSyncError {
    fn io(operation: &'static str, source: impl Display) -> std::io::Error {
        std::io::Error::other(Self {
            operation,
            source: source.to_string(),
        })
    }
}

impl Display for ReplicaMetadataSyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} failed: {}", self.operation, self.source)
    }
}

impl std::error::Error for ReplicaMetadataSyncError {}

fn user_defined_value<'a>(user_defined: &'a HashMap<String, String>, name: &str) -> Option<&'a str> {
    user_defined
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
        .filter(|value| !value.is_empty())
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct ExpiredRetentionRejection(String);

/// The target accepted a part of an upload created with CRC32 but did not
/// return its checksum, so CompleteMultipartUpload cannot list it.
#[derive(Debug, thiserror::Error)]
#[error("target returned no CRC32 for part {part_number} of an upload created with CRC32")]
struct MissingPartChecksum {
    part_number: i32,
}

fn upload_target_error(error: S3ClientError, retain_until: OffsetDateTime) -> std::io::Error {
    if expired_retention_rejection(
        retain_until,
        OffsetDateTime::now_utc(),
        error.status_code.map(|status| status.as_u16()),
        error.code.as_deref(),
        error.message.as_deref(),
    ) {
        return std::io::Error::other(ExpiredRetentionRejection(error.to_string()));
    }
    std::io::Error::other(error.to_string())
}

fn source_retention_deadline(source: &ObjectInfo) -> Option<&str> {
    source
        .user_defined
        .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
        .or_else(|| source.user_defined.get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE))
        .map(String::as_str)
        .filter(|deadline| !deadline.is_empty())
}

/// Borrow the ARN and decode the destination from each alias for this deadline.
fn retention_rejection_aliases<'a>(
    source: &'a ObjectInfo,
    deadline: &'a str,
) -> impl Iterator<Item = (&'a str, Option<[u8; 32]>)> {
    let prefix = SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX;
    source.user_defined.iter().filter_map(move |(key, value)| {
        let suffix = strip_internal_prefix_preserving_case(key)?;
        let (stored_prefix, arn) = suffix.split_at_checked(prefix.len())?;
        if !stored_prefix.eq_ignore_ascii_case(prefix) || arn.is_empty() {
            return None;
        }
        // Date-only records cannot identify the destination that rejected them.
        let fingerprint = value.split_once('|').and_then(|(fingerprint, stored_deadline)| {
            if stored_deadline != deadline || fingerprint.len() != 64 {
                return None;
            }
            let mut bytes = [0; 32];
            faster_hex::hex_decode(fingerprint.as_bytes(), &mut bytes).ok()?;
            Some(bytes)
        });
        Some((arn, fingerprint))
    })
}

fn recorded_retention_rejection(source: &ObjectInfo, arn: &str, status: &ReplicationStatusType) -> Option<[u8; 32]> {
    if *status != ReplicationStatusType::Failed {
        return None;
    }
    let deadline = source_retention_deadline(source)?;

    let mut aliases =
        retention_rejection_aliases(source, deadline).filter_map(|(target, fingerprint)| (target == arn).then_some(fingerprint));
    let fingerprint = aliases.next()??;
    aliases.all(|alias| alias == Some(fingerprint)).then_some(fingerprint)
}

fn target_retention_retry_blocked(source: &ObjectInfo, target: &TargetClient, status: &ReplicationStatusType) -> bool {
    recorded_retention_rejection(source, &target.arn, status)
        .is_some_and(|fingerprint| replication_destination_matches(&fingerprint, target))
}

pub(super) async fn filter_expired_retention_retries(
    source: &ObjectInfo,
    statuses: &HashMap<String, ReplicationStatusType>,
    decision: &mut ReplicateDecision,
    mut resync: Option<&mut ResyncDecision>,
) {
    if source.delete_marker || !source.version_purge_status.is_empty() {
        return;
    }
    let Some(deadline) = source_retention_deadline(source) else {
        return;
    };
    if !statuses.values().any(|status| *status == ReplicationStatusType::Failed) {
        return;
    }

    let mut aliases = HashMap::new();
    for (arn, fingerprint) in retention_rejection_aliases(source, deadline) {
        if statuses.get(arn) == Some(&ReplicationStatusType::Failed) {
            aliases
                .entry(arn)
                .and_modify(|recorded| {
                    if *recorded != fingerprint {
                        *recorded = None;
                    }
                })
                .or_insert(fingerprint);
        }
    }

    let mut suppressed = false;
    for (arn, fingerprint) in aliases {
        let Some(fingerprint) = fingerprint else { continue };
        if !ReplicationTargetStore::remote_target_client(&source.bucket, arn)
            .await
            .is_some_and(|client| replication_destination_matches(&fingerprint, &client))
        {
            continue;
        }
        suppressed |= decision.targets_map.remove(arn).is_some();
        if let Some(resync) = resync.as_deref_mut() {
            suppressed |= resync.targets.remove(arn).is_some();
        }
    }

    if suppressed && let Some(resync) = resync {
        decision.targets_map.retain(|arn, _| {
            !matches!(
                statuses.get(arn),
                Some(ReplicationStatusType::Completed | ReplicationStatusType::CompletedLegacy)
            ) || resync.must_resync_target(arn)
        });
    }
}

fn record_expired_retention_rejection(
    rinfo: &mut ReplicatedTargetInfo,
    source: &ObjectInfo,
    target: &TargetClient,
    err: &std::io::Error,
) {
    if err.get_ref().is_some_and(|error| error.is::<ExpiredRetentionRejection>()) {
        rinfo.expired_retention_rejection = source_retention_deadline(source).map(|deadline| {
            let fingerprint = rustfs_utils::crypto::hex(replication_destination_fingerprint(target));
            format!("{fingerprint}|{deadline}")
        });
    }
}

/// Bring a located replica's tags and Object Lock state in line with the
/// source version through the metadata-only S3 operations, addressing the
/// version the target assigned.
///
/// The regular metadata transport re-PUTs the object with the source version
/// id, which an id-adopting target applies in place. A target that mints its
/// own ids would answer that PUT with one more version (and keep the old
/// one), so the replica's tags never changed and the target grew a duplicate
/// per update (rustfs/backlog#2340). A `Metadata` attempt always applies the
/// source tags; retention and legal hold are applied when the HEAD shows a
/// difference (retention is only ever extended here — shortening or clearing
/// it needs a governance bypass the replication client does not hold, so the
/// replica keeps its longer window and the difference is logged). Heal and
/// resync attempts only touch what the HEAD proves diverged.
fn sync_drifted_replica_metadata<'a>(
    tgt_client: &'a TargetClient,
    object: &'a str,
    source: &'a ObjectInfo,
    located: &'a LocatedReplica,
    op_type: ReplicationType,
) -> BoxFuture<'a, std::io::Result<ReplicationAction>> {
    Box::pin(async move {
        let version_id = located.version_id.clone();
        let replica = &located.head;
        let mut applied = false;

        let source_tags = ReplicationTagFilter::decode_tags_to_map(&source.user_tags);
        let source_tag_count = i32::try_from(source_tags.len()).unwrap_or(i32::MAX);
        if op_type == ReplicationType::Metadata || replica.tag_count.unwrap_or_default() != source_tag_count {
            if source_tags.is_empty() {
                if replica.tag_count.unwrap_or_default() > 0 {
                    tgt_client
                        .delete_object_tagging(&tgt_client.bucket, object, version_id.clone())
                        .await
                        .map_err(|e| ReplicaMetadataSyncError::io("delete_object_tagging", e))?;
                    applied = true;
                }
            } else {
                let mut tag_set: Vec<(String, String)> = source_tags.into_iter().collect();
                tag_set.sort();
                let tagging = Tagging::builder()
                    .set_tag_set(Some(
                        tag_set
                            .into_iter()
                            .map(|(key, value)| Tag::builder().key(key).value(value).build())
                            .collect::<std::result::Result<Vec<_>, _>>()
                            .map_err(|e| ReplicaMetadataSyncError::io("build_tag", e))?,
                    ))
                    .build()
                    .map_err(|e| ReplicaMetadataSyncError::io("build_tag_set", e))?;
                tgt_client
                    .put_object_tagging(&tgt_client.bucket, object, version_id.clone(), tagging)
                    .await
                    .map_err(|e| ReplicaMetadataSyncError::io("put_object_tagging", e))?;
                applied = true;
            }
        }

        let source_mode = user_defined_value(&source.user_defined, AMZ_OBJECT_LOCK_MODE);
        let source_retain_until = user_defined_value(&source.user_defined, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE)
            .and_then(|value| OffsetDateTime::parse(value, &Rfc3339).ok());
        match (source_mode, source_retain_until) {
            (Some(mode), Some(retain_until)) => {
                let replica_mode = replica.object_lock_mode.as_ref().map(|mode| mode.as_str());
                let replica_retain_until = replica.object_lock_retain_until_date.as_ref().map(|date| date.secs());
                let retention_differs = !replica_mode.is_some_and(|replica_mode| replica_mode.eq_ignore_ascii_case(mode))
                    || replica_retain_until != Some(retain_until.unix_timestamp());
                if retention_differs {
                    if replica_retain_until.is_some_and(|current| current > retain_until.unix_timestamp()) {
                        debug!(
                            event = EVENT_REPLICATION_DRIFTED_REPLICA_METADATA_SYNCED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %tgt_client.bucket,
                            object = %object,
                            arn = %tgt_client.arn,
                            reason = "retention_shortening_requires_bypass",
                            "Replica retention is longer than the source's; left unchanged"
                        );
                    } else {
                        let mode = ObjectLockRetentionMode::from(mode.to_ascii_uppercase().as_str());
                        tgt_client
                            .put_object_retention(
                                &tgt_client.bucket,
                                object,
                                version_id.clone(),
                                mode,
                                aws_sdk_s3::primitives::DateTime::from_secs(retain_until.unix_timestamp()),
                            )
                            .await
                            .map_err(|e| {
                                if let SdkError::ServiceError(service) = e.as_ref()
                                    && expired_retention_rejection(
                                        retain_until,
                                        OffsetDateTime::now_utc(),
                                        Some(service.raw().status().as_u16()),
                                        service.err().code(),
                                        service.err().message(),
                                    )
                                {
                                    return std::io::Error::other(ExpiredRetentionRejection(
                                        "put_object_retention: retain until date must be in the future".to_string(),
                                    ));
                                }
                                ReplicaMetadataSyncError::io("put_object_retention", e)
                            })?;
                        applied = true;
                    }
                }
            }
            _ => {
                if replica.object_lock_mode.is_some() {
                    debug!(
                        event = EVENT_REPLICATION_DRIFTED_REPLICA_METADATA_SYNCED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %tgt_client.bucket,
                        object = %object,
                        arn = %tgt_client.arn,
                        reason = "retention_clear_requires_bypass",
                        "Replica retention has no source counterpart; left unchanged"
                    );
                }
            }
        }

        let source_legal_hold = user_defined_value(&source.user_defined, AMZ_OBJECT_LOCK_LEGAL_HOLD)
            .is_some_and(|value| value.eq_ignore_ascii_case("ON"));
        let replica_legal_hold = replica
            .object_lock_legal_hold_status
            .as_ref()
            .is_some_and(|status| status.as_str().eq_ignore_ascii_case("ON"));
        if source_legal_hold != replica_legal_hold {
            let status = if source_legal_hold {
                ObjectLockLegalHoldStatus::On
            } else {
                ObjectLockLegalHoldStatus::Off
            };
            tgt_client
                .put_object_legal_hold(&tgt_client.bucket, object, version_id.clone(), status)
                .await
                .map_err(|e| ReplicaMetadataSyncError::io("put_object_legal_hold", e))?;
            applied = true;
        }

        if applied {
            debug!(
                event = EVENT_REPLICATION_DRIFTED_REPLICA_METADATA_SYNCED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                bucket = %tgt_client.bucket,
                object = %object,
                arn = %tgt_client.arn,
                assigned_version_id = version_id.as_deref().unwrap_or("<none>"),
                "Synced replica metadata in place on a target that mints its own version ids"
            );
            Ok(ReplicationAction::Metadata)
        } else {
            Ok(ReplicationAction::None)
        }
    })
}

/// Resolve the N2 fail-closed gate for an SSE-C passthrough attempt against
/// this target. Returns `Some(audit_required)` when replication may proceed;
/// on a freshly-flagged header-dropping target it settles `rinfo` as FAILED
/// (no PUT is ever sent — the object stays on the normal MRF retry channel
/// and re-audits once the verdict's TTL expires or replication-check
/// re-probes the target) and returns `None`.
fn resolve_ssec_passthrough_gate(
    ssec: bool,
    tgt_client: &TargetClient,
    bucket: &str,
    object: &str,
    rinfo: &mut ReplicatedTargetInfo,
) -> Option<bool> {
    let (capability, expired) = tgt_client.ssec_passthrough_capability();
    match ssec_passthrough_gate(ssec, capability, expired) {
        SsecPassthroughGate::Proceed => Some(false),
        SsecPassthroughGate::ProceedWithAudit => Some(true),
        SsecPassthroughGate::FailClosed => {
            rinfo.replication_status = ReplicationStatusType::Failed;
            rinfo.error = Some(ERR_REPLICATION_SSEC_PASSTHROUGH_UNSUPPORTED.to_string());
            warn!(
                event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                bucket = %bucket,
                object = %object,
                arn = %tgt_client.arn,
                operation = "ssec_passthrough_gate",
                error = ERR_REPLICATION_SSEC_PASSTHROUGH_UNSUPPORTED,
                "Replication target operation failed"
            );
            None
        }
    }
}

/// Judge SSE-C passthrough evidence on a HEAD of the replica and record the
/// capability verdict for the target. Returns true when the SSE-C material
/// provably survived; otherwise records `Unsupported` and settles `rinfo` as
/// FAILED so the attempt never reports a silently unreadable COMPLETED.
fn settle_ssec_passthrough_evidence(
    head: &HeadObjectOutput,
    tgt_client: &TargetClient,
    bucket: &str,
    object: &str,
    rinfo: &mut ReplicatedTargetInfo,
) -> bool {
    if ssec_passthrough_evidence_present(head) {
        tgt_client.record_ssec_passthrough_capability(SsecPassthroughCapability::Supported);
        return true;
    }
    tgt_client.record_ssec_passthrough_capability(SsecPassthroughCapability::Unsupported);
    rinfo.replication_status = ReplicationStatusType::Failed;
    rinfo.error = Some(ERR_REPLICATION_SSEC_PASSTHROUGH_UNSUPPORTED.to_string());
    warn!(
        event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
        bucket = %bucket,
        object = %object,
        arn = %tgt_client.arn,
        endpoint = %tgt_client.endpoint,
        operation = "ssec_passthrough_audit",
        error = ERR_REPLICATION_SSEC_PASSTHROUGH_UNSUPPORTED,
        "Replication target operation failed"
    );
    false
}

/// Post-PUT HEAD-back audit for an SSE-C passthrough replica, over the worker
/// HEAD channel (replication-check exemption plus the `source-proxy-request:
/// false` suppression header, so the target answers locally without a
/// customer key). A HEAD transport failure leaves the capability `Unknown`
/// but still fails this attempt: an unverifiable SSE-C replica must not
/// report COMPLETED.
fn audit_ssec_passthrough_replica<'a>(
    tgt_client: &'a Arc<TargetClient>,
    bucket: &'a str,
    object: &'a str,
    version_id: Option<String>,
    rinfo: &'a mut ReplicatedTargetInfo,
) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        // Address the replica the way the PUT named it: a nil source version id
        // (versioning-suspended / null-version objects) maps to the "null"
        // version, so the audit HEAD does not 4xx-loop on those objects.
        let version_id = resolve_read_api_version_id(version_id);
        match head_object_for_worker(tgt_client.as_ref(), &tgt_client.bucket, object, version_id).await {
            Ok(head) => settle_ssec_passthrough_evidence(&head, tgt_client, bucket, object, rinfo),
            Err(e) => {
                record_head405_retry_if_applicable(bucket, e.as_ref()).await;
                rinfo.replication_status = ReplicationStatusType::Failed;
                rinfo.error = Some(format!("SSE-C passthrough audit HEAD failed: {e}"));
                warn!(
                    event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %bucket,
                    object = %object,
                    arn = %tgt_client.arn,
                    operation = "ssec_passthrough_audit_head",
                    error = %e,
                    "Replication target operation failed"
                );
                mark_replication_target_offline_if_needed(tgt_client, &e).await;
                false
            }
        }
    })
}

type ResyncCancelKey = (String, String, String);

fn configured_resync_max_jobs() -> usize {
    bounded_resync_max_jobs(get_env_usize(ENV_REPL_RESYNC_MAX_JOBS, DEFAULT_REPL_RESYNC_MAX_JOBS))
}

fn bounded_resync_max_jobs(value: usize) -> usize {
    value.clamp(1, MAX_REPL_RESYNC_MAX_JOBS)
}

#[derive(Debug)]
pub struct ReplicationResyncer {
    pub status_map: Arc<RwLock<HashMap<String, BucketReplicationResyncStatus>>>,
    #[allow(dead_code, reason = "worker count for replication resync (backlog#1823)")]
    pub worker_size: usize,
    pub(crate) cancel_tokens: Arc<RwLock<HashMap<ResyncCancelKey, CancellationToken>>>,
    resync_admission: Arc<Semaphore>,
}

impl ReplicationResyncer {
    pub fn new() -> BoxFuture<'static, Self> {
        Box::pin(async move {
            Self {
                status_map: Arc::new(RwLock::new(HashMap::new())),
                worker_size: RESYNC_WORKER_COUNT,
                cancel_tokens: Arc::new(RwLock::new(HashMap::new())),
                resync_admission: Arc::new(Semaphore::new(configured_resync_max_jobs())),
            }
        })
    }

    fn acquire_resync_admission<'a>(
        &'a self,
        cancellation_token: &'a CancellationToken,
    ) -> BoxFuture<'a, Option<OwnedSemaphorePermit>> {
        Box::pin(async move {
            tokio::select! {
                permit = self.resync_admission.clone().acquire_owned() => permit.ok(),
                _ = cancellation_token.cancelled() => None,
            }
        })
    }

    fn cancel_key(opts: &ResyncOpts) -> ResyncCancelKey {
        (opts.bucket.clone(), opts.arn.clone(), opts.resync_id.clone())
    }

    pub fn register_cancel_token<'a>(&'a self, opts: &'a ResyncOpts, token: CancellationToken) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let mut cancel_tokens = self.cancel_tokens.write().await;
            match cancel_tokens.entry(Self::cancel_key(opts)) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(token);
                    true
                }
                std::collections::hash_map::Entry::Occupied(_) => false,
            }
        })
    }

    pub fn clear_cancel_token<'a>(&'a self, opts: &'a ResyncOpts) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.cancel_tokens.write().await.remove(&Self::cancel_key(opts));
        })
    }

    pub fn cancel<'a>(&'a self, opts: &'a ResyncOpts) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if let Some(token) = self.cancel_tokens.write().await.remove(&Self::cancel_key(opts)) {
                token.cancel();
            }
        })
    }

    pub fn mark_status<S>(&self, status: ResyncStatusType, opts: ResyncOpts, obj_layer: Arc<S>) -> BoxFuture<'_, Result<()>>
    where
        S: ReplicationObjectIO,
    {
        self.update_status(ResyncStatusUpdate::Explicit(status), opts, obj_layer)
    }

    fn update_status<S>(&self, update: ResyncStatusUpdate, opts: ResyncOpts, obj_layer: Arc<S>) -> BoxFuture<'_, Result<()>>
    where
        S: ReplicationObjectIO,
    {
        Box::pin(async move {
            let (updated_target, status_duration) = {
                let mut status_map = self.status_map.write().await;
                let now = OffsetDateTime::now_utc();

                let bucket_status = if let Some(bucket_status) = status_map.get_mut(&opts.bucket) {
                    bucket_status
                } else {
                    let mut bucket_status = BucketReplicationResyncStatus::new();
                    bucket_status.id = 0;
                    status_map.insert(opts.bucket.clone(), bucket_status);
                    status_map.get_mut(&opts.bucket).expect("bucket should be in status map")
                };

                let state = if let Some(state) = bucket_status.targets_map.get_mut(&opts.arn) {
                    state
                } else {
                    let state = TargetReplicationResyncStatus::new();
                    bucket_status.targets_map.insert(opts.arn.clone(), state);
                    bucket_status
                        .targets_map
                        .get_mut(&opts.arn)
                        .expect("ARN should be in targets map")
                };

                if !resync_state_accepts_update(state, &opts) {
                    debug!(
                        event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %opts.bucket,
                        arn = %opts.arn,
                        incoming_resync_id = %opts.resync_id,
                        current_resync_id = %state.resync_id,
                        reason = "stale_status_update",
                        "Skipped stale resync status update"
                    );
                    return Ok(());
                }

                let status = match update {
                    ResyncStatusUpdate::Explicit(status) => status,
                    ResyncStatusUpdate::ScanIncomplete => ResyncStatusType::ResyncFailed,
                    ResyncStatusUpdate::ScanComplete if state.failed_count > 0 => ResyncStatusType::ResyncFailed,
                    ResyncStatusUpdate::ScanComplete => ResyncStatusType::ResyncCompleted,
                };
                if state.resync_status == ResyncStatusType::ResyncCanceled && status != ResyncStatusType::ResyncCanceled {
                    debug!(
                        event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %opts.bucket,
                        arn = %opts.arn,
                        incoming_status = %status,
                        reason = "canceled_status_is_terminal",
                        "Skipped resync status update after cancellation"
                    );
                    return Ok(());
                }

                if state.resync_id.is_empty() {
                    state.resync_id = opts.resync_id.clone();
                }
                if state.resync_before_date.is_none() {
                    state.resync_before_date = opts.resync_before;
                }
                if state.bucket.is_empty() {
                    state.bucket = opts.bucket.clone();
                }
                if status == ResyncStatusType::ResyncStarted && state.start_time.is_none() {
                    state.start_time = Some(now);
                }
                state.resync_status = status;
                if matches!(update, ResyncStatusUpdate::ScanIncomplete) {
                    // A partial scan can already have object failures. Scan coverage takes precedence.
                    state.error = Some(RESYNC_SCAN_INCOMPLETE_ERROR.to_owned());
                }
                state.last_update = Some(now);
                let status_duration = resync_status_duration(status, state.start_time, now);

                bucket_status.last_update = Some(now);

                (state.clone(), status_duration)
            };

            // Persist through the CAS so a stale cached map can never clobber
            // states other nodes finalized for other targets; re-run the staleness
            // and canceled-is-terminal guards against the freshest persisted entry.
            let status = updated_target.resync_status;
            let updated_last_update = updated_target.last_update;
            let (final_map, saved) = update_resync_status_cas(&opts.bucket, obj_layer, |persisted| {
                if let Some(current) = persisted.targets_map.get(&opts.arn) {
                    if !resync_state_accepts_update(current, &opts) {
                        debug!(
                            event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %opts.bucket,
                            arn = %opts.arn,
                            incoming_resync_id = %opts.resync_id,
                            current_resync_id = %current.resync_id,
                            reason = "stale_status_update",
                            "Skipped persisting stale resync status update"
                        );
                        return Ok(false);
                    }
                    if current.resync_status == ResyncStatusType::ResyncCanceled && status != ResyncStatusType::ResyncCanceled {
                        debug!(
                            event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %opts.bucket,
                            arn = %opts.arn,
                            incoming_status = %status,
                            reason = "canceled_status_is_terminal",
                            "Skipped resync status update after cancellation"
                        );
                        return Ok(false);
                    }
                }
                persisted.targets_map.insert(opts.arn.clone(), updated_target.clone());
                persisted.last_update = updated_last_update;
                Ok(true)
            })
            .await?;

            // Converge only the cache snapshot used for the CAS. Another run can
            // be admitted or collect progress while the storage operation is pending.
            {
                let mut status_map = self.status_map.write().await;
                if let Some(cached) = status_map.get_mut(&opts.bucket)
                    && let Some(cached_target) = cached.targets_map.get_mut(&opts.arn)
                    && *cached_target == updated_target
                    && let Some(final_target) = final_map.targets_map.get(&opts.arn)
                {
                    cached_target.clone_from(final_target);
                    cached.last_update = cached.last_update.max(final_map.last_update);
                }
            }

            if saved && let Some(stats) = runtime_sources::replication_stats() {
                stats.record_resync_status(&opts.bucket, status, status_duration).await;
            }

            Ok(())
        })
    }

    pub(super) async fn record_progress(
        &self,
        opts: &ResyncOpts,
        results: impl IntoIterator<Item = TargetReplicationResyncStatus>,
    ) {
        let mut totals = TargetReplicationResyncStatus::default();
        let mut last_object = None;
        for result in results {
            last_object = Some(result.object);
            totals.replicated_count += result.replicated_count;
            totals.replicated_size += result.replicated_size;
            totals.failed_count += result.failed_count;
            totals.failed_size += result.failed_size;
            if totals.error.is_none() && result.failed_count > 0 {
                totals.error = result.error.filter(|detail| !detail.trim().is_empty());
            }
        }
        let Some(last_object) = last_object else {
            return;
        };

        let mut status_map = self.status_map.write().await;
        let now = OffsetDateTime::now_utc();

        let bucket_status = if let Some(bucket_status) = status_map.get_mut(&opts.bucket) {
            bucket_status
        } else {
            let mut bucket_status = BucketReplicationResyncStatus::new();
            bucket_status.id = 0;
            status_map.insert(opts.bucket.clone(), bucket_status);
            status_map.get_mut(&opts.bucket).expect("bucket should be in status map")
        };

        let state = if let Some(state) = bucket_status.targets_map.get_mut(&opts.arn) {
            state
        } else {
            let state = TargetReplicationResyncStatus::new();
            bucket_status.targets_map.insert(opts.arn.clone(), state);
            bucket_status
                .targets_map
                .get_mut(&opts.arn)
                .expect("ARN should be in targets map")
        };

        if !resync_state_accepts_update(state, opts) {
            debug!(
                event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                bucket = %opts.bucket,
                arn = %opts.arn,
                incoming_resync_id = %opts.resync_id,
                current_resync_id = %state.resync_id,
                reason = "stale_stats_update",
                "Skipped stale resync stats update"
            );
            return;
        }

        if state.resync_id.is_empty() {
            state.resync_id = opts.resync_id.clone();
        }
        if state.bucket.is_empty() {
            state.bucket = opts.bucket.clone();
        }
        state.object = last_object;
        state.replicated_count += totals.replicated_count;
        state.replicated_size += totals.replicated_size;
        state.failed_count += totals.failed_count;
        state.failed_size += totals.failed_size;
        if state.error.is_none()
            && let Some(detail) = totals.error.as_deref().and_then(sanitize_resync_error_detail)
        {
            state.error = Some(if detail == RESYNC_SCAN_INCOMPLETE_ERROR {
                "target request failed".to_owned()
            } else {
                detail
            });
        }
        state.last_update = Some(now);
        bucket_status.last_update = Some(now);
    }

    fn reset_recovered_scan_progress<'a>(&'a self, opts: &'a ResyncOpts) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let mut status_map = self.status_map.write().await;
            let Some(state) = status_map
                .get_mut(&opts.bucket)
                .and_then(|bucket_status| bucket_status.targets_map.get_mut(&opts.arn))
            else {
                return false;
            };
            if state.resync_id != opts.resync_id || !should_auto_resume_resync(state.resync_status) {
                return false;
            }

            // Recovery scans from the beginning, including versions that already
            // carry this run's completion stamp. The old aggregate overlaps this
            // scan and cannot identify which of those versions it counted.
            state.replicated_count = 0;
            state.replicated_size = 0;
            state.failed_count = 0;
            state.failed_size = 0;
            state.object.clear();
            state.error = None;
            true
        })
    }

    #[allow(dead_code, reason = "periodic persistence of resync state (backlog#1823)")]
    pub fn persist_to_disk<S>(&self, cancel_token: CancellationToken, api: Arc<S>) -> BoxFuture<'_, ()>
    where
        S: ReplicationObjectIO,
    {
        Box::pin(async move {
            let mut interval = tokio::time::interval(RESYNC_TIME_INTERVAL);

            let mut last_update_times = HashMap::new();

            loop {
                tokio::select! {
                    _ = cancel_token.cancelled() => {
                        return;
                    }
                    _ = interval.tick() => {

                        let snapshot: Vec<(String, BucketReplicationResyncStatus)> = self
                            .status_map
                            .read()
                            .await
                            .iter()
                            .map(|(bucket, status)| (bucket.clone(), status.clone()))
                            .collect();

                        let mut update = false;
                        for (bucket, status) in &snapshot {
                            for target in status.targets_map.values() {
                                if target.last_update.is_none() {
                                    update = true;
                                    break;
                                }
                            }



                            if let Some(last_update) = status.last_update
                                && last_update > *last_update_times.get(bucket).unwrap_or(&OffsetDateTime::UNIX_EPOCH) {
                                    update = true;
                                }

                            if update {
                                // CAS-merge instead of a blind whole-map save: this
                                // cache may lag other nodes' admissions and
                                // cancellations, which must not be overwritten.
                                let result = update_resync_status_cas(bucket, api.clone(), |persisted| {
                                    Ok(merge_local_resync_into_persisted(persisted, status))
                                })
                                .await;
                                if let Err(err) = result {
                                    error!(
                                        event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                                        component = LOG_COMPONENT_ECSTORE,
                                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                                        bucket = %bucket,
                                        reason = "persist_failed",
                                        error = %err,
                                        "Failed to persist resync status"
                                    );
                                } else if let Some(last_update) = status.last_update {
                                    last_update_times.insert(bucket.clone(), last_update);
                                }
                            }
                        }

                       interval.reset();
                    }
                }
            }
        })
    }

    fn resync_bucket_mark_status<S: ReplicationObjectIO>(
        &self,
        update: ResyncStatusUpdate,
        opts: ResyncOpts,
        storage: Arc<S>,
    ) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Err(err) = self.update_status(update, opts.clone(), storage).await {
                error!(
                    event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %opts.bucket,
                    arn = %opts.arn,
                    reason = "mark_status_failed",
                    error = %err,
                    "Failed to update resync status"
                );
            }
        })
    }

    /// Acquire a cluster-wide leader lock for this (bucket, ARN) pair so that only
    /// one node runs the resync scan at a time. Without this, every cluster node would
    /// scan and replicate every object independently, causing N-fold duplicate traffic.
    fn acquire_resync_leader_lock<'a, S: ReplicationStorage>(
        storage: &'a Arc<S>,
        opts: &'a ResyncOpts,
    ) -> BoxFuture<'a, Option<rustfs_lock::NamespaceLockGuard>> {
        Box::pin(async move {
            let resync_lock_key = ReplicationMetadataStore::resync_lock_key(&opts.bucket, &opts.arn);
            let resync_ns_lock = match storage
                .new_ns_lock(ReplicationMetadataStore::rustfs_meta_bucket(), &resync_lock_key)
                .await
            {
                Ok(l) => l,
                Err(e) => {
                    warn!(
                        event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %opts.bucket,
                        arn = %opts.arn,
                        error = %e,
                        reason = "leader_lock_create_failed",
                        "Failed to create resync leader lock — skipping resync"
                    );
                    return None;
                }
            };
            match resync_ns_lock.get_write_lock(ReplicationLockTiming::acquire_timeout()).await {
                Ok(g) => Some(g),
                Err(_) => {
                    debug!(
                        event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %opts.bucket,
                        arn = %opts.arn,
                        reason = "leader_lock_held_by_another_node",
                        "Another node is already running resync for this bucket/ARN — skipping"
                    );
                    None
                }
            }
        })
    }

    /// Resolve and validate the replication config plus the single remote target
    /// client this resync run replicates to, marking the resync failed (and
    /// returning `None`) when any lookup or validation step does not hold.
    fn resolve_resync_target<'a, S: ReplicationObjectIO>(
        &'a self,
        opts: &'a ResyncOpts,
        storage: &'a Arc<S>,
    ) -> BoxFuture<'a, Option<(ReplicationConfig, Arc<TargetClient>)>> {
        Box::pin(async move {
            let cfg = match get_replication_config(&opts.bucket).await {
                Ok(cfg) => cfg,
                Err(err) => {
                    error!(
                        event = EVENT_RESYNC_CONFIG_LOOKUP_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %opts.bucket,
                        arn = %opts.arn,
                        reason = "replication_config_lookup_failed",
                        error = %err,
                        "Failed to look up replication config during resync"
                    );
                    self.resync_bucket_mark_status(
                        ResyncStatusUpdate::Explicit(ResyncStatusType::ResyncFailed),
                        opts.clone(),
                        storage.clone(),
                    )
                    .await;
                    return None;
                }
            };

            let targets = match ReplicationTargetStore::list_bucket_targets(&opts.bucket).await {
                Ok(targets) => targets,
                Err(err) => {
                    debug!(
                        event = EVENT_RESYNC_CONFIG_LOOKUP_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %opts.bucket,
                        error = %err,
                        reason = "target_list_failed",
                        "Failed to list bucket targets during resync"
                    );
                    self.resync_bucket_mark_status(
                        ResyncStatusUpdate::Explicit(ResyncStatusType::ResyncFailed),
                        opts.clone(),
                        storage.clone(),
                    )
                    .await;
                    return None;
                }
            };

            let rcfg = ReplicationConfig::new(cfg.clone(), Some(targets));
            if let Err(err) = rcfg.validate() {
                error!(
                    event = EVENT_RESYNC_CONFIG_LOOKUP_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %opts.bucket,
                    arn = %opts.arn,
                    error = %err,
                    reason = "replication_config_invalid",
                    "Replication resync config is invalid"
                );
                self.resync_bucket_mark_status(
                    ResyncStatusUpdate::Explicit(ResyncStatusType::ResyncFailed),
                    opts.clone(),
                    storage.clone(),
                )
                .await;
                return None;
            }

            let target_arns = if let Some(cfg) = cfg {
                cfg.filter_target_arns(&ObjectOpts {
                    op_type: ReplicationType::Resync,
                    target_arn: opts.arn.clone(),
                    ..Default::default()
                })
            } else {
                vec![]
            };

            if target_arns.len() != 1 {
                error!(
                    event = EVENT_RESYNC_CONFIG_LOOKUP_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %opts.bucket,
                    arn = %opts.arn,
                    reason = "target_arn_missing_from_replication_config",
                    "Replication resync target ARN missing from replication config"
                );
                self.resync_bucket_mark_status(
                    ResyncStatusUpdate::Explicit(ResyncStatusType::ResyncFailed),
                    opts.clone(),
                    storage.clone(),
                )
                .await;
                return None;
            }

            let Some(target_client) = ReplicationTargetStore::remote_target_client(&opts.bucket, &target_arns[0]).await else {
                error!(
                    event = EVENT_RESYNC_RUNTIME_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %opts.bucket,
                    arn = %opts.arn,
                    reason = "target_client_missing",
                    "Replication resync target client missing from bucket targets"
                );
                self.resync_bucket_mark_status(
                    ResyncStatusUpdate::Explicit(ResyncStatusType::ResyncFailed),
                    opts.clone(),
                    storage.clone(),
                )
                .await;
                return None;
            };

            Some((rcfg, target_client))
        })
    }

    /// Persist the `ResyncStarted` status for non-heal runs, logging (without
    /// aborting the resync) when the status update fails.
    fn mark_resync_started<'a, S: ReplicationObjectIO>(
        &'a self,
        heal: bool,
        opts: &'a ResyncOpts,
        storage: &'a Arc<S>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if !heal
                && let Err(e) = self
                    .mark_status(ResyncStatusType::ResyncStarted, opts.clone(), storage.clone())
                    .await
            {
                error!(
                    event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %opts.bucket,
                    arn = %opts.arn,
                    reason = "mark_started_failed",
                    error = %e,
                    "Failed to update resync status"
                );
            }
        })
    }

    /// Spawn the collector task that folds per-object resync results into the
    /// aggregated resync stats.
    fn spawn_resync_results_collector(
        resyncer: Arc<Self>,
        opts: &ResyncOpts,
    ) -> (tokio::sync::mpsc::Sender<TargetReplicationResyncStatus>, JoinHandle<()>) {
        // mpsc, not broadcast: a lagging broadcast receiver returns Err(Lagged) which
        // would end the collector and silently drop every subsequent worker result.
        let (results_tx, mut results_rx) = tokio::sync::mpsc::channel(RESYNC_RESULTS_CAPACITY);

        let opts = opts.clone();
        let results_fut = tokio::spawn(async move {
            // Drain what is ready, without waiting for a full batch to publish progress.
            let mut results = Vec::with_capacity(RESYNC_RESULTS_CAPACITY);
            while results_rx.recv_many(&mut results, RESYNC_RESULTS_CAPACITY).await != 0 {
                resyncer.record_progress(&opts, results.drain(..)).await;
            }
        });

        (results_tx, results_fut)
    }

    pub fn resync_bucket<S: ReplicationStorage>(
        self: Arc<Self>,
        cancellation_token: CancellationToken,
        storage: Arc<S>,
        heal: bool,
        opts: ResyncOpts,
    ) -> BoxFuture<'static, ()> {
        let span = tracing::trace_span!("resync_bucket", ?self, heal, ?opts);
        Box::pin(
            async move {
                // Check cancellation before starting the scan.
                // NOTE: the previous design waited here on `worker_rx.resubscribe().recv()` to
                // throttle concurrent resyncs, but `resubscribe()` positions the new receiver at
                // the current write-head of the broadcast ring buffer, so all pre-sent bootstrap
                // signals (written in `ReplicationResyncer::new`) are invisible to it.  Every
                // spawned task therefore blocked forever, which is why `resync start` reported
                // "started" yet objects never moved.  Throttling at this level is also incorrect
                // for broadcast channels (one send unblocks ALL receivers).  The inner
                // per-object worker pool (mpsc channels, `spawn_resync_object_workers`) already
                // provides the right concurrency limit.
                if cancellation_token.is_cancelled() {
                    return;
                }

                let Some(_resync_leader_guard) = Self::acquire_resync_leader_lock(&storage, &opts).await else {
                    return;
                };

                let Some(_resync_admission_permit) = self.acquire_resync_admission(&cancellation_token).await else {
                    return;
                };

                let Some((rcfg, target_client)) = self.resolve_resync_target(&opts, &storage).await else {
                    return;
                };

                if heal && !self.reset_recovered_scan_progress(&opts).await {
                    return;
                }
                self.mark_resync_started(heal, &opts, &storage).await;

                let work_cancellation = cancellation_token.child_token();
                let (rx, walk_task) = spawn_resync_walk_task(&storage, &work_cancellation, &opts);
                let (results_tx, collector) = Self::spawn_resync_results_collector(self.clone(), &opts);
                let mut workers = JoinSet::new();

                let (deferred_tx, deferred_rx) = tokio::sync::mpsc::channel(RESYNC_WORKER_COUNT * RESYNC_WORKER_QUEUE_DEPTH);
                let worker_txs = spawn_resync_object_workers(
                    &work_cancellation,
                    &target_client,
                    &storage,
                    &opts,
                    &results_tx,
                    deferred_tx,
                    &mut workers,
                );

                self.drive_resync_dispatch(
                    &cancellation_token,
                    rx,
                    &rcfg,
                    ResyncRunState {
                        worker_txs,
                        results_tx,
                        workers,
                        collector,
                        work_cancellation,
                        walk_task,
                        target_client,
                        deferred_rx,
                    },
                    &opts,
                    &storage,
                )
                .await;
            }
            .instrument(span),
        )
    }

    /// Pump walked objects through classification into the hashed worker
    /// queues, finalizing the resync status on dispatch error, cancellation,
    /// or completion of the walk.
    fn drive_resync_dispatch<'a, S: ReplicationStorage>(
        &'a self,
        cancellation_token: &'a CancellationToken,
        rx: tokio::sync::mpsc::Receiver<StorageObjectInfoOrErr<ObjectInfo, Error>>,
        rcfg: &'a ReplicationConfig,
        state: ResyncRunState,
        opts: &'a ResyncOpts,
        storage: &'a Arc<S>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut rx = rx;

            let ResyncRunState {
                worker_txs,
                results_tx,
                workers,
                collector,
                work_cancellation,
                mut walk_task,
                target_client,
                mut deferred_rx,
            } = state;

            let completion_stamp_suffix = format!("{SUFFIX_REPLICATION_RESET_ARN_PREFIX}{}", opts.arn);
            let dispatch = async {
                while let Some(res) = rx.recv().await {
                    if let Some(err) = res.err {
                        error!(
                            event = EVENT_RESYNC_RUNTIME_CHANNEL_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %opts.bucket,
                            arn = %opts.arn,
                            reason = "object_info_failed",
                            error = %err,
                            "Failed to receive resync object info"
                        );
                        return true;
                    }

                    let Some(object) = res.item else {
                        continue;
                    };

                    let mut roi = match get_heal_replicate_object_info(&object, rcfg).await {
                        Ok(roi) => roi,
                        Err(err) => {
                            error!(
                                event = EVENT_RESYNC_CONFIG_LOOKUP_SKIPPED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                                bucket = %opts.bucket,
                                arn = %opts.arn,
                                object = %object.name,
                                error = %err,
                                "Failed to classify object for replication resync"
                            );
                            return true;
                        }
                    };
                    if !roi.existing_obj_resync.must_resync_target(&opts.arn)
                        && !resync_version_has_completion_stamp(&roi, &object, opts, &completion_stamp_suffix)
                    {
                        continue;
                    }

                    roi.existing_obj_resync.targets.retain(|arn, _| arn == &opts.arn);
                    let worker_idx = sip_hash(&roi.name, RESYNC_WORKER_COUNT, &DEFAULT_SIP_HASH_KEY);

                    if let Err(err) = worker_txs[worker_idx].send(roi).await {
                        if cancellation_token.is_cancelled() {
                            return false;
                        }
                        error!(
                            event = EVENT_RESYNC_RUNTIME_CHANNEL_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %opts.bucket,
                            arn = %opts.arn,
                            reason = "worker_queue_send_failed",
                            error = %err,
                            "Failed to send resync object to worker"
                        );
                        return true;
                    }
                }
                false
            };
            let dispatch_failed = cancellation_token.run_until_cancelled(dispatch).await.unwrap_or(false);

            drop(rx);
            if dispatch_failed {
                work_cancellation.cancel();
            }

            let finish_walk = async {
                if let Some(result) = work_cancellation.run_until_cancelled(&mut walk_task).await {
                    return result;
                }
                // The walk only reads source metadata. Stop and join it before releasing the run.
                walk_task.abort();
                walk_task.await
            };
            let (walk_result, worker_failed) = tokio::join!(
                finish_walk,
                finish_resync_workers(worker_txs, results_tx, workers, collector, &work_cancellation)
            );
            let walk_failed = match walk_result {
                Ok(failed) => failed,
                Err(err) if work_cancellation.is_cancelled() && err.is_cancelled() => false,
                Err(err) => {
                    error!(
                        event = EVENT_RESYNC_TASK_FAILED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        error = %err,
                        "Replication resync walk task failed"
                    );
                    true
                }
            };
            let scan_failed = dispatch_failed || walk_failed || worker_failed;
            if !scan_failed && !cancellation_token.is_cancelled() {
                // A timed-out lock can belong to a concurrent worker transferring
                // this exact version. Verify after the scan has drained, without
                // replaying writes or counting an earlier miss.
                futures::stream::iter(std::iter::from_fn(|| deferred_rx.try_recv().ok()))
                    .for_each_concurrent(RESYNC_WORKER_COUNT, |roi| {
                        let target_client = &target_client;
                        async move {
                            if let Some(status) = cancellation_token
                                .run_until_cancelled(resync_worker_verify_object(roi, storage, target_client))
                                .await
                            {
                                self.record_progress(opts, [status]).await;
                            }
                        }
                    })
                    .await;
            }

            let update = if cancellation_token.is_cancelled() {
                ResyncStatusUpdate::Explicit(ResyncStatusType::ResyncCanceled)
            } else if scan_failed {
                ResyncStatusUpdate::ScanIncomplete
            } else {
                ResyncStatusUpdate::ScanComplete
            };

            self.resync_bucket_mark_status(update, opts.clone(), storage.clone()).await;
        })
    }
}

enum ResyncStatusUpdate {
    Explicit(ResyncStatusType),
    ScanComplete,
    ScanIncomplete,
}

/// Worker-pool channel and task state for one resync run, handed from setup to
/// the dispatch loop.
struct ResyncRunState {
    worker_txs: Vec<tokio::sync::mpsc::Sender<ReplicateObjectInfo>>,
    results_tx: tokio::sync::mpsc::Sender<TargetReplicationResyncStatus>,
    workers: JoinSet<()>,
    collector: JoinHandle<()>,
    work_cancellation: CancellationToken,
    walk_task: JoinHandle<bool>,
    target_client: Arc<TargetClient>,
    deferred_rx: tokio::sync::mpsc::Receiver<ReplicateObjectInfo>,
}

/// Walk options for the resync bucket walk.
///
/// The walk hands entries to the replication workers through a bounded channel,
/// so it runs for as long as the whole resync does: a total wall-clock budget
/// would cap the resync itself and fail every bucket that takes longer. Leaving
/// `walkdir_timeout` unset skips that budget. The stall timeout only bounds
/// individual drive reads, not time spent blocked on a slow consumer, so a hung
/// drive still fails the walk.
fn resync_walk_options() -> WalkOptions {
    WalkOptions {
        walkdir_stall_timeout: Some(BACKGROUND_WALKDIR_STALL_TIMEOUT),
        ..Default::default()
    }
}

/// Spawn the bucket walk task that feeds object listings into the resync
/// dispatch loop. The task result reports whether the walk failed.
fn spawn_resync_walk_task<S: ReplicationStorage>(
    storage: &Arc<S>,
    cancellation_token: &CancellationToken,
    opts: &ResyncOpts,
) -> (tokio::sync::mpsc::Receiver<StorageObjectInfoOrErr<ObjectInfo, Error>>, JoinHandle<bool>) {
    let (tx, rx) = tokio::sync::mpsc::channel(100);
    let walk_storage = storage.clone();
    let walk_cancellation = cancellation_token.clone();
    let walk_bucket = opts.bucket.clone();
    let walk_arn = opts.arn.clone();
    let walk_task = tokio::spawn(async move {
        if let Err(err) = walk_storage
            .walk(walk_cancellation, &walk_bucket, "", tx, resync_walk_options())
            .await
        {
            error!(
                event = EVENT_RESYNC_RUNTIME_SKIPPED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                bucket = %walk_bucket,
                arn = %walk_arn,
                reason = "walk_failed",
                error = %err,
                "Replication resync bucket walk failed"
            );
            return true;
        }
        false
    });
    (rx, walk_task)
}

#[derive(Debug)]
enum ResyncVerificationError {
    Head(HeadObjectSdkError),
    UnexpectedMarkerState,
    UnconfirmedDelivery,
}

#[derive(Default)]
struct ResyncMarkerDelivery {
    acknowledged: bool,
    version_id: Option<String>,
}

fn recorded_marker_version<'a>(roi: &'a ReplicateObjectInfo, arn: &str) -> Option<&'a str> {
    roi.replication_state
        .as_ref()?
        .target_delete_marker_version_ids
        .get(arn)
        .map(String::as_str)
}

fn resync_head_version(roi: &ReplicateObjectInfo, arn: &str) -> Option<String> {
    if roi.delete_marker
        && let Some(version) = recorded_marker_version(roi, arn)
    {
        return Some(version.to_owned());
    }
    roi.version_id.map(|id| id.to_string())
}

async fn verify_resync_marker_head(
    mut result: std::result::Result<HeadObjectOutput, HeadObjectSdkError>,
    roi: &ReplicateObjectInfo,
    target: &TargetClient,
) -> std::result::Result<(), ResyncVerificationError> {
    let recorded = recorded_marker_version(roi, &target.arn).is_some();
    let purge = !roi.version_purge_status.is_empty();
    let versionless = !recorded && roi.version_id.is_none();
    let recheck_latest = !purge
        && !recorded
        && !versionless
        && result
            .as_ref()
            .is_err_and(|err| match classify_delete_marker_head_error(err) {
                DeleteMarkerHeadOutcome::Missing => target.version_identity_capability().version_addressing_unreliable(),
                DeleteMarkerHeadOutcome::Ambiguous => rejects_source_version_id(err),
                DeleteMarkerHeadOutcome::Exists => false,
            });

    let verified = if purge {
        matches!(&result, Err(err) if classify_delete_marker_head_error(err) == DeleteMarkerHeadOutcome::Missing)
    } else if versionless || recheck_latest {
        // The latest marker can belong to another DELETE. Require a successful
        // delivery for this version or a completion stamp for this resync.
        if !matches!(
            roi.target_statuses.get(&target.arn),
            Some(ReplicationStatusType::Completed | ReplicationStatusType::CompletedLegacy)
        ) {
            return Err(ResyncVerificationError::UnconfirmedDelivery);
        }
        if recheck_latest {
            result = head_object_for_worker(target, &target.bucket, &roi.name, None).await;
        }
        latest_head_is_delete_marker(&result)
    } else {
        match &result {
            Ok(head) => head.delete_marker == Some(true),
            Err(err) => classify_delete_marker_head_error(err) == DeleteMarkerHeadOutcome::Exists,
        }
    };
    if verified {
        return Ok(());
    }
    Err(match result {
        Ok(_) => ResyncVerificationError::UnexpectedMarkerState,
        Err(err) => ResyncVerificationError::Head(err),
    })
}

/// Classify the target HEAD verification result for one resynced object,
/// updating the per-object status counters and returning the accounted size
/// together with any verification error. `source` is the source version as
/// stored after the resync replicated it (its ledger and encryption decide
/// how the replica is recognised); without it the queued ETag is all there
/// is to go on.
fn verify_resync_head_result<'a>(
    head_result: std::result::Result<HeadObjectOutput, HeadObjectSdkError>,
    roi: &'a ReplicateObjectInfo,
    source: Option<&'a ObjectInfo>,
    st: &'a mut TargetReplicationResyncStatus,
    target_client: &'a Arc<TargetClient>,
) -> BoxFuture<'a, (i64, Option<ResyncVerificationError>)> {
    Box::pin(async move {
        if roi.delete_marker {
            let verification = verify_resync_marker_head(head_result, roi, target_client).await;
            if verification.is_ok() {
                st.replicated_count += 1;
            } else {
                st.failed_count += 1;
            }
            return (0, verification.err());
        }

        match head_result {
            Ok(_) => {
                st.replicated_count += 1;
                st.replicated_size += roi.size;
                (roi.size, None)
            }
            Err(err) => {
                // A version-addressed HEAD is not the last word on every target:
                // re-verify through the fallback before counting a well-replicated
                // object as failed (see `replica_head_fallback`).
                let ledger_version_id = source.and_then(|info| ledger_target_version_id(&info.user_defined, &target_client.arn));
                let identity = match source {
                    Some(info) => replica_identity(info),
                    None => roi
                        .etag
                        .as_deref()
                        .filter(|etag| !etag.trim().is_empty())
                        .map(ReplicaIdentity::Etag),
                };
                match replica_head_fallback(
                    target_client.as_ref(),
                    ReplicaSource {
                        bucket: &roi.bucket,
                        object: &roi.name,
                        version_id: roi.version_id,
                        identity,
                        ledger_version_id: ledger_version_id.as_deref(),
                        source_object: source,
                        origin_replay_object: None,
                    },
                    Some(&NoSiblingLedger),
                    &err,
                )
                .await
                {
                    Some(Ok(Some(_))) => {
                        st.replicated_count += 1;
                        st.replicated_size += roi.size;
                        (roi.size, None)
                    }
                    Some(Ok(None)) | None => {
                        st.failed_count += 1;
                        (0, Some(ResyncVerificationError::Head(err)))
                    }
                    Some(Err(e2)) => {
                        st.failed_count += 1;
                        (0, Some(ResyncVerificationError::Head(e2)))
                    }
                }
            }
        }
    })
}

/// The resynced source version as stored now, ledger included, for the
/// verification fallback. `None` when it cannot be read.
fn resync_source_object_info<'a, S: ReplicationStorage>(
    storage: &'a Arc<S>,
    roi: &'a ReplicateObjectInfo,
) -> BoxFuture<'a, Option<ObjectInfo>> {
    Box::pin(async move {
        storage
            .get_object_info(
                &roi.bucket,
                &roi.name,
                &ObjectOptions {
                    version_id: roi.version_id.map(|version_id| version_id.to_string()),
                    versioned: ReplicationVersioningStore::prefix_enabled(&roi.bucket, &roi.name).await,
                    version_suspended: ReplicationVersioningStore::prefix_suspended(&roi.bucket, &roi.name).await,
                    ..Default::default()
                },
            )
            .await
            .ok()
    })
}

fn resync_version_has_completion_stamp(
    roi: &ReplicateObjectInfo,
    object: &ObjectInfo,
    opts: &ResyncOpts,
    completion_stamp_suffix: &str,
) -> bool {
    if opts.resync_id.is_empty()
        || !roi.version_purge_status.is_empty()
        || !roi.existing_obj_resync.targets.contains_key(&opts.arn)
        || !matches!(
            roi.target_statuses.get(&opts.arn),
            Some(ReplicationStatusType::Completed | ReplicationStatusType::CompletedLegacy)
        )
    {
        return false;
    }

    get_consistent_str(&object.user_defined, completion_stamp_suffix)
        .and_then(|stamp| stamp.split_once(';'))
        .is_some_and(|(timestamp, resync_id)| resync_id == opts.resync_id && OffsetDateTime::parse(timestamp, &Rfc3339).is_ok())
}

/// Replicate an unfinished version. A lock timeout allows verification to be
/// deferred until the end of the scan.
fn resync_worker_replicate_object<'a, S: ReplicationStorage>(
    roi: &'a mut ReplicateObjectInfo,
    storage: &'a Arc<S>,
    target_arn: &'a str,
) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        if !roi.existing_obj_resync.must_resync_target(target_arn) {
            return false;
        }
        if roi.delete_marker || !roi.version_purge_status.is_empty() {
            let doi = resync_existing_delete_replication_info(roi, target_arn);
            let mut delivery = ResyncMarkerDelivery::default();
            let attempt = replicate_delete_attempt_inner(&doi, storage.clone(), false, None, Some(&mut delivery)).await;
            if roi.delete_marker && roi.version_purge_status.is_empty() {
                // Discard a status from an earlier run, including on early exits
                // that settled stale source work without contacting the target.
                if attempt == DeleteReplicationAttempt::Completed && delivery.acknowledged {
                    roi.target_statuses
                        .insert(target_arn.to_owned(), ReplicationStatusType::Completed);
                } else {
                    roi.target_statuses.remove(target_arn);
                }
                if let Some(id) = delivery.version_id {
                    roi.replication_state
                        .get_or_insert_default()
                        .target_delete_marker_version_ids
                        .insert(target_arn.to_owned(), id);
                }
            }
            return false;
        }

        roi.op_type = ReplicationType::ExistingObject;
        roi.event_type = REPLICATE_EXISTING.to_string();
        let (state, disposition, pending_status_writeback) =
            replicate_object_with_outcome(roi, storage.clone(), ReplicationAttemptOrigin::ManualResync).await;
        super::replication_pool::journal_unrecorded_targets(roi, &state, disposition, pending_status_writeback.as_ref()).await;
        if let Some(pending) = pending_status_writeback
            && super::replication_pool::journal_pending_status_writeback(roi, &pending).await != ReplicationQueueAdmission::Queued
        {
            let fallback_info = roi.to_object_info();
            let _ = persist_pending_replication_status_writeback(
                &roi.bucket,
                &roi.name,
                roi.version_id,
                roi.op_type,
                &pending,
                storage.clone(),
                &fallback_info,
            )
            .await;
        }
        disposition == ReplicationAttemptDisposition::LockBusy && roi.version_id.is_some_and(|id| !id.is_nil())
    })
}

/// Verify the exact target version, including versions completed before restart.
async fn resync_worker_verify_object<S: ReplicationStorage>(
    roi: ReplicateObjectInfo,
    storage: &Arc<S>,
    target_client: &Arc<TargetClient>,
) -> TargetReplicationResyncStatus {
    let mut st = TargetReplicationResyncStatus::default();
    let reset_id = &target_client.reset_id;

    if roi.delete_marker
        && roi
            .replication_state
            .as_ref()
            .is_some_and(|state| state.target_delete_marker_version_ids_corrupt)
    {
        st.object = roi.name;
        st.failed_count = 1;
        st.error = Some("inconsistent target delete marker version IDs".to_owned());
        return st;
    }

    let head_result = head_object_for_worker(
        target_client.as_ref(),
        &target_client.bucket,
        &roi.name,
        resync_head_version(&roi, &target_client.arn),
    )
    .await;
    let source = if head_result.is_err() && !roi.delete_marker {
        resync_source_object_info(storage, &roi).await
    } else {
        None
    };
    let (size, err) = verify_resync_head_result(head_result, &roi, source.as_ref(), &mut st, target_client).await;

    if err.is_some() {
        debug!(
            event = EVENT_RESYNC_OBJECT_PROCESSED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            reset_id = %reset_id,
            bucket = %roi.bucket,
            object = %roi.name,
            version_id = %roi.version_id.unwrap_or_default(),
            size,
            error = ?err,
            "Processed resync object with verification error"
        );
    } else {
        trace!(
            event = EVENT_RESYNC_OBJECT_PROCESSED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            reset_id = %reset_id,
            bucket = %roi.bucket,
            object = %roi.name,
            version_id = %roi.version_id.unwrap_or_default(),
            size,
            "Processed resync object"
        );
    }
    st.object = roi.name;
    st.error = match err {
        Some(ResyncVerificationError::Head(err)) => resync_target_error_detail(&err),
        Some(ResyncVerificationError::UnexpectedMarkerState) => {
            Some("unexpected target version during delete marker verification".to_owned())
        }
        Some(ResyncVerificationError::UnconfirmedDelivery) => Some("target delete marker delivery was not confirmed".to_owned()),
        None => None,
    };

    st
}

/// Spawn the per-object resync worker pool, wiring every worker to the shared
/// results channel and registering its task handle for cleanup.
fn spawn_resync_object_workers<S: ReplicationStorage>(
    cancellation_token: &CancellationToken,
    target_client: &Arc<TargetClient>,
    storage: &Arc<S>,
    opts: &ResyncOpts,
    results_tx: &tokio::sync::mpsc::Sender<TargetReplicationResyncStatus>,
    deferred_tx: tokio::sync::mpsc::Sender<ReplicateObjectInfo>,
    workers: &mut JoinSet<()>,
) -> Vec<tokio::sync::mpsc::Sender<ReplicateObjectInfo>> {
    let mut worker_txs = Vec::new();

    for _ in 0..RESYNC_WORKER_COUNT {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<ReplicateObjectInfo>(RESYNC_WORKER_QUEUE_DEPTH);
        worker_txs.push(tx);

        let cancel_token = cancellation_token.clone();
        let target_client = target_client.clone();
        let storage = storage.clone();
        let results_tx = results_tx.clone();
        let deferred_tx = deferred_tx.clone();
        let bucket_name = opts.bucket.clone();
        let target_arn = opts.arn.clone();

        workers.spawn(async move {
            while let Some(mut roi) = rx.recv().await {
                if cancel_token.is_cancelled() {
                    return;
                }

                if resync_worker_replicate_object(&mut roi, &storage, &target_arn).await {
                    // Bound retained objects to the same capacity as the work
                    // queues. At capacity, verify this object immediately.
                    roi = match deferred_tx.try_send(roi) {
                        Ok(()) => continue,
                        Err(err) => err.into_inner(),
                    };
                }

                let st = resync_worker_verify_object(roi, &storage, &target_client).await;

                if cancel_token.is_cancelled() {
                    return;
                }

                if let Err(err) = results_tx.send(st).await {
                    error!(
                        event = EVENT_RESYNC_RUNTIME_CHANNEL_FAILED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket_name,
                        reason = "status_channel_send_failed",
                        error = %err,
                        "Failed to send resync status"
                    );
                }
            }
        });
    }

    worker_txs
}

/// The targets a heal of a delete marker or a version purge names.
///
/// The per-target status in xl.meta is the only durable record of where a
/// delete was admitted. The decision string is not persisted, so a heal
/// rebuilds the decision from that record and the configuration as it is now.
///
/// A version purge that recorded its targets is owed to the ones still
/// PENDING or FAILED, and to no other. The record is the complete list of
/// targets the purge was admitted for, so:
///
/// - An owed target is named whatever the configuration says now. The version
///   stays in xl.meta, hidden from listings, until every such target is
///   settled: the delete worker delivers the purge while the bucket still
///   replicates to the target and finishes it locally as abandoned once it
///   does not. Deciding from the configuration alone would strand a purge
///   owed to a removed target, and the hidden version would block
///   `DeleteBucket`.
/// - A target the configuration names but the record does not was never
///   admitted for this version. It is not driven: a target that assigns its
///   own version ids resolves an unknown version by content, and a purge sent
///   there could remove an unrelated version with the same content; an
///   unreachable one would pin the hidden version on the source.
///
/// `configured`, what the bucket replicates this delete to today, decides
/// only when no purge target was recorded: a delete marker, which has no
/// purge state, and a purge from before targets were recorded.
fn heal_delete_decision(
    configured: ReplicateDecision,
    purge_targets: &HashMap<String, VersionPurgeStatusType>,
) -> ReplicateDecision {
    if purge_targets.is_empty() {
        return configured;
    }
    let owed: Vec<String> = purge_targets
        .iter()
        .filter(|(_, status)| matches!(status, VersionPurgeStatusType::Pending | VersionPurgeStatusType::Failed))
        .map(|(arn, _)| arn.clone())
        .collect();
    replicate_decision_for_admitted_targets(&owed)
}

pub fn get_heal_replicate_object_info<'a>(
    oi: &'a ObjectInfo,
    rcfg: &'a ReplicationConfig,
) -> BoxFuture<'a, Result<ReplicateObjectInfo>> {
    Box::pin(async move {
        let mut oi = Cow::Borrowed(oi);
        // Both describe the stored version, so they are taken together and
        // before a legacy role status is synthesized below.
        let durable_target_statuses = oi.replication_state().targets;
        let replication_generation = oi.replication_generation_snapshot();
        let delete_path = heal_uses_delete_replication_path(oi.delete_marker, &oi.version_purge_status);

        if let Some(rc) = rcfg.config.as_ref()
            && let Some(role) = effective_role_target_arn(rc)
        {
            if oi.version_purge_status_internal.is_none() && !oi.version_purge_status.is_empty() {
                oi.to_mut().version_purge_status_internal = Some(format!("{role}={};", oi.version_purge_status.as_str()));
            }

            if oi.replication_status_internal.is_none() && !oi.replication_status.is_empty() {
                oi.to_mut().replication_status_internal = Some(format!("{role}={};", oi.replication_status.as_str()));
            }
        }

        let delete_state = if delete_path {
            ReplicationVersioningStore::prefix_state(&oi.bucket, &oi.name).await?
        } else {
            (false, false)
        };
        let delete_unversioned = delete_path && !delete_state.0 && !delete_state.1;
        let mut replication_state = oi.replication_state();
        let dsc = if delete_path {
            let configured = if delete_unversioned {
                ReplicateDecision::default()
            } else {
                rcfg.check_delete_for_heal(
                    &ObjectToDelete {
                        object_name: oi.name.clone(),
                        version_id: oi.version_id,
                        ..Default::default()
                    },
                    &oi,
                    &ObjectOptions {
                        versioned: delete_state.0,
                        version_suspended: delete_state.1,
                        ..Default::default()
                    },
                )
            };
            heal_delete_decision(configured, &replication_state.purge_targets)
        } else {
            must_replicate(
                oi.bucket.as_str(),
                &oi.name,
                MustReplicateOptions::new(&oi.user_defined, (*oi.user_tags).clone(), ReplicationType::Heal, false),
            )
            .await
        };

        let existing_obj_resync = if delete_unversioned {
            Default::default()
        } else {
            rcfg.resync(oi.as_ref(), &dsc, &replication_state.targets).await
        };
        let target_statuses = replication_state.targets.clone();
        let target_purge_statuses = replication_state.purge_targets.clone();
        replication_state.replicate_decision_str = dsc.to_string();
        let actual_size = oi.get_actual_size_or_physical();
        let (baseline_target_version_ledger, baseline_expired_retention_rejections) =
            replication_writeback_baselines(&oi.user_defined);

        Ok(ReplicateObjectInfo {
            notification_bucket_incarnation: None,
            name: oi.name.clone(),
            size: oi.size,
            actual_size,
            bucket: oi.bucket.clone(),
            version_id: oi.version_id,
            etag: oi.etag.clone(),
            mod_time: oi.mod_time,
            replication_status: oi.replication_status.clone(),
            replication_status_internal: oi.replication_status_internal.clone(),
            delete_marker: oi.delete_marker,
            version_purge_status_internal: oi.version_purge_status_internal.clone(),
            version_purge_status: oi.version_purge_status.clone(),
            replication_state: Some(replication_state),
            op_type: ReplicationType::Heal,
            event_type: "".to_string(),
            dsc,
            existing_obj_resync,
            target_statuses,
            target_purge_statuses,
            replication_timestamp: None,
            replication_generation,
            baseline_target_statuses: Some(durable_target_statuses),
            baseline_target_version_ledger,
            baseline_expired_retention_rejections,
            ssec: replication_object_is_ssec_encrypted(&oi.user_defined),
            user_tags: (*oi.user_tags).clone(),
            checksum: oi.checksum.clone(),
            retry_count: 0,
            ..Default::default()
        })
    })
}

/// Upper bound on optimistic retries for a `resync.bin` compare-and-swap
/// update before giving up; contention on one bucket's status is a handful of
/// writers (status transitions, the periodic saver, admissions), not a crowd.
const RESYNC_STATUS_CAS_MAX_ATTEMPTS: usize = 32;

/// Read-merge-write `resync.bin` under an ETag compare-and-swap.
///
/// Every writer used to persist its node's cached whole-bucket map, so one
/// node's stale cache could silently resurrect a state another node had
/// already finalized (e.g. flip a just-canceled intent back to `Pending`).
/// `apply` receives the freshest persisted map and mutates it in place,
/// returning `Ok(false)` to skip the write. On a concurrent write the load +
/// apply + save cycle is retried against the new document. Returns the final
/// map and whether this call wrote it.
pub(crate) fn update_resync_status_cas<'a, S, F>(
    bucket: &'a str,
    api: Arc<S>,
    apply: F,
) -> BoxFuture<'a, Result<(BucketReplicationResyncStatus, bool)>>
where
    S: ReplicationObjectIO,
    F: FnMut(&mut BucketReplicationResyncStatus) -> Result<bool> + Send + 'a,
{
    Box::pin(async move {
        let mut apply = apply;

        let config_file = ReplicationMetadataStore::bucket_resync_file_path(bucket);
        for _ in 0..RESYNC_STATUS_CAS_MAX_ATTEMPTS {
            let (mut status, preconditions) =
                match ReplicationConfigStore::read_no_lock_with_metadata(api.clone(), &config_file).await {
                    Ok((data, object_info)) => {
                        let etag = object_info
                            .etag
                            .filter(|etag| !etag.trim().is_empty())
                            .ok_or_else(|| Error::other("replication resync status has no ETag for conditional update"))?;
                        let status = if data.is_empty() {
                            BucketReplicationResyncStatus::new()
                        } else {
                            decode_resync_file(&data)?
                        };
                        (
                            status,
                            HTTPPreconditions {
                                if_match: Some(etag),
                                ..Default::default()
                            },
                        )
                    }
                    Err(Error::ConfigNotFound) => (
                        BucketReplicationResyncStatus::new(),
                        HTTPPreconditions {
                            if_none_match: Some("*".to_string()),
                            ..Default::default()
                        },
                    ),
                    Err(err) => return Err(err),
                };
            if !apply(&mut status)? {
                return Ok((status, false));
            }
            match ReplicationConfigStore::save_conditional(api.clone(), &config_file, encode_resync_file(&status)?, preconditions)
                .await
            {
                Ok(()) => return Ok((status, true)),
                Err(Error::PreconditionFailed) => continue,
                Err(err) => return Err(err),
            }
        }
        Err(Error::other("replication resync status conditional update did not converge"))
    })
}

/// Merge this node's cached bucket resync map into the persisted map for the
/// periodic saver. Per target: same run id overlays the fresher local state
/// unless the persisted state is already terminal and the local one is not
/// (a cancel/completion recorded by another node must stick); a different
/// persisted run id means a newer admission elsewhere and is kept; targets
/// unknown to disk are added. Returns whether `persisted` changed.
pub(crate) fn merge_local_resync_into_persisted(
    persisted: &mut BucketReplicationResyncStatus,
    local: &BucketReplicationResyncStatus,
) -> bool {
    let mut changed = false;
    for (arn, local_state) in &local.targets_map {
        match persisted.targets_map.get(arn) {
            Some(current) if current.resync_id == local_state.resync_id => {
                let persisted_terminal = !should_auto_resume_resync(current.resync_status);
                let local_terminal = !should_auto_resume_resync(local_state.resync_status);
                if persisted_terminal && !local_terminal {
                    continue;
                }
                if current != local_state {
                    persisted.targets_map.insert(arn.clone(), local_state.clone());
                    changed = true;
                }
            }
            Some(_) => {}
            None => {
                persisted.targets_map.insert(arn.clone(), local_state.clone());
                changed = true;
            }
        }
    }
    if changed && local.last_update.is_some() {
        persisted.last_update = local.last_update;
    }
    changed
}

/// How one delete replication attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeleteReplicationAttempt {
    /// Every admitted target finished and the source state was persisted.
    Completed,
    /// The attempt did not finish for a reason another path already owns: a
    /// target failure is recorded in the persisted state for the scanner, and
    /// a force delete or delete-marker purge journals its own intent.
    Unfinished,
    /// A source-side lock or read kept the attempt from running, or from
    /// persisting its result. Nothing durable records that, so the caller must
    /// keep the delete for a later attempt.
    SourceDeferred,
}

impl DeleteReplicationAttempt {
    fn from_finished(finished: bool) -> Self {
        if finished { Self::Completed } else { Self::Unfinished }
    }
}

pub(crate) fn replicate_delete_with_outcome<S: ReplicationStorage>(
    dobj: DeletedObjectReplicationInfo,
    storage: Arc<S>,
) -> BoxFuture<'static, bool> {
    Box::pin(async move { replicate_delete_attempt(&dobj, storage, false).await == DeleteReplicationAttempt::Completed })
}

pub(crate) fn replicate_delete_attempt<S: ReplicationStorage>(
    dobj: &DeletedObjectReplicationInfo,
    storage: Arc<S>,
    retry_lock: bool,
) -> BoxFuture<'_, DeleteReplicationAttempt> {
    replicate_delete_attempt_inner(dobj, storage, retry_lock, None, None)
}

pub(crate) fn replicate_delete_retry_attempt<'a, S: ReplicationStorage>(
    dobj: &'a DeletedObjectReplicationInfo,
    storage: Arc<S>,
    fence: DeleteRetryFence,
    serialization: &'a rustfs_lock::NamespaceLockGuard,
    source: &'a ObjectInfo,
    history: &'a [ObjectInfo],
) -> BoxFuture<'a, DeleteReplicationAttempt> {
    let replay = DeleteReplayContext {
        fence,
        serialization,
        source,
        history,
    };
    replicate_delete_attempt_inner(dobj, storage, false, Some(replay), None)
}

struct DeleteReplayContext<'a> {
    fence: DeleteRetryFence,
    serialization: &'a rustfs_lock::NamespaceLockGuard,
    source: &'a ObjectInfo,
    history: &'a [ObjectInfo],
}

fn replicate_delete_attempt_inner<'a, S: ReplicationStorage>(
    dobj: &'a DeletedObjectReplicationInfo,
    storage: Arc<S>,
    mut retry_lock: bool,
    scoped: Option<DeleteReplayContext<'a>>,
    resync_marker: Option<&'a mut ResyncMarkerDelivery>,
) -> BoxFuture<'a, DeleteReplicationAttempt> {
    Box::pin(async move {
        async move {
            if dobj.delete_object.force_delete {
                return DeleteReplicationAttempt::from_finished(replicate_force_delete_to_targets(dobj, storage).await);
            }

            let bucket = dobj.bucket.clone();
            let version_id = if let Some(version_id) = &dobj.delete_object.delete_marker_version_id {
                Some(version_id.to_owned())
            } else {
                dobj.delete_object.version_id
            };

            let notify_untracked = || {
                send_local_event(EventArgs {
                    bucket_incarnation_id: dobj.notification_bucket_incarnation,
                    event_name: EventName::ObjectReplicationNotTracked.to_string(),
                    bucket_name: bucket.clone(),
                    object: ObjectInfo {
                        bucket: bucket.clone(),
                        name: dobj.delete_object.object_name.clone(),
                        version_id,
                        delete_marker: dobj.delete_object.delete_marker,
                        ..Default::default()
                    },
                    user_agent: "Internal: [Replication]".to_string(),
                    ..Default::default()
                });
            };

            let legacy_decision = || {
                parse_replicate_decision(
                    &bucket,
                    dobj.delete_object
                        .replication_state
                        .as_ref()
                        .map(|v| v.replicate_decision_str.as_str())
                        .unwrap_or_default(),
                )
            };
            let dsc = match scoped
                .as_ref()
                .map_or_else(legacy_decision, |replay| Ok(replay.fence.decision()))
            {
                Ok(dsc) => dsc,
                Err(err) => {
                    debug!(
                        event = EVENT_REPLICATION_DELETE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        arn = %dobj.target_arn,
                        error = %err,
                        reason = "replicate_decision_parse_failed",
                        "Failed to parse replicate decision"
                    );
                    notify_untracked();
                    return DeleteReplicationAttempt::Unfinished;
                }
            };
            let target_arns = dobj.admitted_target_arns();
            if !dsc.replicate_any() && target_arns.is_empty() {
                // Batch expiry can return an empty state after removing the source.
                // It owes no remote work or local writeback. Persisted target admission
                // must still be honored even when the live configuration is gone.
                return DeleteReplicationAttempt::Completed;
            }

            let delete_lock_key = replication_lock_key(
                &dobj.delete_object.object_name,
                dobj.delete_object
                    .delete_marker_version_id
                    .filter(|vid| !vid.is_nil())
                    .or(dobj.delete_object.version_id),
            );
            let mut lock_timeout = ReplicationLockTiming::acquire_timeout();
            let lock_guard = loop {
                if scoped.is_some() {
                    break None;
                }
                if dobj.delete_object.delete_marker
                    && let Some(delete_marker_version_id) = dobj.delete_object.delete_marker_version_id
                {
                    let source_marker_state =
                        read_source_delete_marker(&*storage, &bucket, &dobj.delete_object.object_name, delete_marker_version_id).await;

                    match source_marker_state {
                        Ok(info) if info.delete_marker && info.version_id == Some(delete_marker_version_id) => {}
                        Ok(_) => {
                            debug!(
                                event = EVENT_REPLICATION_DELETE_SKIPPED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                                bucket,
                                object = dobj.delete_object.object_name,
                                version_id = %delete_marker_version_id,
                                reason = "source_not_delete_marker",
                                "Skipping stale delete-marker replication"
                            );
                            return DeleteReplicationAttempt::Completed;
                        }
                        Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => {
                            debug!(
                                event = EVENT_REPLICATION_DELETE_SKIPPED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                                bucket,
                                object = dobj.delete_object.object_name,
                                version_id = %delete_marker_version_id,
                                reason = "source_version_missing",
                                "Skipping stale delete-marker replication"
                            );
                            // The marker is gone at the source, but a replica of it may
                            // already exist on the targets (a live race, or an MRF
                            // purge-intent replay landing here on purpose). Purge instead
                            // of just skipping; the result decides whether an MRF replay
                            // may acknowledge the entry.
                            return DeleteReplicationAttempt::from_finished(purge_stale_delete_marker_targets(&bucket, dobj, &dsc).await);
                        }
                        Err(err) => {
                            // A transient source error (lock timeout, IO error) must not
                            // fall through to the marker-creation send below: that DELETE
                            // omits the versionId, so every such retry lets a generic S3
                            // target mint one more delete marker (rustfs#6823). Fail the
                            // entry without touching the target; the MRF replay / heal
                            // scanner retries once the source is readable again.
                            warn!(
                                event = EVENT_REPLICATION_DELETE_SKIPPED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                                bucket,
                                object = dobj.delete_object.object_name,
                                version_id = %delete_marker_version_id,
                                error = %err,
                                reason = "source_state_verification_failed",
                                "Failed to verify source delete-marker state before replication"
                            );
                            notify_untracked();
                            return DeleteReplicationAttempt::SourceDeferred;
                        }
                    }
                }

                let acquired = match storage.new_ns_lock(&bucket, &delete_lock_key).await {
                    Ok(lock) => lock
                        .get_write_lock_quiet(lock_timeout)
                        .await
                        .map_err(|error| (Error::from(error), "write_lock_unavailable")),
                    Err(error) => Err((error, "ns_lock_unavailable")),
                };
                match acquired {
                    Ok(guard) => break Some(guard),
                    Err(_) if std::mem::take(&mut retry_lock) => {
                        // Revalidate the marker before the retry. It may disappear while
                        // another operation holds the lock. Keep the second lock wait
                        // short so a busy key cannot occupy a worker for two full waits.
                        lock_timeout = lock_timeout.min(TokioDuration::from_millis(500));
                        tokio::time::sleep(TokioDuration::from_millis(250)).await;
                    }
                    Err((error, reason)) => {
                        warn!(
                            event = EVENT_REPLICATION_DELETE_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %dobj.delete_object.object_name,
                            error = %error,
                            reason,
                            "Skipping replication delete"
                        );
                        notify_untracked();
                        return DeleteReplicationAttempt::SourceDeferred;
                    }
                }
            };
            // The replication lock keeps a journal replay from changing the
            // source between this attempt's read and its writeback. Once the
            // lock is lost, neither may be trusted.
            let lock_lost = || {
                lock_guard
                    .as_ref()
                    .is_some_and(rustfs_lock::NamespaceLockGuard::is_lock_lost)
            };

            // This attempt may cover only some of the marker's targets, and the
            // item's copy of the state predates the replication lock: a scanner
            // snapshot, or nothing at all for an MRF replay. Read what the source
            // records now, before any target is driven, so a target another
            // attempt already completed is not sent the marker again and the
            // writeback does not undo what was recorded for the others. A
            // journal replay already carries the state read under its fence.
            let mut previous_state = dobj.delete_object.replication_state.clone().unwrap_or_default();
            let mut current_dobj = None;
            if scoped.is_none()
                && delete_replication_creates_marker(&dobj.delete_object)
                && let Some(marker_version) = dobj.delete_object.delete_marker_version_id
            {
                match read_source_delete_marker(&*storage, &bucket, &dobj.delete_object.object_name, marker_version).await {
                    Ok(source) if source.delete_marker && source.version_id == Some(marker_version) => {
                        previous_state = current_marker_state(source.replication_state(), previous_state);
                        let mut current = dobj.clone();
                        current.delete_object.replication_state = Some(previous_state.clone());
                        current_dobj = Some(current);
                    }
                    // The source may change while this attempt waits for the
                    // lock, so the outcomes of the check above apply here too.
                    // Going on would send a marker the source no longer has,
                    // hiding the object that replaced it on the target.
                    Ok(_) => {
                        debug!(
                            event = EVENT_REPLICATION_DELETE_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %dobj.delete_object.object_name,
                            version_id = %marker_version,
                            reason = "source_not_delete_marker",
                            "Skipping stale delete-marker replication"
                        );
                        return DeleteReplicationAttempt::Completed;
                    }
                    Err(error) if is_err_object_not_found(&error) || is_err_version_not_found(&error) => {
                        debug!(
                            event = EVENT_REPLICATION_DELETE_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %dobj.delete_object.object_name,
                            version_id = %marker_version,
                            reason = "source_version_missing",
                            "Skipping stale delete-marker replication"
                        );
                        // The purge may retry for seconds and writes nothing
                        // to the source.
                        drop(lock_guard);
                        return DeleteReplicationAttempt::from_finished(purge_stale_delete_marker_targets(&bucket, dobj, &dsc).await);
                    }
                    Err(error) => {
                        warn!(
                            event = EVENT_REPLICATION_DELETE_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %dobj.delete_object.object_name,
                            version_id = %marker_version,
                            error = %error,
                            reason = "source_state_reload_failed",
                            "Leaving the delete-marker replication for a later attempt"
                        );
                        notify_untracked();
                        return DeleteReplicationAttempt::SourceDeferred;
                    }
                }
            }
            if lock_lost() {
                return DeleteReplicationAttempt::SourceDeferred;
            }

            // Which targets this attempt may reach is decided here, before any of
            // them is sent anything: the task and the marker may both be older
            // than the rules that apply now. A marker sent to a target the bucket
            // has given up cannot be taken back, and a target that mints its own
            // version ids adds one for every send. A journal replay holds this
            // decision in its fence, and a manual resync names its target itself.
            let creates_marker = delete_replication_creates_marker(&dobj.delete_object);
            let mut withheld = HashSet::new();
            // A target was left out without knowing that it is not owed. Nothing
            // on the marker tells the scanner, so the caller must keep the delete.
            let mut undecided = false;
            if creates_marker && scoped.is_none() && resync_marker.is_none() {
                let admitted: Vec<&String> = dsc
                    .targets_map
                    .values()
                    .filter(|target| target.replicate && (target_arns.is_empty() || target_arns.contains(&target.arn)))
                    .map(|target| &target.arn)
                    .collect();
                let owed = owed_replication_arns(&bucket).await;
                for arn in &admitted {
                    let recorded = previous_state.targets.contains_key(*arn);
                    // While the configuration cannot be read, a target the marker
                    // records was not given up as far as anyone knows. One that it
                    // does not record may have been.
                    if !owed.as_ref().map_or(recorded, |owed| owed.contains(*arn)) {
                        withheld.insert((*arn).clone());
                        undecided |= owed.is_none();
                        continue;
                    }
                    // The marker lost the status of a target that is owed again.
                    // It is the same marker, so one that this task saw
                    // completed still is.
                    if !recorded
                        && let Some(current) = current_dobj.as_mut()
                        && dobj
                            .delete_object
                            .replication_state
                            .as_ref()
                            .is_some_and(|queued| queued.targets.get(*arn) == Some(&ReplicationStatusType::Completed))
                    {
                        current
                            .delete_object
                            .replication_state
                            .get_or_insert_default()
                            .targets
                            .insert((*arn).clone(), ReplicationStatusType::Completed);
                    }
                }
                if !admitted.is_empty() && withheld.len() == admitted.len() {
                    // Nothing is sent, so there is no outcome to report. The
                    // marker may still carry the statuses of given-up targets.
                    if current_dobj.is_some()
                        && let Some(owed) = owed.as_ref()
                    {
                        let gone = previous_state
                            .targets
                            .keys()
                            .filter(|arn| !owed.contains(*arn))
                            .cloned()
                            .collect();
                        if drop_deleted_target_statuses(&mut previous_state, &gone) {
                            previous_state.replication_timestamp = Some(OffsetDateTime::now_utc());
                            if lock_lost() {
                                return DeleteReplicationAttempt::SourceDeferred;
                            }
                            let opts = delete_state_options(dobj, version_id, previous_state, None, lock_guard.as_ref()).await;
                            if let Err(error) = storage.delete_object(&bucket, &dobj.delete_object.object_name, opts).await {
                                warn!(
                                    event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                                    component = LOG_COMPONENT_ECSTORE,
                                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                                    bucket = %bucket,
                                    object = %dobj.delete_object.object_name,
                                    operation = "drop_given_up_delete_state",
                                    error = %error,
                                    "Replication target operation failed"
                                );
                                return DeleteReplicationAttempt::SourceDeferred;
                            }
                        }
                    }
                    return if undecided {
                        DeleteReplicationAttempt::SourceDeferred
                    } else {
                        DeleteReplicationAttempt::Completed
                    };
                }
            }
            let delivered = current_dobj.as_ref().unwrap_or(dobj);

            // Initialize replicated infos
            let mut rinfos = ReplicatedInfos {
                replication_timestamp: Some(OffsetDateTime::now_utc()),
                targets: Vec::with_capacity(dsc.targets_map.len()),
            };

            let (purge_source, configured_arns) = match scoped.as_ref() {
                Some(replay) => (
                    scoped_version_purge_source(dobj, replay.source, replay.history, &dsc),
                    is_version_delete_replication(&dobj.delete_object).then(|| replay.fence.configured().clone()),
                ),
                None => (
                    match version_purge_source(&storage, &bucket, dobj, &dsc).await {
                        Ok(source) => source,
                        Err(attempt) => return attempt,
                    },
                    if is_version_delete_replication(&dobj.delete_object) {
                        owed_replication_arns(&bucket).await
                    } else {
                        None
                    },
                ),
            };
            let purge_source = purge_source.map(Arc::new);

            let mut join_set = JoinSet::new();

            // Process each target
            let expected_targets = dsc
                .targets_map
                .values()
                .filter(|target| target.replicate && (target_arns.is_empty() || target_arns.iter().any(|arn| arn == &target.arn)))
                .filter(|target| !withheld.contains(&target.arn))
                .count();
            for tgt_entry in dsc.targets_map.values() {
                // Skip targets that should not be replicated
                if !tgt_entry.replicate {
                    continue;
                }

                // If dobj.TargetArn is not empty string, this is a case of specific target being re-synced.
                if !target_arns.is_empty() && !target_arns.iter().any(|arn| arn == &tgt_entry.arn) {
                    continue;
                }

                if withheld.contains(&tgt_entry.arn) {
                    continue;
                }

                // The bucket no longer replicates to this target: nothing can ever
                // confirm the purge remotely, so finish it locally as abandoned.
                if let Some(configured) = configured_arns.as_ref()
                    && !configured.contains(&tgt_entry.arn)
                {
                    rinfos
                        .targets
                        .push(abandoned_purge_target_info(&bucket, dobj, &tgt_entry.arn));
                    continue;
                }

                // Get the remote target client
                let Some(tgt_client) = ReplicationTargetStore::remote_target_client(&bucket, &tgt_entry.arn).await else {
                    debug!(
                        event = EVENT_REPLICATION_DELETE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        arn = %tgt_entry.arn,
                        reason = "target_client_missing",
                        "Skipping replication delete because target client is unavailable"
                    );
                    rinfos.targets.push(unavailable_delete_target_info(delivered, &tgt_entry.arn));
                    continue;
                };

                let authorization = if let Some(replay) = scoped.as_ref() {
                    let fence = &replay.fence;
                    let serialization = replay.serialization;
                    let Some(target) = fence.target(&tgt_entry.arn).filter(|target| delete_retry_target_matches(target, &tgt_client)) else {
                        let mut result = unavailable_delete_target_info(delivered, &tgt_entry.arn);
                        result.error = Some("target identity changed after the source delete".to_string());
                        rinfos.targets.push(result);
                        continue;
                    };
                    if fence.is_lost() || serialization.is_lock_lost() {
                        return DeleteReplicationAttempt::SourceDeferred;
                    }
                    let mut signals = fence.loss_signals();
                    signals.extend(serialization.lock_lost_signal());
                    Some((target.clone(), fence.previous_version(), signals))
                } else {
                    None
                };
                let dobj_clone = delivered.clone();
                let purge_source = purge_source.clone();

                // Spawn task in the join set
                let is_site_peer = tgt_client.is_site_replication_peer();
                join_set.spawn(async move {
                    let tgt_info = if let Some((target, previous_version, signals)) = authorization {
                        let mut losses = signals.into_iter()
                            .map(|signal| async move { signal.notified().await })
                            .collect::<futures::stream::FuturesUnordered<_>>();
                        let lock_lost = async {
                            if losses.next().await.is_none() {
                                std::future::pending::<()>().await;
                            }
                        };
                        tokio::select! {
                            biased;
                            _ = lock_lost => unavailable_delete_target_info(&dobj_clone, &tgt_client.arn),
                            info = replicate_delete_to_target_inner(&dobj_clone, tgt_client.clone(), purge_source, Some((&target, previous_version))) => info,
                        }
                    } else {
                        replicate_delete_to_target(&dobj_clone, tgt_client.clone(), purge_source).await
                    };
                    record_replication_scanner_work_outcome_to(
                        rustfs_scanner_metrics::metrics::global_metrics(),
                        is_site_peer,
                        &tgt_info.replication_status,
                    );
                    tgt_info
                });
            }

            // Collect all results
            while let Some(result) = join_set.join_next().await {
                match result {
                    Ok(tgt_info) => {
                        rinfos.targets.push(tgt_info);
                    }
                    Err(e) => {
                        error!(
                            event = EVENT_RESYNC_TASK_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %dobj.delete_object.object_name,
                            operation = "replicate_delete",
                            error = %e,
                            "Replication resync task failed"
                        );
                        send_event(EventArgs {
                            bucket_incarnation_id: dobj.notification_bucket_incarnation,
                            event_name: EventName::ObjectReplicationNotTracked.to_string(),
                            bucket_name: bucket.clone(),
                            object: ObjectInfo {
                                bucket: bucket.clone(),
                                name: dobj.delete_object.object_name.clone(),
                                version_id,
                                delete_marker: dobj.delete_object.delete_marker,
                                ..Default::default()
                            },
                            ..Default::default()
                        });
                    }
                }
            }

            let is_version_purge = is_version_delete_replication(&dobj.delete_object);
            // Version purge statuses are left to the delete worker, which
            // abandons a purge for a removed target on its own evidence.
            let mut gone_targets = if is_version_purge {
                HashSet::new()
            } else {
                let fenced_owed = scoped.as_ref().map(|replay| replay.fence.configured());
                deleted_target_arns(&bucket, &previous_state, &rinfos, fenced_owed).await
            };
            // Every target was owed when it was sent the marker, but its rule may
            // be gone by now: its result is recorded only if the target still is
            // owed, by the rules of `merge_replication_target_statuses`. A
            // journal replay holds its rules in place.
            if creates_marker && scoped.is_none() {
                let owed = owed_replication_arns(&bucket).await;
                let given_up = |arn: &str| owed.as_ref().is_some_and(|owed| !owed.contains(arn));
                let others = previous_state
                    .targets
                    .keys()
                    .chain(rinfos.targets.iter().map(|target| &target.arn))
                    .any(|arn| !given_up(arn));
                for target in &rinfos.targets {
                    let recorded = previous_state.targets.contains_key(&target.arn);
                    let keeps_result = match owed.as_ref() {
                        // The last status of the marker is never dropped.
                        Some(owed) => owed.contains(&target.arn) || (recorded && !others),
                        // A marker without any status has not lost one, and a
                        // manual resync names its target itself.
                        None => recorded || previous_state.targets.is_empty() || resync_marker.is_some(),
                    };
                    if keeps_result {
                        continue;
                    }
                    gone_targets.insert(target.arn.clone());
                    undecided |= owed.is_none();
                    // The target keeps the marker, and a later purge needs the
                    // version id that it assigned.
                    if let Some(version_id) = target.target_delete_marker_version_id.clone() {
                        previous_state
                            .target_delete_marker_version_ids
                            .insert(target.arn.clone(), version_id);
                    }
                }
            }
            let dropped_results = drop_deleted_target_results(&mut rinfos, &gone_targets);
            let expected_targets = expected_targets - dropped_results;
            // Every target this attempt was for is gone: nothing more is owed.
            let every_target_gone = dropped_results > 0 && expected_targets == 0;

            // The watcher exists to purge a replicated marker once the SOURCE marker
            // vanishes. A version purge is that purge already (its failures reach the
            // journal as a purge entry), so it must not spawn a second watcher that
            // journals a duplicate intent (backlog#2290).
            let requires_delayed_purge = scoped.is_none() && should_retry_delete_marker_purge(&dobj.delete_object) && !is_version_purge;

            let (replication_status, prev_status) = if !is_version_purge {
                (rinfos.replication_status(), previous_state.composite_replication_status())
            } else {
                (
                    ReplicationStatusType::from(rinfos.version_purge_status()),
                    ReplicationStatusType::from(
                        dobj.delete_object
                            .replication_state
                            .as_ref()
                            .map(|v| v.composite_version_purge_status())
                            .unwrap_or(VersionPurgeStatusType::Empty),
                    ),
                )
            };

            if let Some(stats) = runtime_sources::replication_stats() {
                for tgt in rinfos.targets.iter() {
                    if tgt.replication_status != tgt.prev_replication_status {
                        stats
                            .update(&bucket, tgt, tgt.replication_status.clone(), tgt.prev_replication_status.clone())
                            .await;
                    }
                }
            }

            let delete_version_id = dobj.delete_object.version_id.map(|v| v.to_string());
            note_replication_terminal_failure(&bucket, &dobj.delete_object.object_name, delete_version_id.as_deref(), &rinfos);

            let mut drs = get_replication_state(&rinfos, &previous_state, delete_version_id);
            drop_deleted_target_statuses(&mut drs, &gone_targets);
            if every_target_gone && drs.targets.is_empty() {
                // No status to record (an MRF replay reconstructs the state
                // blank), and writing back none would remove the marker.
                return if undecided {
                    DeleteReplicationAttempt::SourceDeferred
                } else {
                    DeleteReplicationAttempt::Completed
                };
            }
            // Only this attempt can acknowledge delivery. The merged state may
            // also contain IDs and successful statuses from an earlier run.
            if let Some(delivery) = resync_marker {
                delivery.acknowledged = rinfos.targets.iter().any(|target| {
                    target.arn == dobj.target_arn && target.replication_status == ReplicationStatusType::Completed
                });
                delivery.version_id = drs.target_delete_marker_version_ids.get(&dobj.target_arn).cloned();
            }
            let source_status = reported_delete_status(scoped.is_some(), is_version_purge, &drs, &replication_status);
            if source_status != prev_status {
                drs.replication_timestamp = Some(OffsetDateTime::now_utc());
            }

            if requires_delayed_purge {
                // Hand the watcher the MERGED replication state: `drs` folds this
                // round's per-target results into the previous state, including the
                // version ids the targets assigned to the markers they just created.
                // Spawning with the pre-merge `dobj` made the purge fall back to a
                // source-derived id, which a target that mints its own ids answers
                // with an idempotent 204 — the intent was then dropped while the
                // real marker stayed behind.
                let bucket_clone = bucket.clone();
                let mut dobj_clone = dobj.clone();
                dobj_clone.delete_object.replication_state = Some(drs.clone());
                let mut dsc_clone = dsc.clone();
                dsc_clone.targets_map.retain(|arn, _| !withheld.contains(arn));
                let storage_clone = storage.clone();
                tokio::spawn(async move {
                    watch_and_purge_source_delete_marker(bucket_clone, dobj_clone, dsc_clone, storage_clone).await;
                });
            }

            if lock_lost() {
                // A journal replay may have changed the source since it was
                // read. The watcher above already has the ids assigned here.
                return DeleteReplicationAttempt::SourceDeferred;
            }

            let event_name = if source_status == ReplicationStatusType::Completed {
                EventName::ObjectReplicationComplete.to_string()
            } else {
                EventName::ObjectReplicationFailed.to_string()
            };

            // Release the read-side object and bucket fences before local writeback.
            // Storage takes its own write guards and revalidates the source incarnation.
            // The replication lock still fences the commit: see `delete_state_options`.
            let serialization = lock_guard.as_ref().or(scoped.as_ref().map(|replay| replay.serialization));
            let expected_incarnation = if let Some(replay) = scoped {
                if replay.fence.is_lost() || replay.serialization.is_lock_lost() {
                    return DeleteReplicationAttempt::SourceDeferred;
                }
                Some(replay.fence.incarnation())
            } else {
                None
            };
            let state_persisted = match storage
                .delete_object(
                    &bucket,
                    &dobj.delete_object.object_name,
                    delete_state_options(
                        dobj,
                        version_id,
                        drs,
                        expected_incarnation,
                        serialization,
                    )
                    .await,
                )
                .await
            {
                Ok(object) => {
                    send_event(EventArgs {
                        bucket_incarnation_id: dobj.notification_bucket_incarnation,
                        event_name,
                        bucket_name: bucket.clone(),
                        object,
                        ..Default::default()
                    });
                    true
                }
                Err(e) => {
                    // A batch purge or another worker may have removed this version
                    // already. Remote failures still control the final outcome below.
                    let source_already_purged = is_version_purge && (is_err_object_not_found(&e) || is_err_version_not_found(&e));
                    if !source_already_purged {
                        error!(
                            event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            arn = %dobj.target_arn,
                            object = %dobj.delete_object.object_name,
                            operation = "apply_replication_delete_state",
                            error = %e,
                            "Replication target operation failed"
                        );
                    }
                    send_event(EventArgs {
                        bucket_incarnation_id: dobj.notification_bucket_incarnation,
                        event_name,
                        bucket_name: bucket.clone(),
                        object: ObjectInfo {
                            bucket: bucket.clone(),
                            name: dobj.delete_object.object_name.clone(),
                            version_id,
                            delete_marker: dobj.delete_object.delete_marker,
                            ..Default::default()
                        },
                        ..Default::default()
                    });
                    source_already_purged
                }
            };

            if !state_persisted || undecided {
                // The targets were driven, but the result never reached the source
                // metadata, so a scanner pass would still see the pre-attempt state.
                return DeleteReplicationAttempt::SourceDeferred;
            }
            if every_target_gone {
                return DeleteReplicationAttempt::Completed;
            }
            DeleteReplicationAttempt::from_finished(replicate_delete_outcome(
                expected_targets,
                rinfos.targets.len(),
                state_persisted,
                // Source state is verified by construction here: a verification
                // error returns early above instead of replicating unverified.
                true,
                &replication_status,
            ))
        }
        .boxed()
        .await
    })
}

/// Options of the local delete that only stores the replication `state` of the
/// version this work item is for.
///
/// The state was read and merged under the replication lock `serialization`,
/// so it is only current while that lock is held. Storage checks the lock at
/// its commit: a lease lost while it waits for its own write locks would
/// otherwise let a newer attempt's state be overwritten with this one.
async fn delete_state_options(
    dobj: &DeletedObjectReplicationInfo,
    version_id: Option<Uuid>,
    state: ReplicationState,
    expected_incarnation: Option<Uuid>,
    serialization: Option<&rustfs_lock::NamespaceLockGuard>,
) -> ObjectOptions {
    let object = &dobj.delete_object.object_name;
    let mut opts = ObjectOptions {
        version_id: version_id.map(|v| v.to_string()),
        mod_time: dobj.delete_object.delete_marker_mtime,
        delete_replication: Some(state),
        expected_bucket_incarnation_id: expected_incarnation,
        versioned: ReplicationVersioningStore::prefix_enabled(&dobj.bucket, object).await,
        version_suspended: ReplicationVersioningStore::prefix_suspended(&dobj.bucket, object).await,
        ..Default::default()
    };
    if let Some(guard) = serialization {
        opts.add_namespace_lock_guard(guard);
    }
    opts
}

/// The state a delete-marker writeback merges into: the work item's, with the
/// per-target records replaced by what the source holds now.
///
/// The item keeps its decision, its replica identity, and the marker version
/// ids targets assigned that never reached the source. A source with no
/// per-target status has nothing to preserve, so the item's state stands.
fn current_marker_state(source: ReplicationState, item: ReplicationState) -> ReplicationState {
    if source.targets.is_empty() {
        return item;
    }
    let mut state = item;
    state.targets = source.targets;
    state.replication_status_internal = source.replication_status_internal;
    state.reset_statuses_map.extend(source.reset_statuses_map);
    state
        .target_delete_marker_version_ids
        .extend(source.target_delete_marker_version_ids);
    state.target_delete_marker_version_ids_corrupt |= source.target_delete_marker_version_ids_corrupt;
    state
}

/// The status a delete attempt reports for the source version, in its event
/// and its status-change timestamp.
///
/// A delete-marker attempt may cover only some of the marker's targets (a
/// heal outside the journal, a resync of one target, an MRF replay), so it
/// reports the merged status rather than the status of its own targets. A
/// version purge outside the journal reports its own result, which is what
/// its retries key on.
fn reported_delete_status(
    scoped: bool,
    is_version_purge: bool,
    merged: &ReplicationState,
    attempt: &ReplicationStatusType,
) -> ReplicationStatusType {
    match (is_version_purge, scoped) {
        (false, _) => merged.composite_replication_status(),
        (true, true) => ReplicationStatusType::from(merged.composite_version_purge_status()),
        (true, false) => attempt.clone(),
    }
}

/// Reads the source version addressed by `delete_marker_version_id` so a
/// delete-marker replication can confirm the marker still exists. Plain
/// `get_object_info` rejects explicit marker version reads on multi-pool
/// stores with `MethodNotAllowed`, which would fail every marker (rustfs#8746).
pub(crate) fn read_source_delete_marker<'a, S: EcstoreObjectOperations + Send + 'a>(
    storage: &'a S,
    bucket: &'a str,
    object_name: &'a str,
    delete_marker_version_id: Uuid,
) -> BoxFuture<'a, Result<ObjectInfo>> {
    Box::pin(async move {
        storage
            .get_object_info_for_delete(
                bucket,
                object_name,
                &ObjectOptions {
                    version_id: Some(delete_marker_version_id.to_string()),
                    versioned: ReplicationVersioningStore::prefix_enabled(bucket, object_name).await,
                    version_suspended: ReplicationVersioningStore::prefix_suspended(bucket, object_name).await,
                    ..Default::default()
                },
            )
            .await
    })
}

fn source_delete_marker_missing<'a, S: EcstoreObjectOperations + Send + 'a>(
    storage: &'a S,
    bucket: &'a str,
    object_name: &'a str,
    delete_marker_version_id: Uuid,
) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        match read_source_delete_marker(storage, bucket, object_name, delete_marker_version_id).await {
            Ok(info) => !info.delete_marker || info.version_id != Some(delete_marker_version_id),
            Err(err) => is_err_object_not_found(&err) || is_err_version_not_found(&err),
        }
    })
}

/// One purge pass over the eligible targets. Returns the ARNs that must be
/// retried: the remote DELETE failed, or the target client was unavailable
/// (e.g. a runtime cache miss). Inconsistent recorded version mappings are a
/// deliberate refusal — retrying cannot make guessing a version id safe — so
/// they are logged and excluded from the retry set.
fn replicate_delete_marker_purge_to_targets<'a>(
    bucket: &'a str,
    dobj: &'a DeletedObjectReplicationInfo,
    dsc: &'a ReplicateDecision,
    retry_arns: Option<&'a [String]>,
) -> BoxFuture<'a, Vec<String>> {
    Box::pin(async move {
        let Some(delete_marker_version_id) = dobj.delete_object.delete_marker_version_id else {
            return Vec::new();
        };

        let target_arns = dobj.admitted_target_arns();
        let mut failed_arns = Vec::new();
        for tgt_entry in dsc.targets_map.values() {
            if !tgt_entry.replicate {
                continue;
            }
            if !target_arns.is_empty() && !target_arns.iter().any(|arn| arn == &tgt_entry.arn) {
                continue;
            }
            if let Some(retry_arns) = retry_arns
                && !retry_arns.iter().any(|arn| arn == &tgt_entry.arn)
            {
                continue;
            }
            // Decide the version first: refusing to guess is a per-target
            // FAILURE, not a silent skip. Reporting it as success would let the
            // watcher and the MRF replay drop the purge intent while the marker
            // is still on the target — the leak stays visible instead (the
            // entry is retained and keeps warning) until an operator repairs
            // the metadata.
            let Some(purge_version_id) = delete_marker_purge_version_id(
                dobj.delete_object.replication_state.as_ref(),
                &tgt_entry.arn,
                delete_marker_version_id,
            ) else {
                warn!(
                    event = EVENT_DELETE_MARKER_PURGE_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket,
                    object = dobj.delete_object.object_name,
                    arn = tgt_entry.arn,
                    reason = "recorded_target_version_inconsistent",
                    "Delete-marker purge refused: recorded target version metadata is inconsistent"
                );
                counter!(METRIC_DELETE_MARKER_PURGE_TOTAL, "state" => "refused").increment(1);
                failed_arns.push(tgt_entry.arn.clone());
                continue;
            };

            let Some(tgt_client) = ReplicationTargetStore::remote_target_client(bucket, &tgt_entry.arn).await else {
                warn!(
                    event = EVENT_DELETE_MARKER_PURGE_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket,
                    object = dobj.delete_object.object_name,
                    arn = tgt_entry.arn,
                    reason = "target_client_missing",
                    "Delete-marker purge attempt failed"
                );
                counter!(METRIC_DELETE_MARKER_PURGE_TOTAL, "state" => "failed").increment(1);
                failed_arns.push(tgt_entry.arn.clone());
                continue;
            };

            match tgt_client
                .remove_object(
                    &tgt_client.bucket,
                    &dobj.delete_object.object_name,
                    purge_version_id,
                    replication_delete_marker_purge_remove_options(dobj.delete_object.delete_marker_mtime),
                )
                .await
            {
                Ok(_) => {
                    counter!(METRIC_DELETE_MARKER_PURGE_TOTAL, "state" => "purged").increment(1);
                }
                // The marker version is already gone on the target: the purge goal
                // is met. Strict S3 targets 404 here (RustFS/MinIO answer 204);
                // treating it as a failure would retain the intent entry forever.
                Err(error) if matches!(error.code.as_deref(), Some("NoSuchKey" | "NoSuchVersion")) => {
                    counter!(METRIC_DELETE_MARKER_PURGE_TOTAL, "state" => "purged").increment(1);
                }
                Err(error) => {
                    warn!(
                        event = EVENT_DELETE_MARKER_PURGE_FAILED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket,
                        object = dobj.delete_object.object_name,
                        arn = tgt_entry.arn,
                        error = %error,
                        reason = "target_delete_failed",
                        "Delete-marker purge attempt failed"
                    );
                    counter!(METRIC_DELETE_MARKER_PURGE_TOTAL, "state" => "failed").increment(1);
                    mark_replication_target_offline_if_needed(&tgt_client, &error).await;
                    failed_arns.push(tgt_entry.arn.clone());
                }
            }
        }
        failed_arns
    })
}

const DELETE_MARKER_PURGE_WATCH_ROUNDS: usize = 5;
const DELETE_MARKER_PURGE_WATCH_INTERVAL: TokioDuration = TokioDuration::from_secs(1);

/// Watch the source delete marker for a short window after its replication.
///
/// KNOWN NON-DURABLE WINDOW: this task is detached, so a process exit inside
/// the watch window loses an intent that has not been persisted yet. The
/// window predates this code (the previous implementation had no durable
/// channel at all, and no replay half either), so nothing regresses — closing
/// it needs a write-ahead intent recorded before the parent delete is
/// acknowledged, which is tracked as follow-up rather than done here: every
/// delete-marker replication would pay a journal write for a purge that
/// almost never happens.
///
/// If the marker disappears (deleted before or while the replica landed),
/// purge the replicated marker from the targets, retrying failed targets on
/// later rounds. When the window drains with targets still dirty, persist the
/// purge intent as a durable MRF entry so the next MRF replay pass re-drives it through
/// `purge_stale_delete_marker_targets`.
fn watch_and_purge_source_delete_marker<S: ReplicationStorage>(
    bucket: String,
    dobj: DeletedObjectReplicationInfo,
    dsc: ReplicateDecision,
    storage: Arc<S>,
) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let Some(delete_marker_version_id) = dobj.delete_object.delete_marker_version_id else {
            return;
        };

        // `pending` is None until the source marker is observed missing; after the
        // first purge pass it holds the targets that still need a successful purge.
        let mut pending: Option<Vec<String>> = None;
        for round in 0..DELETE_MARKER_PURGE_WATCH_ROUNDS {
            pending = match pending.take() {
                None => {
                    if source_delete_marker_missing(&*storage, &bucket, &dobj.delete_object.object_name, delete_marker_version_id)
                        .await
                    {
                        Some(replicate_delete_marker_purge_to_targets(&bucket, &dobj, &dsc, None).await)
                    } else {
                        None
                    }
                }
                Some(failed_arns) => {
                    Some(replicate_delete_marker_purge_to_targets(&bucket, &dobj, &dsc, Some(&failed_arns)).await)
                }
            };
            if matches!(pending.as_deref(), Some([])) {
                return;
            }
            if round + 1 < DELETE_MARKER_PURGE_WATCH_ROUNDS {
                tokio::time::sleep(DELETE_MARKER_PURGE_WATCH_INTERVAL).await;
            }
        }
        if let Some(failed_arns) = pending.filter(|failed_arns| !failed_arns.is_empty()) {
            enqueue_delete_marker_purge_mrf(&dobj, failed_arns).await;
        }
    })
}

fn enqueue_delete_marker_purge_mrf(dobj: &DeletedObjectReplicationInfo, failed_arns: Vec<String>) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        let arns = failed_arns.join(",");
        let miss_reason = match runtime_sources::replication_pool() {
            None => Some("replication_pool_unavailable"),
            Some(pool) => match pool.persist_mrf_entry(delete_marker_purge_mrf_entry(dobj, failed_arns)).await {
                ReplicationQueueAdmission::Queued => None,
                _ => Some("mrf_save_unavailable"),
            },
        };
        match miss_reason {
            None => {
                warn!(
                    event = EVENT_DELETE_MARKER_PURGE_MRF,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = dobj.bucket,
                    object = dobj.delete_object.object_name,
                    arns,
                    state = "queued",
                    "Delete-marker purge exhausted its watch window; intent persisted to the MRF journal"
                );
                counter!(METRIC_DELETE_MARKER_PURGE_TOTAL, "state" => "mrf_queued").increment(1);
            }
            Some(reason) => {
                warn!(
                    event = EVENT_DELETE_MARKER_PURGE_MRF,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = dobj.bucket,
                    object = dobj.delete_object.object_name,
                    arns,
                    state = "missed",
                    reason,
                    "Delete-marker purge intent could not be persisted for retry"
                );
                counter!(METRIC_DELETE_MARKER_PURGE_TOTAL, "state" => "mrf_missed").increment(1);
            }
        }
    })
}

/// The marker vanished at the source while its replication was still pending
/// (a live race), or this is an MRF purge-intent replay. Any marker already
/// replicated to a target must still be purged; run bounded retry passes and
/// report the result so an MRF replay only acknowledges the entry once every
/// target is clean. Live callers persist a fresh purge intent on failure;
/// replay callers (`ReplicationType::Heal`) rely on Missed retention instead,
/// so the journal does not accumulate duplicate entries.
///
/// Heal callers retry for the full watch window because the startup MRF
/// processor runs before bucket metadata (and thus target clients) finishes
/// initializing — the first pass can see `target_client_missing` and a later
/// round resolves the client; replay passes are serial background work, so
/// blocking it for up to the window per dirty entry is acceptable. Live
/// callers run on replication workers where a down target would pin a worker
/// for the whole window, so they attempt once and lean on the durable intent
/// entry instead.
fn purge_stale_delete_marker_targets<'a>(
    bucket: &'a str,
    dobj: &'a DeletedObjectReplicationInfo,
    dsc: &'a ReplicateDecision,
) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        let rounds = if dobj.op_type == ReplicationType::Heal {
            DELETE_MARKER_PURGE_WATCH_ROUNDS
        } else {
            1
        };
        // A replay outlives the configuration that admitted it. The bucket may
        // have given up a target since, and one that stays unreachable would
        // keep the purge forever.
        let owed: Option<Vec<String>> = if dobj.op_type == ReplicationType::Heal {
            owed_replication_arns(bucket).await.map(|owed| owed.into_iter().collect())
        } else {
            None
        };
        let mut failed_arns = replicate_delete_marker_purge_to_targets(bucket, dobj, dsc, owed.as_deref()).await;
        for _ in 1..rounds {
            if failed_arns.is_empty() {
                break;
            }
            tokio::time::sleep(DELETE_MARKER_PURGE_WATCH_INTERVAL).await;
            failed_arns = replicate_delete_marker_purge_to_targets(bucket, dobj, dsc, Some(&failed_arns)).await;
        }
        if failed_arns.is_empty() {
            return true;
        }
        if dobj.op_type != ReplicationType::Heal {
            enqueue_delete_marker_purge_mrf(dobj, failed_arns).await;
        }
        false
    })
}

fn replicate_force_delete_to_targets<S: ReplicationStorage>(
    dobj: &DeletedObjectReplicationInfo,
    storage: Arc<S>,
) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        async move {
            let incarnation_id = dobj.notification_bucket_incarnation;
            let bucket = &dobj.bucket;
            let object_name = &dobj.delete_object.object_name;
            let admitted_target_arns = dobj.admitted_target_arns();

            let legacy_target_arns = if admitted_target_arns.is_empty() {
                match get_replication_config(bucket).await {
                    Ok(Some(config)) => config.filter_target_arns(&ObjectOpts {
                        name: object_name.clone(),
                        ..Default::default()
                    }),
                    Ok(None) => {
                        debug!(
                            event = EVENT_REPLICATION_FORCE_DELETE_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            reason = "replication_config_missing",
                            "Skipping replication force-delete because replication config is missing"
                        );
                        send_local_event(EventArgs {
                            bucket_incarnation_id: incarnation_id,
                            event_name: EventName::ObjectReplicationNotTracked.to_string(),
                            bucket_name: bucket.clone(),
                            object: ObjectInfo {
                                bucket: bucket.clone(),
                                name: object_name.clone(),
                                ..Default::default()
                            },
                            user_agent: "Internal: [Replication]".to_string(),
                            ..Default::default()
                        });
                        Vec::new()
                    }
                    Err(err) => {
                        debug!(
                            event = EVENT_REPLICATION_FORCE_DELETE_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            error = %err,
                            reason = "replication_config_lookup_failed",
                            "Skipping replication force-delete because replication config lookup failed"
                        );
                        send_local_event(EventArgs {
                            bucket_incarnation_id: incarnation_id,
                            event_name: EventName::ObjectReplicationNotTracked.to_string(),
                            bucket_name: bucket.clone(),
                            object: ObjectInfo {
                                bucket: bucket.clone(),
                                name: object_name.clone(),
                                ..Default::default()
                            },
                            user_agent: "Internal: [Replication]".to_string(),
                            ..Default::default()
                        });
                        Vec::new()
                    }
                }
            } else {
                Vec::new()
            };

            let force_delete_lock_key = replication_lock_key(object_name, None);
            let ns_lock = match storage.new_ns_lock(bucket, &force_delete_lock_key).await {
                Ok(ns_lock) => ns_lock,
                Err(e) => {
                    warn!(
                        event = EVENT_REPLICATION_FORCE_DELETE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        object = %object_name,
                        reason = "ns_lock_create_failed",
                        error = %e,
                        "Skipping replication force-delete"
                    );
                    send_local_event(EventArgs {
                        bucket_incarnation_id: incarnation_id,
                        event_name: EventName::ObjectReplicationNotTracked.to_string(),
                        bucket_name: bucket.clone(),
                        object: ObjectInfo {
                            bucket: bucket.clone(),
                            name: object_name.clone(),
                            ..Default::default()
                        },
                        user_agent: "Internal: [Replication]".to_string(),
                        ..Default::default()
                    });
                    return false;
                }
            };

            let _lock_guard = match ns_lock.get_write_lock(ReplicationLockTiming::acquire_timeout()).await {
                Ok(guard) => guard,
                Err(e) => {
                    warn!(
                        event = EVENT_REPLICATION_FORCE_DELETE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        object = %object_name,
                        reason = "write_lock_failed",
                        error = %e,
                        "Skipping replication force-delete"
                    );
                    send_local_event(EventArgs {
                        bucket_incarnation_id: incarnation_id,
                        event_name: EventName::ObjectReplicationNotTracked.to_string(),
                        bucket_name: bucket.clone(),
                        object: ObjectInfo {
                            bucket: bucket.clone(),
                            name: object_name.clone(),
                            ..Default::default()
                        },
                        user_agent: "Internal: [Replication]".to_string(),
                        ..Default::default()
                    });
                    return false;
                }
            };

            let tgt_arns = if admitted_target_arns.is_empty() {
                legacy_target_arns
            } else {
                admitted_target_arns
            };
            if tgt_arns.is_empty() {
                return false;
            }

            let mut join_set = JoinSet::new();
            let mut all_succeeded = true;
            let mut target_infos = Vec::with_capacity(tgt_arns.len());

            for arn in tgt_arns {
                let Some(tgt_client) = ReplicationTargetStore::remote_target_client(bucket, &arn).await else {
                    all_succeeded = false;
                    target_infos.push(force_delete_target_info(
                        dobj.op_type,
                        &arn,
                        "",
                        false,
                        Err(TARGET_CLIENT_UNAVAILABLE_ERROR.to_string()),
                    ));
                    debug!(
                        event = EVENT_REPLICATION_FORCE_DELETE_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        arn = %arn,
                        reason = "target_client_missing",
                        "Skipping replication force-delete because target client is unavailable"
                    );
                    send_local_event(EventArgs {
                        bucket_incarnation_id: incarnation_id,
                        event_name: EventName::ObjectReplicationNotTracked.to_string(),
                        bucket_name: bucket.clone(),
                        object: ObjectInfo {
                            bucket: bucket.clone(),
                            name: object_name.clone(),
                            ..Default::default()
                        },
                        user_agent: "Internal: [Replication]".to_string(),
                        ..Default::default()
                    });
                    continue;
                };

                let bucket = bucket.clone();
                let object_name = object_name.clone();
                let op_type = dobj.op_type;

                join_set.spawn(async move {
                    if ReplicationTargetStore::target_is_offline(&tgt_client).await {
                        error!(
                            event = EVENT_REPLICATION_FORCE_DELETE_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            arn = %tgt_client.arn,
                            reason = "target_offline",
                            endpoint = %tgt_client.to_url(),
                            "Skipping replication force-delete"
                        );
                        send_local_event(EventArgs {
                            bucket_incarnation_id: incarnation_id,
                            event_name: EventName::ObjectReplicationFailed.to_string(),
                            bucket_name: bucket.clone(),
                            object: ObjectInfo {
                                bucket: bucket.clone(),
                                name: object_name.clone(),
                                ..Default::default()
                            },
                            user_agent: "Internal: [Replication]".to_string(),
                            ..Default::default()
                        });
                        return force_delete_target_info(
                            op_type,
                            &tgt_client.arn,
                            &tgt_client.endpoint,
                            tgt_client.secure,
                            Err(FORCE_DELETE_TARGET_OFFLINE_ERROR.to_string()),
                        );
                    }

                    let started = Instant::now();
                    if let Err(e) = tgt_client
                        .remove_object(&tgt_client.bucket, &object_name, None, replication_force_delete_remove_options())
                        .await
                    {
                        error!(
                            event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %object_name,
                            arn = %tgt_client.arn,
                            operation = "force_delete_remove_object",
                            error = %e,
                            "Replication target operation failed"
                        );
                        send_local_event(EventArgs {
                            bucket_incarnation_id: incarnation_id,
                            event_name: EventName::ObjectReplicationFailed.to_string(),
                            bucket_name: bucket.clone(),
                            object: ObjectInfo {
                                bucket: bucket.clone(),
                                name: object_name.clone(),
                                ..Default::default()
                            },
                            user_agent: "Internal: [Replication]".to_string(),
                            ..Default::default()
                        });
                        return force_delete_target_info(
                            op_type,
                            &tgt_client.arn,
                            &tgt_client.endpoint,
                            tgt_client.secure,
                            Err(e.to_string()),
                        );
                    }

                    force_delete_target_info(
                        op_type,
                        &tgt_client.arn,
                        &tgt_client.endpoint,
                        tgt_client.secure,
                        Ok(started.elapsed()),
                    )
                });
            }

            while let Some(result) = join_set.join_next().await {
                match result {
                    Ok(info) => {
                        all_succeeded &= info.replication_status == ReplicationStatusType::Completed;
                        target_infos.push(info);
                    }
                    Err(error) => {
                        all_succeeded = false;
                        error!(
                            event = EVENT_RESYNC_TASK_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %object_name,
                            operation = "force_delete",
                            error = %error,
                            "Replication resync task failed"
                        );
                    }
                }
            }

            record_force_delete_target_stats(bucket, &target_infos).await;

            if all_succeeded
                && let Some(operation_id) = dobj.delete_object.force_delete_id
                && let Err(error) = super::replication_pool::complete_force_delete_intent(storage, operation_id).await
            {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %bucket,
                    object = %object_name,
                    operation_id = %operation_id,
                    error = %error,
                    "Force-delete replication completed but durable intent cleanup failed"
                );
                return false;
            }

            all_succeeded
        }
        .boxed()
        .await
    })
}

const FORCE_DELETE_TARGET_OFFLINE_ERROR: &str = "replication target is offline";

/// One target's outcome of a replicated force-delete in the shape the
/// replication statistics consume. A force-delete carries no per-version
/// replication state, so the previous status is always `Pending`: that is
/// the transition `ReplicationStats::update` counts as a failure, whereas an
/// `Empty` previous status would drop the outcome and leave `replication
/// status` reporting zero failures while the peer still holds the objects.
fn force_delete_target_info(
    op_type: ReplicationType,
    arn: &str,
    endpoint: &str,
    secure: bool,
    outcome: std::result::Result<std::time::Duration, String>,
) -> ReplicatedTargetInfo {
    let mut rinfo = ReplicatedTargetInfo {
        arn: arn.to_string(),
        op_type,
        endpoint: endpoint.to_string(),
        secure,
        prev_replication_status: ReplicationStatusType::Pending,
        ..Default::default()
    };
    match outcome {
        Ok(duration) => {
            rinfo.replication_status = ReplicationStatusType::Completed;
            rinfo.duration = duration;
        }
        Err(error) => {
            rinfo.replication_status = ReplicationStatusType::Failed;
            rinfo.error = Some(error);
        }
    }
    rinfo
}

fn record_force_delete_target_stats<'a>(bucket: &'a str, targets: &'a [ReplicatedTargetInfo]) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let Some(stats) = runtime_sources::replication_stats() else {
            return;
        };
        for target in targets {
            stats
                .update(bucket, target, target.replication_status.clone(), target.prev_replication_status.clone())
                .await;
        }
    })
}

fn unavailable_delete_target_info(dobj: &DeletedObjectReplicationInfo, arn: &str) -> ReplicatedTargetInfo {
    let mut rinfo = dobj
        .delete_object
        .replication_state
        .as_ref()
        .map(|state| state.target_state(arn))
        .unwrap_or_else(|| ReplicatedTargetInfo {
            arn: arn.to_string(),
            ..Default::default()
        });
    rinfo.op_type = dobj.op_type;
    if is_version_delete_replication(&dobj.delete_object) {
        if rinfo.version_purge_status != VersionPurgeStatusType::Complete {
            rinfo.version_purge_status = VersionPurgeStatusType::Failed;
            rinfo.error = Some(TARGET_CLIENT_UNAVAILABLE_ERROR.to_string());
        }
    } else if rinfo.prev_replication_status == ReplicationStatusType::Completed && dobj.op_type != ReplicationType::ExistingObject
    {
        rinfo.replication_status = ReplicationStatusType::Completed;
    } else {
        rinfo.replication_status = ReplicationStatusType::Failed;
        rinfo.error = Some(TARGET_CLIENT_UNAVAILABLE_ERROR.to_string());
    }
    rinfo
}

/// The targets the bucket has given up on (see
/// [`ReplicationTargetConfigBridge::owed_target_arns`]) among those in the
/// version's state and this attempt's results. No new work is decided for
/// such a target, so its last status (often FAILED) would pin the composite
/// status forever: HEAD would keep reporting it and the scanner would requeue
/// the version on every cycle.
///
/// A target whose rule was removed is given up on even while its definition
/// is kept. If a rule names it again, a version whose status was dropped has
/// no status for it, like a version written in between: existing-object
/// replication treats it as an existing object, and without that it needs a
/// resync. A disabled rule only pauses its target, so that status stays for
/// as long as the target is defined.
///
/// Targets this attempt reached are not among them; one that had no client
/// (deleted after the work was queued) can be. Nothing is dropped
/// when the configuration or the persisted target definitions cannot be read.
///
/// `fenced_owed` is the owed set a journal replay already holds under its
/// metadata fence; without one the configuration is read now.
async fn deleted_target_arns(
    bucket: &str,
    previous: &ReplicationState,
    rinfos: &ReplicatedInfos,
    fenced_owed: Option<&HashSet<String>>,
) -> HashSet<String> {
    let known: HashSet<&str> = previous
        .targets
        .keys()
        .map(String::as_str)
        .chain(rinfos.targets.iter().map(|target| target.arn.as_str()))
        .filter(|arn| !arn.is_empty())
        .collect();
    let reached: HashSet<&str> = rinfos
        .targets
        .iter()
        .filter(|target| target.error.as_deref() != Some(TARGET_CLIENT_UNAVAILABLE_ERROR))
        .map(|target| target.arn.as_str())
        .collect();
    if known.is_subset(&reached) {
        return HashSet::new();
    }
    if let Some(owed) = fenced_owed {
        return gone_target_arns(&known, &reached, owed);
    }
    match owed_replication_arns(bucket).await {
        Some(owed) => gone_target_arns(&known, &reached, &owed),
        None => HashSet::new(),
    }
}

/// The decision behind [`deleted_target_arns`]: every known target that this
/// attempt did not reach and that the bucket no longer owes anything.
fn gone_target_arns(known: &HashSet<&str>, reached: &HashSet<&str>, owed: &HashSet<String>) -> HashSet<String> {
    known
        .iter()
        .filter(|arn| !reached.contains(**arn) && !owed.contains(**arn))
        .map(|arn| (*arn).to_owned())
        .collect()
}

/// The targets recorded when the work was queued that the source has lost
/// since and that are not owed again: another writeback gave them up, so even a
/// result this attempt has for one must not put it back.
fn lost_target_arns(
    queued: &HashMap<String, ReplicationStatusType>,
    current: &ReplicationState,
    owed: Option<&HashSet<String>>,
) -> HashSet<String> {
    queued
        .keys()
        .filter(|arn| !current.targets.contains_key(*arn) && !owed.is_some_and(|owed| owed.contains(*arn)))
        .cloned()
        .collect()
}

/// Drop the statuses of gone targets from a version's state, unless that
/// would leave it with none: a version written back with no replication
/// status keeps its stale status on disk, and a delete marker written back
/// without one is removed from the source. Returns whether anything was
/// dropped.
fn drop_deleted_target_statuses(state: &mut ReplicationState, gone: &HashSet<String>) -> bool {
    if gone.is_empty() || state.targets.keys().all(|arn| gone.contains(arn)) {
        return false;
    }
    let before = state.targets.len();
    state.retain_replication_targets(|arn| !gone.contains(arn));
    state.targets.len() != before
}

/// Remove the results of targets that are gone (see [`deleted_target_arns`])
/// so that neither the outcome of this attempt nor the persisted state waits
/// on them. Returns how many results were removed.
fn drop_deleted_target_results(rinfos: &mut ReplicatedInfos, gone: &HashSet<String>) -> usize {
    let before = rinfos.targets.len();
    rinfos.targets.retain(|target| !gone.contains(&target.arn));
    before - rinfos.targets.len()
}

/// The targets the bucket still owes unfinished replication to (see
/// [`ReplicationTargetConfigBridge::owed_target_arns`]), or `None` when that
/// cannot be decided right now (unreadable/invalid configuration or target
/// definitions): a status is only dropped, and a purge only abandoned, on
/// positive evidence. No configuration at all owes no target.
///
/// The definitions are the persisted ones, not the target client cache: the
/// cache can be empty for a bucket whose targets are still loading.
pub(super) fn owed_replication_arns(bucket: &str) -> BoxFuture<'_, Option<HashSet<String>>> {
    Box::pin(async move {
        match get_replication_config(bucket).await {
            Ok(Some(config)) => {
                let defined = ReplicationMetadataStore::persisted_bucket_target_arns(bucket).await.ok()?;
                Some(ReplicationTargetConfigBridge::owed_target_arns(&config, &defined))
            }
            Ok(None) => Some(HashSet::new()),
            Err(_) => None,
        }
    })
}

/// Finish a version purge locally for a target the bucket no longer
/// replicates to (the rule or the whole configuration was removed).
///
/// The source keeps a purged version in xl.meta, hidden from listings, until
/// every target confirms the purge — and once the operator removed the
/// target nothing ever will: the version stayed PENDING forever, blocking
/// `DeleteBucket` with a residue the client could neither see nor remove
/// (rustfs/backlog#2340). Reporting the purge as complete lets the normal
/// writeback drop the version. The replica, if any, stays on the former
/// target: that is the operator's data now, and this event is the record.
fn abandoned_purge_target_info(bucket: &str, dobj: &DeletedObjectReplicationInfo, arn: &str) -> ReplicatedTargetInfo {
    let mut rinfo = dobj
        .delete_object
        .replication_state
        .clone()
        .unwrap_or_default()
        .target_state(arn);
    rinfo.op_type = dobj.op_type;
    if rinfo.version_purge_status == VersionPurgeStatusType::Complete {
        return rinfo;
    }
    warn!(
        event = EVENT_REPLICATION_PURGE_ABANDONED,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
        bucket,
        object = dobj.delete_object.object_name,
        version_id = ?dobj.delete_object.version_id.or(dobj.delete_object.delete_marker_version_id),
        arn,
        reason = "target_not_configured",
        "Replicated version purge abandoned: the bucket no longer replicates to this target, so the version is purged locally"
    );
    counter!(METRIC_VERSION_PURGE_ABANDONED_TOTAL).increment(1);
    rinfo.version_purge_status = VersionPurgeStatusType::Complete;
    rinfo.error = None;
    rinfo
}

/// What the source still knows about a data version being purged, read once
/// per delete: the version stays in xl.meta with a PENDING purge status until
/// every target confirms, so its ETag and target-version ledger are available
/// to resolve the replica on a target that mints its own version ids.
struct VersionPurgeSource {
    info: ObjectInfo,
    ledger: HashMap<String, String>,
    ledger_corrupt: bool,
    /// Target versions other generations of the key claim, per target ARN:
    /// never a candidate for this version's purge.
    claimed_by_siblings: HashMap<String, HashSet<String>>,
}

fn data_purge_version(dobj: &DeletedObjectReplicationInfo) -> Option<Uuid> {
    // Scanner projects a hidden payload as deleted too. Only an explicit
    // marker version identifies a marker purge before reading the metadata.
    if dobj.delete_object.delete_marker_version_id.is_some() {
        return None;
    }
    dobj.delete_object.version_id.filter(|version| !version.is_nil())
}

fn purge_payload(
    dobj: &DeletedObjectReplicationInfo,
    version: Uuid,
    read: Result<ObjectInfo>,
) -> std::result::Result<Option<VersionPurgeSource>, DeleteReplicationAttempt> {
    let info = match read {
        Ok(info) if info.data_blocks > 0 && info.version_id == Some(version) => info,
        // A scanner retry can outlive a concurrent, successful purge.
        Err(err) if dobj.delete_object.delete_marker && (is_err_object_not_found(&err) || is_err_version_not_found(&err)) => {
            return Err(DeleteReplicationAttempt::Completed);
        }
        _ if dobj.delete_object.delete_marker => return Err(DeleteReplicationAttempt::SourceDeferred),
        _ => return Ok(None),
    };
    let (ledger, ledger_corrupt) = replication_target_versions(&info.user_defined);
    Ok(Some(VersionPurgeSource {
        info,
        ledger,
        ledger_corrupt,
        claimed_by_siblings: HashMap::new(),
    }))
}

fn version_purge_source<'a, S: ReplicationStorage>(
    storage: &'a Arc<S>,
    bucket: &'a str,
    dobj: &'a DeletedObjectReplicationInfo,
    dsc: &'a ReplicateDecision,
) -> BoxFuture<'a, std::result::Result<Option<VersionPurgeSource>, DeleteReplicationAttempt>> {
    Box::pin(async move {
        let Some(version) = data_purge_version(dobj) else {
            return Ok(None);
        };
        let object_name = &dobj.delete_object.object_name;
        let read = read_source_delete_marker(storage.as_ref(), bucket, object_name, version).await;
        let Some(mut source) = purge_payload(dobj, version, read)? else {
            return Ok(None);
        };
        for target in dsc.targets_map.values() {
            if target.replicate && !source.ledger.contains_key(&target.arn) {
                let claimed = storage
                    .claimed_target_versions(bucket, object_name, Some(version), &target.arn)
                    .await;
                source.claimed_by_siblings.insert(target.arn.clone(), claimed);
            }
        }
        Ok(Some(source))
    })
}

fn scoped_version_purge_source(
    delete: &DeletedObjectReplicationInfo,
    source: &ObjectInfo,
    history: &[ObjectInfo],
    decision: &ReplicateDecision,
) -> Option<VersionPurgeSource> {
    // Pending data purges project as deleted for visibility, while their
    // version history still holds the payload geometry and replica ledger.
    if !is_version_delete_replication(&delete.delete_object) || source.data_blocks == 0 {
        return None;
    }
    let (ledger, corrupt) = replication_target_versions(&source.user_defined);
    let claims = decision
        .targets_map
        .values()
        .filter(|target| target.replicate && !ledger.contains_key(&target.arn))
        .map(|target| {
            (
                target.arn.clone(),
                history
                    .iter()
                    .filter(|version| version.version_id != source.version_id)
                    .filter_map(|version| ledger_target_version_id(&version.user_defined, &target.arn))
                    .collect(),
            )
        })
        .collect();
    Some(VersionPurgeSource {
        info: source.clone(),
        ledger,
        ledger_corrupt: corrupt,
        claimed_by_siblings: claims,
    })
}

/// Which version a data-version purge addresses on `arn` once the source
/// ledger and, failing that, content identity have been consulted.
enum PurgeReplicaResolution {
    /// Address the version the caller already derived (id-adopting target).
    SourceVersion,
    /// Address the version the target assigned.
    Resolved(String),
    /// The target holds no live version with the source content: the purge
    /// goal is already met there.
    Absent,
    /// Refuse: no ledger entry and more than one target version carries the
    /// source ETag (or, for an encrypted source on a target that computes its
    /// own ETag, its shape), so any pick could destroy a live generation.
    Ambiguous,
    /// Refuse: the persisted ledger is inconsistent.
    LedgerCorrupt,
    /// The content-identity lookup itself failed (transport/service).
    LookupFailed(String),
}

/// A scoped retry can remember a target's identity across restarts.
/// A NoSuchVersion response on an unknown target requires a lookup too.
fn resolve_purge_replica<'a>(
    tgt_client: &'a TargetClient,
    object: &'a str,
    source: &'a VersionPurgeSource,
    addressing: VersionIdentityCapability,
) -> BoxFuture<'a, PurgeReplicaResolution> {
    Box::pin(async move {
        if source.ledger_corrupt {
            return PurgeReplicaResolution::LedgerCorrupt;
        }
        if let Some(assigned) = source.ledger.get(&tgt_client.arn) {
            tgt_client.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
            return PurgeReplicaResolution::Resolved(assigned.clone());
        }
        if addressing == VersionIdentityCapability::Adopts || tgt_client.is_site_replication_peer() {
            return PurgeReplicaResolution::SourceVersion;
        }
        let identity = replica_identity(&source.info);
        let no_claims = HashSet::new();
        let claimed = source.claimed_by_siblings.get(&tgt_client.arn).unwrap_or(&no_claims);
        // A purge can reach the target before a lost PUT response was
        // reconciled. Do not delete a pre-existing version by ETag or size.
        if let Some(version) = source.info.version_id.filter(|id| !id.is_nil()) {
            let suffix = tgt_client.replica_history_suffix(version);
            let history = get_consistent_str(&source.info.user_defined, &suffix);
            if contains_key_str(&source.info.user_defined, &suffix) && history.is_none() {
                return PurgeReplicaResolution::LedgerCorrupt;
            }
            if history.is_some() || replica_write_unsettled(&source.info, &tgt_client.arn) {
                if addressing == VersionIdentityCapability::Unknown
                    && target_has_exact_source_version(tgt_client, object, version).await
                {
                    return PurgeReplicaResolution::SourceVersion;
                }
                if history == Some(REPLICA_WRITE_DEFERRED) {
                    return if addressing == VersionIdentityCapability::Unknown {
                        PurgeReplicaResolution::SourceVersion
                    } else {
                        PurgeReplicaResolution::Absent
                    };
                }
                return match tgt_client
                    .replica_with_source_version(object, version, identity, history, claimed)
                    .await
                {
                    Ok(Some(_)) if !has_replica_write_record(history) => PurgeReplicaResolution::Ambiguous,
                    Ok(Some((assigned, head))) => {
                        let located = LocatedReplica {
                            head,
                            version_id: None,
                            by: LocatedBy::SourceVersion {
                                source_size: source.info.get_actual_size().ok(),
                            },
                        };
                        if located_replica_matches(identity.as_ref(), &located) {
                            PurgeReplicaResolution::Resolved(assigned)
                        } else {
                            PurgeReplicaResolution::Ambiguous
                        }
                    }
                    Ok(None) => PurgeReplicaResolution::Absent,
                    Err(error) => PurgeReplicaResolution::LookupFailed(replica_lookup_error(&error)),
                };
            }
        }
        if addressing == VersionIdentityCapability::Unknown {
            return PurgeReplicaResolution::SourceVersion;
        }
        let Some(identity) = identity.or_else(|| {
            source
                .info
                .etag
                .as_deref()
                .filter(|etag| !etag.trim().is_empty())
                .map(ReplicaIdentity::Etag)
        }) else {
            return PurgeReplicaResolution::SourceVersion;
        };
        match tgt_client.replica_candidates(&tgt_client.bucket, object, &identity).await {
            Ok(candidates) => {
                // Several shape matches stay ambiguous here: a purge never picks
                // one to delete.
                match candidates.locate(claimed).0 {
                    ReplicaLocation::Unique(assigned) => PurgeReplicaResolution::Resolved(assigned),
                    ReplicaLocation::Missing => PurgeReplicaResolution::Absent,
                    ReplicaLocation::Ambiguous { .. } => PurgeReplicaResolution::Ambiguous,
                }
            }
            Err(error) => PurgeReplicaResolution::LookupFailed(error.to_string()),
        }
    })
}

fn purge_target_already_clean(error: &S3ClientError) -> bool {
    matches!(error.code.as_deref(), Some("NoSuchKey" | "NoSuchVersion"))
}

/// A versioned DELETE refused because the target cannot address the id at
/// all (AWS S3 and Backblaze B2 answer a foreign version id with 400
/// InvalidArgument): the target mints its own ids, and the replica, if any,
/// has one of those.
fn delete_rejects_source_version_id(error: &S3ClientError) -> bool {
    error.status_code.map(|status| status.as_u16()) == Some(400)
        && matches!(error.code.as_deref(), None | Some("InvalidArgument"))
}

async fn target_has_exact_source_version(target: &TargetClient, object: &str, version: Uuid) -> bool {
    let version = version.to_string();
    match head_object_for_worker(target, &target.bucket, object, Some(version.clone())).await {
        Ok(head) => head.version_id.as_deref() == Some(version.as_str()),
        Err(error) => {
            matches!(classify_delete_marker_head_error(error.as_ref()), DeleteMarkerHeadOutcome::Exists)
                && raw_header_value(error.as_ref(), "x-amz-version-id").as_deref() == Some(version.as_str())
        }
    }
}

fn replicate_delete_to_target(
    dobj: &DeletedObjectReplicationInfo,
    tgt_client: Arc<TargetClient>,
    purge_source: Option<Arc<VersionPurgeSource>>,
) -> BoxFuture<'_, ReplicatedTargetInfo> {
    replicate_delete_to_target_inner(dobj, tgt_client, purge_source, None)
}

/// Record that a resync completed this delete on the target, whether it was
/// sent now or found there. Without the stamp the scanner queues the resync
/// again on every cycle.
fn stamp_resynced_marker(dobj: &DeletedObjectReplicationInfo, target: &TargetClient, rinfo: &mut ReplicatedTargetInfo) {
    if rinfo.replication_status == ReplicationStatusType::Completed
        && !target.reset_id.is_empty()
        && dobj.op_type == ReplicationType::ExistingObject
    {
        rinfo.resync_timestamp = format!(
            "{};{}",
            OffsetDateTime::now_utc()
                .format(&Rfc3339)
                .unwrap_or_else(|_| "invalid-time".to_string()),
            target.reset_id
        );
    }
}

/// The version id under which `arn` stored this delete marker when it was sent
/// there before, if the source does not address that target by its own id.
///
/// The id only says where to look. The target may have been emptied or replaced
/// since, so the caller asks it before it relies on the marker. A null marker
/// has no identity of its own: the recorded id may belong to an earlier one.
fn assigned_marker_version(
    delete: &ReplicationDeletedObject,
    arn: &str,
    capability: VersionIdentityCapability,
) -> Option<String> {
    let state = delete.replication_state.as_ref()?;
    if capability == VersionIdentityCapability::Adopts
        || !delete_replication_creates_marker(delete)
        || delete.delete_marker_version_id.is_none_or(|version| version.is_nil())
        || state.target_delete_marker_version_ids_corrupt
    {
        return None;
    }
    state.target_delete_marker_version_ids.get(arn).cloned()
}

fn replicate_delete_to_target_inner<'a>(
    dobj: &'a DeletedObjectReplicationInfo,
    tgt_client: Arc<TargetClient>,
    purge_source: Option<Arc<VersionPurgeSource>>,
    scoped: Option<(&'a DeleteRetryTarget, Option<Uuid>)>,
) -> BoxFuture<'a, ReplicatedTargetInfo> {
    Box::pin(async move {
        async move {
    let mut rinfo = dobj
        .delete_object
        .replication_state
        .clone()
        .unwrap_or_default()
        .target_state(&tgt_client.arn);
    rinfo.op_type = dobj.op_type;
    rinfo.endpoint = tgt_client.endpoint.clone();
    rinfo.secure = tgt_client.secure;

    let is_version_purge = is_version_delete_replication(&dobj.delete_object);
    if !is_version_purge
        && rinfo.prev_replication_status == ReplicationStatusType::Completed
        && dobj.op_type != ReplicationType::ExistingObject
    {
        rinfo.replication_status = rinfo.prev_replication_status.clone();
        return rinfo;
    }

    if is_version_purge && rinfo.version_purge_status == VersionPurgeStatusType::Complete {
        return rinfo;
    }

    if ReplicationTargetStore::target_is_offline(&tgt_client).await {
        if !is_version_purge {
            rinfo.replication_status = ReplicationStatusType::Failed;
        } else {
            rinfo.version_purge_status = VersionPurgeStatusType::Failed;
        }
        return rinfo;
    }

    // Purging a replicated delete marker addresses the version the target
    // assigned (recorded when the marker was created there); see
    // `delete_replication_target_version_id`. A corrupt record is a failure,
    // not a guess: the entry stays visible until the metadata is repaired.
    let Some(mut version_id) = delete_replication_target_version_id(&dobj.delete_object, &tgt_client.arn) else {
        warn!(
            event = EVENT_DELETE_MARKER_PURGE_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            bucket = tgt_client.bucket,
            object = dobj.delete_object.object_name,
            arn = %tgt_client.arn,
            reason = "recorded_target_version_inconsistent",
            "Replicated version purge refused: recorded target delete-marker version metadata is inconsistent"
        );
        rinfo.version_purge_status = VersionPurgeStatusType::Failed;
        rinfo.error = Some("recorded target delete-marker version metadata is inconsistent".to_string());
        return rinfo;
    };

    let allow_source_address = if let Some((target, previous_version)) = scoped {
        let capability = tgt_client.version_identity_capability();
        if capability.version_addressing_unreliable() {
            false
        } else if tgt_client.is_site_replication_peer()
            || capability == VersionIdentityCapability::Adopts
            || target.adopts_source_version
        {
            true
        } else {
            let mut keeps_ids = false;
            if is_version_purge && let Some(source_version) = dobj.delete_object.version_id.or(dobj.delete_object.delete_marker_version_id) {
                keeps_ids = target_has_exact_source_version(&tgt_client, &dobj.delete_object.object_name, source_version).await;
            }
            if !keeps_ids && let Some(previous_version) = previous_version {
                keeps_ids = target_has_exact_source_version(&tgt_client, &dobj.delete_object.object_name, previous_version).await;
            }
            if keeps_ids {
                tgt_client.record_version_identity_capability(VersionIdentityCapability::Adopts);
            }
            keeps_ids
        }
    } else {
        true
    };

    let force_version_lookup = scoped.is_some()
        && is_version_purge && !allow_source_address
        && !dobj
            .delete_object
            .replication_state
            .as_ref()
            .is_some_and(|state| state.target_delete_marker_version_ids.contains_key(&tgt_client.arn));
    // Unknown version DELETE can answer 204. A scanner projection without
    // its source metadata cannot establish the target version to address.
    let hidden_purge = dobj.delete_object.delete_marker && data_purge_version(dobj).is_some();
    if (force_version_lookup || hidden_purge) && purge_source.is_none() {
        rinfo.version_purge_status = VersionPurgeStatusType::Failed;
        rinfo.error = Some("target version identity could not be verified for delete replay".to_string());
        return rinfo;
    }

    // A data-version purge on a target that mints its own version ids must
    // address the id the target assigned: the source uuid answers
    // NoSuchVersion there forever (rustfs/backlog#2340). The ledger recorded
    // at replication time is exact; content identity is the fallback for
    // replicas written before the ledger existed, and it refuses to guess.
    let mut addressed_source_version = true;
    if let Some(source) = purge_source.as_deref() {
        let object = &dobj.delete_object.object_name;
        let refuse = |rinfo: &mut ReplicatedTargetInfo, reason: &str, detail: String, backoff: bool| {
            if backoff {
                record_purge_backoff(dobj, &tgt_client.arn);
            }
            warn!(
                event = EVENT_REPLICATION_PURGE_REPLICA_UNRESOLVED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                bucket = tgt_client.bucket,
                object = %object,
                arn = %tgt_client.arn,
                reason,
                detail = %detail,
                "Replicated version purge could not resolve the replica on a target that mints its own version ids"
            );
            counter!(METRIC_VERSION_PURGE_REPLICA_TOTAL, "resolution" => reason.to_string()).increment(1);
            rinfo.version_purge_status = VersionPurgeStatusType::Failed;
            rinfo.error = Some(detail);
        };
        let addressing = if force_version_lookup {
            VersionIdentityCapability::MintsOwn
        } else if scoped.is_some() && allow_source_address {
            VersionIdentityCapability::Adopts
        } else {
            tgt_client.version_identity_capability()
        };
        match resolve_purge_replica(&tgt_client, object, source, addressing).await {
            PurgeReplicaResolution::SourceVersion if force_version_lookup => {
                refuse(&mut rinfo, "unverified_version", "target version identity could not be verified for delete replay".to_string(), false);
                return rinfo;
            }
            PurgeReplicaResolution::SourceVersion => {}
            PurgeReplicaResolution::Resolved(assigned) => {
                counter!(METRIC_VERSION_PURGE_REPLICA_TOTAL, "resolution" => "resolved").increment(1);
                version_id = Some(assigned);
                addressed_source_version = false;
            }
            PurgeReplicaResolution::Absent => {
                debug!(
                    bucket = tgt_client.bucket,
                    object = %object,
                    arn = %tgt_client.arn,
                    "replicate_delete_to_target: no replica with the source content on the target; purge already satisfied"
                );
                counter!(METRIC_VERSION_PURGE_REPLICA_TOTAL, "resolution" => "absent").increment(1);
                rinfo.version_purge_status = VersionPurgeStatusType::Complete;
                return rinfo;
            }
            PurgeReplicaResolution::Ambiguous => {
                refuse(
                    &mut rinfo,
                    "ambiguous",
                    "replica identity is ambiguous on the target: several versions carry the source content and no target version is recorded".to_string(),
                    true,
                );
                return rinfo;
            }
            PurgeReplicaResolution::LedgerCorrupt => {
                refuse(
                    &mut rinfo,
                    "ledger_corrupt",
                    "recorded target version metadata is inconsistent".to_string(),
                    true,
                );
                return rinfo;
            }
            PurgeReplicaResolution::LookupFailed(error) => {
                refuse(&mut rinfo, "lookup_failed", format!("replica lookup failed: {error}"), false);
                mark_replication_target_offline_if_needed(&tgt_client, &error).await;
                return rinfo;
            }
        }
    }

    // A target that mints its own version ids never holds the source marker
    // id, so a version-addressed pre-check cannot succeed there unless an
    // earlier delivery recorded the id it assigned; without one the marker is
    // created by the versionless DELETE below.
    let version_addressable = !tgt_client.version_identity_capability().version_addressing_unreliable();
    let assigned_marker = assigned_marker_version(&dobj.delete_object, &tgt_client.arn, tgt_client.version_identity_capability());
    if (version_addressable || assigned_marker.is_some())
        && !is_version_purge
        && dobj.delete_object.delete_marker
        && dobj.delete_object.delete_marker_version_id.is_some()
    {
        match head_object_for_worker(
            tgt_client.as_ref(),
            &tgt_client.bucket,
            &dobj.delete_object.object_name,
            assigned_marker.clone().or_else(|| version_id.clone()),
        )
        .await
        {
            // An id from another target is as good as absent on this one.
            Err(e) if assigned_marker.is_some() && rejects_source_version_id(e.as_ref()) => {}
            // The verdict is not known yet (e.g. no PUT since restart) and the
            // target rejected the source id: learn it as the PUT path does.
            Err(e) if rejects_source_version_id(e.as_ref()) => {
                tgt_client.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
                if scoped.is_some() {
                    rinfo.replication_status = ReplicationStatusType::Failed;
                    rinfo.error = Some("target rejected the source delete-marker version".to_string());
                    return rinfo;
                }
            }
            Ok(head) if head.delete_marker == Some(true) => {
                // Some targets expose an existing marker as a successful HEAD
                // with the marker bit instead of the usual 405. Treat that as
                // positive convergence evidence and retain the target version
                // id for any later marker purge.
                rinfo.target_delete_marker_version_id = head.version_id.filter(|version_id| !version_id.is_empty());
                rinfo.replication_status = ReplicationStatusType::Completed;
                stamp_resynced_marker(dobj, &tgt_client, &mut rinfo);
                return rinfo;
            }
            Ok(_) => {
                // A successful HEAD without the delete-marker bit proves that
                // the addressed version is a regular object (or that the
                // target omitted the marker contract). Creating a marker in
                // that state would hide a live version, so fail closed.
                rinfo.replication_status = ReplicationStatusType::Failed;
                rinfo.error = Some("target version is not a delete marker".to_string());
                return rinfo;
            }
            Err(e) => {
                match classify_delete_marker_head_error(e.as_ref()) {
                    DeleteMarkerHeadOutcome::Exists => {
                        // An explicit HEAD of a delete-marker version is expected
                        // to answer 405 (often without an SDK error code). That
                        // is positive evidence the marker already exists, so the
                        // creation is complete and must not issue another
                        // versionless DELETE that would mint a second marker.
                        if let Some(version_id) = raw_header_value(e.as_ref(), "x-amz-version-id") {
                            rinfo.target_delete_marker_version_id = Some(version_id);
                        }
                        rinfo.replication_status = ReplicationStatusType::Completed;
                        stamp_resynced_marker(dobj, &tgt_client, &mut rinfo);
                        return rinfo;
                    }
                    DeleteMarkerHeadOutcome::Missing => {}
                    DeleteMarkerHeadOutcome::Ambiguous => {
                        // Only a definitive not-found means the marker is absent
                        // and may be created. Keep transport and ambiguous
                        // failures fail-closed instead of creating blindly.
                        record_head405_retry_if_applicable(&dobj.bucket, e.as_ref()).await;
                        rinfo.replication_status = ReplicationStatusType::Failed;
                        rinfo.error = Some(e.to_string());
                        mark_replication_target_offline_if_needed(&tgt_client, &e).await;
                        return rinfo;
                    }
                }
            }
        }
    }

    if scoped.is_some() && !is_version_purge && (!allow_source_address || !version_addressable) {
        // A versionless DELETE creates a second marker if the first reply
        // was lost on a target that assigns its own versions.
        rinfo.replication_status = ReplicationStatusType::Failed;
        rinfo.error = Some("target marker creation cannot be retried by exact source version".to_string());
        return rinfo;
    }

    let remove_options = replication_delete_remove_options(
        delete_replication_creates_marker(&dobj.delete_object),
        dobj.delete_object.delete_marker_mtime,
    );
    // A version purge must keep the versionId on the DELETE even when the
    // purged version is a delete marker: marker-creation semantics would drop
    // it and a generic S3 target would mint a fresh marker on every retry
    // (rustfs#6823).
    let mut removed = tgt_client
        .remove_object(
            &tgt_client.bucket,
            &dobj.delete_object.object_name,
            version_id.clone(),
            remove_options.clone(),
        )
        .await;
    // NoSuchVersion for the SOURCE id on a target whose identity contract is
    // not known: "already gone" and "never had that id" look the same, so
    // resolve by content identity once before concluding either. A target
    // that rejects the source id outright mints its own ids: the replica can
    // only be found the same way, and retrying the source id never helps.
    let source_id_rejected = removed.as_ref().is_err_and(delete_rejects_source_version_id);
    if is_version_purge
        && addressed_source_version
        && removed
            .as_ref()
            .is_err_and(|error| purge_target_already_clean(error) || delete_rejects_source_version_id(error))
        && let Some(source) = purge_source.as_deref()
    {
        let object = &dobj.delete_object.object_name;
        if source_id_rejected {
            tgt_client.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        }
        match resolve_purge_replica(&tgt_client, object, source, VersionIdentityCapability::MintsOwn).await {
            PurgeReplicaResolution::Resolved(assigned) => {
                tgt_client.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
                counter!(METRIC_VERSION_PURGE_REPLICA_TOTAL, "resolution" => "resolved").increment(1);
                version_id = Some(assigned);
                removed = tgt_client
                    .remove_object(&tgt_client.bucket, object, version_id.clone(), remove_options)
                    .await;
            }
            PurgeReplicaResolution::Ambiguous => {
                record_purge_backoff(dobj, &tgt_client.arn);
                warn!(
                    event = EVENT_REPLICATION_PURGE_REPLICA_UNRESOLVED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = tgt_client.bucket,
                    object = %object,
                    arn = %tgt_client.arn,
                    reason = "ambiguous",
                    "Replicated version purge could not resolve the replica on a target that mints its own version ids"
                );
                counter!(METRIC_VERSION_PURGE_REPLICA_TOTAL, "resolution" => "ambiguous").increment(1);
                rinfo.version_purge_status = VersionPurgeStatusType::Failed;
                rinfo.error = Some(
                    "replica identity is ambiguous on the target: several versions carry the source content and no target version is recorded"
                        .to_string(),
                );
                return rinfo;
            }
            // The target cannot address the source id and holds no replica
            // with the source content: the purge goal is met there.
            PurgeReplicaResolution::Absent if source_id_rejected => {
                counter!(METRIC_VERSION_PURGE_REPLICA_TOTAL, "resolution" => "absent").increment(1);
                rinfo.version_purge_status = VersionPurgeStatusType::Complete;
                return rinfo;
            }
            // Missing, a lookup failure, a corrupt ledger or no content
            // identity to compare: the NoSuchVersion answer stands.
            _ => {}
        }
    }
    match removed {
        Ok(assigned_version_id) => {
            debug!(
                bucket = tgt_client.bucket,
                object = dobj.delete_object.object_name,
                version_id = ?version_id,
                assigned_version_id = ?assigned_version_id,
                delete_marker = dobj.delete_object.delete_marker,
                is_version_purge,
                "replicate_delete_to_target succeeded"
            );
            if !is_version_purge {
                // Record the version the target actually assigned to the marker it
                // just created. A later purge addresses that id directly instead of
                // deriving one from the source uuid, which only holds when the
                // target mirrors source version ids.
                if dobj.delete_object.delete_marker {
                    rinfo.target_delete_marker_version_id = assigned_version_id.filter(|version_id| !version_id.is_empty());
                }
                rinfo.replication_status = ReplicationStatusType::Completed;
            } else {
                rinfo.version_purge_status = VersionPurgeStatusType::Complete;
            }
        }
        // The version is already gone on the target: the purge goal is met.
        // Strict S3 targets answer NoSuchVersion here (RustFS/MinIO answer
        // 204); failing would retry a delete that can never do more.
        Err(e) if is_version_purge && purge_target_already_clean(&e) => {
            debug!(
                bucket = tgt_client.bucket,
                object = dobj.delete_object.object_name,
                version_id = ?version_id,
                error = %e,
                "replicate_delete_to_target: version already absent on the target"
            );
            rinfo.version_purge_status = VersionPurgeStatusType::Complete;
        }
        Err(e) => {
            let object_lock_denied = is_version_purge && is_object_lock_denied_delete(e.code.as_deref(), e.message.as_deref());
            if object_lock_denied {
                // Terminal for as long as the lock holds: the peer retains
                // this version under COMPLIANCE retention or legal hold, or
                // under GOVERNANCE retention the replication credentials may
                // not bypass (#6850), so the sites stay diverged until the
                // lock on the replica lapses. Surface it loudly instead of
                // letting a silent failed counter and a hot heal-retry loop
                // stand in for the divergence.
                record_purge_backoff(dobj, &tgt_client.arn);
                error!(
                    event = EVENT_REPLICATION_PURGE_OBJECT_LOCK_DENIED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = tgt_client.bucket,
                    object = dobj.delete_object.object_name,
                    version_id = ?version_id,
                    arn = %tgt_client.arn,
                    error = %e,
                    operation = "replicate_delete_to_target",
                    "Replicated version purge denied by object lock on the target; the sites stay diverged until the lock lapses"
                );
            } else {
                warn!(
                    event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = tgt_client.bucket,
                    object = dobj.delete_object.object_name,
                    version_id = ?version_id,
                    delete_marker = dobj.delete_object.delete_marker,
                    is_version_purge,
                    error = %e,
                    operation = "replicate_delete_to_target",
                    "Replication target operation failed"
                );
            }
            rinfo.error = Some(e.to_string());
            if !is_version_purge {
                rinfo.replication_status = ReplicationStatusType::Failed;
            } else {
                rinfo.version_purge_status = VersionPurgeStatusType::Failed;
            }
            mark_replication_target_offline_if_needed(&tgt_client, &e).await;
        }
    }

    stamp_resynced_marker(dobj, &tgt_client, &mut rinfo);

    rinfo
        }
        .boxed()
        .await
    })
}

enum ReplicationStatePersistOutcome {
    Updated,
    Superseded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReplicationAttemptDisposition {
    Persisted,
    /// A target needs another attempt. The state that the attempt reports is
    /// what the version records under the lock.
    PersistedTargetNeedsRetry,
    Superseded,
    /// The task is repeated as a whole: the attempt could not tell what the
    /// version records, or it holds a result that nothing else holds. The state
    /// that it reports is then no evidence of what the version records.
    Retry,
    LockBusy,
}

impl ReplicationAttemptDisposition {
    pub(crate) fn consumes_mrf_entry(self) -> bool {
        matches!(self, Self::Persisted | Self::Superseded)
    }
}

fn replication_attempt_preflight(roi: &ReplicateObjectInfo) -> Option<(ReplicationState, ReplicationAttemptDisposition)> {
    roi.replication_generation
        .invalid
        .then(|| (roi.replication_state.clone().unwrap_or_default(), ReplicationAttemptDisposition::Retry))
}

#[derive(Debug, Default, PartialEq, Eq)]
struct ReplicationTerminalPublication {
    emit_terminal_failure: bool,
    emit_event: bool,
    update_transition_stats: bool,
    update_same_state_failure_stats: bool,
}

fn replication_terminal_publication(
    suppress_terminal_publication: bool,
    state_update_needed: bool,
    attempt_status: ReplicationStatusType,
    previous_internal_matches_attempt: bool,
) -> ReplicationTerminalPublication {
    if suppress_terminal_publication {
        return ReplicationTerminalPublication::default();
    }
    ReplicationTerminalPublication {
        emit_terminal_failure: true,
        emit_event: true,
        update_transition_stats: state_update_needed,
        update_same_state_failure_stats: attempt_status != ReplicationStatusType::Completed && previous_internal_matches_attempt,
    }
}

fn replication_status_writeback_mode(state_update_needed: bool) -> ReplicationStatusWritebackMode {
    if state_update_needed {
        ReplicationStatusWritebackMode::Update
    } else {
        ReplicationStatusWritebackMode::ValidateOnly
    }
}

/// Source-object metadata a replication worker publishes with its terminal
/// status.
#[derive(Clone, Copy, Default)]
struct ReplicationStatusWriteback<'a> {
    replication_internal: Option<&'a String>,
    /// `(arn, version id the target assigned)` for targets minting their own ids.
    target_version_ledger: &'a [(String, String)],
    /// `(arn, resync stamp)` for targets this attempt resynced.
    resync_stamps: &'a [(String, String)],
    expired_retention_rejections: &'a [(String, String)],
    /// Pre-attempt target statuses that must remain current before a retained
    /// pending writeback can overwrite them.
    expected_target_statuses: Option<&'a HashMap<String, ReplicationStatusType>>,
    /// Pre-attempt resync stamps for the target stamps this writeback sets.
    expected_resync_stamps: Option<&'a HashMap<String, Option<String>>>,
    /// Pre-attempt target version ledger entries for the entries this writeback
    /// sets.
    expected_target_version_ledger: Option<&'a HashMap<String, Option<String>>>,
    /// Pre-attempt expired-retention rejection entries for the entries this
    /// writeback sets.
    expected_expired_retention_rejections: Option<&'a HashMap<String, Option<String>>>,
    /// The targets the bucket owes replication now, if that could be read.
    owed_targets: Option<&'a HashSet<String>>,
}

/// Publish a worker's status with a storage-enforced compare-and-set token.
/// `put_object_metadata` checks the token while it owns the object write lock,
/// avoiding both a read/write race and any need to hold a hot object lock
/// across network I/O.
fn replication_status_writeback_options(
    roi: &ReplicateObjectInfo,
    replication_lock_guard: &rustfs_lock::NamespaceLockGuard,
    writeback: ReplicationStatusWriteback<'_>,
    mode: ReplicationStatusWritebackMode,
) -> ObjectOptions {
    let ReplicationStatusWriteback {
        replication_internal,
        target_version_ledger,
        resync_stamps,
        expired_retention_rejections,
        expected_target_statuses,
        expected_resync_stamps,
        expected_target_version_ledger,
        expected_expired_retention_rejections,
        owed_targets,
    } = writeback;
    let mut eval_metadata = HashMap::new();
    if let Some(status) = replication_internal {
        insert_str(&mut eval_metadata, SUFFIX_REPLICATION_STATUS, status.clone());
    }
    // One durable key per drifting target: the version id it assigned to this
    // object version, so a later purge, tag or lock update addresses that id
    // instead of the source uuid the target never had.
    for (arn, assigned_version_id) in target_version_ledger {
        insert_str(
            &mut eval_metadata,
            &format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{arn}"),
            assigned_version_id.clone(),
        );
    }
    // The per-target existing-object resync stamp. Without it the object keeps
    // answering "not yet resynced" for the target's reset id, and the scanner
    // re-queues it on every cycle.
    for (arn, stamp) in resync_stamps {
        insert_str(&mut eval_metadata, &format!("{SUFFIX_REPLICATION_RESET_ARN_PREFIX}{arn}"), stamp.clone());
    }
    for (arn, deadline) in expired_retention_rejections {
        insert_str(
            &mut eval_metadata,
            &format!("{SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX}{arn}"),
            deadline.clone(),
        );
    }
    let expected_state = (expected_target_statuses.is_some()
        || expected_resync_stamps.is_some()
        || expected_target_version_ledger.is_some()
        || expected_expired_retention_rejections.is_some())
    .then(|| ReplicationWritebackStateExpectation {
        target_statuses: expected_target_statuses.cloned().unwrap_or_default(),
        resync_stamps: expected_resync_stamps.cloned().unwrap_or_default(),
        target_version_ledger: expected_target_version_ledger.cloned().unwrap_or_default(),
        expired_retention_rejections: expected_expired_retention_rejections.cloned().unwrap_or_default(),
        owed_targets: owed_targets.cloned(),
    });
    let mut write_opts = ObjectOptions {
        version_id: roi.version_id.map(|version_id| version_id.to_string()),
        eval_metadata: Some(eval_metadata),
        replication_status_writeback: Some(Box::new(ReplicationStatusWritebackCondition {
            expected_generation: roi.replication_generation.clone(),
            mode,
            expected_state,
        })),
        ..Default::default()
    };
    // The remote transfer runs under a renewable replication namespace lock.
    // Carry that guard's loss signal into the storage commit so a worker whose
    // lease expired while it was doing remote I/O cannot publish over a newer
    // worker for the same generation.
    write_opts.add_namespace_lock_guard(replication_lock_guard);
    write_opts
}

fn persist_replication_state_if_current<'a, S: ReplicationStorage>(
    roi: &'a ReplicateObjectInfo,
    storage: &'a Arc<S>,
    replication_lock_guard: &'a rustfs_lock::NamespaceLockGuard,
    writeback: ReplicationStatusWriteback<'a>,
    mode: ReplicationStatusWritebackMode,
    object_info: &'a mut ObjectInfo,
) -> BoxFuture<'a, Result<ReplicationStatePersistOutcome>> {
    Box::pin(async move {
        let write_opts = replication_status_writeback_options(roi, replication_lock_guard, writeback, mode);
        match storage.put_object_metadata(&roi.bucket, &roi.name, &write_opts).await {
            Ok(updated) => {
                *object_info = updated;
                if mode == ReplicationStatusWritebackMode::Update {
                    runtime_sources::notify_scanner_dirty_usage_mutation(
                        &roi.bucket,
                        &roi.name,
                        runtime_sources::ScannerDirtyUsageMutationSource::Replication,
                    );
                }
                Ok(ReplicationStatePersistOutcome::Updated)
            }
            Err(Error::PreconditionFailed) => Ok(ReplicationStatePersistOutcome::Superseded),
            Err(error) => Err(error),
        }
    })
}

fn replication_metadata_entries_by_prefix(metadata: &HashMap<String, String>, prefix: &str) -> Option<HashMap<String, String>> {
    let mut entries = HashMap::new();
    for (key, value) in metadata {
        let Some(rest) = strip_internal_prefix_preserving_case(key) else {
            continue;
        };
        if rest.len() <= prefix.len() || !rest.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes()) {
            continue;
        }
        let arn = &rest[prefix.len()..];
        match entries.entry(arn.to_string()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(value.clone());
            }
            std::collections::hash_map::Entry::Occupied(entry) if entry.get() == value => {}
            std::collections::hash_map::Entry::Occupied(_) => return None,
        }
    }
    Some(entries)
}

pub(super) fn replication_writeback_baselines(
    user_defined: &HashMap<String, String>,
) -> (HashMap<String, String>, HashMap<String, String>) {
    let (target_version_ledger, _) = rustfs_utils::http::replication_target_versions(user_defined);
    let expired_retention_rejections =
        replication_metadata_entries_by_prefix(user_defined, SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX).unwrap_or_default();
    (target_version_ledger, expired_retention_rejections)
}

fn normalized_resync_stamps(state: &ReplicationState) -> HashMap<String, String> {
    let prefix = SUFFIX_REPLICATION_RESET_ARN_PREFIX;
    let mut stamps = HashMap::new();
    for (key, value) in &state.reset_statuses_map {
        let rest = strip_internal_prefix_preserving_case(key).unwrap_or(key.as_str());
        let arn = if rest.len() >= prefix.len() && rest.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes()) {
            &rest[prefix.len()..]
        } else {
            rest
        };
        stamps.insert(arn.to_string(), value.clone());
    }
    stamps
}

#[cfg(test)]
fn expected_pending_resync_stamps(
    previous_state: &ReplicationState,
    resync_stamps: &[(String, String)],
) -> HashMap<String, Option<String>> {
    let previous_stamps = normalized_resync_stamps(previous_state);
    resync_stamps
        .iter()
        .map(|(arn, _)| (arn.clone(), previous_stamps.get(arn).cloned()))
        .collect()
}

fn expected_writeback_metadata(
    written: &[(String, String)],
    baseline: &HashMap<String, String>,
    carried: &[(String, String)],
    carried_expected: &HashMap<String, Option<String>>,
) -> HashMap<String, Option<String>> {
    written
        .iter()
        .map(|(arn, _)| {
            let expected = if carried.iter().any(|(carried_arn, _)| carried_arn == arn) {
                carried_expected.get(arn).cloned().unwrap_or(None)
            } else {
                baseline.get(arn).cloned()
            };
            (arn.clone(), expected)
        })
        .collect()
}

#[derive(Default)]
struct ActiveCarriedWriteback {
    target_statuses: HashMap<String, ReplicationStatusType>,
    target_version_ledger: Vec<(String, String)>,
    resync_stamps: Vec<(String, String)>,
    expired_retention_rejections: Vec<(String, String)>,
}

impl ActiveCarriedWriteback {
    fn is_empty(&self) -> bool {
        self.target_statuses.is_empty()
            && self.target_version_ledger.is_empty()
            && self.resync_stamps.is_empty()
            && self.expired_retention_rejections.is_empty()
    }
}

fn has_carried_writeback(roi: &ReplicateObjectInfo) -> bool {
    !roi.carried_target_statuses.is_empty()
        || !roi.carried_target_version_ledger.is_empty()
        || !roi.carried_resync_stamps.is_empty()
        || !roi.carried_expired_retention_rejections.is_empty()
}

fn carried_writeback_arns(roi: &ReplicateObjectInfo) -> std::collections::BTreeSet<String> {
    let mut arns = std::collections::BTreeSet::new();
    arns.extend(roi.carried_target_statuses.keys().cloned());
    arns.extend(roi.carried_target_version_ledger.iter().map(|(arn, _)| arn.clone()));
    arns.extend(roi.carried_resync_stamps.iter().map(|(arn, _)| arn.clone()));
    arns.extend(roi.carried_expired_retention_rejections.iter().map(|(arn, _)| arn.clone()));
    arns
}

/// The part of a carried result that is still to be written, decided against
/// what the version records now by the rule the commit applies (see
/// [`replication_result_superseded`]), with the expectations that the carried
/// result was taken with. The version's stamps come from maps that hold one
/// value per target, so stamps whose aliases disagree are not seen as such
/// here; the commit still rejects them.
fn filter_carried_writeback(
    roi: &ReplicateObjectInfo,
    current_state: &ReplicationState,
    current_ledger: &HashMap<String, String>,
    current_deadlines: &HashMap<String, String>,
    owed: Option<&HashSet<String>>,
) -> ActiveCarriedWriteback {
    fn find<'a>(entries: &'a [(String, String)], arn: &str) -> Option<&'a str> {
        entries.iter().find(|(a, _)| a == arn).map(|(_, v)| v.as_str())
    }
    fn stamp(value: Option<&String>) -> ReplicationStamp<'_> {
        value.map_or(ReplicationStamp::Absent, |value| ReplicationStamp::Value(value))
    }

    let current_stamps = normalized_resync_stamps(current_state);
    let mut active = ActiveCarriedWriteback::default();
    for arn in carried_writeback_arns(roi) {
        // (carried stamp, its expected value, the current one) per kind.
        let kinds = [
            (
                find(&roi.carried_resync_stamps, &arn),
                roi.carried_expected_resync_stamps.get(&arn),
                current_stamps.get(&arn),
            ),
            (
                find(&roi.carried_target_version_ledger, &arn),
                roi.carried_expected_target_version_ledger.get(&arn),
                current_ledger.get(&arn),
            ),
            (
                find(&roi.carried_expired_retention_rejections, &arn),
                roi.carried_expected_expired_retention_rejections.get(&arn),
                current_deadlines.get(&arn),
            ),
        ];
        let current_status = current_state.targets.get(&arn);
        let carried_status = roi.carried_target_statuses.get(&arn);
        let expected_status = roi.carried_expected_target_statuses.get(&arn);
        let status = ReplicationTargetValue {
            current: current_status,
            expected: expected_status,
            result: carried_status,
        };
        let superseded = replication_result_superseded(
            status,
            kinds.iter().filter_map(|(carried, expected, current)| {
                Some(ReplicationTargetValue {
                    current: stamp(*current),
                    expected: expected.map_or(ReplicationStamp::Unknown, |expected| stamp(expected.as_ref())),
                    result: ReplicationStamp::Value((*carried)?),
                })
            }),
        );
        // The version's status of the target belongs to the newer record.
        if superseded && current_status.is_some() {
            continue;
        }
        if let Some(carried) = carried_status
            && current_status != Some(carried)
        {
            // A target that was given up and is owed again has no status; its
            // result is as good as when it was carried away.
            if current_status == expected_status || (current_status.is_none() && owed.is_some_and(|owed| owed.contains(&arn))) {
                active.target_statuses.insert(arn.clone(), carried.clone());
            } else if owed.is_none() {
                // Without a status the target was given up. Where its replica
                // is stays true, but if it may be owed again the entry keeps
                // the whole result.
                continue;
            }
        }
        if superseded {
            continue;
        }
        for ((carried, _, current), entries) in kinds.iter().zip([
            &mut active.resync_stamps,
            &mut active.target_version_ledger,
            &mut active.expired_retention_rejections,
        ]) {
            if let Some(carried) = carried
                && current.map(String::as_str) != Some(*carried)
            {
                entries.push((arn.clone(), (*carried).to_owned()));
            }
        }
    }
    active
}

/// The results of one attempt that have to end up somewhere: on the version, or
/// in the entry that repeats the work.
///
/// A result is settled once the version records its target, with this result or
/// a newer one, or once the bucket is known not to owe that target anything.
/// Any other result was left out because the configuration could not be read, or
/// because the version changed meanwhile. The version then holds no trace of it
/// that a scanner could follow, so the attempt must not be acknowledged. That
/// goes for a completed target too: without its status, and the version id that
/// it assigned, a restored rule would find the target unreplicated.
struct AttemptResults<'a> {
    /// Results of a synchronous sibling that this task was handed. Its own
    /// entry may be gone, so this task may be the last one to hold them.
    carried: &'a HashMap<String, ReplicationStatusType>,
    /// Results that this attempt obtained itself. Repeating the work for their
    /// targets obtains them again.
    reached: Vec<(String, ReplicationStatusType)>,
    /// Whether a target of this attempt reported nothing.
    missing: bool,
    /// The targets whose failure calls for another attempt even though the
    /// version records it.
    unreachable: HashSet<&'a str>,
}

impl AttemptResults<'_> {
    /// What becomes of the task once the version records `recorded`.
    fn disposition(
        &self,
        recorded: &HashMap<String, ReplicationStatusType>,
        owed: Option<&HashSet<String>>,
    ) -> ReplicationAttemptDisposition {
        // A newer status supersedes the failure, and the retry with it.
        let unreachable = || {
            self.reached.iter().any(|(arn, status)| {
                self.unreachable.contains(arn.as_str())
                    && owed.is_none_or(|owed| owed.contains(arn))
                    && recorded.get(arn).is_none_or(|recorded| recorded == status)
            })
        };
        // Only a retry of the whole task keeps the carried results.
        if self.missing || has_unsettled_result(self.carried, recorded, owed) {
            ReplicationAttemptDisposition::Retry
        } else if unreachable() || has_unsettled_result(self.reached.iter().map(|(arn, status)| (arn, status)), recorded, owed) {
            ReplicationAttemptDisposition::PersistedTargetNeedsRetry
        } else {
            ReplicationAttemptDisposition::Persisted
        }
    }
}

/// See [`AttemptResults`]. A PENDING among the statuses is no result, only what
/// the version said when the attempt started.
fn has_unsettled_result<'a>(
    results: impl IntoIterator<Item = (&'a String, &'a ReplicationStatusType)>,
    recorded: &HashMap<String, ReplicationStatusType>,
    owed: Option<&HashSet<String>>,
) -> bool {
    results.into_iter().any(|(arn, status)| {
        matches!(status, ReplicationStatusType::Completed | ReplicationStatusType::Failed)
            && !recorded.contains_key(arn)
            && owed.is_none_or(|owed| owed.contains(arn))
    })
}

pub(crate) fn persist_pending_replication_status_writeback<'a, S: ReplicationStorage>(
    bucket: &'a str,
    object: &'a str,
    version_id: Option<Uuid>,
    op_type: ReplicationType,
    pending: &'a PendingReplicationStatusWriteback,
    storage: Arc<S>,
    oi: &'a ObjectInfo,
) -> BoxFuture<'a, ReplicationAttemptDisposition> {
    Box::pin(async move {
        let obj_lock_key = replication_lock_key(object, version_id);
        let obj_ns_lock = match storage.new_ns_lock(bucket, &obj_lock_key).await {
            Ok(lock) => lock,
            Err(_) => return ReplicationAttemptDisposition::Retry,
        };
        let obj_lock_guard = match acquire_object_write_lock(&obj_ns_lock, ReplicationLockTiming::acquire_timeout(), false).await
        {
            Ok(guard) => guard,
            Err(_) => return ReplicationAttemptDisposition::Retry,
        };
        // Under the lock: another attempt may have recorded a target whose rule
        // came back while this one waited.
        let owed = owed_replication_arns(bucket).await;
        let previous_state = oi.replication_state();
        let roi = ReplicateObjectInfo {
            bucket: bucket.to_owned(),
            name: object.to_owned(),
            version_id,
            op_type,
            replication_generation: pending.replication_generation.clone(),
            ..Default::default()
        };
        let writeback = ReplicationStatusWriteback {
            replication_internal: pending.replication_status_internal.as_ref(),
            target_version_ledger: &pending.target_version_ledger,
            resync_stamps: &pending.resync_stamps,
            expired_retention_rejections: &pending.expired_retention_rejections,
            expected_target_statuses: Some(&pending.expected_target_statuses),
            expected_resync_stamps: Some(&pending.expected_resync_stamps),
            expected_target_version_ledger: Some(&pending.expected_target_version_ledger),
            expected_expired_retention_rejections: Some(&pending.expected_expired_retention_rejections),
            owed_targets: owed.as_ref(),
        };
        let mut updated_info = oi.clone();
        match persist_replication_state_if_current(
            &roi,
            &storage,
            &obj_lock_guard,
            writeback,
            ReplicationStatusWritebackMode::Update,
            &mut updated_info,
        )
        .await
        {
            Ok(ReplicationStatePersistOutcome::Updated) => {
                // The commit decides target by target what is recorded.
                let stored_state = updated_info.replication_state();
                if let Some(stats) = runtime_sources::replication_stats() {
                    let size = oi.get_actual_size_or_physical();
                    for (arn, status) in &pending.target_statuses {
                        if stored_state.targets.get(arn) != Some(status) {
                            continue;
                        }
                        let previous = previous_state.targets.get(arn).cloned().unwrap_or_default();
                        if previous != *status {
                            let target = ReplicatedTargetInfo {
                                arn: arn.clone(),
                                size,
                                op_type,
                                replication_status: status.clone(),
                                prev_replication_status: previous.clone(),
                                ..Default::default()
                            };
                            stats.update(bucket, &target, status.clone(), previous).await;
                        }
                    }
                }
                if has_unsettled_result(&pending.target_statuses, &stored_state.targets, owed.as_ref()) {
                    return ReplicationAttemptDisposition::Retry;
                }
                let event_name = if stored_state.composite_replication_status() == ReplicationStatusType::Completed {
                    EventName::ObjectReplicationComplete.to_string()
                } else {
                    EventName::ObjectReplicationFailed.to_string()
                };
                send_local_event(EventArgs {
                    bucket_incarnation_id: None,
                    event_name,
                    bucket_name: bucket.to_owned(),
                    object: updated_info,
                    user_agent: "Internal: [Replication]".to_string(),
                    ..Default::default()
                });
                ReplicationAttemptDisposition::Persisted
            }
            Ok(ReplicationStatePersistOutcome::Superseded) => {
                // Newer results of the same generation supersede this one
                // target by target.
                let source = superseding_source(&roi, storage.as_ref(), pending.expected_target_statuses.keys()).await;
                if source.leaves_unsettled(&pending.target_statuses, owed.as_ref()) {
                    ReplicationAttemptDisposition::Retry
                } else {
                    ReplicationAttemptDisposition::Superseded
                }
            }
            Err(error) => {
                warn!(
                    event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %bucket,
                    object = %object,
                    error = %error,
                    "Failed to persist resynced replication status metadata"
                );
                ReplicationAttemptDisposition::Retry
            }
        }
    })
}

/// The source that rejected a writeback.
struct SupersedingSource {
    /// Its state, or the one the task was queued with if it cannot be read.
    state: ReplicationState,
    recorded: SupersedingRecord,
}

/// What the source that rejected a writeback records.
enum SupersedingRecord {
    /// The statuses of the targets in the generation of the rejected writeback.
    Generation(HashMap<String, ReplicationStatusType>),
    /// Another mutation superseded the attempt as a whole, or the version is
    /// gone.
    Replaced,
    /// The source could not be read, so nothing is known about it.
    Unknown,
}

impl SupersedingSource {
    fn leaves_unsettled<'a>(
        &self,
        results: impl IntoIterator<Item = (&'a String, &'a ReplicationStatusType)>,
        owed: Option<&HashSet<String>>,
    ) -> bool {
        match &self.recorded {
            SupersedingRecord::Generation(recorded) => has_unsettled_result(results, recorded, owed),
            SupersedingRecord::Replaced => false,
            SupersedingRecord::Unknown => true,
        }
    }
}

fn superseding_source<'a, S: ReplicationStorage>(
    roi: &'a ReplicateObjectInfo,
    storage: &'a S,
    expected_targets: impl Iterator<Item = &'a String> + Send + 'a,
) -> BoxFuture<'a, SupersedingSource> {
    Box::pin(async move {
        let (bucket, object) = (&roi.bucket, &roi.name);
        let read_opts = ObjectOptions {
            version_id: roi.version_id.map(|version_id| version_id.to_string()),
            ..Default::default()
        };
        let source = match storage.get_object_info(bucket, object, &read_opts).await {
            Ok(current) => {
                let state = current.replication_state();
                let recorded = if current.is_replication_generation(&roi.replication_generation, expected_targets) {
                    SupersedingRecord::Generation(state.targets.clone())
                } else {
                    SupersedingRecord::Replaced
                };
                SupersedingSource { state, recorded }
            }
            Err(error) => {
                // The rejection stands. Whether every result is settled cannot
                // be told, so the task is repeated, and checked against the
                // source again.
                debug!(
                    event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %bucket,
                    object = %object,
                    error = %error,
                    reason = "source_snapshot_refetch_failed_after_superseded",
                    "Could not refresh source state after skipping stale replication status update"
                );
                let gone = is_err_object_not_found(&error) || is_err_version_not_found(&error);
                SupersedingSource {
                    state: roi.replication_state.clone().unwrap_or_default(),
                    recorded: if gone {
                        SupersedingRecord::Replaced
                    } else {
                        SupersedingRecord::Unknown
                    },
                }
            }
        };
        debug!(
            event = EVENT_RESYNC_STATUS_UPDATE_SKIPPED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            bucket = %bucket,
            object = %object,
            reason = "source_replication_snapshot_superseded",
            "Skipped stale replication status update"
        );
        source
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplicationAttemptOrigin {
    Live,
    MrfReplay,
    ManualResync,
}

// A retry can be the first worker to see an available client. Give any
// future PUT its own durable id, but never treat today's target contents
// as a snapshot taken before the original attempt.
fn stage_replica_replay_marker(source: &ObjectInfo, arn: &str, suffix: &str, metadata: &mut HashMap<String, String>) {
    if replica_write_unsettled(source, arn)
        && (!contains_key_str(&source.user_defined, suffix)
            || get_consistent_str(&source.user_defined, suffix) == Some("unknown"))
    {
        insert_str(metadata, suffix, format!("2:{}:unknown", Uuid::new_v4()));
    }
}

/// The statuses the source recorded when `roi` was built. The generation of
/// `roi` covers exactly these targets, so a writeback that expects that
/// generation has to expect these statuses, without one more or less.
fn queued_target_statuses(roi: &ReplicateObjectInfo) -> HashMap<String, ReplicationStatusType> {
    roi.baseline_target_statuses
        .clone()
        .unwrap_or_else(|| replication_statuses_map(roi.replication_status_internal.as_deref().unwrap_or_default()))
}

/// The generation `source` has now, if it is still the one `roi` was built
/// from (see [`ObjectInfo::is_replication_generation`]). A writeback based on a
/// newer read of the source has to expect this one: the source may record other
/// targets than it did when the task was queued.
fn current_task_generation(roi: &ReplicateObjectInfo, source: &ObjectInfo) -> Option<ReplicationGenerationSnapshot> {
    source
        .is_replication_generation(&roi.replication_generation, queued_target_statuses(roi).keys())
        .then(|| source.replication_generation_snapshot())
}

/// Persist the baseline before any target opens a source reader. Separate
/// metadata commits could block behind a sibling's long-running GET.
/// A Pending operation admitted from queue overflow may still be a first PUT.
async fn prepare_replica_origins<S: ReplicationStorage>(
    roi: &ReplicateObjectInfo,
    storage: &S,
    clients: &[Arc<TargetClient>],
    guard: &rustfs_lock::NamespaceLockGuard,
) -> Result<HashMap<String, ReplicaWrite>> {
    let mut writes = HashMap::new();
    let Some(version) = roi.version_id.filter(|id| !id.is_nil()) else {
        return Ok(writes);
    };
    if !clients.iter().any(|target| target.uses_replica_source_version_marker()) {
        return Ok(writes);
    }
    let read_opts = ObjectOptions {
        version_id: Some(version.to_string()),
        versioned: ReplicationVersioningStore::prefix_enabled(&roi.bucket, &roi.name).await,
        version_suspended: ReplicationVersioningStore::prefix_suspended(&roi.bucket, &roi.name).await,
        replication_request: true,
        raw_data_movement_read: roi.ssec,
        ..Default::default()
    };
    let source = storage.get_object_info(&roi.bucket, &roi.name, &read_opts).await?;
    if metadata_requires_existing_target(roi.op_type, &source) {
        return Ok(writes);
    }
    let mut lookups = Vec::new();
    let mut metadata = HashMap::new();
    for client in clients {
        if !client.uses_replica_source_version_marker() {
            continue;
        }
        let suffix = client.replica_history_suffix(version);
        let deferred = get_consistent_str(&source.user_defined, &suffix) == Some(REPLICA_WRITE_DEFERRED);
        // A metadata update or Heal can be the first request to deliver
        // the object. Only a deferred target is known to have seen no PUT.
        if !deferred
            && (roi.op_type != ReplicationType::Object
                || contains_key_str(&source.user_defined, &suffix)
                || !matches!(
                    source.target_replication_status(&client.arn),
                    ReplicationStatusType::Pending | ReplicationStatusType::Empty
                ))
        {
            stage_replica_replay_marker(&source, &client.arn, &suffix, &mut metadata);
            continue;
        }
        let (capability, expired) = client.ssec_passthrough_capability();
        if matches!(ssec_passthrough_gate(roi.ssec, capability, expired), SsecPassthroughGate::FailClosed) {
            continue;
        }
        // An offline target has never seen this PUT. Persist that distinction
        // before FAILED writeback, and do not race a reconnect in the worker.
        if ReplicationTargetStore::target_is_offline(client).await {
            writes.insert(client.arn.clone(), ReplicaWrite::Deferred);
            if !deferred {
                insert_str(&mut metadata, &suffix, REPLICA_WRITE_DEFERRED.to_owned());
            }
            continue;
        }
        lookups.push(async move {
            let history = client
                .replica_history_before_write(&roi.name)
                .await
                .unwrap_or_else(|_| "unknown".to_owned());
            (&client.arn, suffix, format!("2:{}:{history}", Uuid::new_v4()))
        });
    }
    for (arn, suffix, history) in futures::future::join_all(lookups).await {
        insert_str(&mut metadata, &suffix, history);
        writes.insert(arn.to_owned(), ReplicaWrite::Initial);
    }
    if metadata.is_empty() {
        return Ok(writes);
    }
    let mut opts = replication_status_writeback_options(
        roi,
        guard,
        ReplicationStatusWriteback::default(),
        ReplicationStatusWritebackMode::Update,
    );
    opts.eval_metadata = Some(metadata);
    if let Some(generation) = current_task_generation(roi, &source)
        && let Some(condition) = opts.replication_status_writeback.as_mut()
    {
        condition.expected_generation = generation;
    }
    storage.put_object_metadata(&roi.bucket, &roi.name, &opts).await?;
    Ok(writes)
}

/// Append carried target metadata entries unless this attempt produced a
/// fresher value for the same target ARN.
fn extend_carried_writeback_entries(target: &mut Vec<(String, String)>, carried: &[(String, String)]) {
    for (arn, value) in carried {
        if !target.iter().any(|(existing, _)| existing == arn) {
            target.push((arn.clone(), value.clone()));
        }
    }
}

pub(crate) fn replicate_object_with_outcome<S: ReplicationStorage>(
    roi: &ReplicateObjectInfo,
    storage: Arc<S>,
    origin: ReplicationAttemptOrigin,
) -> BoxFuture<'_, (ReplicationState, ReplicationAttemptDisposition, Option<PendingReplicationStatusWriteback>)> {
    Box::pin(async move {
        async move {
            // Conflicting compatibility aliases, empty opaque timestamps, and invalid
            // mutation UUIDs are corruption, not evidence that another generation
            // superseded this task. Fail before any target I/O and keep the MRF entry
            // retryable instead of repeatedly transmitting and then acknowledging it.
            if let Some((state, disposition)) = replication_attempt_preflight(roi) {
                return (state, disposition, None);
            }

            let bucket = roi.bucket.clone();
            let object = roi.name.clone();

            // Without a target left, the results of a synchronous sibling may
            // still wait to be written, and a journal entry whose targets were
            // all given up still leaves their statuses to drop.
            let tgt_arns = roi.admitted_target_arns();
            if tgt_arns.is_empty() && !has_carried_writeback(roi) && origin != ReplicationAttemptOrigin::MrfReplay {
                return (
                    roi.replication_state.clone().unwrap_or_default(),
                    ReplicationAttemptDisposition::Persisted,
                    None,
                );
            }

            // Acquire a per-object-version namespace lock so that at most one worker (across all
            // cluster nodes and MRF retry goroutines) replicates this object version at a time
            // without serializing distinct versions of the same key.
            let obj_lock_key = replication_lock_key(&object, roi.version_id);
            let obj_ns_lock = match storage.new_ns_lock(&bucket, &obj_lock_key).await {
                Ok(l) => l,
                Err(e) => {
                    debug!(
                        event = EVENT_RESYNC_RUNTIME_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        object = %object,
                        error = %e,
                        reason = "ns_lock_create_failed",
                        "Skipping replication object"
                    );
                    send_local_event(EventArgs {
                        bucket_incarnation_id: roi.notification_bucket_incarnation,
                        event_name: EventName::ObjectReplicationNotTracked.to_string(),
                        bucket_name: bucket.clone(),
                        object: roi.to_object_info(),
                        user_agent: "Internal: [Replication]".to_string(),
                        ..Default::default()
                    });
                    return (
                        roi.replication_state.clone().unwrap_or_default(),
                        ReplicationAttemptDisposition::Retry,
                        None,
                    );
                }
            };
            let resync_existing = roi.op_type == ReplicationType::ExistingObject && roi.existing_obj_resync.must_resync();
            let acquired =
                acquire_object_write_lock(&obj_ns_lock, ReplicationLockTiming::acquire_timeout(), resync_existing).await;
            let obj_lock_guard = match acquired {
                Ok(g) => g,
                Err(e) => {
                    debug!(
                        event = EVENT_RESYNC_RUNTIME_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        object = %object,
                        error = %e,
                        reason = "ns_lock_write_lock_failed",
                        "Skipping replication object"
                    );
                    send_local_event(EventArgs {
                        bucket_incarnation_id: roi.notification_bucket_incarnation,
                        event_name: EventName::ObjectReplicationNotTracked.to_string(),
                        bucket_name: bucket.clone(),
                        object: roi.to_object_info(),
                        user_agent: "Internal: [Replication]".to_string(),
                        ..Default::default()
                    });
                    let disposition = if resync_existing && matches!(e, rustfs_lock::LockError::Timeout { .. }) {
                        ReplicationAttemptDisposition::LockBusy
                    } else {
                        ReplicationAttemptDisposition::Retry
                    };
                    return (roi.replication_state.clone().unwrap_or_default(), disposition, None);
                }
            };

            let carried_present = has_carried_writeback(roi);
            let fresh_carried_info = if carried_present {
                let read_opts = ObjectOptions {
                    version_id: roi.version_id.map(|version_id| version_id.to_string()),
                    ..Default::default()
                };
                storage.get_object_info(&bucket, &object, &read_opts).await.ok()
            } else {
                None
            };

            let manual_resync = origin == ReplicationAttemptOrigin::ManualResync;
            let target_count = tgt_arns.len();
            let mut join_set = JoinSet::new();
            let mut rinfos = ReplicatedInfos {
                replication_timestamp: Some(OffsetDateTime::now_utc()),
                targets: Vec::with_capacity(target_count),
            };

            let mut clients = Vec::with_capacity(target_count);
            for arn in tgt_arns {
                let Some(tgt_client) = ReplicationTargetStore::remote_target_client(&bucket, &arn).await else {
                    // Deliberately debug: this fires once per object per ARN, so a target that
                    // stays unreachable would flood the log from the replication hot path. The
                    // condition is reported once per pass by the site-replication reconciler and
                    // once per rebuild by `update_all_targets`, which is where an operator can act
                    // on it; the FAILED state below preserves retry visibility and the
                    // aggregate result emits the user-visible failure event once.
                    debug!(
                        event = EVENT_RESYNC_RUNTIME_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        object = %object,
                        arn = %arn,
                        reason = "target_client_missing",
                        "Replication target client unavailable"
                    );
                    rinfos.targets.push(unavailable_object_target_info(roi, &arn));
                    continue;
                };

                clients.push(tgt_client);
            }

            let writes = match prepare_replica_origins(roi, storage.as_ref(), &clients, &obj_lock_guard).await {
                Ok(writes) => writes,
                Err(Error::PreconditionFailed) => {
                    let source = superseding_source(roi, storage.as_ref(), queued_target_statuses(roi).keys()).await;
                    let disposition = if source.leaves_unsettled(&roi.carried_target_statuses, None) {
                        ReplicationAttemptDisposition::Retry
                    } else {
                        ReplicationAttemptDisposition::Superseded
                    };
                    return (source.state, disposition, None);
                }
                Err(_) => {
                    // No transfer may start without a durable record for this generation.
                    return (
                        roi.replication_state.clone().unwrap_or_default(),
                        ReplicationAttemptDisposition::Retry,
                        None,
                    );
                }
            };
            for tgt_client in clients {
                let write = writes.get(&tgt_client.arn).copied().unwrap_or(ReplicaWrite::Replay);
                let roi_clone = roi.clone();
                let storage_clone = storage.clone();
                let is_site_peer = tgt_client.is_site_replication_peer();
                join_set.spawn(async move {
                    let tgt_info = if roi_clone.op_type == ReplicationType::Object {
                        roi_clone.replicate_object(storage_clone, tgt_client, write).await
                    } else {
                        roi_clone.replicate_all(storage_clone, tgt_client, manual_resync, write).await
                    };
                    if !tgt_info.is_empty() {
                        record_replication_scanner_work_outcome_to(
                            rustfs_scanner_metrics::metrics::global_metrics(),
                            is_site_peer,
                            &tgt_info.replication_status,
                        );
                    }
                    tgt_info
                });
            }

            while let Some(result) = join_set.join_next().await {
                match result {
                    Ok(tgt_info) => {
                        rinfos.targets.push(tgt_info);
                    }
                    Err(e) => {
                        error!(
                            event = EVENT_RESYNC_TASK_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %object,
                            operation = "replicate_object",
                            error = %e,
                            "Replication resync task failed"
                        );
                        send_local_event(EventArgs {
                            bucket_incarnation_id: roi.notification_bucket_incarnation,
                            event_name: EventName::ObjectReplicationNotTracked.to_string(),
                            bucket_name: bucket.clone(),
                            object: roi.to_object_info(),
                            user_agent: "Internal: [Replication]".to_string(),
                            ..Default::default()
                        });
                    }
                }
            }

            let mut previous_state = roi.replication_state.clone().unwrap_or_default();
            let fresh_generation = fresh_carried_info
                .as_ref()
                .and_then(|info| current_task_generation(roi, info));
            let fresh_same_generation = fresh_generation.is_some();
            let queued_targets = queued_target_statuses(roi);
            // The writeback below builds on the fresh statuses, so it expects
            // the generation that covers exactly those.
            let roi = match fresh_generation {
                Some(generation) if generation != roi.replication_generation => Cow::Owned(ReplicateObjectInfo {
                    replication_generation: generation,
                    ..roi.clone()
                }),
                _ => Cow::Borrowed(roi),
            };
            let roi = roi.as_ref();
            if fresh_same_generation && let Some(info) = fresh_carried_info.as_ref() {
                previous_state = info.replication_state();
            }
            let (current_ledger, current_deadlines) = if fresh_same_generation {
                fresh_carried_info
                    .as_ref()
                    .map(|info| replication_writeback_baselines(&info.user_defined))
                    .unwrap_or_default()
            } else {
                (
                    roi.baseline_target_version_ledger.clone(),
                    roi.baseline_expired_retention_rejections.clone(),
                )
            };
            let owed = owed_replication_arns(&bucket).await;
            let active_carried = if carried_present && (fresh_carried_info.is_none() || fresh_same_generation) {
                filter_carried_writeback(roi, &previous_state, &current_ledger, &current_deadlines, owed.as_ref())
            } else {
                ActiveCarriedWriteback::default()
            };
            // No result is written for a target that was given up while the
            // attempt did not reach it, like one without a client.
            let mut known_state = previous_state.clone();
            known_state.merge_target_statuses(&active_carried.target_statuses);
            let gone_targets = match owed.as_ref() {
                Some(owed) => deleted_target_arns(&bucket, &known_state, &rinfos, Some(owed)).await,
                None => HashSet::new(),
            };
            let target_count = target_count - drop_deleted_target_results(&mut rinfos, &gone_targets);
            // The writeback expects the statuses read just now, so the commit
            // cannot tell that the source lost a target meanwhile. What the
            // attempt learned about its replica is still recorded.
            let lost_targets = if fresh_same_generation {
                lost_target_arns(&queued_targets, &previous_state, owed.as_ref())
            } else {
                HashSet::new()
            };
            // Another mutation supersedes the carried results as a whole.
            let no_carried = HashMap::new();
            let results = AttemptResults {
                carried: if fresh_carried_info.is_none() || fresh_same_generation {
                    &roi.carried_target_statuses
                } else {
                    &no_carried
                },
                reached: rinfos
                    .targets
                    .iter()
                    .filter(|target| !target.is_empty())
                    .map(|target| (target.arn.clone(), target.replication_status.clone()))
                    .collect(),
                missing: rinfos.targets.len() != target_count,
                unreachable: rinfos
                    .targets
                    .iter()
                    .filter(|target| target_requires_mrf_retry(target))
                    .map(|target| target.arn.as_str())
                    .collect(),
            };
            // An attempt whose only targets are gone has no result to record,
            // but the version may still carry their statuses beside others.
            let prunes_previous_state = drop_deleted_target_statuses(&mut previous_state.clone(), &gone_targets);
            let nothing_to_record = rinfos.targets.iter().all(|target| {
                target.is_empty()
                    || (lost_targets.contains(&target.arn)
                        && target.target_version_id.is_none()
                        && target.resync_timestamp.is_empty()
                        && target.expired_retention_rejection.is_none())
            });
            if nothing_to_record && !prunes_previous_state && active_carried.is_empty() {
                let disposition = match results.disposition(&previous_state.targets, owed.as_ref()) {
                    ReplicationAttemptDisposition::Persisted => ReplicationAttemptDisposition::Persisted,
                    _ => ReplicationAttemptDisposition::Retry,
                };
                return (previous_state, disposition, None);
            }
            let version_id = roi.version_id.map(|v| v.to_string());

            let mut merged_state = get_replication_state(&rinfos, &previous_state, version_id.clone());
            drop_deleted_target_statuses(&mut merged_state, &gone_targets);
            drop_deleted_target_statuses(&mut merged_state, &lost_targets);
            merged_state.merge_target_statuses(&active_carried.target_statuses);
            let mut replication_status = merged_state.composite_replication_status();
            let new_replication_internal = merged_state.replication_status_internal.clone();
            let mut object_info = roi.to_object_info();
            let disposition;
            let mut suppress_terminal_publication = false;
            let mut target_version_ledger: Vec<(String, String)> = rinfos
                .targets
                .iter()
                .filter(|target| !target.is_empty())
                .filter_map(|target| Some((target.arn.clone(), target.target_version_id.clone()?)))
                .collect();
            extend_carried_writeback_entries(&mut target_version_ledger, &active_carried.target_version_ledger);
            let mut resync_stamps: Vec<(String, String)> = rinfos
                .targets
                .iter()
                .filter(|target| !target.is_empty() && !target.resync_timestamp.is_empty())
                .map(|target| (target.arn.clone(), target.resync_timestamp.clone()))
                .collect();
            extend_carried_writeback_entries(&mut resync_stamps, &active_carried.resync_stamps);
            let mut expired_retention_rejections: Vec<_> = rinfos
                .targets
                .iter()
                .filter(|target| !target.is_empty())
                .filter_map(|target| {
                    let deadline = target.expired_retention_rejection.clone().or_else(|| {
                        (manual_resync
                            && target.replication_status == ReplicationStatusType::Completed
                            && target.prev_replication_status == ReplicationStatusType::Failed)
                            .then(String::new)
                    })?;
                    Some((target.arn.clone(), deadline))
                })
                .collect();
            extend_carried_writeback_entries(&mut expired_retention_rejections, &active_carried.expired_retention_rejections);
            let state_update_needed = roi.replication_status_internal != new_replication_internal
                || rinfos.replication_resynced()
                || !target_version_ledger.is_empty()
                || !resync_stamps.is_empty()
                || !expired_retention_rejections.is_empty();
            let writeback_mode = replication_status_writeback_mode(state_update_needed);
            let mut pending_status_writeback = None;
            let fence_writeback = fresh_same_generation || roi.replication_state.is_some() || !active_carried.is_empty();
            // The statuses that `roi.replication_generation` covers. A carried
            // result for a target outside of them is a new one to record.
            let expected_target_statuses = if fresh_same_generation {
                previous_state.targets.clone()
            } else {
                queued_targets
            };
            let baseline_stamps = normalized_resync_stamps(&previous_state);
            let expected_resync_stamps = expected_writeback_metadata(
                &resync_stamps,
                &baseline_stamps,
                &active_carried.resync_stamps,
                &roi.carried_expected_resync_stamps,
            );
            let expected_target_version_ledger = expected_writeback_metadata(
                &target_version_ledger,
                &current_ledger,
                &active_carried.target_version_ledger,
                &roi.carried_expected_target_version_ledger,
            );
            let expected_expired_retention_rejections = expected_writeback_metadata(
                &expired_retention_rejections,
                &current_deadlines,
                &active_carried.expired_retention_rejections,
                &roi.carried_expected_expired_retention_rejections,
            );

            let writeback = ReplicationStatusWriteback {
                replication_internal: new_replication_internal.as_ref(),
                target_version_ledger: &target_version_ledger,
                resync_stamps: &resync_stamps,
                expired_retention_rejections: &expired_retention_rejections,
                expected_target_statuses: fence_writeback.then_some(&expected_target_statuses),
                expected_resync_stamps: fence_writeback.then_some(&expected_resync_stamps),
                expected_target_version_ledger: fence_writeback.then_some(&expected_target_version_ledger),
                expected_expired_retention_rejections: fence_writeback.then_some(&expected_expired_retention_rejections),
                owed_targets: owed.as_ref(),
            };
            let mut persisted =
                persist_replication_state_if_current(roi, &storage, &obj_lock_guard, writeback, writeback_mode, &mut object_info)
                    .await;
            // The result may equal the statuses the task was queued with while
            // the source records others by now, which was only validated above.
            if writeback_mode == ReplicationStatusWritebackMode::ValidateOnly
                && fence_writeback
                && matches!(persisted, Ok(ReplicationStatePersistOutcome::Updated))
                && let current = object_info.replication_state().targets
                && merge_replication_target_statuses(
                    &current,
                    &expected_target_statuses,
                    &merged_state.targets,
                    &HashMap::new(),
                    owed.as_ref(),
                )
                .statuses
                    != current
            {
                persisted = persist_replication_state_if_current(
                    roi,
                    &storage,
                    &obj_lock_guard,
                    writeback,
                    ReplicationStatusWritebackMode::Update,
                    &mut object_info,
                )
                .await;
            }
            match persisted {
                Ok(ReplicationStatePersistOutcome::Updated) => {
                    // The commit decides target by target what is recorded, and
                    // that is what gets reported.
                    let stored_state = object_info.replication_state();
                    merged_state.targets = stored_state.targets;
                    merged_state.replication_status_internal = stored_state.replication_status_internal;
                    replication_status = merged_state.composite_replication_status();
                    disposition = results.disposition(&merged_state.targets, owed.as_ref());
                }
                Ok(ReplicationStatePersistOutcome::Superseded) => {
                    // A tag/retention/legal-hold mutation committed while this
                    // worker was in flight. Its PENDING state is authoritative and
                    // must remain discoverable by the queue/MRF/scanner after a
                    // crash or missed admission. Return that newer state to sync
                    // callers and leave its worker to publish the terminal status.
                    // Newer results of the same generation supersede this one
                    // only target by target.
                    suppress_terminal_publication = true;
                    let source = superseding_source(roi, storage.as_ref(), expected_target_statuses.keys()).await;
                    disposition = match &source.recorded {
                        SupersedingRecord::Generation(recorded) => match results.disposition(recorded, owed.as_ref()) {
                            ReplicationAttemptDisposition::Persisted => ReplicationAttemptDisposition::Superseded,
                            unfinished => unfinished,
                        },
                        SupersedingRecord::Replaced => ReplicationAttemptDisposition::Superseded,
                        SupersedingRecord::Unknown => ReplicationAttemptDisposition::Retry,
                    };
                    merged_state = source.state;
                }
                Err(e) => {
                    disposition = ReplicationAttemptDisposition::Retry;
                    suppress_terminal_publication = true;
                    // The unwritten result may wait in the journal only if it
                    // leaves nothing out: the entry then holds nothing else.
                    if state_update_needed
                        && results.disposition(&merged_state.targets, owed.as_ref()) == ReplicationAttemptDisposition::Persisted
                    {
                        pending_status_writeback = Some(PendingReplicationStatusWriteback {
                            replication_generation: roi.replication_generation.clone(),
                            replication_status_internal: new_replication_internal.clone(),
                            expected_target_statuses: expected_target_statuses.clone(),
                            expected_resync_stamps: expected_resync_stamps.clone(),
                            expected_target_version_ledger: expected_target_version_ledger.clone(),
                            expected_expired_retention_rejections: expected_expired_retention_rejections.clone(),
                            target_version_ledger: target_version_ledger.clone(),
                            resync_stamps: resync_stamps.clone(),
                            expired_retention_rejections: expired_retention_rejections.clone(),
                            target_statuses: merged_state.targets.clone(),
                            replication_status: replication_status.clone(),
                        });
                    } else {
                        // Nothing holds these results: report what the version
                        // recorded before.
                        merged_state = previous_state.clone();
                    }
                    // Persisting the resynced replication status failed. Don't swallow
                    // it silently — the object's on-disk status now disagrees with the
                    // resync result and needs operator visibility (backlog#799 B23).
                    warn!(
                        event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        object = %object,
                        error = %e,
                        "Failed to persist resynced replication status metadata"
                    );
                }
            }

            let publication = replication_terminal_publication(
                suppress_terminal_publication,
                state_update_needed,
                rinfos.replication_status(),
                roi.replication_status_internal == rinfos.replication_status_internal(),
            );

            if publication.update_transition_stats
                && let Some(stats) = runtime_sources::replication_stats()
            {
                for tgt in &rinfos.targets {
                    if tgt.replication_status != tgt.prev_replication_status
                        && merged_state.targets.get(&tgt.arn) == Some(&tgt.replication_status)
                    {
                        stats
                            .update(&bucket, tgt, tgt.replication_status.clone(), tgt.prev_replication_status.clone())
                            .await;
                    }
                }
            }

            if publication.emit_terminal_failure {
                note_replication_terminal_failure(&bucket, &object, version_id.as_deref(), &rinfos);
            }

            let event_name = if replication_status == ReplicationStatusType::Completed {
                EventName::ObjectReplicationComplete.to_string()
            } else {
                EventName::ObjectReplicationFailed.to_string()
            };

            if publication.emit_event {
                send_local_event(EventArgs {
                    bucket_incarnation_id: roi.notification_bucket_incarnation,
                    event_name,
                    bucket_name: bucket.clone(),
                    object: object_info,
                    user_agent: "Internal: [Replication]".to_string(),
                    ..Default::default()
                });
            }

            if publication.update_same_state_failure_stats
                && let Some(stats) = runtime_sources::replication_stats()
            {
                for tgt in &rinfos.targets {
                    if tgt.replication_status != tgt.prev_replication_status
                        && merged_state.targets.get(&tgt.arn) == Some(&tgt.replication_status)
                    {
                        stats
                            .update(&bucket, tgt, tgt.replication_status.clone(), tgt.prev_replication_status.clone())
                            .await;
                    }
                }
            }

            (merged_state, disposition, pending_status_writeback)
        }
        .boxed()
        .await
    })
}

/// Emit the operator-visible record of a replication attempt that ended FAILED.
///
/// Every per-branch failure log in this module is deliberately quieter than
/// `error`: most of them sit on the replication hot path and fire once per
/// object *per ARN*, so a target that stays unreachable would flood the log
/// from inside the transfer loop. That left a hole customers fell into
/// (rustfs#6825): `DEFAULT_LOG_LEVEL` is `error`, so on a stock deployment a
/// failed object produced no line at all, and an operator staring at a replica
/// that never arrived had nothing to correlate — the same trap already
/// documented for the GET path in
/// `crates/e2e_test/src/get_stream_failure_observability_test.rs`.
///
/// This is the one place that knows an object reached a *terminal* FAILED state
/// for a target, so this is where the guaranteed-visible line belongs. It is
/// bounded by the number of objects that actually fail rather than by attempts
/// inside a transfer, and it carries the target's own error so a remote
/// rejection is diagnosable without the operator first having to lower the
/// global log level and reproduce.
fn note_replication_terminal_failure(bucket: &str, object: &str, version_id: Option<&str>, rinfos: &ReplicatedInfos) {
    for target in rinfos.targets.iter() {
        if target.is_empty() {
            continue;
        }
        let replication_failed = target.replication_status == ReplicationStatusType::Failed;
        let purge_failed = target.version_purge_status == VersionPurgeStatusType::Failed;
        if !replication_failed && !purge_failed {
            continue;
        }

        error!(
            event = EVENT_REPLICATION_OBJECT_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            bucket = %bucket,
            object = %object,
            version_id = version_id.unwrap_or("-"),
            arn = %target.arn,
            endpoint = %target.endpoint,
            op_type = %target.op_type,
            size = target.size,
            replication_status = %target.replication_status.as_str(),
            version_purge_status = %target.version_purge_status.as_str(),
            // The target's error can carry a signed URL or an echoed auth
            // header, so it goes through the same redaction as the persisted
            // resync detail rather than straight into the log.
            error = %target
                .error
                .as_deref()
                .and_then(sanitize_resync_error_detail)
                .unwrap_or_else(|| "<none>".to_string()),
            "Replication failed for object"
        );
    }
}

fn unavailable_object_target_info(roi: &ReplicateObjectInfo, arn: &str) -> ReplicatedTargetInfo {
    ReplicatedTargetInfo {
        arn: arn.to_string(),
        size: roi.actual_size,
        replication_action: if roi.op_type == ReplicationType::Object {
            ReplicationAction::All
        } else {
            ReplicationAction::Metadata
        },
        op_type: roi.op_type,
        replication_status: ReplicationStatusType::Failed,
        prev_replication_status: roi.target_replication_status(arn),
        error: Some(TARGET_CLIENT_UNAVAILABLE_ERROR.to_string()),
        ..Default::default()
    }
}

trait ReplicateObjectInfoExt {
    async fn replicate_object<S: ReplicationStorage>(
        &self,
        storage: Arc<S>,
        tgt_client: Arc<TargetClient>,
        write: ReplicaWrite,
    ) -> ReplicatedTargetInfo;
    async fn replicate_all<S: ReplicationStorage>(
        &self,
        storage: Arc<S>,
        tgt_client: Arc<TargetClient>,
        manual_resync: bool,
        write: ReplicaWrite,
    ) -> ReplicatedTargetInfo;
    fn to_object_info(&self) -> ObjectInfo;
}

impl ReplicateObjectInfoExt for ReplicateObjectInfo {
    async fn replicate_object<S: ReplicationStorage>(
        &self,
        storage: Arc<S>,
        tgt_client: Arc<TargetClient>,
        write: ReplicaWrite,
    ) -> ReplicatedTargetInfo {
        async move {
            let bucket = self.bucket.clone();
            let object = self.name.clone();

            let replication_action = ReplicationAction::All;
            let mut rinfo = ReplicatedTargetInfo {
                arn: tgt_client.arn.clone(),
                size: self.actual_size,
                replication_action,
                op_type: self.op_type,
                replication_status: ReplicationStatusType::Failed,
                prev_replication_status: self.target_replication_status(&tgt_client.arn),
                endpoint: tgt_client.endpoint.clone(),
                secure: tgt_client.secure,
                ..Default::default()
            };

            if write == ReplicaWrite::Deferred || ReplicationTargetStore::target_is_offline(&tgt_client).await {
                rinfo.error = Some(TARGET_OFFLINE_ERROR.to_string());
                // The object is reported FAILED here, so this must be as loud as a
                // per-object put_object failure or the key never reaches the logs.
                warn!(
                    event = EVENT_RESYNC_RUNTIME_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %bucket,
                    object = %object,
                    arn = %tgt_client.arn,
                    reason = "target_offline",
                    endpoint = %tgt_client.to_url(),
                    "Skipping replication object target"
                );
                send_local_event(EventArgs {
                    bucket_incarnation_id: self.notification_bucket_incarnation,
                    event_name: EventName::ObjectReplicationNotTracked.to_string(),
                    bucket_name: bucket.clone(),
                    object: self.to_object_info(),
                    user_agent: "Internal: [Replication]".to_string(),
                    ..Default::default()
                });
                return rinfo;
            }

            // N2 fail-closed: never PUT SSE-C ciphertext at a target known to drop
            // the passthrough transport headers, and never trust a convergence HEAD
            // against such a target — a previous broken replica matches by ETag.
            let Some(ssec_audit_required) = resolve_ssec_passthrough_gate(self.ssec, &tgt_client, &bucket, &object, &mut rinfo)
            else {
                send_local_event(EventArgs {
                    bucket_incarnation_id: self.notification_bucket_incarnation,
                    event_name: EventName::ObjectReplicationNotTracked.to_string(),
                    bucket_name: bucket.clone(),
                    object: self.to_object_info(),
                    user_agent: "Internal: [Replication]".to_string(),
                    ..Default::default()
                });
                return rinfo;
            };

            let versioned = ReplicationVersioningStore::prefix_enabled(&bucket, &object).await;
            let version_suspended = ReplicationVersioningStore::prefix_suspended(&bucket, &object).await;

            let obj_opts = ObjectOptions {
                version_id: self.version_id.map(|v| v.to_string()),
                version_suspended,
                versioned,
                replication_request: true,
                // SSE-C passthrough reads the stored ciphertext verbatim; the
                // decrypting reader cannot serve it (no customer key server-side).
                raw_data_movement_read: self.ssec,
                ..Default::default()
            };

            let (_upload_slot, gr) = open_upload_source(storage.as_ref(), &tgt_client, &bucket, &object, &obj_opts).await;
            let gr = match gr {
                Ok(gr) => gr,
                Err(e) => {
                    if !(is_err_object_not_found(&e) || is_err_version_not_found(&e)) {
                        debug!(
                            event = EVENT_RESYNC_RUNTIME_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %object,
                            arn = %tgt_client.arn,
                            error = %e,
                            reason = "object_reader_unavailable",
                            "Skipping replication object target"
                        );

                        send_local_event(EventArgs {
                            bucket_incarnation_id: self.notification_bucket_incarnation,
                            event_name: EventName::ObjectReplicationNotTracked.to_string(),
                            bucket_name: bucket.clone(),
                            object: self.to_object_info(),
                            user_agent: "Internal: [Replication]".to_string(),
                            ..Default::default()
                        });
                    }

                    return rinfo;
                }
            };

            let GetObjectReader { object_info, stream, .. } = gr;
            rinfo.prev_replication_status = object_info.target_replication_status(&tgt_client.arn);
            if target_retention_retry_blocked(&object_info, &tgt_client, &rinfo.prev_replication_status) {
                return ReplicatedTargetInfo::default();
            }

            let size = match object_info.get_actual_size() {
                Ok(size) => size,
                Err(e) => {
                    debug!(
                        event = EVENT_RESYNC_RUNTIME_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        object = %object,
                        arn = %tgt_client.arn,
                        error = %e,
                        reason = "actual_size_unavailable",
                        "Skipping replication object target"
                    );
                    send_local_event(EventArgs {
                        bucket_incarnation_id: self.notification_bucket_incarnation,
                        event_name: EventName::ObjectReplicationNotTracked.to_string(),
                        bucket_name: bucket.clone(),
                        object: object_info,
                        user_agent: "Internal: [Replication]".to_string(),
                        ..Default::default()
                    });
                    return rinfo;
                }
            };
            // SSE-C passthrough sends the stored ciphertext; the wire length is
            // the stored size while rinfo keeps the logical size for metering.
            let transfer_size = if self.ssec { object_info.size } else { size };

            if tgt_client.bucket.is_empty() {
                debug!(
                    event = EVENT_RESYNC_RUNTIME_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %bucket,
                    object = %object,
                    arn = %tgt_client.arn,
                    reason = "target_bucket_empty",
                    "Skipping replication object target"
                );
                send_local_event(EventArgs {
                    bucket_incarnation_id: self.notification_bucket_incarnation,
                    event_name: EventName::ObjectReplicationNotTracked.to_string(),
                    bucket_name: bucket.clone(),
                    object: object_info,
                    user_agent: "Internal: [Replication]".to_string(),
                    ..Default::default()
                });
                return rinfo;
            }

            let mut replication_action = replication_action;
            match head_object_for_worker(tgt_client.as_ref(), &tgt_client.bucket, &object, self.version_id.map(|v| v.to_string()))
                .await
            {
                Ok(oi) => {
                    replication_action = replication_action_for_target_head(&object_info, &oi, self.op_type);
                    if replication_action == ReplicationAction::None {
                        // An SSE-C replica only counts as converged when the same
                        // HEAD proves its decryption material survived; a broken
                        // ciphertext copy from an earlier attempt matches by ETag.
                        if ssec_audit_required
                            && !settle_ssec_passthrough_evidence(&oi, &tgt_client, &bucket, &object, &mut rinfo)
                        {
                            return rinfo;
                        }
                        rinfo.replication_status = ReplicationStatusType::Completed;
                        rinfo.replication_resynced = true;
                        rinfo.replication_action = ReplicationAction::None;
                        rinfo.size = size;
                        return rinfo;
                    }
                }
                Err(e) => {
                    let ledger_version_id = ledger_target_version_id(&object_info.user_defined, &tgt_client.arn);
                    // A replay (including fast-retry while still Pending) may have committed the PUT
                    // before losing its response. Fresh writes, unattempted targets, and unversioned
                    // objects must avoid a content match against an older version.
                    let content_identity: Option<&dyn SiblingLedger> =
                        if write == ReplicaWrite::Replay && self.version_id.is_some_and(|id| !id.is_nil()) {
                            Some(&storage)
                        } else {
                            None
                        };
                    let identity = replica_identity(&object_info);
                    if let Some(fallback) = replica_head_fallback(
                        &tgt_client,
                        ReplicaSource {
                            bucket: &bucket,
                            object: &object,
                            version_id: self.version_id,
                            identity,
                            ledger_version_id: ledger_version_id.as_deref(),
                            source_object: Some(&object_info),
                            origin_replay_object: (write == ReplicaWrite::Replay).then_some(&object_info),
                        },
                        content_identity,
                        &e,
                    )
                    .await
                    {
                        match fallback {
                            Ok(Some(located)) if located_replica_matches(identity.as_ref(), &located) => {
                                if ssec_audit_required
                                    && !settle_ssec_passthrough_evidence(&located.head, &tgt_client, &bucket, &object, &mut rinfo)
                                {
                                    return rinfo;
                                }
                                if let Some(assigned) = drifted_replica_version_id(&located, self.version_id) {
                                    if ledger_version_id.as_deref() != Some(assigned) {
                                        rinfo.target_version_id = Some(assigned.to_string());
                                    }
                                    // MRF can reconstruct an Object task after a tag
                                    // change. Reconcile it before publishing COMPLETED.
                                    // A previous metadata attempt may already have persisted
                                    // the ledger even though the tag operation failed.
                                    let unfinished_ledger = matches!(located.by, LocatedBy::Ledger { .. })
                                        && rinfo.prev_replication_status != ReplicationStatusType::Completed
                                        && self.version_id.is_some_and(|version| {
                                            contains_key_str(
                                                &object_info.user_defined,
                                                &tgt_client.replica_history_suffix(version),
                                            )
                                        });
                                    if (matches!(located.by, LocatedBy::SourceVersion { .. }) || unfinished_ledger)
                                        && let Err(err) = sync_drifted_replica_metadata(
                                            &tgt_client,
                                            &object,
                                            &object_info,
                                            &located,
                                            ReplicationType::Metadata,
                                        )
                                        .await
                                    {
                                        rinfo.error = Some(err.to_string());
                                        record_expired_retention_rejection(&mut rinfo, &object_info, &tgt_client, &err);
                                        mark_replication_target_offline_if_needed(&tgt_client, &err).await;
                                        return rinfo;
                                    }
                                }
                                rinfo.replication_status = ReplicationStatusType::Completed;
                                rinfo.replication_resynced = true;
                                rinfo.replication_action = ReplicationAction::None;
                                rinfo.size = size;
                                return rinfo;
                            }
                            Ok(_) => {}
                            Err(e2) => {
                                record_head405_retry_if_applicable(&bucket, e2.as_ref()).await;
                                rinfo.error = Some(replica_lookup_error(&e2));
                                warn!(
                                    event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                                    component = LOG_COMPONENT_ECSTORE,
                                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                                    bucket = %bucket,
                                    object = %object,
                                    arn = %tgt_client.arn,
                                    operation = "head_object_fallback",
                                    error = %e2,
                                    "Replication target operation failed"
                                );
                                return rinfo;
                            }
                        }
                    } else if head_object_not_found(&e) {
                        // Object not on target yet → fall through to PUT.
                    } else {
                        record_head405_retry_if_applicable(&bucket, e.as_ref()).await;
                        rinfo.error = Some(e.to_string());
                        warn!(
                            event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %object,
                            arn = %tgt_client.arn,
                            operation = "head_object",
                            error = %e,
                            "Replication target operation failed"
                        );
                        return rinfo;
                    }
                }
            }

            rinfo.replication_status = ReplicationStatusType::Completed;
            rinfo.replication_resynced = true;
            rinfo.size = size;
            rinfo.replication_action = replication_action;

            let adopt_version = tgt_client.confirms_native_replica_versions(object_info.version_id).await;
            let options = replication_put_object_options_for_target(&tgt_client, &object_info, adopt_version);
            let (put_opts, is_multipart) = match options {
                Ok((put_opts, is_mp)) => (put_opts, is_mp),
                Err(e) => {
                    // Unsupported source metadata (e.g. managed SSE) is a fail-closed
                    // condition: report FAILED so the composite status and the
                    // OperationFailedReplication event reflect that nothing reached
                    // the target, instead of leaking the optimistic Completed above.
                    rinfo.replication_status = ReplicationStatusType::Failed;
                    rinfo.error = Some(e.to_string());
                    warn!(
                        event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        object = %object,
                        arn = %tgt_client.arn,
                        operation = "build_put_options",
                        error = %e,
                        "Replication target operation failed"
                    );
                    send_local_event(EventArgs {
                        bucket_incarnation_id: self.notification_bucket_incarnation,
                        event_name: EventName::ObjectReplicationNotTracked.to_string(),
                        bucket_name: bucket.clone(),
                        object: object_info,
                        user_agent: "Internal: [Replication]".to_string(),
                        ..Default::default()
                    });
                    return rinfo;
                }
            };

            if let Some(reason) = replication_single_put_size_error(is_multipart, transfer_size, object_info.etag.as_deref()) {
                drop(stream);
                rinfo.replication_status = ReplicationStatusType::Failed;
                rinfo.error = Some(reason.clone());
                warn!(
                    event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                    bucket = %bucket,
                    target_bucket = %tgt_client.bucket,
                    arn = %tgt_client.arn,
                    object = %object,
                    operation = "put_object",
                    transfer_size = transfer_size,
                    error = %reason,
                    "Replication target operation failed"
                );
                send_local_event(EventArgs {
                    bucket_incarnation_id: self.notification_bucket_incarnation,
                    event_name: EventName::ObjectReplicationNotTracked.to_string(),
                    bucket_name: bucket.clone(),
                    object: object_info,
                    user_agent: "Internal: [Replication]".to_string(),
                    ..Default::default()
                });
                return rinfo;
            }

            let source_version_id = self.version_id;
            let assigned_version_id = replicate_payload_to_target(
                ReplicationPayloadContext {
                    storage: &storage,
                    tgt_client: &tgt_client,
                    bucket: &bucket,
                    object: &object,
                    object_info: &object_info,
                    obj_opts: &obj_opts,
                    arn: &rinfo.arn,
                    transfer_size,
                    is_multipart,
                    put_opts,
                },
                stream,
            )
            .await;
            let assigned_version_id = match assigned_version_id {
                Ok(assigned_version_id) => assigned_version_id,
                Err(err) => {
                    rinfo.replication_status = ReplicationStatusType::Failed;
                    rinfo.error = Some(err.to_string());
                    record_expired_retention_rejection(&mut rinfo, &object_info, &tgt_client, &err);
                    warn!(
                        event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        target_bucket = %tgt_client.bucket,
                        arn = %tgt_client.arn,
                        object = %object,
                        operation = "put_object",
                        error = ?err,
                        "Replication target operation failed"
                    );

                    mark_replication_target_offline_if_needed(&tgt_client, &err).await;
                    return rinfo;
                }
            };
            rinfo.target_version_id = assigned_target_version_id(assigned_version_id, source_version_id);

            // First SSE-C passthrough PUT against this target: verify the replica
            // kept its decryption material before reporting COMPLETED.
            if ssec_audit_required
                && !audit_ssec_passthrough_replica(
                    &tgt_client,
                    &bucket,
                    &object,
                    self.version_id.map(|v| v.to_string()),
                    &mut rinfo,
                )
                .await
            {
                return rinfo;
            }

            rinfo.replication_status = ReplicationStatusType::Completed;

            rinfo
        }
        .boxed()
        .await
    }

    async fn replicate_all<S: ReplicationStorage>(
        &self,
        storage: Arc<S>,
        tgt_client: Arc<TargetClient>,
        manual_resync: bool,
        write: ReplicaWrite,
    ) -> ReplicatedTargetInfo {
        let start_time = OffsetDateTime::now_utc();

        let bucket = self.bucket.clone();
        let object = self.name.clone();

        let mut rinfo = replicate_all_target_info(self, &tgt_client);

        if ReplicationTargetStore::target_is_offline(&tgt_client).await {
            rinfo.error = Some(TARGET_OFFLINE_ERROR.to_string());
            note_replicate_all_target_offline(self, &bucket, &tgt_client);
            return rinfo;
        }

        // N2 fail-closed: see the gate in `replicate_object` — the same policy
        // applies to the metadata/existing-object transport.
        let Some(ssec_audit_required) = resolve_ssec_passthrough_gate(self.ssec, &tgt_client, &bucket, &object, &mut rinfo)
        else {
            send_local_event(EventArgs {
                bucket_incarnation_id: self.notification_bucket_incarnation,
                event_name: EventName::ObjectReplicationNotTracked.to_string(),
                bucket_name: bucket.clone(),
                object: self.to_object_info(),
                user_agent: "Internal: [Replication]".to_string(),
                ..Default::default()
            });
            rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
            return rinfo;
        };

        let versioned = ReplicationVersioningStore::prefix_enabled(&bucket, &object).await;
        let version_suspended = ReplicationVersioningStore::prefix_suspended(&bucket, &object).await;

        let obj_opts = replicate_all_read_options(self, versioned, version_suspended);

        let (_upload_slot, gr) = open_upload_source(storage.as_ref(), &tgt_client, &bucket, &object, &obj_opts).await;
        let gr = match gr {
            Ok(gr) => gr,
            Err(e) => {
                note_replicate_all_reader_unavailable(self, &bucket, &tgt_client, &e);
                return rinfo;
            }
        };

        let GetObjectReader { object_info, stream, .. } = gr;
        rinfo.prev_replication_status = object_info.target_replication_status(&tgt_client.arn);
        if tgt_client.uses_replica_source_version_marker()
            && self.version_id.is_some_and(|version| {
                get_consistent_str(&object_info.user_defined, &tgt_client.replica_history_suffix(version))
                    == Some(REPLICA_WRITE_DEFERRED)
            })
        {
            // An offline target may have reconnected after preparation. Wait
            // for the next pass to persist a real baseline before issuing a PUT.
            rinfo.error = Some(REPLICA_ORIGIN_INDETERMINATE.to_owned());
            return rinfo;
        }
        if !manual_resync && target_retention_retry_blocked(&object_info, &tgt_client, &rinfo.prev_replication_status) {
            return ReplicatedTargetInfo::default();
        }

        let size = match object_info.get_actual_size() {
            Ok(size) => size,
            Err(e) => {
                note_replicate_all_size_unavailable(&bucket, &tgt_client, object_info, &e, self.notification_bucket_incarnation);
                return rinfo;
            }
        };
        // SSE-C passthrough sends the stored ciphertext; the wire length is
        // the stored size while rinfo keeps the logical size for metering.
        let transfer_size = if self.ssec { object_info.size } else { size };

        if tgt_client.bucket.is_empty() {
            note_replicate_all_target_bucket_empty(&bucket, &tgt_client, object_info, self.notification_bucket_incarnation);
            return rinfo;
        }

        let Some((replication_action, object_info)) = resolve_replicate_all_action(
            ReplicateAllActionContext {
                write,
                siblings: &storage,
                roi: self,
                tgt_client: &tgt_client,
                bucket: &bucket,
                object: &object,
                start_time,
                ssec_audit_required,
            },
            object_info,
            &mut rinfo,
        )
        .await
        else {
            return rinfo;
        };

        rinfo.replication_status = ReplicationStatusType::Completed;
        rinfo.size = size;
        rinfo.replication_action = replication_action;

        if replication_action == ReplicationAction::None {
            // The target already holds a matching object (reached here only via
            // the version-id fallback ETag match above) — there is nothing to
            // copy. Record it as synced and return, instead of falling into the
            // metadata propagation path below, which previously left
            // AWS-style targets permanently FAILED and never converging
            // (backlog#860 / #799 B11).
            if self.op_type == ReplicationType::ExistingObject && !tgt_client.reset_id.is_empty() {
                apply_replication_resync_timestamp(&mut rinfo, &tgt_client.reset_id);
            }
            rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
            return rinfo;
        }

        // The target client has no metadata-only operation. Reuse the existing
        // object transport so metadata changes carry tags and object-lock state
        // atomically with the source version.
        let adopt_version = tgt_client.confirms_native_replica_versions(object_info.version_id).await;
        let options = replication_put_object_options_for_target(&tgt_client, &object_info, adopt_version);
        let (put_opts, is_multipart) = match options {
            Ok((put_opts, is_mp)) => (put_opts, is_mp),
            Err(e) => {
                fail_replicate_all_put_options(
                    &mut rinfo,
                    &tgt_client,
                    &bucket,
                    object_info,
                    &e,
                    start_time,
                    self.notification_bucket_incarnation,
                );
                return rinfo;
            }
        };

        if let Some(reason) = replication_single_put_size_error(is_multipart, transfer_size, object_info.etag.as_deref()) {
            fail_replicate_all_put_object(&mut rinfo, &tgt_client, &bucket, &object, &std::io::Error::other(reason), start_time)
                .await;
            return rinfo;
        }

        match replicate_payload_to_target(
            ReplicationPayloadContext {
                storage: &storage,
                tgt_client: &tgt_client,
                bucket: &bucket,
                object: &object,
                object_info: &object_info,
                obj_opts: &obj_opts,
                arn: &rinfo.arn,
                transfer_size,
                is_multipart,
                put_opts,
            },
            stream,
        )
        .await
        {
            Ok(assigned_version_id) => {
                rinfo.target_version_id = assigned_target_version_id(assigned_version_id, self.version_id);
            }
            Err(err) => {
                record_expired_retention_rejection(&mut rinfo, &object_info, &tgt_client, &err);
                fail_replicate_all_put_object(&mut rinfo, &tgt_client, &bucket, &object, &err, start_time).await;
                return rinfo;
            }
        }

        // First SSE-C passthrough PUT against this target: verify the replica
        // kept its decryption material before reporting COMPLETED.
        if ssec_audit_required
            && !audit_ssec_passthrough_replica(&tgt_client, &bucket, &object, self.version_id.map(|v| v.to_string()), &mut rinfo)
                .await
        {
            rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
            return rinfo;
        }

        // The transfer is this target's resync of the object. Stamp it like the
        // already-converged outcome above, or the next scanner cycle admits the
        // object for the same reset id again.
        if self.op_type == ReplicationType::ExistingObject && !tgt_client.reset_id.is_empty() {
            apply_replication_resync_timestamp(&mut rinfo, &tgt_client.reset_id);
        }

        rinfo
    }

    fn to_object_info(&self) -> ObjectInfo {
        ObjectInfo {
            bucket: self.bucket.clone(),
            name: self.name.clone(),
            mod_time: self.mod_time,
            version_id: self.version_id,
            size: self.size,
            user_tags: Arc::new(self.user_tags.clone()),
            actual_size: self.actual_size,
            replication_status_internal: self.replication_status_internal.clone(),
            replication_status: self.replication_status.clone(),
            version_purge_status_internal: self.version_purge_status_internal.clone(),
            version_purge_status: self.version_purge_status.clone(),
            delete_marker: self.delete_marker,
            checksum: self.checksum.clone(),
            ..Default::default()
        }
    }
}

/// Build the initial replication outcome DTO for `replicate_all`, seeded with
/// the metadata-only action and a failed status until the target confirms
/// otherwise.
fn replicate_all_target_info(roi: &ReplicateObjectInfo, tgt_client: &TargetClient) -> ReplicatedTargetInfo {
    ReplicatedTargetInfo {
        arn: tgt_client.arn.clone(),
        size: roi.actual_size,
        replication_action: ReplicationAction::Metadata,
        op_type: roi.op_type,
        replication_status: ReplicationStatusType::Failed,
        prev_replication_status: roi.target_replication_status(&tgt_client.arn),
        endpoint: tgt_client.endpoint.clone(),
        secure: tgt_client.secure,
        ..Default::default()
    }
}

/// Log and notify that replication was skipped because the target is offline.
fn note_replicate_all_target_offline(roi: &ReplicateObjectInfo, bucket: &str, tgt_client: &TargetClient) {
    // The object is reported FAILED here, so this must be as loud as a
    // per-object put_object failure or the key never reaches the logs.
    warn!(
        event = EVENT_RESYNC_RUNTIME_SKIPPED,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
        bucket = %bucket,
        object = %roi.name,
        arn = %tgt_client.arn,
        target = %tgt_client.to_url(),
        reason = "target_offline",
        "Skipped replication because target is offline"
    );
    send_local_event(EventArgs {
        bucket_incarnation_id: roi.notification_bucket_incarnation,
        event_name: EventName::ObjectReplicationNotTracked.to_string(),
        bucket_name: bucket.to_string(),
        object: roi.to_object_info(),
        user_agent: "Internal: [Replication]".to_string(),
        ..Default::default()
    });
}

/// Build the source-side read options for `replicate_all`.
fn replicate_all_read_options(roi: &ReplicateObjectInfo, versioned: bool, version_suspended: bool) -> ObjectOptions {
    ObjectOptions {
        version_id: roi.version_id.map(|v| v.to_string()),
        version_suspended,
        versioned,
        replication_request: true,
        // SSE-C passthrough reads the stored ciphertext verbatim; the
        // decrypting reader cannot serve it (no customer key server-side).
        raw_data_movement_read: roi.ssec,
        ..Default::default()
    }
}

/// Log and notify that replication was skipped because the source object
/// reader is unavailable; missing objects/versions stay silent.
fn note_replicate_all_reader_unavailable(roi: &ReplicateObjectInfo, bucket: &str, tgt_client: &TargetClient, e: &Error) {
    if !(is_err_object_not_found(e) || is_err_version_not_found(e)) {
        debug!(
            event = EVENT_RESYNC_RUNTIME_SKIPPED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            bucket = %bucket,
            object = %roi.name,
            arn = %tgt_client.arn,
            error = %e,
            reason = "object_reader_unavailable",
            "Skipped replication because object reader is unavailable"
        );
        send_local_event(EventArgs {
            bucket_incarnation_id: roi.notification_bucket_incarnation,
            event_name: EventName::ObjectReplicationNotTracked.to_string(),
            bucket_name: bucket.to_string(),
            object: roi.to_object_info(),
            user_agent: "Internal: [Replication]".to_string(),
            ..Default::default()
        });
    }
}

/// Log and notify that replication was skipped because the actual object size
/// is unavailable.
fn note_replicate_all_size_unavailable(
    bucket: &str,
    tgt_client: &TargetClient,
    object_info: ObjectInfo,
    e: &std::io::Error,
    incarnation_id: Option<uuid::Uuid>,
) {
    debug!(
        event = EVENT_RESYNC_RUNTIME_SKIPPED,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
        bucket = %bucket,
        object = %object_info.name,
        arn = %tgt_client.arn,
        error = %e,
        reason = "actual_size_unavailable",
        "Skipped replication because actual object size is unavailable"
    );
    send_local_event(EventArgs {
        bucket_incarnation_id: incarnation_id,
        event_name: EventName::ObjectReplicationNotTracked.to_string(),
        bucket_name: bucket.to_string(),
        object: object_info,
        user_agent: "Internal: [Replication]".to_string(),
        ..Default::default()
    });
}

/// Log and notify that replication was skipped because the target bucket is
/// empty.
fn note_replicate_all_target_bucket_empty(
    bucket: &str,
    tgt_client: &TargetClient,
    object_info: ObjectInfo,
    incarnation_id: Option<uuid::Uuid>,
) {
    debug!(
        event = EVENT_RESYNC_RUNTIME_SKIPPED,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
        bucket = %bucket,
        object = %object_info.name,
        arn = %tgt_client.arn,
        reason = "target_bucket_empty",
        "Skipped replication because target bucket is empty"
    );
    send_local_event(EventArgs {
        bucket_incarnation_id: incarnation_id,
        event_name: EventName::ObjectReplicationNotTracked.to_string(),
        bucket_name: bucket.to_string(),
        object: object_info,
        user_agent: "Internal: [Replication]".to_string(),
        ..Default::default()
    });
}

/// Record a failed payload transfer: mark the outcome FAILED, log the target
/// operation failure, and take the target offline when the error is a network
/// failure.
fn fail_replicate_all_put_object<'a>(
    rinfo: &'a mut ReplicatedTargetInfo,
    tgt_client: &'a Arc<TargetClient>,
    bucket: &'a str,
    object: &'a str,
    err: &'a std::io::Error,
    start_time: OffsetDateTime,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        rinfo.replication_status = ReplicationStatusType::Failed;
        rinfo.error = Some(err.to_string());
        warn!(
            event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            bucket = %bucket,
            arn = %tgt_client.arn,
            object = %object,
            operation = "put_object",
            error = ?err,
            "Replication target operation failed"
        );
        rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();

        mark_replication_target_offline_if_needed(tgt_client, err).await;
    })
}

/// Stamp the replication outcome as resynced against the target's current
/// reset id.
fn apply_replication_resync_timestamp(rinfo: &mut ReplicatedTargetInfo, reset_id: &str) {
    rinfo.resync_timestamp = format!(
        "{};{}",
        OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .unwrap_or_else(|_| "invalid-time".to_string()),
        reset_id
    );
    rinfo.replication_resynced = true;
}

/// Borrowed inputs for [`resolve_replicate_all_action`].
struct ReplicateAllActionContext<'a> {
    write: ReplicaWrite,
    /// Sibling ledgers of the source key, to disown content-identity
    /// candidates other generations already claim.
    siblings: &'a dyn SiblingLedger,
    roi: &'a ReplicateObjectInfo,
    tgt_client: &'a Arc<TargetClient>,
    bucket: &'a str,
    object: &'a str,
    start_time: OffsetDateTime,
    /// N2: the target's SSE-C passthrough capability is still `Unknown`, so a
    /// converged-looking replica must additionally prove its SSE-C material
    /// survived before the comparison may settle COMPLETED.
    ssec_audit_required: bool,
}

/// Compare the source object against the target via HEAD and decide which
/// replication action is still required. Returns `None` after fully settling
/// `rinfo` when replication must stop here — either because the target already
/// matches or because the comparison failed.
fn resolve_replicate_all_action<'a>(
    ctx: ReplicateAllActionContext<'a>,
    object_info: ObjectInfo,
    rinfo: &'a mut ReplicatedTargetInfo,
) -> BoxFuture<'a, Option<(ReplicationAction, ObjectInfo)>> {
    Box::pin(async move {
        let ReplicateAllActionContext {
            write,
            siblings,
            roi,
            tgt_client,
            bucket,
            object,
            start_time,
            ssec_audit_required,
        } = ctx;
        let require_existing_target = metadata_requires_existing_target(roi.op_type, &object_info);
        let replication_action;
        match head_object_for_worker(tgt_client.as_ref(), &tgt_client.bucket, object, roi.version_id.map(|v| v.to_string())).await
        {
            Ok(oi) => {
                replication_action = replication_action_for_target_head(&object_info, &oi, roi.op_type);
                rinfo.replication_status = ReplicationStatusType::Completed;
                if replication_action == ReplicationAction::None {
                    // An SSE-C replica only counts as converged when the same HEAD
                    // proves its decryption material survived; a broken ciphertext
                    // copy from an earlier attempt matches by ETag.
                    if ssec_audit_required && !settle_ssec_passthrough_evidence(&oi, tgt_client, bucket, object, rinfo) {
                        rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
                        return None;
                    }
                    if roi.op_type == ReplicationType::ExistingObject
                        && replication_target_head_is_newer_null_version(&object_info, &oi)
                    {
                        warn!(
                            event = EVENT_RESYNC_RUNTIME_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                            bucket = %bucket,
                            object = %object,
                            arn = %tgt_client.arn,
                            endpoint = %tgt_client.to_url(),
                            reason = "target_newer_than_source_null_version",
                            "Skipping replication because newer target version exists"
                        );
                        send_local_event(EventArgs {
                            bucket_incarnation_id: roi.notification_bucket_incarnation,
                            event_name: EventName::ObjectReplicationNotTracked.to_string(),
                            bucket_name: bucket.to_string(),
                            object: object_info.clone(),
                            user_agent: "Internal: [Replication]".to_string(),
                            ..Default::default()
                        });
                    }

                    if object_info.target_replication_status(&tgt_client.arn) == ReplicationStatusType::Pending
                        || object_info.target_replication_status(&tgt_client.arn) == ReplicationStatusType::Failed
                        || roi.op_type == ReplicationType::ExistingObject
                    {
                        rinfo.replication_action = replication_action;
                        rinfo.replication_status = ReplicationStatusType::Completed;
                    }

                    if rinfo.replication_status == ReplicationStatusType::Completed
                        && roi.op_type == ReplicationType::ExistingObject
                        && !tgt_client.reset_id.is_empty()
                    {
                        apply_replication_resync_timestamp(rinfo, &tgt_client.reset_id);
                    }

                    rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();

                    return None;
                }
            }
            Err(e) => {
                let ledger_version_id = ledger_target_version_id(&object_info.user_defined, &tgt_client.arn);
                let identity = replica_identity(&object_info);
                if let Some(fallback) = replica_head_fallback(
                    tgt_client,
                    ReplicaSource {
                        bucket,
                        object,
                        version_id: roi.version_id,
                        identity,
                        ledger_version_id: ledger_version_id.as_deref(),
                        source_object: Some(&object_info),
                        // An unavailable client can leave a failed target with no
                        // write record. Heal must not adopt an unrelated version by
                        // content while that target's transfer is still unsettled.
                        origin_replay_object: roi
                            .version_id
                            .filter(|id| !id.is_nil() && write != ReplicaWrite::Initial)
                            .and_then(|version| {
                                (contains_key_str(&object_info.user_defined, &tgt_client.replica_history_suffix(version))
                                    || replica_write_unsettled(&object_info, &tgt_client.arn))
                                .then_some(&object_info)
                            }),
                    },
                    // A Heal worker can be the first to visit a reconnected target.
                    // No transfer has happened yet, even if its baseline LIST was denied.
                    (write != ReplicaWrite::Initial).then_some(siblings),
                    &e,
                )
                .await
                {
                    match fallback {
                        Ok(Some(located)) => {
                            let oi = &located.head;
                            let replica_matches = located_replica_matches(identity.as_ref(), &located);
                            // A metadata update must land on this version's own
                            // replica; with several same-bytes candidates and no
                            // ledger entry, any choice may be a sibling's.
                            if roi.op_type == ReplicationType::Metadata && located.by == LocatedBy::AmbiguousContent {
                                rinfo.error = Some(AMBIGUOUS_REPLICA_ERROR.to_string());
                                rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
                                return None;
                            }
                            if require_existing_target && !replica_matches {
                                rinfo.error = Some("replica metadata target does not contain matching object data".to_string());
                                rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
                                return None;
                            }
                            if replica_matches
                                && ssec_audit_required
                                && !settle_ssec_passthrough_evidence(oi, tgt_client, bucket, object, rinfo)
                            {
                                rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
                                return None;
                            }
                            if replica_matches && let Some(assigned) = drifted_replica_version_id(&located, roi.version_id) {
                                // The replica lives under an id the target minted:
                                // record it (the ledger every later mutation
                                // resolves through) and apply metadata in place —
                                // the PUT transport below would mint another
                                // version instead of updating this one.
                                if ledger_version_id.as_deref() != Some(assigned) {
                                    rinfo.target_version_id = Some(assigned.to_string());
                                }
                                if let Err(err) =
                                    sync_drifted_replica_metadata(tgt_client, object, &object_info, &located, roi.op_type).await
                                {
                                    rinfo.replication_status = ReplicationStatusType::Failed;
                                    rinfo.error = Some(err.to_string());
                                    record_expired_retention_rejection(rinfo, &object_info, tgt_client, &err);
                                    warn!(
                                        event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                                        component = LOG_COMPONENT_ECSTORE,
                                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                                        bucket = %bucket,
                                        object = %object,
                                        arn = %tgt_client.arn,
                                        operation = "sync_replica_metadata",
                                        error = %err,
                                        "Replication target operation failed"
                                    );
                                    mark_replication_target_offline_if_needed(tgt_client, &err).await;
                                    rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
                                    return None;
                                }
                                // Converged in place: the caller's `None` branch
                                // records the sync without running the PUT.
                                replication_action = ReplicationAction::None;
                            } else {
                                replication_action = if replica_matches {
                                    ReplicationAction::None
                                } else {
                                    ReplicationAction::All
                                };
                            }
                        }
                        Ok(None) => {
                            if require_existing_target {
                                rinfo.error = Some("replica metadata target does not contain this object version".to_string());
                                rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
                                return None;
                            }
                            replication_action = ReplicationAction::All;
                        }
                        Err(e2) => {
                            record_head405_retry_if_applicable(bucket, e2.as_ref()).await;
                            rinfo.error = Some(replica_lookup_error(&e2));
                            debug!(
                                event = EVENT_RESYNC_RUNTIME_SKIPPED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                                bucket = %bucket,
                                object = %object,
                                arn = %tgt_client.arn,
                                error = %e2,
                                reason = "head_object_fallback_failed",
                                "Failed replication head-object fallback"
                            );
                            send_local_event(EventArgs {
                                bucket_incarnation_id: roi.notification_bucket_incarnation,
                                event_name: EventName::ObjectReplicationNotTracked.to_string(),
                                bucket_name: bucket.to_string(),
                                object: object_info,
                                user_agent: "Internal: [Replication]".to_string(),
                                ..Default::default()
                            });
                            rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
                            return None;
                        }
                    }
                } else if head_object_not_found(&e) {
                    if require_existing_target {
                        rinfo.error = Some("replica metadata target does not contain this object version".to_string());
                        rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
                        return None;
                    }
                    replication_action = ReplicationAction::All;
                } else {
                    record_head405_retry_if_applicable(bucket, e.as_ref()).await;
                    rinfo.error = Some(e.to_string());
                    debug!(
                        event = EVENT_RESYNC_RUNTIME_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        bucket = %bucket,
                        object = %object,
                        arn = %tgt_client.arn,
                        error = %e,
                        reason = "head_object_failed",
                        "Skipped replication because head-object failed"
                    );

                    send_local_event(EventArgs {
                        bucket_incarnation_id: roi.notification_bucket_incarnation,
                        event_name: EventName::ObjectReplicationNotTracked.to_string(),
                        bucket_name: bucket.to_string(),
                        object: object_info,
                        user_agent: "Internal: [Replication]".to_string(),
                        ..Default::default()
                    });

                    rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
                    return None;
                }
            }
        };

        Some((replication_action, object_info))
    })
}

/// Record a fail-closed put-options failure.
/// Unsupported source metadata (e.g. managed SSE) is a fail-closed
/// condition: report FAILED so the composite status and the
/// OperationFailedReplication event reflect that nothing reached
/// the target, instead of leaking the optimistic Completed set earlier.
fn fail_replicate_all_put_options(
    rinfo: &mut ReplicatedTargetInfo,
    tgt_client: &TargetClient,
    bucket: &str,
    object_info: ObjectInfo,
    e: &Error,
    start_time: OffsetDateTime,
    incarnation_id: Option<uuid::Uuid>,
) {
    rinfo.replication_status = ReplicationStatusType::Failed;
    rinfo.error = Some(e.to_string());
    warn!(
        event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
        bucket = %bucket,
        object = %object_info.name,
        arn = %tgt_client.arn,
        operation = "build_put_options",
        error = %e,
        "Replication target operation failed"
    );
    send_local_event(EventArgs {
        bucket_incarnation_id: incarnation_id,
        event_name: EventName::ObjectReplicationNotTracked.to_string(),
        bucket_name: bucket.to_string(),
        object: object_info,
        user_agent: "Internal: [Replication]".to_string(),
        ..Default::default()
    });

    rinfo.duration = (OffsetDateTime::now_utc() - start_time).unsigned_abs();
}

/// Borrowed inputs shared by both transports of the `replicate_all` payload
/// transfer step.
struct ReplicationPayloadContext<'a, S: ReplicationObjectIO> {
    storage: &'a Arc<S>,
    tgt_client: &'a Arc<TargetClient>,
    bucket: &'a str,
    object: &'a str,
    object_info: &'a ObjectInfo,
    obj_opts: &'a ObjectOptions,
    arn: &'a str,
    transfer_size: i64,
    is_multipart: bool,
    put_opts: PutObjectOptions,
}

/// The ledger entry a successful write leaves behind: the id the target
/// answered with when it is not the source id. Adopting targets record
/// nothing, so the ledger only ever grows on drifting targets.
fn assigned_target_version_id(assigned_version_id: Option<String>, source_version_id: Option<Uuid>) -> Option<String> {
    let source_version_id = source_version_id.map(|version_id| version_id.to_string());
    assigned_version_id
        .filter(|assigned| !assigned.is_empty())
        .filter(|assigned| source_version_id.as_deref() != Some(assigned.as_str()))
}

/// Ship the object payload to the replication target over the multipart or
/// single-put transport. Returns the version id the target assigned (when it
/// reported one), or the transport error when the upload fails.
/// Take an upload slot for `tgt_client`, then open the source version.
///
/// The reader holds the object's namespace read lock until it is drained or
/// dropped, so opening it first would block writes to the key for as long as
/// the upload waits behind others to a saturated endpoint. The caller keeps the
/// slot until every request of the upload, including all multipart parts, has
/// finished: parts run one after another, and a compressed multipart source
/// keeps this reader open across them.
async fn open_upload_source<S: ReplicationObjectIO>(
    storage: &S,
    tgt_client: &TargetClient,
    bucket: &str,
    object: &str,
    opts: &ObjectOptions,
) -> (Option<OwnedSemaphorePermit>, Result<GetObjectReader>) {
    let slot = tgt_client.acquire_upload_slot().await;
    let reader = storage.get_object_reader(bucket, object, None, HeaderMap::new(), opts).await;
    (slot, reader)
}

fn replicate_payload_to_target<'a, S: ReplicationObjectIO>(
    ctx: ReplicationPayloadContext<'a, S>,
    stream: Box<dyn AsyncRead + Unpin + Send + Sync>,
) -> BoxFuture<'a, std::io::Result<Option<String>>> {
    Box::pin(async move {
        if ctx.is_multipart {
            replicate_object_with_multipart(MultipartReplicationContext {
                storage: ctx.storage.clone(),
                cli: ctx.tgt_client.clone(),
                src_bucket: ctx.bucket,
                dst_bucket: &ctx.tgt_client.bucket,
                object: ctx.object,
                object_info: ctx.object_info,
                obj_opts: ctx.obj_opts,
                arn: ctx.arn,
                put_opts: ctx.put_opts,
                full_stream: Some(stream),
            })
            .await
        } else {
            let stream = wrap_with_bandwidth_monitor(stream, &ctx.put_opts, ctx.bucket, ctx.arn);
            let byte_stream = async_read_to_bytestream(stream);
            ctx.tgt_client
                .put_object(&ctx.tgt_client.bucket, ctx.object, ctx.transfer_size, byte_stream, &ctx.put_opts)
                .await
                .map_err(|e| upload_target_error(e, ctx.put_opts.retain_until_date))
                .and_then(|response| {
                    audit_target_version_identity(
                        ctx.tgt_client,
                        &ctx.put_opts.internal.source_version_id,
                        response.version_id.as_deref(),
                    );
                    verify_single_part_replica(ctx.object_info, &response, ctx.obj_opts.raw_data_movement_read)
                        .map(|()| response.version_id)
                })
        }
    })
}

fn wrap_with_bandwidth_monitor_with_header(
    stream: Box<dyn AsyncRead + Unpin + Send + Sync>,
    bucket: &str,
    arn: &str,
    header_size: usize,
) -> Box<dyn AsyncRead + Unpin + Send + Sync> {
    if let Some(monitor) = runtime_sources::bucket_monitor() {
        replication_bandwidth_boundary::wrap_reader(stream, monitor, bucket, arn, header_size)
    } else {
        WARNED_MONITOR_UNINIT.call_once(|| {
            warn!(
                event = EVENT_RESYNC_RUNTIME_SKIPPED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                reason = "bucket_monitor_uninitialized",
                "Skipping replication bandwidth monitor because global bucket monitor is uninitialized"
            )
        });
        stream
    }
}

fn wrap_with_bandwidth_monitor(
    stream: Box<dyn AsyncRead + Unpin + Send + Sync>,
    put_opts: &PutObjectOptions,
    bucket: &str,
    arn: &str,
) -> Box<dyn AsyncRead + Unpin + Send + Sync> {
    let header_size = replication_put_object_header_size(put_opts);
    wrap_with_bandwidth_monitor_with_header(stream, bucket, arn, header_size)
}

fn async_read_to_bytestream(reader: impl AsyncRead + Send + Sync + Unpin + 'static) -> ByteStream {
    // Non-retryable: SDK-level retries are not supported for streaming bodies.
    // Replication-level retry handles failures at a higher layer.
    let stream = ReaderStream::new(reader);
    let body = StreamBody::new(stream.map(|r| r.map(Frame::data)));
    ByteStream::new(SdkBody::from_body_1_x(body))
}

struct MultipartReplicationContext<'a, S: ReplicationObjectIO> {
    storage: Arc<S>,
    cli: Arc<TargetClient>,
    src_bucket: &'a str,
    dst_bucket: &'a str,
    object: &'a str,
    object_info: &'a ObjectInfo,
    obj_opts: &'a ObjectOptions,
    arn: &'a str,
    put_opts: PutObjectOptions,
    full_stream: Option<Box<dyn AsyncRead + Unpin + Send + Sync>>,
}

fn replicate_object_with_multipart<'a, S: ReplicationObjectIO>(
    ctx: MultipartReplicationContext<'a, S>,
) -> BoxFuture<'a, std::io::Result<Option<String>>> {
    Box::pin(async move {
        let mut ctx = ctx;

        if ctx.obj_opts.raw_data_movement_read || !ctx.object_info.is_compressed() {
            ctx.full_stream = None;
        }
        // A part of a locked upload needs an integrity header. When the parts
        // have none of their own (a managed-SSE or compressed source, whose
        // stored part ETags are not the MD5 of the plaintext sent), announce
        // CRC32 so the SDK computes one per part (rustfs#10477).
        let sdk_part_checksums = sdk_part_checksums_available(ctx.object_info, ctx.obj_opts, &ctx.put_opts)
            && ctx.cli.multipart_parts_need_integrity(ctx.dst_bucket, &ctx.put_opts).await;
        if sdk_part_checksums {
            ctx.put_opts
                .user_metadata
                .insert(AMZ_CHECKSUM_ALGO.to_string(), rustfs_rio::ChecksumType::CRC32.to_string());
            ctx.put_opts
                .user_metadata
                .insert(AMZ_CHECKSUM_TYPE.to_string(), AMZ_CHECKSUM_TYPE_COMPOSITE.to_string());
        }
        let mut attempts = 1;
        let upload_id = loop {
            match ctx
                .cli
                .create_multipart_upload(ctx.dst_bucket, ctx.object, &ctx.put_opts)
                .await
            {
                Ok(id) => {
                    break id;
                }
                Err(e) => {
                    attempts += 1;
                    let error = upload_target_error(e, ctx.put_opts.retain_until_date);
                    if attempts > 3 || error.get_ref().is_some_and(|error| error.is::<ExpiredRetentionRejection>()) {
                        return Err(error);
                    }

                    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

                    continue;
                }
            }
        };

        let cli = ctx.cli.clone();
        let dst_bucket = ctx.dst_bucket;
        let object = ctx.object;
        let arn = ctx.arn;

        let result = replicate_multipart_parts_and_complete(ctx, &upload_id, sdk_part_checksums).await;
        abort_multipart_on_failure(
            result,
            dst_bucket,
            object,
            &upload_id,
            arn,
            || async { cli.abort_multipart_upload(dst_bucket, object, &upload_id).await },
            || {
                schedule_replication_abort_retry(
                    cli.clone(),
                    dst_bucket.to_string(),
                    object.to_string(),
                    upload_id.clone(),
                    arn.to_string(),
                )
            },
        )
        .await
    })
}

const REPLICATION_ABORT_RETRY_ATTEMPTS: u32 = 5;
const REPLICATION_ABORT_RETRY_INITIAL_DELAY_SECS: u64 = 30;

/// The immediate abort usually fails for the same reason the transfer did —
/// the target is unreachable — and MRF only retries the *object*: every replay
/// mints a fresh upload id, so a failed abort would leak its upload on the
/// target forever (#6854). Retry the abort on a detached, bounded backoff
/// (~30s..8m) so it lands once the target comes back; an upload the target no
/// longer knows counts as cleaned up.
fn schedule_replication_abort_retry(cli: Arc<TargetClient>, dst_bucket: String, object: String, upload_id: String, arn: String) {
    tokio::spawn(async move {
        let mut delay_secs = REPLICATION_ABORT_RETRY_INITIAL_DELAY_SECS;
        for attempt in 1..=REPLICATION_ABORT_RETRY_ATTEMPTS {
            tokio::time::sleep(tokio::time::Duration::from_secs(delay_secs)).await;
            delay_secs = delay_secs.saturating_mul(2);

            match cli.abort_multipart_upload(&dst_bucket, &object, &upload_id).await {
                Ok(()) => {
                    info!(
                        event = EVENT_REPLICATION_ABORT_RETRY_RESOLVED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        target_bucket = %dst_bucket,
                        object = %object,
                        arn = %arn,
                        upload_id = %upload_id,
                        operation = "abort_multipart_upload_retry",
                        attempt,
                        "Replication abort retry cleaned up the orphaned upload"
                    );
                    return;
                }
                Err(err) if target_upload_already_removed(&err) => {
                    info!(
                        event = EVENT_REPLICATION_ABORT_RETRY_RESOLVED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        target_bucket = %dst_bucket,
                        object = %object,
                        arn = %arn,
                        upload_id = %upload_id,
                        operation = "abort_multipart_upload_retry",
                        attempt,
                        "Replication abort retry found the upload already removed"
                    );
                    return;
                }
                Err(err) => {
                    warn!(
                        event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                        target_bucket = %dst_bucket,
                        object = %object,
                        arn = %arn,
                        upload_id = %upload_id,
                        operation = "abort_multipart_upload_retry",
                        attempt,
                        error = %err,
                        "Replication target operation failed"
                    );
                }
            }
        }

        // Terminal: the upload id stays in the log so an operator can reap it
        // with list-multipart-uploads/abort by hand (the #6840 contract).
        warn!(
            event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
            target_bucket = %dst_bucket,
            object = %object,
            arn = %arn,
            upload_id = %upload_id,
            operation = "abort_multipart_upload_retry",
            result = "gave_up",
            "Replication abort retries exhausted; the incomplete upload remains on the target"
        );
    });
}

/// AWS answers an abort for an unknown upload with `NoSuchUpload`; that means
/// the orphan is gone (aborted elsewhere or expired), which is the goal state.
fn target_upload_already_removed(err: &S3ClientError) -> bool {
    err.code.as_deref() == Some("NoSuchUpload")
}

/// Best-effort abort of the target-side multipart upload once the transfer has
/// failed past CreateMultipartUpload; without it every failed attempt leaves an
/// invisible incomplete upload on the target that keeps billing for its parts.
/// The abort outcome never replaces the transfer error: an abort failure is
/// only logged and `result` is returned as-is.
fn abort_multipart_on_failure<'a, F, Fut, R, T: Send + 'a>(
    result: std::io::Result<T>,
    dst_bucket: &'a str,
    object: &'a str,
    upload_id: &'a str,
    arn: &'a str,
    abort: F,
    schedule_abort_retry: R,
) -> BoxFuture<'a, std::io::Result<T>>
where
    F: FnOnce() -> Fut + Send + 'a,
    Fut: std::future::Future<Output = std::result::Result<(), S3ClientError>> + Send + 'a,
    R: FnOnce() + Send + 'a,
{
    Box::pin(async move {
        if result.is_ok() {
            return result;
        }
        if let Err(abort_err) = abort().await {
            warn!(
                event = EVENT_RESYNC_TARGET_OPERATION_FAILED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION_RESYNC,
                target_bucket = %dst_bucket,
                object = %object,
                arn = %arn,
                upload_id = %upload_id,
                operation = "abort_multipart_upload",
                error = %abort_err,
                "Replication target operation failed"
            );
            if !target_upload_already_removed(&abort_err) {
                schedule_abort_retry();
            }
        }
        result
    })
}

#[derive(Debug)]
struct MultipartReplicationReadPlan {
    part_number: i32,
    part_size: i64,
    range: Option<HTTPRangeSpec>,
    next_offset: i64,
}

#[derive(Clone)]
struct SharedReplicationReader(Arc<StdMutex<Box<dyn AsyncRead + Unpin + Send + Sync>>>);

impl AsyncRead for SharedReplicationReader {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        // UploadPart owns its body, but successive parts consume one source.
        // The mutex only covers polling; no guard survives an await.
        let mut reader = self
            .0
            .lock()
            .map_err(|_| std::io::Error::other("replication source stream lock poisoned"))?;
        Pin::new(&mut **reader).poll_read(cx, buf)
    }
}

fn multipart_replication_read_plan(
    object_info: &ObjectInfo,
    obj_opts: &ObjectOptions,
    mut input: ReplicationMultipartPartInput,
    stored_size: usize,
    is_last: bool,
) -> std::io::Result<MultipartReplicationReadPlan> {
    let empty_last_part = is_last && input.part_size == 0 && stored_size == 0;
    // Raw reads address stored bytes. Only untransformed legacy parts may
    // substitute their stored size for a missing logical size.
    if obj_opts.raw_data_movement_read || (input.part_size == 0 && !object_info.is_compressed() && !object_info.is_encrypted()) {
        input.part_size = i64::try_from(stored_size).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "multipart replication stored part size exceeds i64")
        })?;
    }
    if empty_last_part {
        if input.offset < 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "empty multipart replication part has a negative offset",
            ));
        }
        let part_number = i32::try_from(input.part_number)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, "multipart replication part number exceeds i32"))?;
        return Ok(MultipartReplicationReadPlan {
            part_number,
            part_size: 0,
            range: None,
            next_offset: input.offset,
        });
    }
    let plan = replication_multipart_part_plan(input).map_err(std::io::Error::other)?;
    Ok(MultipartReplicationReadPlan {
        part_number: plan.part_number,
        part_size: plan.part_size,
        range: Some(HTTPRangeSpec {
            is_suffix_length: false,
            start: plan.range.start,
            end: plan.range.end,
        }),
        next_offset: plan.next_offset,
    })
}

/// Base64 `Content-MD5` of a part whose stored ETag is a plain hex MD5.
fn part_etag_content_md5(etag: &str) -> Option<String> {
    let etag = etag.trim_matches('"');
    if etag.len() != 32 {
        return None;
    }
    let digest = hex_simd::decode_to_vec(etag.as_bytes()).ok()?;
    Some(base64_simd::STANDARD.encode_to_string(digest))
}

/// A stored part ETag is the MD5 of the bytes sent only when they are the
/// stored plaintext read part by part; the target can then require it as the
/// part's Content-MD5 (an Object Lock bucket does).
fn part_etags_are_wire_md5(object_info: &ObjectInfo, obj_opts: &ObjectOptions) -> bool {
    !obj_opts.raw_data_movement_read && !object_info.is_encrypted() && !object_info.is_compressed()
}

/// Whether the parts of a multipart replica could carry an SDK-computed CRC32
/// in place of an integrity header of their own. Only for parts that have
/// none: the source announced no checksum to forward, and some stored part
/// ETag is not the MD5 of the part sent. Never for a raw data-movement read:
/// its bytes are the stored ones (SSE-C ciphertext), and a checksum of them
/// would be recorded as the checksum of the replica's plaintext.
fn sdk_part_checksums_available(object_info: &ObjectInfo, obj_opts: &ObjectOptions, put_opts: &PutObjectOptions) -> bool {
    if obj_opts.raw_data_movement_read || put_opts.user_metadata.contains_key(AMZ_CHECKSUM_ALGO) {
        return false;
    }
    !(part_etags_are_wire_md5(object_info, obj_opts)
        && object_info
            .parts
            .iter()
            .all(|part| part_etag_content_md5(&part.etag).is_some()))
}

fn replicate_multipart_parts_and_complete<'a, S: ReplicationObjectIO>(
    ctx: MultipartReplicationContext<'a, S>,
    upload_id: &'a str,
    sdk_part_checksums: bool,
) -> BoxFuture<'a, std::io::Result<Option<String>>> {
    Box::pin(async move {
        let MultipartReplicationContext {
            storage,
            cli,
            src_bucket,
            dst_bucket,
            object,
            object_info,
            obj_opts,
            arn,
            put_opts,
            full_stream,
        } = ctx;

        let part_etags_are_wire_md5 = part_etags_are_wire_md5(object_info, obj_opts);
        let full_stream = full_stream.map(|reader| SharedReplicationReader(Arc::new(StdMutex::new(reader))));
        let mut uploaded_parts: Vec<CompletedPart> = Vec::new();
        // Parts carry a checksum exactly when CreateMultipartUpload announced
        // the algorithm: the target then requires one for every part. It is
        // the source's own, or one the SDK computes per part.
        let part_checksums = (!sdk_part_checksums && put_opts.user_metadata.contains_key(AMZ_CHECKSUM_ALGO))
            .then(|| replication_multipart_checksums(object_info))
            .flatten();

        let mut header_size = replication_put_object_header_size(&put_opts);
        let mut offset: i64 = 0;
        for (index, part_info) in object_info.parts.iter().enumerate() {
            let part_plan = multipart_replication_read_plan(
                object_info,
                obj_opts,
                ReplicationMultipartPartInput {
                    offset,
                    part_number: part_info.number,
                    part_size: part_info.actual_size,
                },
                part_info.size,
                index + 1 == object_info.parts.len(),
            )?;
            offset = part_plan.next_offset;

            let byte_stream = if let Some(reader) = &full_stream {
                let limit = u64::try_from(part_plan.part_size).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "negative multipart replication part size")
                })?;
                let part_stream =
                    wrap_with_bandwidth_monitor_with_header(Box::new(reader.clone().take(limit)), src_bucket, arn, header_size);
                async_read_to_bytestream(part_stream)
            } else if let Some(range_spec) = part_plan.range {
                let part_reader = storage
                    .get_object_reader(src_bucket, object, Some(range_spec), HeaderMap::new(), obj_opts)
                    .await
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                let part_stream = wrap_with_bandwidth_monitor_with_header(part_reader.stream, src_bucket, arn, header_size);
                async_read_to_bytestream(part_stream)
            } else {
                ByteStream::from_static(b"")
            };
            header_size = 0;

            // Passthrough parts are the stored bytes; the replica learns each
            // part's plaintext length from this header (backlog#2363).
            let mut part_options = PutObjectPartOptions {
                sdk_crc32: sdk_part_checksums,
                ..Default::default()
            };
            // An upload announced with CRC32 gets one integrity header per
            // part, the SDK's CRC32; a part whose ETag happens to be its MD5
            // must not add a Content-MD5 beside it.
            if !sdk_part_checksums
                && part_etags_are_wire_md5
                && let Some(md5_base64) = part_etag_content_md5(&part_info.etag)
            {
                part_options.md5_base64 = md5_base64;
            }
            if obj_opts.raw_data_movement_read && part_info.actual_size > 0 {
                rustfs_utils::http::insert_header(
                    &mut part_options.custom_header,
                    rustfs_utils::http::SUFFIX_REPLICATION_PART_ACTUAL_SIZE,
                    part_info.actual_size.to_string(),
                );
            }
            let part_checksum = part_checksums
                .as_ref()
                .and_then(|checksums| Some((checksums.algorithm, checksums.parts.get(index)?.as_str())));
            if let Some((algorithm, value)) = part_checksum
                && let Some(header) = algorithm.key()
            {
                part_options.custom_header.insert(
                    http::HeaderName::from_static(header),
                    http::HeaderValue::from_str(value)
                        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?,
                );
            }

            let object_part = cli
                .put_object_part(
                    dst_bucket,
                    object,
                    upload_id,
                    part_plan.part_number,
                    part_plan.part_size,
                    byte_stream,
                    &part_options,
                )
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?;

            // S3 wants the checksum of every part listed again when the upload
            // was created with a checksum algorithm. An SDK-computed one is
            // known only from the target's answer.
            let sdk_part_checksum = if sdk_part_checksums {
                let checksum = object_part.checksum_crc32.clone().filter(|value| !value.is_empty());
                Some(checksum.ok_or_else(|| {
                    std::io::Error::other(MissingPartChecksum {
                        part_number: part_plan.part_number,
                    })
                })?)
            } else {
                None
            };
            let part_checksum = part_checksum.or_else(|| {
                sdk_part_checksum
                    .as_deref()
                    .map(|value| (rustfs_rio::ChecksumType::CRC32, value))
            });

            let etag = object_part.e_tag.unwrap_or_default();
            let completed_part = CompletedPart::builder().part_number(part_plan.part_number).e_tag(etag);
            let completed_part = match part_checksum {
                Some((rustfs_rio::ChecksumType::CRC32, value)) => completed_part.checksum_crc32(value),
                Some((rustfs_rio::ChecksumType::CRC32C, value)) => completed_part.checksum_crc32_c(value),
                Some((rustfs_rio::ChecksumType::SHA1, value)) => completed_part.checksum_sha1(value),
                Some((rustfs_rio::ChecksumType::SHA256, value)) => completed_part.checksum_sha256(value),
                Some((rustfs_rio::ChecksumType::CRC64_NVME, value)) => completed_part.checksum_crc64_nvme(value),
                _ => completed_part,
            };
            uploaded_parts.push(completed_part.build());
        }

        if let Some(mut reader) = full_stream {
            // Range planning also trusts the recorded logical part boundaries.
            // A full decoded stream avoids repeating or skipping bytes when those
            // boundaries are stale, and its EOF must precede publication.
            let expected_size = object_info
                .get_actual_size()
                .map_err(|err| std::io::Error::other(err.to_string()))?;
            let mut remaining = [0_u8; 1];
            if offset != expected_size || reader.read(&mut remaining).await? != 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "compressed replication part lengths do not cover the complete source",
                ));
            }
            // Releasing the reader also releases the source read lock, before
            // CompleteMultipartUpload or replication status writes can run.
            drop(reader);
        }

        let actual_size = replication_multipart_complete_actual_size(&object_info.user_defined);

        let completed = cli
            .complete_multipart_upload(
                dst_bucket,
                object,
                upload_id,
                uploaded_parts,
                &replication_complete_multipart_options(
                    actual_size,
                    object_info.etag.clone().unwrap_or_default(),
                    object_info.mod_time,
                    &put_opts.internal,
                ),
            )
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))?;

        // Multipart decides the target version at initiate time and only reveals
        // it on completion, so this is where the identity contract is observable
        // for this path. A target can mirror PutObject version ids and still mint
        // its own here, which would leave multipart deletes and heals addressing
        // a version that never existed.
        audit_target_version_identity(&cli, &put_opts.internal.source_version_id, completed.version_id());

        Ok(completed.version_id().map(str::to_string))
    })
}

#[cfg(test)]
mod tests {
    use super::super::replication_filemeta_boundary::ReplicateTargetDecision;
    use super::super::replication_object_decision_boundary::ReplicationMultipartPlanError;

    fn arn_set<'a>(arns: &[&'a str]) -> HashSet<&'a str> {
        arns.iter().copied().collect()
    }

    fn owned_arn_set(arns: &[&str]) -> HashSet<String> {
        arns.iter().map(|arn| (*arn).to_owned()).collect()
    }

    #[test]
    fn a_target_neither_owed_nor_reached_is_gone() {
        let gone = gone_target_arns(&arn_set(&["old", "new"]), &arn_set(&["new"]), &owned_arn_set(&["new"]));
        assert_eq!(gone, owned_arn_set(&["old"]));
    }

    #[test]
    fn a_reached_or_still_owed_target_is_not_gone() {
        // "reached" is no longer configured, but this attempt delivered to it;
        // "paused" is still owed although this attempt did not drive it.
        let gone = gone_target_arns(
            &arn_set(&["old", "reached", "paused"]),
            &arn_set(&["reached"]),
            &owned_arn_set(&["paused"]),
        );
        assert_eq!(gone, owned_arn_set(&["old"]));
    }

    #[test]
    fn every_unreached_unconfigured_target_is_gone() {
        // An MRF replay reconstructs the version's state blank, so its only
        // known target is the one it was for.
        assert_eq!(
            gone_target_arns(&arn_set(&["old"]), &arn_set(&[]), &owned_arn_set(&[])),
            owned_arn_set(&["old"])
        );
    }

    fn state_with(statuses: &[(&str, ReplicationStatusType)]) -> ReplicationState {
        let mut state = ReplicationState::default();
        for (arn, status) in statuses {
            state.targets.insert((*arn).to_owned(), status.clone());
        }
        state.replication_status_internal = Some(
            statuses
                .iter()
                .map(|(arn, status)| format!("{arn}={};", status.as_str()))
                .collect(),
        );
        state
    }

    #[test]
    fn expected_pending_resync_stamps_normalizes_bare_and_internal_keys() {
        let mut state = ReplicationState::default();
        state.reset_statuses_map.insert("arn:a".to_string(), "old-a".to_string());
        state.reset_statuses_map.insert(
            format!(
                "{}{}arn:b",
                rustfs_utils::http::RUSTFS_INTERNAL_PREFIX,
                SUFFIX_REPLICATION_RESET_ARN_PREFIX
            ),
            "old-b".to_string(),
        );
        let resync_stamps = vec![
            ("arn:a".to_string(), "new-a".to_string()),
            ("arn:b".to_string(), "new-b".to_string()),
            ("arn:c".to_string(), "new-c".to_string()),
        ];
        assert_eq!(
            expected_pending_resync_stamps(&state, &resync_stamps),
            HashMap::from([
                ("arn:a".to_string(), Some("old-a".to_string())),
                ("arn:b".to_string(), Some("old-b".to_string())),
                ("arn:c".to_string(), None),
            ])
        );
    }

    #[test]
    fn dropping_gone_statuses_keeps_the_rest() {
        let mut state = state_with(&[
            ("old", ReplicationStatusType::Failed),
            ("new", ReplicationStatusType::Completed),
        ]);
        assert!(drop_deleted_target_statuses(&mut state, &owned_arn_set(&["old"])));
        assert_eq!(state.composite_replication_status(), ReplicationStatusType::Completed);
        assert!(!state.targets.contains_key("old"));
    }

    #[test]
    fn dropping_gone_statuses_never_leaves_none() {
        // A version written back with no replication status keeps its stale
        // status on disk, and a delete marker without one is removed.
        let mut state = state_with(&[("old", ReplicationStatusType::Failed)]);
        assert!(!drop_deleted_target_statuses(&mut state, &owned_arn_set(&["old"])));
        assert_eq!(state.composite_replication_status(), ReplicationStatusType::Failed);
        let mut blank = ReplicationState::default();
        assert!(!drop_deleted_target_statuses(&mut blank, &owned_arn_set(&["old"])));
    }

    fn rule_for(arn: &str, status: &str) -> PersistedReplicationRule {
        PersistedReplicationRule {
            delete_marker_replication: None,
            delete_replication: None,
            destination: PersistedReplicationDestination {
                bucket: arn.to_owned(),
                ..Default::default()
            },
            existing_object_replication: None,
            filter: None,
            id: Some(arn.to_owned()),
            prefix: Some(String::new()),
            priority: Some(1),
            source_selection_criteria: None,
            status: status.to_owned(),
        }
    }

    /// One rule decides what a version still owes a target, by what the
    /// operator did to that target's rule and definition: whether a stored
    /// status is kept (object version and delete marker) and whether a
    /// pending version purge is still owed or abandoned. The version is on
    /// the current target and failed on the old one.
    #[test]
    fn what_a_version_owes_a_target_follows_its_rule_and_definition() {
        // (configuration, the old target's rule status, old target defined, still owed)
        let cases = [
            ("rule enabled, target defined", Some("Enabled"), true, true),
            ("rule disabled, target defined", Some("Disabled"), true, true),
            ("rule disabled, target deleted", Some("Disabled"), false, false),
            ("rule removed, target defined", None, true, false),
            ("rule removed, target deleted", None, false, false),
        ];
        for (name, old_rule, old_defined, still_owed) in cases {
            let mut rules = vec![rule_for("arn:new", "Enabled")];
            rules.extend(old_rule.map(|status| rule_for("arn:old", status)));
            let config = PersistedReplicationConfiguration {
                role: String::new(),
                rules,
            };
            let mut defined = owned_arn_set(&["arn:new"]);
            if old_defined {
                defined.insert("arn:old".to_owned());
            }

            // A version purge pending on the old target is abandoned exactly
            // when the target is no longer owed.
            let owed = ReplicationTargetConfigBridge::owed_target_arns(&config, &defined);
            assert_eq!(owed.contains("arn:old"), still_owed, "{name}: owed");
            assert!(owed.contains("arn:new"), "{name}: the current target is always owed");

            // An object version or a delete marker: the attempt reached the
            // current target only.
            let gone = gone_target_arns(&arn_set(&["arn:old", "arn:new"]), &arn_set(&["arn:new"]), &owed);
            let mut state = state_with(&[
                ("arn:old", ReplicationStatusType::Failed),
                ("arn:new", ReplicationStatusType::Completed),
            ]);
            drop_deleted_target_statuses(&mut state, &gone);
            assert_eq!(state.targets.contains_key("arn:old"), still_owed, "{name}: stored status");
            let settled = if still_owed {
                ReplicationStatusType::Failed
            } else {
                ReplicationStatusType::Completed
            };
            assert_eq!(state.composite_replication_status(), settled, "{name}: composite status");
        }
    }

    /// The journal replay hands over the owed set it holds under its fence.
    /// Only the unreached targets outside it are dropped: a target this
    /// attempt reached stays even when the set no longer names it.
    #[tokio::test]
    async fn a_replay_decides_gone_targets_from_its_fenced_owed_set() {
        let previous = state_with(&[
            ("arn:old", ReplicationStatusType::Failed),
            ("arn:paused", ReplicationStatusType::Failed),
        ]);
        let result = |arn: &str, error: Option<&str>| ReplicatedTargetInfo {
            arn: arn.to_owned(),
            replication_status: ReplicationStatusType::Failed,
            error: error.map(str::to_owned),
            ..Default::default()
        };
        let rinfos = ReplicatedInfos {
            replication_timestamp: None,
            targets: vec![
                result("arn:reached", Some("target refused the delete")),
                result("arn:no-client", Some(TARGET_CLIENT_UNAVAILABLE_ERROR)),
            ],
        };
        let fenced_owed = owned_arn_set(&["arn:paused"]);

        let gone = deleted_target_arns("fenced-bucket", &previous, &rinfos, Some(&fenced_owed)).await;

        assert_eq!(gone, owned_arn_set(&["arn:old", "arn:no-client"]));
    }

    #[test]
    fn dropping_gone_target_results_counts_what_it_removed() {
        let result = |arn: &str| ReplicatedTargetInfo {
            arn: arn.to_owned(),
            replication_status: ReplicationStatusType::Failed,
            error: Some(TARGET_CLIENT_UNAVAILABLE_ERROR.to_owned()),
            ..Default::default()
        };
        let mut rinfos = ReplicatedInfos {
            replication_timestamp: None,
            targets: vec![result("old"), result("new")],
        };
        assert_eq!(drop_deleted_target_results(&mut rinfos, &owned_arn_set(&["old"])), 1);
        assert_eq!(rinfos.targets.len(), 1);
        assert_eq!(rinfos.targets[0].arn, "new");
        assert_eq!(rinfos.replication_status(), ReplicationStatusType::Failed);
    }

    #[test]
    fn guarded_data_purge_preserves_ledger_for_hidden_payload_versions() {
        let version = Uuid::from_u128(1);
        let arn = "arn:rustfs:replication:target";
        let mut metadata = HashMap::new();
        insert_str(
            &mut metadata,
            &format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{arn}"),
            "assigned-version".to_owned(),
        );
        let delete = DeletedObjectReplicationInfo {
            delete_object: super::super::replication_storage_boundary::ReplicationDeletedObject {
                version_id: Some(version),
                ..Default::default()
            },
            ..Default::default()
        };
        let source = ObjectInfo {
            version_id: Some(version),
            delete_marker: true,
            data_blocks: 1,
            etag: Some("source-etag".to_owned()),
            user_defined: Arc::new(metadata),
            ..Default::default()
        };
        let decision = replicate_decision_for_admitted_targets(&[arn.to_owned()]);
        let purge_source = scoped_version_purge_source(&delete, &source, &[], &decision)
            .expect("hidden payload keeps its exact replica identity");
        assert_eq!(purge_source.ledger[arn], "assigned-version");
        assert_eq!(purge_source.info.etag.as_deref(), Some("source-etag"));

        let marker = ObjectInfo {
            data_blocks: 0,
            ..source
        };
        assert!(scoped_version_purge_source(&delete, &marker, &[], &decision).is_none());
    }

    #[test]
    fn retention_retry_admission_requires_agreeing_aliases_for_the_exact_target() {
        let deadline = "2001-01-01T00:00:00Z";
        let fingerprint = [42_u8; 32];
        let upper_arn = "arn:target:A";
        let lower_arn = "arn:target:a";
        let suffix = format!("{SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX}{upper_arn}");
        let mut metadata = HashMap::from([(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), deadline.to_owned())]);
        insert_str(&mut metadata, &suffix, format!("{}|{deadline}", rustfs_utils::crypto::hex(fingerprint)));
        let mut source = ObjectInfo {
            user_defined: Arc::new(metadata),
            replication_status_internal: Some(format!("{upper_arn}=FAILED;{lower_arn}=FAILED;")),
            ..Default::default()
        };
        assert_eq!(
            recorded_retention_rejection(&source, upper_arn, &source.target_replication_status(upper_arn)),
            Some(fingerprint)
        );
        assert_eq!(
            recorded_retention_rejection(&source, lower_arn, &source.target_replication_status(lower_arn)),
            None
        );

        // A differently cased compatibility prefix still participates in comparison.
        Arc::make_mut(&mut source.user_defined).insert(
            format!("X-Minio-Internal-{suffix}"),
            format!("{}|{deadline}", rustfs_utils::crypto::hex([11_u8; 32])),
        );
        assert_eq!(
            recorded_retention_rejection(&source, upper_arn, &source.target_replication_status(upper_arn)),
            None
        );
    }

    #[test]
    fn expired_retention_requires_a_failed_target_with_current_deadline_and_bound_destination() {
        let deadline = "2001-01-01T00:00:00Z";
        let arn = "arn:target";
        let suffix = format!("{SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX}{arn}");
        let fingerprint = [42_u8; 32];
        let mut metadata = HashMap::from([(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), deadline.to_owned())]);
        insert_str(&mut metadata, &suffix, deadline.to_owned());
        let mut source = ObjectInfo {
            user_defined: Arc::new(metadata),
            replication_status_internal: Some(format!("{arn}=FAILED;")),
            ..Default::default()
        };
        assert_eq!(recorded_retention_rejection(&source, arn, &source.target_replication_status(arn)), None);

        insert_str(
            Arc::make_mut(&mut source.user_defined),
            &suffix,
            format!("{}|{deadline}", rustfs_utils::crypto::hex(fingerprint)),
        );
        assert_eq!(
            recorded_retention_rejection(&source, arn, &source.target_replication_status(arn)),
            Some(fingerprint)
        );
        source.replication_status_internal = Some(format!("{arn}=COMPLETED;"));
        assert_eq!(recorded_retention_rejection(&source, arn, &source.target_replication_status(arn)), None);

        source.replication_status_internal = Some(format!("{arn}=FAILED;"));
        Arc::make_mut(&mut source.user_defined)
            .insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), "2100-01-01T00:00:00Z".to_owned());
        assert_eq!(recorded_retention_rejection(&source, arn, &source.target_replication_status(arn)), None);
    }

    #[test]
    fn verify_single_part_replica_exempts_managed_sse_sources() {
        // A new encrypted write stores a keyed fingerprint; a target that
        // computes its own ETag answers with the MD5 of the plaintext it
        // received. Both are 32 hex characters, so without the exemption the
        // audit would fail every SSE-S3 / SSE-KMS replica (rustfs/backlog).
        let fingerprint = "00112233445566778899aabbccddeeff";
        let replica_md5 = "ffeeddccbbaa99887766554433221100";
        let response = RemotePutObjectResponse {
            version_id: None,
            etag: Some(replica_md5.to_string()),
        };
        for sse in ["AES256", "aws:kms"] {
            let object_info = ObjectInfo {
                bucket: "source".to_string(),
                name: "encrypted".to_string(),
                etag: Some(fingerprint.to_string()),
                user_defined: HashMap::from([("x-amz-server-side-encryption".to_string(), sse.to_string())]).into(),
                ..Default::default()
            };
            verify_single_part_replica(&object_info, &response, false)
                .unwrap_or_else(|err| panic!("{sse}: a managed-SSE source must not be audited against the replica MD5: {err}"));
        }
    }

    #[test]
    fn verify_single_part_replica_still_fails_plaintext_mismatch() {
        if !replica_etag_verification_enabled() {
            return;
        }
        let object_info = ObjectInfo {
            bucket: "source".to_string(),
            name: "plain".to_string(),
            etag: Some("00112233445566778899aabbccddeeff".to_string()),
            ..Default::default()
        };
        let mismatch = RemotePutObjectResponse {
            version_id: None,
            etag: Some("ffeeddccbbaa99887766554433221100".to_string()),
        };
        let err = verify_single_part_replica(&object_info, &mismatch, false)
            .expect_err("a plaintext source whose replica MD5 differs must fail the replication");
        assert_eq!(err.to_string(), REPLICA_ETAG_MISMATCH_ERROR);

        let matching = RemotePutObjectResponse {
            version_id: None,
            etag: object_info.etag.clone(),
        };
        verify_single_part_replica(&object_info, &matching, false).expect("matching plaintext MD5s pass the audit");
    }

    #[test]
    fn multipart_read_plan_preserves_legacy_plain_part_ranges() {
        const MIB: usize = 1024 * 1024;
        let object_info = ObjectInfo {
            etag: Some("0123456789abcdef0123456789abcdef".to_string()),
            size: 6 * 1024 * 1024,
            ..Default::default()
        };
        let mut offset = 0;
        for (part_number, stored_size, start, end) in [
            (1, 5 * MIB, 0, 5 * 1024 * 1024 - 1),
            (2, MIB, 5 * 1024 * 1024, 6 * 1024 * 1024 - 1),
        ] {
            let plan = multipart_replication_read_plan(
                &object_info,
                &ObjectOptions::default(),
                ReplicationMultipartPartInput {
                    offset,
                    part_number,
                    part_size: 0,
                },
                stored_size,
                part_number == 2,
            )
            .expect("legacy plain parts must use their stored sizes");
            assert_eq!(plan.part_number, i32::try_from(part_number).expect("part number fits"));
            assert_eq!(plan.part_size, i64::try_from(stored_size).expect("stored size fits"));
            let range = plan.range.expect("a nonempty part must read a range");
            assert!(!range.is_suffix_length);
            assert_eq!((range.start, range.end), (start, end));
            assert_eq!(plan.next_offset, end + 1);
            offset = plan.next_offset;
        }
        assert_eq!(offset, object_info.size);
    }

    #[test]
    fn multipart_read_plan_distinguishes_transformed_and_raw_sizes() {
        for metadata in [
            HashMap::from([("x-rustfs-internal-compression".to_string(), "klauspost/compress/s2".to_string())]),
            HashMap::from([("x-amz-server-side-encryption".to_string(), "AES256".to_string())]),
        ] {
            let object_info = ObjectInfo {
                user_defined: Arc::new(metadata),
                ..Default::default()
            };
            assert!(object_info.is_compressed() || object_info.is_encrypted());
            for raw in [false, true] {
                for actual_size in [-1, 0, 5] {
                    let result = multipart_replication_read_plan(
                        &object_info,
                        &ObjectOptions {
                            raw_data_movement_read: raw,
                            ..Default::default()
                        },
                        ReplicationMultipartPartInput {
                            offset: 7,
                            part_number: 2,
                            part_size: actual_size,
                        },
                        9,
                        true,
                    );
                    if !raw && actual_size <= 0 {
                        let err = result.expect_err("transformed reads cannot substitute physical bytes for unknown plaintext");
                        assert!(matches!(
                            err.get_ref().and_then(|err| err.downcast_ref::<ReplicationMultipartPlanError>()),
                            Some(ReplicationMultipartPlanError::InvalidPartSize { part_size })
                                if *part_size == actual_size
                        ));
                    } else {
                        let plan = result.expect("the selected representation has a known positive size");
                        let expected_size = if raw { 9 } else { 5 };
                        assert_eq!(plan.part_number, 2);
                        assert_eq!(plan.part_size, expected_size);
                        let range = plan.range.expect("a nonempty part must read a range");
                        assert_eq!((range.start, range.end), (7, 7 + expected_size - 1));
                        assert_eq!(plan.next_offset, 7 + expected_size);
                    }
                }
            }
        }
    }

    #[test]
    fn multipart_read_plan_retains_an_empty_last_part_without_advancing() {
        for offset in [5 * 1024 * 1024, i64::MAX] {
            for raw in [false, true] {
                let plan = multipart_replication_read_plan(
                    &ObjectInfo::default(),
                    &ObjectOptions {
                        raw_data_movement_read: raw,
                        ..Default::default()
                    },
                    ReplicationMultipartPartInput {
                        offset,
                        part_number: 2,
                        part_size: 0,
                    },
                    0,
                    true,
                )
                .expect("an empty final part needs no range read");
                assert_eq!(plan.part_number, 2);
                assert_eq!(plan.part_size, 0);
                assert!(plan.range.is_none());
                assert_eq!(plan.next_offset, offset);
            }
        }
    }

    #[test]
    fn multipart_read_plan_rejects_invalid_empty_parts_and_ranges() {
        for (offset, part_number, actual_size, stored_size, is_last) in [
            (0, 1, 0, 0, false),
            (0, 2, -1, 0, true),
            (0, 2, -1, 9, true),
            (-1, 2, 0, 0, true),
            (0, usize::try_from(i32::MAX).expect("i32 fits usize") + 1, 0, 0, true),
            (i64::MAX, 2, 1, 1, true),
            (i64::MAX, 2, 2, 2, true),
        ] {
            let err = multipart_replication_read_plan(
                &ObjectInfo::default(),
                &ObjectOptions::default(),
                ReplicationMultipartPartInput {
                    offset,
                    part_number,
                    part_size: actual_size,
                },
                stored_size,
                is_last,
            )
            .expect_err("invalid part metadata must not become a successful transport plan");
            assert!(
                err.kind() == std::io::ErrorKind::InvalidData
                    || err.get_ref().is_some_and(|err| { err.is::<ReplicationMultipartPlanError>() }),
                "the failure must preserve a typed metadata or planner error: {err}"
            );
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn multipart_read_plan_rejects_physical_size_overflow() {
        for raw in [false, true] {
            let err = multipart_replication_read_plan(
                &ObjectInfo::default(),
                &ObjectOptions {
                    raw_data_movement_read: raw,
                    ..Default::default()
                },
                ReplicationMultipartPartInput {
                    offset: 0,
                    part_number: 1,
                    part_size: 0,
                },
                usize::MAX,
                true,
            )
            .expect_err("a physical size outside the range API must be rejected before casting");
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
            assert_eq!(err.to_string(), "multipart replication stored part size exceeds i64");
        }
    }

    #[test]
    fn same_state_terminal_retry_uses_validate_only() {
        assert_eq!(replication_status_writeback_mode(false), ReplicationStatusWritebackMode::ValidateOnly);
        assert_eq!(replication_status_writeback_mode(true), ReplicationStatusWritebackMode::Update);
    }

    #[test]
    fn superseded_attempt_has_no_terminal_publication_side_effects() {
        assert!(ReplicationAttemptDisposition::Persisted.consumes_mrf_entry());
        assert!(!ReplicationAttemptDisposition::PersistedTargetNeedsRetry.consumes_mrf_entry());
        assert!(ReplicationAttemptDisposition::Superseded.consumes_mrf_entry());
        assert!(!ReplicationAttemptDisposition::Retry.consumes_mrf_entry());
        assert!(!ReplicationAttemptDisposition::LockBusy.consumes_mrf_entry());
        assert_eq!(
            replication_terminal_publication(true, false, ReplicationStatusType::Failed, true),
            ReplicationTerminalPublication::default()
        );
        assert_eq!(
            replication_terminal_publication(true, true, ReplicationStatusType::Completed, false),
            ReplicationTerminalPublication::default()
        );

        let current = replication_terminal_publication(false, false, ReplicationStatusType::Failed, true);
        assert!(current.emit_terminal_failure);
        assert!(current.emit_event);
        assert!(!current.update_transition_stats);
        assert!(current.update_same_state_failure_stats);

        assert_eq!(
            replication_terminal_publication(true, true, ReplicationStatusType::Failed, false),
            ReplicationTerminalPublication::default(),
            "a retryable status-persistence failure must not publish a terminal result"
        );
    }

    #[test]
    fn destination_kms_etag_requires_a_confirmed_source_marker_and_size() {
        let identity = ReplicaIdentity::Etag("plaintext-etag");
        let mut located = LocatedReplica {
            head: HeadObjectOutput::builder()
                .e_tag("kms-etag")
                .server_side_encryption(aws_sdk_s3::types::ServerSideEncryption::AwsKms)
                .content_length(42)
                .build(),
            version_id: Some("minted".to_string()),
            by: LocatedBy::SourceVersion { source_size: Some(42) },
        };
        assert!(located_replica_matches(Some(&identity), &located));
        located.by = LocatedBy::SourceVersion { source_size: Some(43) };
        assert!(!located_replica_matches(Some(&identity), &located));
        located.by = LocatedBy::Ledger { source_size: Some(42) };
        assert!(located_replica_matches(Some(&identity), &located));
        located.by = LocatedBy::CurrentVersion;
        assert!(!located_replica_matches(Some(&identity), &located));
    }

    #[test]
    fn recorded_replica_with_another_part_layout_matches_by_size() {
        // The source ETag is a single MD5, the replica was uploaded in parts.
        let identity = ReplicaIdentity::Etag("9a0364b9e99bb480dd25e1f0284c8555");
        let head = |etag: &str| HeadObjectOutput::builder().e_tag(etag).content_length(42).build();
        let mut located = LocatedReplica {
            head: head("00112233445566778899aabbccddeeff-2"),
            version_id: Some("minted".to_string()),
            by: LocatedBy::Ledger { source_size: Some(42) },
        };
        assert!(located_replica_matches(Some(&identity), &located));
        located.by = LocatedBy::Ledger { source_size: Some(43) };
        assert!(!located_replica_matches(Some(&identity), &located), "another size is another object");
        located.by = LocatedBy::Ledger { source_size: None };
        assert!(!located_replica_matches(Some(&identity), &located), "no size to compare");
        for by in [
            LocatedBy::ContentIdentity,
            LocatedBy::AmbiguousContent,
            LocatedBy::CurrentVersion,
        ] {
            located.by = by;
            assert!(!located_replica_matches(Some(&identity), &located), "{by:?} carries no recorded id");
        }
        // Two plain MD5 ETags that differ prove different bytes, recorded or not.
        located = LocatedReplica {
            head: head("00112233445566778899aabbccddeeff"),
            version_id: Some("minted".to_string()),
            by: LocatedBy::Ledger { source_size: Some(42) },
        };
        assert!(!located_replica_matches(Some(&identity), &located));
    }

    #[test]
    fn persisted_offline_and_ambiguous_targets_retain_mrf_entry() {
        assert!(!ReplicationAttemptDisposition::PersistedTargetNeedsRetry.consumes_mrf_entry());

        let base_failed = ReplicatedTargetInfo {
            arn: "arn:target".to_string(),
            replication_status: ReplicationStatusType::Failed,
            ..Default::default()
        };
        let mut offline_skipped = base_failed.clone();
        offline_skipped.error = Some(TARGET_OFFLINE_ERROR.to_string());
        assert!(target_requires_mrf_retry(&offline_skipped));

        let mut ambiguous = base_failed.clone();
        ambiguous.error = Some(REPLICA_ORIGIN_INDETERMINATE.to_owned());
        assert!(target_requires_mrf_retry(&ambiguous));

        let mut transport_failed = base_failed.clone();
        transport_failed.error = Some("dispatch failure: tcp connect error: connection refused".to_string());
        assert!(target_requires_mrf_retry(&transport_failed));

        let mut access_denied = base_failed.clone();
        access_denied.error = Some("AccessDenied: forbidden".to_string());
        assert!(!target_requires_mrf_retry(&access_denied));

        let mut client_missing = base_failed;
        client_missing.error = Some(TARGET_CLIENT_UNAVAILABLE_ERROR.to_string());
        assert!(!target_requires_mrf_retry(&client_missing));

        let completed = ReplicatedTargetInfo {
            arn: "arn:target".to_string(),
            replication_status: ReplicationStatusType::Completed,
            error: Some(TARGET_OFFLINE_ERROR.to_string()),
            ..Default::default()
        };
        assert!(!target_requires_mrf_retry(&completed));
        assert!(!target_requires_mrf_retry(&ReplicatedTargetInfo::default()));
    }

    #[test]
    fn versioned_replication_lock_keys_are_distinct_per_version_id() {
        let v1 = Uuid::new_v4();
        let v2 = Uuid::new_v4();
        assert_ne!(v1, v2);

        let key_v1 = replication_lock_key("prefix/object.bin", Some(v1));
        let key_v2 = replication_lock_key("prefix/object.bin", Some(v2));
        assert_ne!(key_v1, key_v2, "distinct object versions must not share a replication lock key");
        assert_eq!(key_v1, format!("/[replicate]/prefix/object.bin/{v1}"));
        assert_eq!(key_v2, format!("/[replicate]/prefix/object.bin/{v2}"));
        assert_eq!(replication_lock_key("prefix/object.bin", None), "/[replicate]/prefix/object.bin");
        assert_eq!(
            replication_lock_key("prefix/object.bin", Some(Uuid::nil())),
            "/[replicate]/prefix/object.bin"
        );
    }

    #[test]
    fn invalid_generation_retries_before_remote_replication() {
        let mut preserved_state = ReplicationState::default();
        preserved_state
            .targets
            .insert("arn:target".to_string(), ReplicationStatusType::Pending);
        let invalid = ReplicateObjectInfo {
            replication_generation: ReplicationGenerationSnapshot {
                invalid: true,
                ..Default::default()
            },
            replication_state: Some(preserved_state.clone()),
            ..Default::default()
        };

        assert_eq!(
            replication_attempt_preflight(&invalid),
            Some((preserved_state, ReplicationAttemptDisposition::Retry))
        );
        assert!(replication_attempt_preflight(&ReplicateObjectInfo::default()).is_none());
    }

    #[tokio::test]
    async fn terminal_writeback_carries_replication_lock_loss_fence() {
        let lock = rustfs_lock::NamespaceLock::new(
            "replication-status-writeback-fence".to_string(),
            Arc::new(rustfs_lock::LocalClient::new()),
        );
        let guard = lock
            .get_write_lock(
                rustfs_lock::ObjectKey::new("bucket", "/[replicate]/object"),
                "worker-a",
                std::time::Duration::from_secs(2),
            )
            .await
            .expect("replication lock should be acquired");
        let signal = guard
            .lock_lost_signal()
            .expect("distributed guard must expose its loss signal");
        let forced_lost = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _test_fence = NamespaceLockSignalTestFence::install_with_loss_handle(&signal, Arc::clone(&forced_lost));

        // Build the writeback after remote work has acquired the guard, then
        // lose the lease before storage reaches its commit fence.
        let opts = replication_status_writeback_options(
            &ReplicateObjectInfo::default(),
            &guard,
            ReplicationStatusWriteback::default(),
            ReplicationStatusWritebackMode::ValidateOnly,
        );
        forced_lost.store(true, std::sync::atomic::Ordering::Release);

        assert!(
            opts.namespace_lock_fence
                .as_ref()
                .is_some_and(NamespaceLockFence::is_lock_lost),
            "terminal CAS must observe a replication lease lost after remote I/O"
        );
        assert!(!ReplicationAttemptDisposition::Retry.consumes_mrf_entry());
        assert_eq!(
            replication_terminal_publication(true, true, ReplicationStatusType::Failed, false),
            ReplicationTerminalPublication::default(),
            "a fenced writeback retry must not publish terminal events or statistics"
        );
    }

    /// A delete writeback stores the state that the attempt read and merged
    /// under the replication lock, so storage's commit is fenced by that lock:
    /// a lease lost while the commit waits for its own write locks must not let
    /// it overwrite what a newer attempt has recorded since.
    #[tokio::test]
    async fn delete_writeback_carries_replication_lock_loss_fence() {
        let lock = rustfs_lock::NamespaceLock::new(
            "replication-delete-writeback-fence".to_string(),
            Arc::new(rustfs_lock::LocalClient::new()),
        );
        let guard = lock
            .get_write_lock(
                rustfs_lock::ObjectKey::new("bucket", "/[replicate]/marker"),
                "worker-a",
                std::time::Duration::from_secs(2),
            )
            .await
            .expect("replication lock should be acquired");
        let signal = guard
            .lock_lost_signal()
            .expect("distributed guard must expose its loss signal");
        let forced_lost = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _test_fence = NamespaceLockSignalTestFence::install_with_loss_handle(&signal, Arc::clone(&forced_lost));

        let dobj = DeletedObjectReplicationInfo {
            bucket: "bucket".to_string(),
            delete_object: ReplicationDeletedObject {
                object_name: "marker".to_string(),
                delete_marker: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let opts = delete_state_options(&dobj, Some(Uuid::new_v4()), ReplicationState::default(), None, Some(&guard)).await;
        assert!(
            opts.namespace_lock_fence.as_ref().is_some_and(|fence| !fence.is_lock_lost()),
            "the writeback must carry the replication lock"
        );
        forced_lost.store(true, std::sync::atomic::Ordering::Release);
        assert!(
            opts.namespace_lock_fence
                .as_ref()
                .is_some_and(NamespaceLockFence::is_lock_lost),
            "storage must see a replication lease lost before its commit"
        );
    }

    #[tokio::test]
    async fn terminal_writeback_persists_resync_stamp_that_ends_existing_object_resync() {
        let lock = rustfs_lock::NamespaceLock::new(
            "replication-status-writeback-resync-stamp".to_string(),
            Arc::new(rustfs_lock::LocalClient::new()),
        );
        let guard = lock
            .get_write_lock(
                rustfs_lock::ObjectKey::new("bucket", "/[replicate]/object"),
                "worker-a",
                std::time::Duration::from_secs(2),
            )
            .await
            .expect("replication lock should be acquired");
        let arn = "arn:rustfs:replication::target:bucket";
        let reset_before = OffsetDateTime::now_utc();
        let mut rinfo = ReplicatedTargetInfo {
            arn: arn.to_string(),
            replication_status: ReplicationStatusType::Completed,
            ..Default::default()
        };
        apply_replication_resync_timestamp(&mut rinfo, "reset-1");
        let resync_decision = |user_defined: &HashMap<String, String>, reset_id: &str| {
            super::super::replication_object_decision_boundary::resync_target_for_object(
                &super::super::replication_object_decision_boundary::ReplicationResyncTargetObject {
                    mod_time: Some(reset_before - time::Duration::hours(1)),
                    user_defined,
                },
                arn,
                reset_id,
                Some(reset_before),
                ReplicationStatusType::Completed,
            )
            .replicate
        };
        let persisted = |resync_stamps: &[(String, String)]| {
            replication_status_writeback_options(
                &ReplicateObjectInfo::default(),
                &guard,
                ReplicationStatusWriteback {
                    resync_stamps,
                    ..Default::default()
                },
                ReplicationStatusWritebackMode::Update,
            )
            .eval_metadata
            .expect("writeback always carries evaluated metadata")
        };

        let unstamped = persisted(&[]);
        assert!(
            resync_decision(&unstamped, "reset-1"),
            "an object older than the reset date stays admitted until it carries the stamp"
        );

        let stamped = persisted(&[(rinfo.arn.clone(), rinfo.resync_timestamp.clone())]);
        let suffix = format!("{SUFFIX_REPLICATION_RESET_ARN_PREFIX}{arn}");
        for prefix in [
            rustfs_utils::http::RUSTFS_INTERNAL_PREFIX,
            rustfs_utils::http::MINIO_INTERNAL_PREFIX,
        ] {
            assert_eq!(stamped.get(&format!("{prefix}{suffix}")), Some(&rinfo.resync_timestamp));
        }
        assert!(
            !resync_decision(&stamped, "reset-1"),
            "the persisted stamp must end the resync for the same reset id"
        );
        assert!(resync_decision(&stamped, "reset-2"), "a new reset id must admit the object again");
    }

    #[test]
    fn resync_recount_requires_completion_stamp_for_this_target_and_run() {
        let opts = ResyncOpts {
            arn: "arn:replication::destination".to_string(),
            resync_id: "run".to_string(),
            ..Default::default()
        };
        let mut roi = ReplicateObjectInfo::default();
        roi.existing_obj_resync.targets.entry(opts.arn.clone()).or_default();
        roi.target_statuses.insert(opts.arn.clone(), ReplicationStatusType::Completed);

        let mut metadata = HashMap::new();
        let suffix = format!("{SUFFIX_REPLICATION_RESET_ARN_PREFIX}{}", opts.arn);
        for stamp in ["2026-12-03T00:00:00Z;previous", "invalid-time;run"] {
            insert_str(&mut metadata, &suffix, stamp.to_string());
            let object = ObjectInfo {
                user_defined: Arc::new(metadata.clone()),
                ..Default::default()
            };
            assert!(!resync_version_has_completion_stamp(&roi, &object, &opts, &suffix));
        }
        insert_str(&mut metadata, &suffix, "2026-12-03T00:00:00Z;run".to_string());
        let object = ObjectInfo {
            user_defined: Arc::new(metadata),
            ..Default::default()
        };
        assert!(resync_version_has_completion_stamp(&roi, &object, &opts, &suffix));
        roi.target_statuses
            .insert(opts.arn.clone(), ReplicationStatusType::CompletedLegacy);
        assert!(resync_version_has_completion_stamp(&roi, &object, &opts, &suffix));

        roi.target_statuses.insert(opts.arn.clone(), ReplicationStatusType::Failed);
        assert!(!resync_version_has_completion_stamp(&roi, &object, &opts, &suffix));
        roi.target_statuses.insert(opts.arn.clone(), ReplicationStatusType::Completed);
        roi.existing_obj_resync.targets.clear();
        assert!(!resync_version_has_completion_stamp(&roi, &object, &opts, &suffix));
    }

    #[test]
    fn unavailable_object_target_is_persisted_as_failed() {
        let arn = "arn:object-target";
        let roi = ReplicateObjectInfo {
            actual_size: 42,
            op_type: ReplicationType::Object,
            replication_status_internal: Some(format!("{arn}=PENDING;")),
            ..Default::default()
        };

        let target_info = unavailable_object_target_info(&roi, arn);
        let merged = get_replication_state(
            &ReplicatedInfos {
                replication_timestamp: Some(OffsetDateTime::now_utc()),
                targets: vec![target_info.clone()],
            },
            &ReplicationState::default(),
            None,
        );

        assert_eq!(target_info.replication_status, ReplicationStatusType::Failed);
        assert_eq!(target_info.prev_replication_status, ReplicationStatusType::Pending);
        assert_eq!(target_info.replication_action, ReplicationAction::All);
        assert_eq!(target_info.error.as_deref(), Some(TARGET_CLIENT_UNAVAILABLE_ERROR));
        assert_eq!(merged.targets.get(arn), Some(&ReplicationStatusType::Failed));
    }

    #[test]
    fn unavailable_delete_target_is_failed_without_overwriting_completed_state() {
        let arn = "arn:delete-target";
        let mut previous_state = ReplicationState::default();
        previous_state.targets.insert(arn.to_string(), ReplicationStatusType::Pending);
        let mut dobj = DeletedObjectReplicationInfo {
            delete_object: ReplicationDeletedObject {
                delete_marker: true,
                replication_state: Some(previous_state),
                ..Default::default()
            },
            op_type: ReplicationType::Delete,
            ..Default::default()
        };

        let failed = unavailable_delete_target_info(&dobj, arn);
        assert_eq!(failed.replication_status, ReplicationStatusType::Failed);
        assert_eq!(failed.prev_replication_status, ReplicationStatusType::Pending);
        assert_eq!(failed.error.as_deref(), Some(TARGET_CLIENT_UNAVAILABLE_ERROR));

        dobj.delete_object
            .replication_state
            .as_mut()
            .expect("previous state should exist")
            .targets
            .insert(arn.to_string(), ReplicationStatusType::Completed);
        let completed = unavailable_delete_target_info(&dobj, arn);
        assert_eq!(completed.replication_status, ReplicationStatusType::Completed);
        assert!(completed.error.is_none());
    }

    #[test]
    fn unavailable_version_purge_target_is_persisted_as_failed() {
        let arn = "arn:purge-target";
        let mut previous_state = ReplicationState::default();
        previous_state
            .purge_targets
            .insert(arn.to_string(), VersionPurgeStatusType::Pending);
        let dobj = DeletedObjectReplicationInfo {
            delete_object: ReplicationDeletedObject {
                version_id: Some(Uuid::new_v4()),
                replication_state: Some(previous_state),
                ..Default::default()
            },
            op_type: ReplicationType::Delete,
            ..Default::default()
        };

        let target_info = unavailable_delete_target_info(&dobj, arn);

        assert_eq!(target_info.version_purge_status, VersionPurgeStatusType::Failed);
        assert_eq!(target_info.error.as_deref(), Some(TARGET_CLIENT_UNAVAILABLE_ERROR));
    }

    fn resync_target_state(resync_id: &str, status: ResyncStatusType, replicated_count: i64) -> TargetReplicationResyncStatus {
        TargetReplicationResyncStatus {
            resync_id: resync_id.to_string(),
            resync_status: status,
            replicated_count,
            ..Default::default()
        }
    }

    /// Periodic-saver merge: fresher local progress overlays the same run,
    /// but a terminal state persisted by another node must stick, a newer
    /// admission elsewhere is kept, and locally-known targets are added.
    #[test]
    fn merge_local_resync_keeps_peer_terminal_and_newer_states() {
        let mut persisted = BucketReplicationResyncStatus::new();
        persisted.targets_map.insert(
            "arn:same-run".to_string(),
            resync_target_state("run-1", ResyncStatusType::ResyncStarted, 1),
        );
        persisted.targets_map.insert(
            "arn:canceled".to_string(),
            resync_target_state("run-1", ResyncStatusType::ResyncCanceled, 0),
        );
        persisted.targets_map.insert(
            "arn:new-run".to_string(),
            resync_target_state("run-2", ResyncStatusType::ResyncPending, 0),
        );

        let mut local = BucketReplicationResyncStatus::new();
        local.targets_map.insert(
            "arn:same-run".to_string(),
            resync_target_state("run-1", ResyncStatusType::ResyncStarted, 9),
        );
        local.targets_map.insert(
            "arn:canceled".to_string(),
            resync_target_state("run-1", ResyncStatusType::ResyncPending, 0),
        );
        local.targets_map.insert(
            "arn:new-run".to_string(),
            resync_target_state("run-1", ResyncStatusType::ResyncStarted, 3),
        );
        local.targets_map.insert(
            "arn:local-only".to_string(),
            resync_target_state("run-1", ResyncStatusType::ResyncPending, 0),
        );
        local.last_update = Some(OffsetDateTime::now_utc());

        assert!(merge_local_resync_into_persisted(&mut persisted, &local));
        assert_eq!(persisted.targets_map["arn:same-run"].replicated_count, 9, "fresher local progress wins");
        assert_eq!(
            persisted.targets_map["arn:canceled"].resync_status,
            ResyncStatusType::ResyncCanceled,
            "peer terminal state must stick"
        );
        assert_eq!(
            persisted.targets_map["arn:new-run"].resync_id, "run-2",
            "newer admission elsewhere is kept"
        );
        assert!(persisted.targets_map.contains_key("arn:local-only"));
        assert_eq!(persisted.last_update, local.last_update);
    }

    /// A terminal local state for the same run (completion/failure recorded by
    /// this node) still overlays a non-terminal persisted state.
    #[test]
    fn merge_local_resync_reports_no_change_when_maps_agree() {
        let mut persisted = BucketReplicationResyncStatus::new();
        persisted
            .targets_map
            .insert("arn:same".to_string(), resync_target_state("run-1", ResyncStatusType::ResyncStarted, 5));
        let local = persisted.clone();
        assert!(!merge_local_resync_into_persisted(&mut persisted, &local));

        let mut local = local.clone();
        local
            .targets_map
            .insert("arn:same".to_string(), resync_target_state("run-1", ResyncStatusType::ResyncCompleted, 5));
        assert!(merge_local_resync_into_persisted(&mut persisted, &local));
        assert_eq!(persisted.targets_map["arn:same"].resync_status, ResyncStatusType::ResyncCompleted);
    }

    use super::super::replication_storage_boundary::ReplicationObjectStore;
    use super::super::replication_target_boundary::{
        BucketTarget, BucketTargets, TargetCapabilities, replication_put_object_options,
    };
    use super::*;
    use rustfs_gateway_types::dto::Status;
    use rustfs_gateway_types::persistence::PersistedVersioningConfiguration as VersioningConfiguration;
    use rustfs_gateway_types::persistence::{
        PersistedOptionalReplicationStatus, PersistedReplicationDestination, PersistedReplicationRule, PersistedReplicationStatus,
    };
    use std::collections::HashMap;
    use time::OffsetDateTime;
    use uuid::Uuid;

    /// Only a site-replication peer is told the source object's KMS key
    /// name; an operator-configured target gets the `aws:kms` intent alone.
    #[test]
    fn replica_write_names_the_kms_key_for_site_replication_peers_only() {
        use rustfs_utils::http::{AMZ_SERVER_SIDE_ENCRYPTION, AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID};

        let object_info = ObjectInfo {
            user_defined: HashMap::from([
                (AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "aws:kms".to_string()),
                (AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID.to_string(), "finance-key".to_string()),
            ])
            .into(),
            ..Default::default()
        };

        let mut operator_target = test_target_client("http://127.0.0.1:1".to_string());
        let (options, _) =
            replication_put_object_options_for_target(&operator_target, &object_info, false).expect("put options must build");
        assert_eq!(options.user_metadata.get(AMZ_SERVER_SIDE_ENCRYPTION), Some(&"aws:kms".to_string()));
        assert!(!options.user_metadata.contains_key(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID));

        Arc::get_mut(&mut operator_target)
            .expect("test target is uniquely owned")
            .site_peer_deployment_id = "peer-deployment".to_string();
        let site_peer = operator_target;
        let (options, _) =
            replication_put_object_options_for_target(&site_peer, &object_info, false).expect("put options must build");
        assert_eq!(options.user_metadata.get(AMZ_SERVER_SIDE_ENCRYPTION), Some(&"aws:kms".to_string()));
        assert_eq!(
            options.user_metadata.get(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID),
            Some(&"finance-key".to_string())
        );
    }

    fn test_target_client(endpoint: String) -> Arc<TargetClient> {
        let config = aws_sdk_s3::Config::builder()
            .endpoint_url(endpoint.clone())
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_s3::config::SharedCredentialsProvider::new(
                aws_credential_types::Credentials::new("access", "secret", None, None, "test"),
            ))
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .build();

        Arc::new(TargetClient {
            source_bucket: "source".to_owned(),
            capabilities: TargetCapabilities::without_default_retention(),
            upload_slots: None,
            endpoint,
            credentials: None,
            bucket: "target-bucket".to_string(),
            storage_class: String::new(),
            disable_proxy: false,
            arn: format!("arn:rustfs:replication:us-east-1:target:{}", Uuid::new_v4()),
            reset_id: String::new(),
            site_peer_deployment_id: String::new(),
            secure: false,
            health_check_duration: std::time::Duration::from_secs(5),
            replicate_sync: false,
            client: Arc::new(aws_sdk_s3::Client::from_conf(config)),
            timeouts: Default::default(),
        })
    }

    fn spawn_head_status_server(status: u16) -> (String, std::thread::JoinHandle<()>) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("test HTTP listener should bind");
        let endpoint = format!("http://{}", listener.local_addr().expect("test HTTP listener should have an address"));
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("test HTTP client should connect");
            let mut request = [0_u8; 8192];
            let bytes_read = stream.read(&mut request).expect("test HTTP request should be read");
            assert!(bytes_read > 0, "test HTTP request should not be empty");
            assert!(request[..bytes_read].starts_with(b"HEAD "), "replication comparison must use HEAD");
            write!(stream, "HTTP/1.1 {status} Test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .expect("test HTTP response should be written");
        });
        (endpoint, handle)
    }

    #[tokio::test]
    async fn replica_metadata_missing_target_stops_before_full_put() {
        let (endpoint, server) = spawn_head_status_server(404);
        let target = test_target_client(endpoint);
        let roi = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(Uuid::new_v4()),
            op_type: ReplicationType::Metadata,
            // Normal metadata writes replace REPLICA with per-target PENDING
            // before constructing the worker request.
            replication_status: ReplicationStatusType::Pending,
            ..Default::default()
        };
        let object_info = ObjectInfo {
            bucket: roi.bucket.clone(),
            name: roi.name.clone(),
            version_id: roi.version_id,
            etag: Some("source-etag".to_string()),
            user_defined: Arc::new(HashMap::from([(
                metadata_keys::REPLICATION_STATUS.to_string(),
                ReplicationStatusType::Replica.as_str().to_string(),
            )])),
            ..Default::default()
        };
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_replicate_all_action(
            ReplicateAllActionContext {
                write: ReplicaWrite::Replay,
                siblings: &NoSiblingLedger,
                roi: &roi,
                tgt_client: &target,
                bucket: &roi.bucket,
                object: &roi.name,
                start_time: OffsetDateTime::now_utc(),
                ssec_audit_required: false,
            },
            object_info,
            &mut rinfo,
        )
        .await;

        assert!(action.is_none(), "missing replica metadata targets must not reach the payload PUT path");
        assert_eq!(rinfo.replication_status, ReplicationStatusType::Failed);
        assert_eq!(
            rinfo.error.as_deref(),
            Some("replica metadata target does not contain this object version")
        );
        server.join().expect("test HTTP server should finish");
    }

    #[tokio::test]
    async fn source_metadata_missing_target_rebuilds_object() {
        let (endpoint, server) = spawn_head_status_server(404);
        let target = test_target_client(endpoint);
        let roi = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(Uuid::new_v4()),
            op_type: ReplicationType::Metadata,
            replication_status: ReplicationStatusType::Pending,
            ..Default::default()
        };
        let object_info = ObjectInfo {
            bucket: roi.bucket.clone(),
            name: roi.name.clone(),
            version_id: roi.version_id,
            etag: Some("source-etag".to_string()),
            ..Default::default()
        };
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_replicate_all_action(
            ReplicateAllActionContext {
                write: ReplicaWrite::Replay,
                siblings: &NoSiblingLedger,
                roi: &roi,
                tgt_client: &target,
                bucket: &roi.bucket,
                object: &roi.name,
                start_time: OffsetDateTime::now_utc(),
                ssec_audit_required: false,
            },
            object_info,
            &mut rinfo,
        )
        .await;

        assert!(matches!(action, Some((ReplicationAction::All, _))));
        assert!(rinfo.error.is_none());
        server.join().expect("test HTTP server should finish");
    }

    async fn register_test_target(target: &Arc<TargetClient>) {
        ReplicationTargetStore::register_test_target(target).await;
    }

    const DRIFTED_ASSIGNED_VERSION_ID: &str = "001788697733811332140-fR6j6uXKV-";
    const DRIFTED_ETAG: &str = "9a0364b9e99bb480dd25e1f0284c8555";

    /// The Wasabi shape (rustfs/backlog#2340): a version-addressed HEAD with
    /// the source uuid answers 404 (not the AWS 400), ListObjectVersions shows
    /// the id the target minted, and a HEAD by that id succeeds. Serves exactly
    /// `requests` connections and returns the request lines it saw.
    fn spawn_drifted_target_server(requests: usize) -> (String, std::thread::JoinHandle<Vec<String>>) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("test HTTP listener should bind");
        let endpoint = format!("http://{}", listener.local_addr().expect("test HTTP listener should have an address"));
        let handle = std::thread::spawn(move || {
            let mut seen = Vec::new();
            for _ in 0..requests {
                let (mut stream, _) = listener.accept().expect("test HTTP client should connect");
                let mut request = [0_u8; 8192];
                let bytes_read = stream.read(&mut request).expect("test HTTP request should be read");
                let text = String::from_utf8_lossy(&request[..bytes_read]).to_string();
                let request_line = text.lines().next().unwrap_or_default().to_string();
                let response = if request_line.starts_with("HEAD ") {
                    if request_line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                        format!(
                            "HTTP/1.1 200 OK\r\nETag: \"{DRIFTED_ETAG}\"\r\nContent-Length: 4\r\nLast-Modified: Sun, 06 Sep 2026 10:00:00 GMT\r\nConnection: close\r\n\r\n"
                        )
                    } else {
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                    }
                } else if request_line.starts_with("GET ") && request_line.contains("versions") {
                    let body = format!(
                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>target-bucket</Name><Prefix>object</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><Version><Key>object</Key><VersionId>{DRIFTED_ASSIGNED_VERSION_ID}</VersionId><IsLatest>true</IsLatest><LastModified>2026-09-06T10:00:00.000Z</LastModified><ETag>&quot;{DRIFTED_ETAG}&quot;</ETag><Size>4</Size><StorageClass>STANDARD</StorageClass></Version></ListVersionsResult>"
                    );
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                } else {
                    "HTTP/1.1 500 Unexpected\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                };
                stream
                    .write_all(response.as_bytes())
                    .expect("test HTTP response should be written");
                seen.push(request_line);
            }
            seen
        });
        (endpoint, handle)
    }

    fn drifted_roi_and_object() -> (ReplicateObjectInfo, ObjectInfo) {
        let roi = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(Uuid::new_v4()),
            op_type: ReplicationType::Heal,
            replication_status: ReplicationStatusType::Pending,
            etag: Some(DRIFTED_ETAG.to_string()),
            size: 4,
            ..Default::default()
        };
        let object_info = ObjectInfo {
            bucket: roi.bucket.clone(),
            name: roi.name.clone(),
            version_id: roi.version_id,
            etag: Some(DRIFTED_ETAG.to_string()),
            size: 4,
            ..Default::default()
        };
        (roi, object_info)
    }

    #[tokio::test]
    async fn heal_redrive_locates_replica_by_etag_on_target_that_mints_own_version_ids() {
        let (endpoint, server) = spawn_drifted_target_server(3);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, object_info) = drifted_roi_and_object();
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_replicate_all_action(
            ReplicateAllActionContext {
                write: ReplicaWrite::Replay,
                siblings: &NoSiblingLedger,
                roi: &roi,
                tgt_client: &target,
                bucket: &roi.bucket,
                object: &roi.name,
                start_time: OffsetDateTime::now_utc(),
                ssec_audit_required: false,
            },
            object_info,
            &mut rinfo,
        )
        .await;

        assert!(
            matches!(action, Some((ReplicationAction::None, _))),
            "a replica located by content identity must not be re-driven: {action:?}"
        );
        assert!(rinfo.error.is_none(), "{:?}", rinfo.error);
        assert_eq!(
            rinfo.target_version_id.as_deref(),
            Some(DRIFTED_ASSIGNED_VERSION_ID),
            "a replica located by content identity must be recorded in the target-version ledger"
        );
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 3, "HEAD by source id, ListObjectVersions, HEAD by assigned id: {seen:?}");
        assert!(seen[0].starts_with("HEAD ") && seen[0].contains(&roi.version_id.unwrap().to_string()));
        assert!(seen[1].starts_with("GET ") && seen[1].contains("prefix=object"), "{}", seen[1]);
        assert!(seen[2].starts_with("HEAD ") && seen[2].contains(DRIFTED_ASSIGNED_VERSION_ID));
    }

    #[tokio::test]
    async fn head_not_found_still_replicates_when_identity_contract_is_unknown() {
        // Same 404, but the target never revealed whether it adopts version
        // ids: a 404 keeps meaning "replica missing" (adopting targets, e.g.
        // RustFS/MinIO peers, must not skip a genuinely missing version).
        let (endpoint, server) = spawn_head_status_server(404);
        let target = test_target_client(endpoint);
        let (roi, object_info) = drifted_roi_and_object();
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_replicate_all_action(
            ReplicateAllActionContext {
                write: ReplicaWrite::Replay,
                siblings: &NoSiblingLedger,
                roi: &roi,
                tgt_client: &target,
                bucket: &roi.bucket,
                object: &roi.name,
                start_time: OffsetDateTime::now_utc(),
                ssec_audit_required: false,
            },
            object_info,
            &mut rinfo,
        )
        .await;

        assert!(matches!(action, Some((ReplicationAction::All, _))));
        server.join().expect("test HTTP server should finish");
    }

    #[tokio::test]
    async fn resync_recount_leaves_missing_stamped_version_failed() {
        let (endpoint, server) = spawn_scripted_target_server(1, |_| empty_response("404 Not Found"));
        let target = test_target_client(endpoint);
        let (mut roi, mut object) = drifted_roi_and_object();
        let opts = ResyncOpts {
            arn: target.arn.clone(),
            resync_id: "run".to_string(),
            ..Default::default()
        };
        roi.existing_obj_resync.targets.entry(opts.arn.clone()).or_default();
        roi.target_statuses.insert(opts.arn.clone(), ReplicationStatusType::Completed);
        let suffix = format!("{SUFFIX_REPLICATION_RESET_ARN_PREFIX}{}", opts.arn);
        insert_str(Arc::make_mut(&mut object.user_defined), &suffix, "2026-12-03T00:00:00Z;run".to_string());
        assert!(resync_version_has_completion_stamp(&roi, &object, &opts, &suffix));
        assert!(!roi.existing_obj_resync.must_resync_target(&opts.arn));

        let version_id = roi.version_id.expect("test source has a version ID").to_string();
        let head_result = head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, Some(version_id.clone())).await;
        let mut stats = TargetReplicationResyncStatus::default();
        let (size, err) = verify_resync_head_result(head_result, &roi, Some(&object), &mut stats, &target).await;

        assert!(err.is_some());
        assert_eq!((size, stats.replicated_count, stats.failed_count), (0, 0, 1));
        let requests = server.join().expect("test HTTP server should finish");
        assert!(requests[0].starts_with("HEAD "));
        assert!(requests[0].contains(&format!("versionId={version_id}")));
    }

    #[tokio::test]
    async fn resync_verification_counts_drifted_replica_as_replicated() {
        let (endpoint, server) = spawn_drifted_target_server(3);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, _) = drifted_roi_and_object();
        let mut st = TargetReplicationResyncStatus::default();

        let head_result =
            head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, roi.version_id.map(|v| v.to_string())).await;
        let (size, err) = verify_resync_head_result(head_result, &roi, None, &mut st, &target).await;

        assert!(err.is_none(), "{err:?}");
        assert_eq!((size, st.replicated_count, st.failed_count), (4, 1, 0));
        server.join().expect("test HTTP server should finish");
    }

    /// What a target that computes its own ETag (AWS S3) reports for the
    /// replica of an encrypted source: the MD5 of the plaintext it received,
    /// never the source's encrypted-ETag fingerprint ([`DRIFTED_ETAG`] here).
    const COMPUTED_REPLICA_ETAG: &str = "0f0e0d0c0b0a09080706050403020100";
    /// The replica's write time on the scripted targets below.
    const REPLICA_WRITTEN: &str = "2026-09-06T10:00:00.000Z";
    const REPLICA_WRITTEN_HTTP: &str = "Sun, 06 Sep 2026 10:00:00 GMT";

    /// An SSE-S3 source version: 4 plaintext bytes, stored as ciphertext, its
    /// ETag a keyed fingerprint, written at `written` (unix seconds).
    fn encrypted_roi_and_object(written: i64) -> (ReplicateObjectInfo, ObjectInfo) {
        let (roi, mut object_info) = drifted_roi_and_object();
        object_info.size = 36;
        object_info.actual_size = 4;
        object_info.mod_time = Some(OffsetDateTime::from_unix_timestamp(written).expect("valid timestamp"));
        object_info.user_defined = HashMap::from([("x-amz-server-side-encryption".to_string(), "AES256".to_string())]).into();
        (roi, object_info)
    }

    fn replica_written_secs() -> i64 {
        OffsetDateTime::parse(REPLICA_WRITTEN, &Rfc3339)
            .expect("valid replica time")
            .unix_timestamp()
    }

    fn computed_etag_versions_response(versions: &[(&str, i64)]) -> String {
        let versions = versions
            .iter()
            .enumerate()
            .map(|(index, (version_id, size))| {
                format!(
                    "<Version><Key>object</Key><VersionId>{version_id}</VersionId><IsLatest>{}</IsLatest><LastModified>{REPLICA_WRITTEN}</LastModified><ETag>&quot;{COMPUTED_REPLICA_ETAG}&quot;</ETag><Size>{size}</Size><StorageClass>STANDARD</StorageClass></Version>",
                    index == 0
                )
            })
            .collect::<String>();
        xml_response(
            "200 OK",
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>target-bucket</Name><Prefix>object</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{versions}</ListVersionsResult>"
            ),
        )
    }

    #[tokio::test]
    async fn native_version_adoption_requires_a_successful_enabled_versioning_response() {
        let version = Some(Uuid::new_v4());
        for (status, advertised, expected) in [("Enabled", true, true), ("Enabled", false, false), ("Suspended", true, false)] {
            let (endpoint, server) = spawn_scripted_target_server(1, move |line| {
                assert!(line.starts_with("GET ") && line.contains("versioning"), "{line}");
                let body = format!("<VersioningConfiguration><Status>{status}</Status></VersioningConfiguration>");
                let mut response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n",
                    body.len(),
                );
                if advertised {
                    response.push_str(&format!(
                        "{}: {}\r\n",
                        rustfs_utils::http::REPLICA_VERSION_ADOPTION_HEADER,
                        rustfs_utils::http::REPLICA_VERSION_ADOPTION_VALUE,
                    ));
                }
                response + "\r\n" + &body
            });
            let target = test_target_client(endpoint);
            assert_eq!(target.confirms_native_replica_versions(version).await, expected);
            assert_eq!(target.version_identity_capability(), VersionIdentityCapability::Unknown);
            assert_eq!(server.join().unwrap().len(), 1);
        }
    }

    fn computed_etag_head_response(version_id: &str, size: i64) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nETag: \"{COMPUTED_REPLICA_ETAG}\"\r\nContent-Length: {size}\r\nx-amz-version-id: {version_id}\r\nLast-Modified: {REPLICA_WRITTEN_HTTP}\r\nConnection: close\r\n\r\n"
        )
    }

    /// A Wasabi/AWS-shaped target that computes its own ETags: 404 on the
    /// source uuid, the listed versions, and a HEAD for any listed id.
    fn spawn_computed_etag_target(
        requests: usize,
        versions: &'static [(&'static str, i64)],
    ) -> (String, std::thread::JoinHandle<Vec<String>>) {
        spawn_scripted_target_server(requests, move |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                return computed_etag_versions_response(versions);
            }
            if line.starts_with("HEAD ")
                && let Some((version_id, size)) = versions
                    .iter()
                    .find(|(version_id, _)| line.contains(&format!("versionId={version_id}")))
            {
                return computed_etag_head_response(version_id, *size);
            }
            if line.starts_with("HEAD ") {
                return empty_response("404 Not Found");
            }
            empty_response("500 Unexpected")
        })
    }

    async fn resolve_heal_action(
        target: &Arc<TargetClient>,
        roi: &ReplicateObjectInfo,
        object_info: ObjectInfo,
        rinfo: &mut ReplicatedTargetInfo,
    ) -> Option<(ReplicationAction, ObjectInfo)> {
        resolve_replicate_all_action(
            ReplicateAllActionContext {
                write: ReplicaWrite::Replay,
                siblings: &NoSiblingLedger,
                roi,
                tgt_client: target,
                bucket: &roi.bucket,
                object: &roi.name,
                start_time: OffsetDateTime::now_utc(),
                ssec_audit_required: false,
            },
            object_info,
            rinfo,
        )
        .await
    }

    #[tokio::test]
    async fn heal_redrive_locates_encrypted_replica_by_shape_on_target_that_computes_own_etags() {
        static VERSIONS: &[(&str, i64)] = &[(DRIFTED_ASSIGNED_VERSION_ID, 4)];
        let (endpoint, server) = spawn_computed_etag_target(3, VERSIONS);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, object_info) = encrypted_roi_and_object(replica_written_secs() - 1);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(
            matches!(action, Some((ReplicationAction::None, _))),
            "an encrypted replica located by its shape must not be re-driven: {action:?}"
        );
        assert!(rinfo.error.is_none(), "{:?}", rinfo.error);
        assert_eq!(rinfo.target_version_id.as_deref(), Some(DRIFTED_ASSIGNED_VERSION_ID));
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 3, "HEAD by source id, ListObjectVersions, HEAD by assigned id: {seen:?}");
    }

    #[tokio::test]
    async fn heal_redrive_does_not_adopt_an_encrypted_replica_of_another_size_or_an_older_write() {
        // Size differs from the 4 plaintext bytes.
        static OTHER_SIZE: &[(&str, i64)] = &[(DRIFTED_ASSIGNED_VERSION_ID, 36)];
        let (endpoint, server) = spawn_computed_etag_target(2, OTHER_SIZE);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, object_info) = encrypted_roi_and_object(replica_written_secs() - 1);
        let mut rinfo = replicate_all_target_info(&roi, &target);
        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;
        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?}");
        server.join().expect("test HTTP server should finish");

        // Same size, but written before the source version existed.
        static SAME_SIZE: &[(&str, i64)] = &[(DRIFTED_ASSIGNED_VERSION_ID, 4)];
        let (endpoint, server) = spawn_computed_etag_target(2, SAME_SIZE);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, object_info) = encrypted_roi_and_object(replica_written_secs() + 1);
        let mut rinfo = replicate_all_target_info(&roi, &target);
        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;
        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?}");
        server.join().expect("test HTTP server should finish");
    }

    #[tokio::test]
    async fn heal_redrive_does_not_pick_among_several_encrypted_shape_matches() {
        static VERSIONS: &[(&str, i64)] = &[(DRIFTED_ASSIGNED_VERSION_ID, 4), ("another-minted-id", 4)];
        let (endpoint, server) = spawn_computed_etag_target(2, VERSIONS);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, object_info) = encrypted_roi_and_object(replica_written_secs() - 1);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(
            matches!(action, Some((ReplicationAction::All, _))),
            "two same-shape versions are not evidence of either: {action:?}"
        );
        assert!(rinfo.target_version_id.is_none(), "{:?}", rinfo.target_version_id);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 2, "HEAD by source id, ListObjectVersions, no HEAD of a guess: {seen:?}");
    }

    #[tokio::test]
    async fn heal_redrive_keeps_exact_etag_identity_for_plaintext_sources() {
        // A same-size replica whose ETag differs is not this plaintext
        // version's replica: the shape criterion is for encrypted sources only.
        static VERSIONS: &[(&str, i64)] = &[(DRIFTED_ASSIGNED_VERSION_ID, 4)];
        let (endpoint, server) = spawn_computed_etag_target(2, VERSIONS);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, mut object_info) = drifted_roi_and_object();
        object_info.mod_time = Some(OffsetDateTime::from_unix_timestamp(replica_written_secs() - 1).expect("valid timestamp"));
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?}");
        server.join().expect("test HTTP server should finish");
    }

    #[tokio::test]
    async fn existing_object_redrive_locates_noncurrent_plaintext_replica_on_a_target_that_rejects_source_ids() {
        // A target that rejects the RustFS uuid (400) mints its own ids. This
        // version's replica is noncurrent there; the current version is a
        // newer generation. Comparing against the current version would
        // re-PUT this version and make it the target's current one.
        const CURRENT_ID: &str = "4_z0000000000000000000000_current";
        const CURRENT_ETAG: &str = "00112233445566778899aabbccddeeff";
        let (endpoint, server) = spawn_scripted_target_server(3, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                return xml_response(
                    "200 OK",
                    format!(
                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>target-bucket</Name><Prefix>object</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated><Version><Key>object</Key><VersionId>{CURRENT_ID}</VersionId><IsLatest>true</IsLatest><LastModified>2026-09-06T10:00:01.000Z</LastModified><ETag>&quot;{CURRENT_ETAG}&quot;</ETag><Size>4</Size><StorageClass>STANDARD</StorageClass></Version><Version><Key>object</Key><VersionId>{DRIFTED_ASSIGNED_VERSION_ID}</VersionId><IsLatest>false</IsLatest><LastModified>2026-09-06T10:00:00.000Z</LastModified><ETag>&quot;{DRIFTED_ETAG}&quot;</ETag><Size>4</Size><StorageClass>STANDARD</StorageClass></Version></ListVersionsResult>"
                    ),
                );
            }
            if line.starts_with("HEAD ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                return format!(
                    "HTTP/1.1 200 OK\r\nETag: \"{DRIFTED_ETAG}\"\r\nContent-Length: 4\r\nx-amz-version-id: {DRIFTED_ASSIGNED_VERSION_ID}\r\nLast-Modified: Sun, 06 Sep 2026 10:00:00 GMT\r\nConnection: close\r\n\r\n"
                );
            }
            if line.starts_with("HEAD ") && line.contains("versionId=") {
                return empty_response("400 Bad Request");
            }
            if line.starts_with("HEAD ") {
                return format!(
                    "HTTP/1.1 200 OK\r\nETag: \"{CURRENT_ETAG}\"\r\nContent-Length: 4\r\nx-amz-version-id: {CURRENT_ID}\r\nLast-Modified: Sun, 06 Sep 2026 10:00:01 GMT\r\nConnection: close\r\n\r\n"
                );
            }
            empty_response("500 Unexpected")
        });
        let target = test_target_client(endpoint);
        let (mut roi, object_info) = drifted_roi_and_object();
        roi.op_type = ReplicationType::ExistingObject;
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(
            matches!(action, Some((ReplicationAction::None, _))),
            "a noncurrent replica the target lists must not be uploaded again: {action:?}"
        );
        assert!(rinfo.error.is_none(), "{:?}", rinfo.error);
        assert_eq!(rinfo.target_version_id.as_deref(), Some(DRIFTED_ASSIGNED_VERSION_ID));
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 3, "HEAD by source id, ListObjectVersions, HEAD by assigned id: {seen:?}");
        assert!(seen[1].starts_with("GET ") && seen[1].contains("versions"), "{}", seen[1]);
        assert!(seen[2].contains(DRIFTED_ASSIGNED_VERSION_ID), "{}", seen[2]);
        assert_eq!(
            target.version_identity_capability(),
            VersionIdentityCapability::MintsOwn,
            "a target that rejects the source id mints its own ids"
        );
    }

    const FORMER_TARGET_ARN: &str = "arn:rustfs:replication:us-east-1:target:former";
    const MULTIPART_REPLICA_ETAG: &str = "00112233445566778899aabbccddeeff-2";

    /// Record `version_id` in the source ledger under `arn`.
    fn record_target_version(object_info: &mut ObjectInfo, arn: &str, version_id: &str) {
        let mut user_defined = (*object_info.user_defined).clone();
        insert_str(
            &mut user_defined,
            &format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{arn}"),
            version_id.to_string(),
        );
        object_info.user_defined = Arc::new(user_defined);
    }

    /// A plaintext version written before the scripted replicas, in a full
    /// copy, with `version_id` recorded for `arn`.
    fn formerly_replicated(arn: &str, version_id: &str) -> (ReplicateObjectInfo, ObjectInfo) {
        let (mut roi, mut object_info) = drifted_roi_and_object();
        roi.op_type = ReplicationType::ExistingObject;
        object_info.mod_time = Some(OffsetDateTime::from_unix_timestamp(replica_written_secs() - 1).expect("valid timestamp"));
        record_target_version(&mut object_info, arn, version_id);
        (roi, object_info)
    }

    /// A target that rejects source ids (400), holds one replica under
    /// `DRIFTED_ASSIGNED_VERSION_ID` with `replica_etag`, and lists `listed`.
    fn spawn_recorded_replica_target(
        replica_etag: &'static str,
        listed: &'static [(&'static str, &'static str)],
    ) -> (String, std::thread::JoinHandle<Vec<String>>) {
        spawn_scripted_target_server(usize::MAX, move |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                return etag_versions_response(listed);
            }
            if line.starts_with("HEAD ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                return etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, replica_etag);
            }
            if line.starts_with("HEAD ") && line.contains("versionId=") {
                return empty_response("400 Bad Request");
            }
            if line.starts_with("HEAD ") {
                return etag_head_response(OTHER_BYTES_ID, OTHER_ETAG);
            }
            empty_response("500 Unexpected")
        })
    }

    #[tokio::test]
    async fn readded_target_reuses_the_version_recorded_for_the_former_target() {
        // rustfs#10480: the target was removed and added again, so this
        // version has no ledger entry under the new ARN. The replica reports
        // another ETag than the source (uploaded in parts), so the listing
        // has no content match and the version used to be uploaded again.
        let (endpoint, server) = spawn_recorded_replica_target(MULTIPART_REPLICA_ETAG, &[(OTHER_BYTES_ID, OTHER_ETAG)]);
        let target = test_target_client(endpoint.clone());
        let (roi, object_info) = formerly_replicated(FORMER_TARGET_ARN, DRIFTED_ASSIGNED_VERSION_ID);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(
            matches!(action, Some((ReplicationAction::None, _))),
            "the replica recorded for the former target must not be uploaded again: {action:?} {seen:?}"
        );
        assert!(rinfo.error.is_none(), "{:?}", rinfo.error);
        assert_eq!(
            rinfo.target_version_id.as_deref(),
            Some(DRIFTED_ASSIGNED_VERSION_ID),
            "the id is recorded for the new ARN"
        );
        assert_eq!(seen.len(), 2, "HEAD by source id, HEAD by the recorded id: {seen:?}");
        assert!(!seen.iter().any(|line| line.contains("versions")), "no listing is needed: {seen:?}");
        assert_eq!(target.version_identity_capability(), VersionIdentityCapability::MintsOwn);
    }

    #[tokio::test]
    async fn readded_target_reuses_recorded_versions_of_same_size_encrypted_generations() {
        // Two encrypted generations of one size share a shape, so content
        // identity cannot tell their replicas apart and re-sent both.
        static VERSIONS: &[(&str, i64)] = &[("gen-b", 4), ("gen-a", 4)];
        let (endpoint, server) = spawn_computed_etag_target(2, VERSIONS);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (mut roi, mut object_info) = encrypted_roi_and_object(replica_written_secs() - 1);
        roi.op_type = ReplicationType::ExistingObject;
        record_target_version(&mut object_info, FORMER_TARGET_ARN, "gen-a");
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(matches!(action, Some((ReplicationAction::None, _))), "{action:?}");
        assert_eq!(rinfo.target_version_id.as_deref(), Some("gen-a"));
        let seen = server.join().expect("test HTTP server should finish");
        assert!(
            seen[1].contains("versionId=gen-a"),
            "HEAD by source id, HEAD by the recorded id: {seen:?}"
        );
    }

    #[tokio::test]
    async fn failed_version_converges_through_the_former_target_record() {
        // A lookup error during the full copy left this version FAILED for
        // the new ARN. No upload carries its write marker, so the marker
        // lookup could never confirm the replica the former target recorded.
        let (endpoint, server) = spawn_recorded_replica_target(DRIFTED_ETAG, &[(DRIFTED_ASSIGNED_VERSION_ID, DRIFTED_ETAG)]);
        let target = test_target_client(endpoint.clone());
        let (roi, mut object_info) = formerly_replicated(FORMER_TARGET_ARN, DRIFTED_ASSIGNED_VERSION_ID);
        object_info.replication_status_internal = Some(format!("{}=FAILED;", target.arn));
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(
            matches!(action, Some((ReplicationAction::None, _))),
            "{action:?} {:?} {seen:?}",
            rinfo.error
        );
        assert!(rinfo.error.is_none(), "{:?}", rinfo.error);
        assert_eq!(rinfo.target_version_id.as_deref(), Some(DRIFTED_ASSIGNED_VERSION_ID));
        assert_eq!(seen.len(), 2, "HEAD by source id, HEAD by the recorded id: {seen:?}");
    }

    #[tokio::test]
    async fn version_recorded_on_another_bucket_falls_back_to_content_identity() {
        // The former target pointed at another bucket: its id means nothing
        // here (400), and the lookup carries on as without the record.
        let (endpoint, server) = spawn_recorded_replica_target(DRIFTED_ETAG, &[(DRIFTED_ASSIGNED_VERSION_ID, DRIFTED_ETAG)]);
        let target = test_target_client(endpoint.clone());
        let (roi, object_info) = formerly_replicated(FORMER_TARGET_ARN, "4_z_minted_by_another_bucket");
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(matches!(action, Some((ReplicationAction::None, _))), "{action:?} {seen:?}");
        assert_eq!(rinfo.target_version_id.as_deref(), Some(DRIFTED_ASSIGNED_VERSION_ID));
        assert_eq!(
            seen.len(),
            4,
            "HEAD by source id, HEAD by the foreign id, listing, HEAD of the match: {seen:?}"
        );
        assert!(seen[1].contains("4_z_minted_by_another_bucket"), "{}", seen[1]);
    }

    #[tokio::test]
    async fn recorded_version_holding_other_bytes_is_not_adopted() {
        // Both ETags are plain MD5s and differ: the recorded id does not hold
        // this version's bytes, so it is uploaded.
        let (endpoint, server) = spawn_recorded_replica_target(OTHER_ETAG, &[(DRIFTED_ASSIGNED_VERSION_ID, OTHER_ETAG)]);
        let target = test_target_client(endpoint.clone());
        let (roi, object_info) = formerly_replicated(FORMER_TARGET_ARN, DRIFTED_ASSIGNED_VERSION_ID);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?} {seen:?}");
        assert!(rinfo.target_version_id.is_none(), "{:?}", rinfo.target_version_id);
    }

    #[tokio::test]
    async fn readded_target_that_answers_404_reuses_the_former_record() {
        // A target that answers an unknown id with 404 gives no sign that it
        // mints its own ids; the former record does.
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("HEAD ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                return etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, DRIFTED_ETAG);
            }
            if line.starts_with("HEAD ") {
                return empty_response("404 Not Found");
            }
            empty_response("500 Unexpected")
        });
        let target = test_target_client(endpoint);
        let (roi, object_info) = formerly_replicated(FORMER_TARGET_ARN, DRIFTED_ASSIGNED_VERSION_ID);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(matches!(action, Some((ReplicationAction::None, _))), "{action:?}");
        assert_eq!(rinfo.target_version_id.as_deref(), Some(DRIFTED_ASSIGNED_VERSION_ID));
        assert_eq!(server.join().expect("test HTTP server should finish").len(), 2);
        assert_eq!(target.version_identity_capability(), VersionIdentityCapability::MintsOwn);
    }

    #[tokio::test]
    async fn former_record_a_sibling_already_claims_is_left_to_the_sibling() {
        // A same-content older version without a record of its own adopted
        // this replica for the new ARN by content. A second owner would let
        // either version's permanent delete remove the other's replica, so
        // this version is uploaded.
        let (endpoint, server) = spawn_recorded_replica_target(DRIFTED_ETAG, &[(DRIFTED_ASSIGNED_VERSION_ID, DRIFTED_ETAG)]);
        let target = test_target_client(endpoint.clone());
        let (roi, object_info) = formerly_replicated(FORMER_TARGET_ARN, DRIFTED_ASSIGNED_VERSION_ID);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_replicate_all_action(
            ReplicateAllActionContext {
                write: ReplicaWrite::Replay,
                siblings: &ClaimedBySibling(DRIFTED_ASSIGNED_VERSION_ID),
                roi: &roi,
                tgt_client: &target,
                bucket: &roi.bucket,
                object: &roi.name,
                start_time: OffsetDateTime::now_utc(),
                ssec_audit_required: false,
            },
            object_info,
            &mut rinfo,
        )
        .await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?} {seen:?}");
        assert!(rinfo.target_version_id.is_none(), "{:?}", rinfo.target_version_id);
        assert!(
            !seen.iter().any(|line| line.contains(DRIFTED_ASSIGNED_VERSION_ID)),
            "the sibling's replica must not be read as this version's: {seen:?}"
        );
    }

    #[tokio::test]
    async fn fresh_write_does_not_look_for_a_former_record() {
        // A version restored by copying an older one carries that version's
        // record. Its first upload must happen: the record names the older
        // version's replica.
        let (endpoint, server) = spawn_recorded_replica_target(DRIFTED_ETAG, &[(DRIFTED_ASSIGNED_VERSION_ID, DRIFTED_ETAG)]);
        let target = test_target_client(endpoint.clone());
        let (mut roi, object_info) = formerly_replicated(FORMER_TARGET_ARN, DRIFTED_ASSIGNED_VERSION_ID);
        roi.op_type = ReplicationType::Object;
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_replicate_all_action(
            ReplicateAllActionContext {
                write: ReplicaWrite::Initial,
                siblings: &NoSiblingLedger,
                roi: &roi,
                tgt_client: &target,
                bucket: &roi.bucket,
                object: &roi.name,
                start_time: OffsetDateTime::now_utc(),
                ssec_audit_required: false,
            },
            object_info,
            &mut rinfo,
        )
        .await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?} {seen:?}");
        assert!(
            !seen.iter().any(|line| line.contains(DRIFTED_ASSIGNED_VERSION_ID)),
            "a fresh write must not read the former record: {seen:?}"
        );
    }

    #[tokio::test]
    async fn former_record_of_a_replica_older_than_the_version_is_not_adopted() {
        // The recorded replica was stored before this version was written, so
        // it is the replica of the version this one was copied from.
        let (endpoint, server) = spawn_recorded_replica_target(DRIFTED_ETAG, &[(OTHER_BYTES_ID, OTHER_ETAG)]);
        let target = test_target_client(endpoint.clone());
        let (roi, mut object_info) = formerly_replicated(FORMER_TARGET_ARN, DRIFTED_ASSIGNED_VERSION_ID);
        object_info.mod_time = Some(OffsetDateTime::from_unix_timestamp(replica_written_secs() + 60).expect("valid timestamp"));
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?} {seen:?}");
        assert!(rinfo.target_version_id.is_none(), "{:?}", rinfo.target_version_id);
    }

    #[tokio::test]
    async fn failed_read_of_a_former_record_is_retried_instead_of_re_sending() {
        // 503 says nothing about the replica: carrying on to the listing
        // could re-send a version the bucket holds.
        let (endpoint, server) = spawn_scripted_target_server(usize::MAX, |line| {
            if line.starts_with("HEAD ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                return empty_response("503 Service Unavailable");
            }
            if line.starts_with("HEAD ") && line.contains("versionId=") {
                return empty_response("400 Bad Request");
            }
            empty_response("500 Unexpected")
        });
        let target = test_target_client(endpoint.clone());
        let (roi, object_info) = formerly_replicated(FORMER_TARGET_ARN, DRIFTED_ASSIGNED_VERSION_ID);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(action.is_none(), "a failed read must not re-send the version: {action:?} {seen:?}");
        assert!(rinfo.error.is_some(), "{rinfo:?}");
        assert!(
            seen.iter()
                .all(|line| line.starts_with("HEAD ") && line.contains("versionId=")),
            "no listing and no current-version fallback: {seen:?}"
        );
    }

    #[tokio::test]
    async fn target_that_adopts_source_ids_is_not_asked_for_a_former_record() {
        // 404 for the source id on an adopting target is a real miss.
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            if line.starts_with("HEAD ") {
                return empty_response("404 Not Found");
            }
            empty_response("500 Unexpected")
        });
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::Adopts);
        let (roi, object_info) = formerly_replicated(FORMER_TARGET_ARN, DRIFTED_ASSIGNED_VERSION_ID);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?}");
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "HEAD by source id only: {seen:?}");
    }

    #[tokio::test]
    async fn version_recorded_for_a_configured_target_is_not_tried() {
        // Another target the bucket still has points at another bucket; its
        // id is never sent to this one.
        let (endpoint, server) = spawn_recorded_replica_target(DRIFTED_ETAG, &[(OTHER_BYTES_ID, OTHER_ETAG)]);
        let target = test_target_client(endpoint.clone());
        let configured = test_target_client("http://127.0.0.1:1".to_string());
        register_test_target(&configured).await;
        let (roi, object_info) = formerly_replicated(&configured.arn, DRIFTED_ASSIGNED_VERSION_ID);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?} {seen:?}");
        assert!(
            !seen.iter().any(|line| line.contains(DRIFTED_ASSIGNED_VERSION_ID)),
            "an id recorded for a configured target must not be requested: {seen:?}"
        );
    }

    const SAME_BYTES_NEWEST_ID: &str = "4_z_same_bytes_newest";
    const OTHER_BYTES_ID: &str = "4_z_other_bytes";
    const SAME_BYTES_OLDEST_ID: &str = "4_z_same_bytes_oldest";
    const OTHER_ETAG: &str = "00112233445566778899aabbccddeeff";

    /// ListObjectVersions under `object`, newest first: `(version id, ETag)`.
    fn etag_versions_response(versions: &[(&str, &str)]) -> String {
        let versions = versions
            .iter()
            .enumerate()
            .map(|(index, (version_id, etag))| {
                format!(
                    "<Version><Key>object</Key><VersionId>{version_id}</VersionId><IsLatest>{}</IsLatest><LastModified>2026-09-06T10:00:0{}.000Z</LastModified><ETag>&quot;{etag}&quot;</ETag><Size>4</Size><StorageClass>STANDARD</StorageClass></Version>",
                    index == 0,
                    9 - index
                )
            })
            .collect::<String>();
        xml_response(
            "200 OK",
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>target-bucket</Name><Prefix>object</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{versions}</ListVersionsResult>"
            ),
        )
    }

    fn etag_head_response(version_id: &str, etag: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nETag: \"{etag}\"\r\nContent-Length: 4\r\nx-amz-version-id: {version_id}\r\nLast-Modified: Sun, 06 Sep 2026 10:00:09 GMT\r\nConnection: close\r\n\r\n"
        )
    }

    /// A target that rejects source ids (400) and holds A, B, A for the key
    /// (newest first: A, B, A), with the source version under test being A.
    fn spawn_same_bytes_generations_target(requests: usize) -> (String, std::thread::JoinHandle<Vec<String>>) {
        spawn_scripted_target_server(requests, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                return etag_versions_response(&[
                    (SAME_BYTES_NEWEST_ID, DRIFTED_ETAG),
                    (OTHER_BYTES_ID, OTHER_ETAG),
                    (SAME_BYTES_OLDEST_ID, DRIFTED_ETAG),
                ]);
            }
            for (version_id, etag) in [
                (SAME_BYTES_NEWEST_ID, DRIFTED_ETAG),
                (OTHER_BYTES_ID, OTHER_ETAG),
                (SAME_BYTES_OLDEST_ID, DRIFTED_ETAG),
            ] {
                if line.starts_with("HEAD ") && line.contains(&format!("versionId={version_id}")) {
                    return etag_head_response(version_id, etag);
                }
            }
            if line.starts_with("HEAD ") && line.contains("versionId=") {
                return empty_response("400 Bad Request");
            }
            if line.starts_with("HEAD ") {
                return etag_head_response(SAME_BYTES_NEWEST_ID, DRIFTED_ETAG);
            }
            empty_response("500 Unexpected")
        })
    }

    #[tokio::test]
    async fn same_bytes_generations_confirm_presence_without_claiming_a_replica() {
        // Source A, B, A replicated to A, B, A; the target was re-added, so
        // no ledger. The oldest A must not claim the newest A (or vice
        // versa): a later purge through that ledger entry would remove the
        // target's current version.
        let (endpoint, server) = spawn_same_bytes_generations_target(3);
        let target = test_target_client(endpoint);
        let (mut roi, object_info) = drifted_roi_and_object();
        roi.op_type = ReplicationType::ExistingObject;
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(
            matches!(action, Some((ReplicationAction::None, _))),
            "the bytes are on the target, so nothing is uploaded: {action:?}"
        );
        assert!(rinfo.error.is_none(), "{:?}", rinfo.error);
        assert!(
            rinfo.target_version_id.is_none(),
            "an ambiguous replica must not be recorded in the ledger: {:?}",
            rinfo.target_version_id
        );
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 3, "HEAD by source id, ListObjectVersions, HEAD of one candidate: {seen:?}");
    }

    #[tokio::test]
    async fn same_bytes_generations_refuse_a_metadata_update() {
        let (endpoint, server) = spawn_same_bytes_generations_target(3);
        let target = test_target_client(endpoint);
        let (mut roi, object_info) = drifted_roi_and_object();
        roi.op_type = ReplicationType::Metadata;
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(action.is_none(), "{action:?}");
        assert_eq!(rinfo.error.as_deref(), Some(AMBIGUOUS_REPLICA_ERROR));
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 3, "no metadata write may follow the lookup: {seen:?}");
    }

    #[tokio::test]
    async fn transient_listing_failure_is_retried_instead_of_re_sending() {
        // 503 says nothing about the replica. Falling back to the current
        // version would re-send this noncurrent version, and on a target that
        // orders by upload time the re-send would become current.
        let (endpoint, server) = spawn_scripted_target_server(usize::MAX, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                return empty_response("503 Service Unavailable");
            }
            if line.starts_with("HEAD ") && line.contains("versionId=") {
                return empty_response("400 Bad Request");
            }
            if line.starts_with("HEAD ") {
                return etag_head_response(SAME_BYTES_NEWEST_ID, OTHER_ETAG);
            }
            empty_response("500 Unexpected")
        });
        let target = test_target_client(endpoint.clone());
        let (mut roi, object_info) = drifted_roi_and_object();
        roi.op_type = ReplicationType::ExistingObject;
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("test HTTP server should finish");
        assert!(action.is_none(), "a failed listing must not re-send the version: {action:?} {seen:?}");
        assert!(rinfo.error.is_some(), "{rinfo:?}");
        assert!(
            !seen
                .iter()
                .any(|line| line.starts_with("HEAD ") && !line.contains("versionId=")),
            "no current-version fallback on a transient listing failure: {seen:?}"
        );
        assert!(seen.iter().any(|line| line.contains("versions")), "{seen:?}");
    }

    #[tokio::test]
    async fn denied_head_of_a_located_replica_falls_back_to_the_current_version() {
        // ListBucketVersions allowed, GetObjectVersion denied: the located id
        // cannot be read, and retrying would never complete. Same rule as a
        // denied listing: compare against the current version instead.
        let (endpoint, server) = spawn_scripted_target_server(4, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                return etag_versions_response(&[(OTHER_BYTES_ID, OTHER_ETAG), (SAME_BYTES_OLDEST_ID, DRIFTED_ETAG)]);
            }
            if line.starts_with("HEAD ") && line.contains(&format!("versionId={SAME_BYTES_OLDEST_ID}")) {
                return empty_response("403 Forbidden");
            }
            if line.starts_with("HEAD ") && line.contains("versionId=") {
                return empty_response("400 Bad Request");
            }
            if line.starts_with("HEAD ") {
                return etag_head_response(OTHER_BYTES_ID, OTHER_ETAG);
            }
            empty_response("500 Unexpected")
        });
        let target = test_target_client(endpoint);
        let (mut roi, object_info) = drifted_roi_and_object();
        roi.op_type = ReplicationType::ExistingObject;
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?}");
        assert!(rinfo.error.is_none(), "{:?}", rinfo.error);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 4, "HEAD by source id, listing, denied HEAD, current-version HEAD: {seen:?}");
        assert!(seen[3].starts_with("HEAD ") && !seen[3].contains("versionId="), "{}", seen[3]);
    }

    #[tokio::test]
    async fn heal_redrive_never_adopts_an_unversioned_null_version_by_shape() {
        // An unversioned target's `null` version holds whatever generation
        // was written last; a same-size newer generation must not be claimed.
        static VERSIONS: &[(&str, i64)] = &[("null", 4)];
        let (endpoint, server) = spawn_computed_etag_target(2, VERSIONS);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, object_info) = encrypted_roi_and_object(replica_written_secs() - 1);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?}");
        assert!(rinfo.target_version_id.is_none(), "{:?}", rinfo.target_version_id);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 2, "HEAD by source id, ListObjectVersions, nothing adopted: {seen:?}");
    }

    #[tokio::test]
    async fn encrypted_lookup_keeps_the_current_version_fallback_when_listing_is_denied() {
        // A bodiless 403 on the version-addressed HEAD may be a permission
        // denial; the same credentials then refuse ListObjectVersions. The
        // object must still be re-driven, as before content identity existed.
        let (endpoint, server) = spawn_scripted_target_server(3, |line| {
            let listing = line.starts_with("GET ") && line.contains("versions");
            let version_addressed_head = line.starts_with("HEAD ") && line.contains("versionId=");
            if listing || version_addressed_head {
                empty_response("403 Forbidden")
            } else if line.starts_with("HEAD ") {
                computed_etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, 4)
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        let (roi, object_info) = encrypted_roi_and_object(replica_written_secs() - 1);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(
            matches!(action, Some((ReplicationAction::All, _))),
            "a denied listing must fall back to the re-PUT, not stall: {action:?}"
        );
        assert!(rinfo.error.is_none(), "{:?}", rinfo.error);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(
            seen.len(),
            3,
            "HEAD by source id, ListObjectVersions, HEAD of the current version: {seen:?}"
        );
        assert!(seen[2].starts_with("HEAD ") && !seen[2].contains("versionId="), "{}", seen[2]);
    }

    #[tokio::test]
    async fn encrypted_ledger_replica_converges_on_an_aws_style_target() {
        // AWS rejects the RustFS uuid as malformed (400). The ledger names the
        // replica; its computed ETag cannot confirm it, its shape does.
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("HEAD ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                computed_etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, 4)
            } else if line.starts_with("HEAD ") {
                empty_response("400 Bad Request")
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        let (roi, mut object_info) = encrypted_roi_and_object(replica_written_secs() - 1);
        let mut user_defined = (*object_info.user_defined).clone();
        insert_str(
            &mut user_defined,
            &format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{}", target.arn),
            DRIFTED_ASSIGNED_VERSION_ID.to_string(),
        );
        object_info.user_defined = Arc::new(user_defined);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_heal_action(&target, &roi, object_info, &mut rinfo).await;

        assert!(matches!(action, Some((ReplicationAction::None, _))), "{action:?}");
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 2, "HEAD by source id, HEAD by the ledger id: {seen:?}");
        assert!(seen[1].contains(DRIFTED_ASSIGNED_VERSION_ID), "{}", seen[1]);
    }

    #[tokio::test]
    async fn resync_verification_counts_encrypted_replica_by_shape() {
        static VERSIONS: &[(&str, i64)] = &[(DRIFTED_ASSIGNED_VERSION_ID, 4)];
        let (endpoint, server) = spawn_computed_etag_target(3, VERSIONS);
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, object_info) = encrypted_roi_and_object(replica_written_secs() - 1);
        let mut st = TargetReplicationResyncStatus::default();

        let head_result =
            head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, roi.version_id.map(|v| v.to_string())).await;
        let (_, err) = verify_resync_head_result(head_result, &roi, Some(&object_info), &mut st, &target).await;

        assert!(err.is_none(), "{err:?}");
        assert_eq!((st.replicated_count, st.failed_count), (1, 0));
        server.join().expect("test HTTP server should finish");
    }

    fn encrypted_purge_source() -> Arc<VersionPurgeSource> {
        let (_, object_info) = encrypted_roi_and_object(replica_written_secs() - 1);
        assert!(matches!(replica_identity(&object_info), Some(ReplicaIdentity::Encrypted { .. })));
        Arc::new(VersionPurgeSource {
            info: object_info,
            ledger: HashMap::new(),
            ledger_corrupt: false,
            claimed_by_siblings: HashMap::new(),
        })
    }

    #[tokio::test]
    async fn encrypted_version_purge_without_ledger_deletes_the_unique_shape_match() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                computed_etag_versions_response(&[(DRIFTED_ASSIGNED_VERSION_ID, 4)])
            } else if line.starts_with("DELETE ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                empty_response("204 No Content")
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let dobj = version_purge_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(encrypted_purge_source())).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", rinfo.error);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 2, "ListObjectVersions, then DELETE by the located id: {seen:?}");
        assert!(
            seen[1].starts_with("DELETE ") && seen[1].contains(DRIFTED_ASSIGNED_VERSION_ID),
            "{}",
            seen[1]
        );
    }

    #[tokio::test]
    async fn encrypted_version_purge_refuses_several_shape_matches() {
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                computed_etag_versions_response(&[(DRIFTED_ASSIGNED_VERSION_ID, 4), ("another-minted-id", 4)])
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let dobj = version_purge_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(encrypted_purge_source())).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Failed);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "no DELETE of a guessed replica: {seen:?}");
    }

    fn delete_marker_roi() -> ReplicateObjectInfo {
        ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "gone.txt".to_string(),
            version_id: Some(Uuid::new_v4()),
            op_type: ReplicationType::ExistingObject,
            replication_status: ReplicationStatusType::Pending,
            delete_marker: true,
            ..Default::default()
        }
    }

    fn marker_creation_dobj(target_arn: &str) -> DeletedObjectReplicationInfo {
        let mut state = ReplicationState::default();
        state.targets.insert(target_arn.to_string(), ReplicationStatusType::Pending);
        DeletedObjectReplicationInfo {
            bucket: "source".to_string(),
            target_arn: target_arn.to_string(),
            op_type: ReplicationType::Heal,
            delete_object: ReplicationDeletedObject {
                object_name: "gone.txt".to_string(),
                delete_marker: true,
                delete_marker_version_id: Some(Uuid::new_v4()),
                replication_state: Some(state),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// A target that already has the marker answers a versioned HEAD with a
    /// bodiless 405. The live worker must settle the marker as completed and
    /// avoid minting another marker with a versionless DELETE.
    #[tokio::test]
    async fn live_delete_marker_worker_accepts_bodiless_405_without_delete() {
        let (endpoint, server) = spawn_scripted_target_server(1, |_| {
            "HTTP/1.1 405 Method Not Allowed\r\nX-Amz-Version-Id: target-marker\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_string()
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = marker_creation_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), None).await;

        assert_eq!(rinfo.replication_status, ReplicationStatusType::Completed, "{rinfo:?}");
        assert!(rinfo.error.is_none(), "{rinfo:?}");
        assert_eq!(rinfo.target_delete_marker_version_id.as_deref(), Some("target-marker"));
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "an existing marker must not be re-created: {seen:?}");
        assert!(seen[0].starts_with("HEAD "), "{seen:?}");
    }

    /// A successful HEAD that does not identify a delete marker is not
    /// convergence evidence: creating a marker would hide a live version.
    #[tokio::test]
    async fn live_delete_marker_worker_rejects_successful_regular_head_without_delete() {
        let (endpoint, server) = spawn_scripted_target_server(1, |_| empty_response("200 OK"));
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = marker_creation_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), None).await;

        assert_eq!(rinfo.replication_status, ReplicationStatusType::Failed, "{rinfo:?}");
        assert_eq!(rinfo.error.as_deref(), Some("target version is not a delete marker"));
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "a regular object must not be hidden by a new marker: {seen:?}");
        assert!(seen[0].starts_with("HEAD "), "{seen:?}");
    }

    /// A definitive 404 means the marker is absent, so exactly one marker
    /// creation DELETE is still required.
    #[tokio::test]
    async fn live_delete_marker_worker_creates_marker_after_404() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("HEAD ") {
                empty_response("404 Not Found")
            } else if line.starts_with("DELETE ") {
                empty_response("204 No Content")
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = marker_creation_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), None).await;

        assert_eq!(rinfo.replication_status, ReplicationStatusType::Completed, "{rinfo:?}");
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 2, "a missing marker should be created once: {seen:?}");
        assert!(seen[0].starts_with("HEAD "), "{seen:?}");
        assert!(seen[1].starts_with("DELETE "), "{seen:?}");
        assert!(!seen[1].contains("versionId="), "marker creation must remain versionless: {seen:?}");
    }

    /// Ambiguous service errors must remain failed and must not fall through
    /// to a blind marker-creation DELETE.
    #[tokio::test]
    async fn live_delete_marker_worker_keeps_ambiguous_head_failure_closed() {
        let (endpoint, server) = spawn_scripted_target_server(1, |_| empty_response("503 Service Unavailable"));
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = marker_creation_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), None).await;

        assert_eq!(rinfo.replication_status, ReplicationStatusType::Failed, "{rinfo:?}");
        assert!(rinfo.error.is_some(), "{rinfo:?}");
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "an ambiguous HEAD must not trigger DELETE: {seen:?}");
        assert!(seen[0].starts_with("HEAD "), "{seen:?}");
    }

    /// AWS S3 answers a HEAD for a version id it did not mint with a bodiless
    /// 400. On a target with no verdict yet, that teaches `MintsOwn` and the
    /// marker is still created with one versionless DELETE.
    #[tokio::test]
    async fn live_delete_marker_worker_learns_mints_own_from_bodiless_400() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("HEAD ") {
                empty_response("400 Bad Request")
            } else if line.starts_with("DELETE ") {
                empty_response("204 No Content")
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = marker_creation_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), None).await;

        assert_eq!(rinfo.replication_status, ReplicationStatusType::Completed, "{rinfo:?}");
        assert_eq!(target.version_identity_capability(), VersionIdentityCapability::MintsOwn);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert!(seen[0].starts_with("HEAD "), "{seen:?}");
        assert!(seen[1].starts_with("DELETE "), "{seen:?}");
        assert!(!seen[1].contains("versionId="), "marker creation must remain versionless: {seen:?}");
    }

    /// A bodiless 403 on the version-addressed HEAD may be a genuine
    /// GetObjectVersion denial on an id-adopting target. It must fail closed:
    /// no DELETE, and no `MintsOwn` verdict cached for the ARN.
    #[tokio::test]
    async fn live_delete_marker_worker_keeps_bodiless_403_failure_closed() {
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            if line.starts_with("HEAD ") {
                empty_response("403 Forbidden")
            } else if line.starts_with("DELETE ") {
                empty_response("204 No Content")
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = marker_creation_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), None).await;

        assert_eq!(rinfo.replication_status, ReplicationStatusType::Failed, "{rinfo:?}");
        assert_ne!(target.version_identity_capability(), VersionIdentityCapability::MintsOwn);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "a denied HEAD must not trigger DELETE: {seen:?}");
        assert!(seen[0].starts_with("HEAD "), "{seen:?}");
    }

    /// A target already known to mint its own version ids is never asked for
    /// the source marker id: the marker is created by the versionless DELETE.
    #[tokio::test]
    async fn live_delete_marker_worker_skips_version_head_on_mints_own_target() {
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            if line.starts_with("DELETE ") {
                empty_response("204 No Content")
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let dobj = marker_creation_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), None).await;

        assert_eq!(rinfo.replication_status, ReplicationStatusType::Completed, "{rinfo:?}");
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "no version-addressed HEAD on a MintsOwn target: {seen:?}");
        assert!(seen[0].starts_with("DELETE "), "{seen:?}");
        assert!(!seen[0].contains("versionId="), "marker creation must remain versionless: {seen:?}");
    }

    #[tokio::test]
    async fn resync_worker_rejects_unrelated_latest_marker_after_denied_delete() {
        use super::super::replication_metadata_boundary::{
            init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks,
        };
        use super::super::replication_storage_boundary::{BucketOperations, MakeBucketOptions, ObjectOperations};
        use std::sync::atomic::{AtomicBool, Ordering};

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("resync-marker-{}", Uuid::new_v4());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create source bucket");
        let marker = store
            .delete_object(
                &bucket,
                "gone.txt",
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create source marker");
        assert!(marker.delete_marker);
        let denied = Arc::new(AtomicBool::new(false));
        let received = denied.clone();
        let (endpoint, server) = spawn_scripted_target_server(4, move |line| {
            if line.starts_with("DELETE ") {
                received.store(true, Ordering::SeqCst);
                empty_response("403 Forbidden")
            } else if line.contains("versionId=") {
                empty_response("404 Not Found")
            } else {
                "HTTP/1.1 404 Not Found\r\nX-Amz-Delete-Marker: true\r\nX-Amz-Version-Id: unrelated\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned()
            }
        });
        let mut target = test_target_client(endpoint);
        Arc::get_mut(&mut target).expect("unique test client").source_bucket = bucket.clone();
        register_test_target(&target).await;
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let mut roi = delete_marker_roi();
        roi.bucket = bucket;
        roi.version_id = Some(marker.version_id.expect("source marker version"));
        roi.mod_time = marker.mod_time;
        roi.replication_state = Some(ReplicationState {
            replicate_decision_str: replicate_decision_for_admitted_targets(std::slice::from_ref(&target.arn)).to_string(),
            ..Default::default()
        });
        roi.existing_obj_resync
            .targets
            .entry(target.arn.clone())
            .or_default()
            .replicate = true;
        roi.target_statuses
            .insert(target.arn.clone(), ReplicationStatusType::Completed);

        let heartbeat = target.client.head_bucket().bucket(&target.bucket);
        heartbeat.send().await.expect("interleaved heartbeat");
        let previous = head_object_for_worker(&target, &target.bucket, &roi.name, None).await;
        assert!(latest_head_is_delete_marker(&previous));
        assert!(!resync_worker_replicate_object(&mut roi, &store, &target.arn).await);
        assert!(denied.load(Ordering::SeqCst), "the target must reject this marker's DELETE");
        let status = resync_worker_verify_object(roi, &store, &target).await;
        assert_eq!((status.replicated_count, status.failed_count), (0, 1));
        assert_eq!(status.error.as_deref(), Some("target delete marker delivery was not confirmed"));
        let latest = head_object_for_worker(&target, &target.bucket, &status.object, None).await;
        assert!(latest_head_is_delete_marker(&latest));
        let requests = server.join().expect("target requests");
        assert!(requests[1].starts_with("DELETE "));
        assert!(requests[2].contains("versionId="));
    }

    /// A marker attempt starts from the per-target statuses the source holds,
    /// not from the item's copy. An MRF replay carries no statuses at all: from
    /// that copy a target the heal has since completed looked never sent, so a
    /// target that mints its own ids was sent another versionless DELETE (a
    /// second marker), and a refusal turned its COMPLETED back into FAILED.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_marker_attempt_starts_from_the_statuses_the_source_records() {
        use super::super::replication_metadata_boundary::{
            bucket_metadata_sys_of, init_bucket_metadata_sys, set_bucket_metadata_in,
            test_support::isolated_store_over_temp_disks,
        };
        use super::super::replication_storage_boundary::{BucketOperations, MakeBucketOptions, ObjectOperations};
        use ReplicationStatusType::{Completed, Failed};

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        runtime_sources::set_test_object_layer(store.clone()).await;
        let bucket = format!("marker-attempt-{}", Uuid::new_v4());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create source bucket");
        // Every request but a bucket heartbeat is recorded and refused.
        let (endpoint, server) = spawn_scripted_target_server(usize::MAX, |_| empty_response("503 Slow Down"));
        let mut target = test_target_client(endpoint.clone());
        Arc::get_mut(&mut target).expect("unique test client").source_bucket = bucket.clone();
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (first, later) = ("arn:rustfs:replication::first:dst", target.arn.as_str());
        let rule = |arn: &str, priority: u8| {
            format!(
                "<Rule><ID>rule-{priority}</ID><Priority>{priority}</Priority><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><Destination><Bucket>{arn}</Bucket></Destination></Rule>"
            )
        };
        let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let mut metadata = (*sys.read().await.get(&bucket).await.expect("bucket metadata")).clone();
        metadata.replication_config_xml = format!(
            "<ReplicationConfiguration><Role></Role>{}{}</ReplicationConfiguration>",
            rule(first, 1),
            rule(later, 2)
        )
        .into_bytes();
        set_bucket_metadata_in(&store.ctx, metadata)
            .await
            .expect("install replication configuration");

        // The first target keeps failing; a heal has delivered the marker to
        // the later one.
        let recorded = HashMap::from([(first.to_owned(), Failed), (later.to_owned(), Completed)]);
        let marker = store
            .delete_object(
                &bucket,
                "held",
                ObjectOptions {
                    versioned: true,
                    delete_replication: Some(ReplicationState {
                        replication_status_internal: Some(format!("{first}=FAILED;{later}=COMPLETED;")),
                        targets: recorded.clone(),
                        target_delete_marker_version_ids: HashMap::from([(later.to_owned(), "minted-1".to_owned())]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("create source marker");
        let version = marker.version_id.expect("marker version");
        // The shape an MRF replay reconstructs: a decision and no statuses.
        let replay = DeletedObjectReplicationInfo {
            bucket: bucket.clone(),
            delete_object: ReplicationDeletedObject {
                object_name: "held".to_owned(),
                delete_marker: true,
                delete_marker_version_id: Some(version),
                delete_marker_mtime: marker.mod_time,
                replication_state: Some(ReplicationState {
                    replicate_decision_str: replicate_decision_for_admitted_targets(&[later.to_owned()]).to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            op_type: ReplicationType::Heal,
            heal_target_arns: vec![later.to_owned()],
            ..Default::default()
        };

        let attempt_keeps_recorded = |case: &'static str| {
            let (store, bucket, replay, recorded) = (store.clone(), bucket.clone(), replay.clone(), recorded.clone());
            async move {
                assert_eq!(
                    replicate_delete_attempt(&replay, store.clone(), false).await,
                    DeleteReplicationAttempt::Completed,
                    "{case}"
                );
                let source = read_source_delete_marker(&*store, &bucket, "held", version)
                    .await
                    .expect("the source marker survives the writeback");
                assert_eq!(source.replication_state().targets, recorded, "{case}");
            }
        };

        // Installing the configuration republished the bucket's targets
        // without this test client, so the attempt finds no client for it.
        attempt_keeps_recorded("no target client").await;
        register_test_target(&target).await;
        assert!(ReplicationTargetStore::remote_target_client(&bucket, later).await.is_some());
        attempt_keeps_recorded("refusing target").await;

        stop_scripted_target_server(&endpoint);
        let seen = server.join().expect("target requests");
        assert!(seen.is_empty(), "a completed target must not be sent the marker again: {seen:?}");
    }

    /// A target for delete markers that counts the DELETE requests it receives.
    struct MarkerTarget {
        client: Arc<TargetClient>,
        endpoint: String,
        server: std::thread::JoinHandle<Vec<String>>,
        deletes: Arc<std::sync::atomic::AtomicUsize>,
        refusing: Arc<std::sync::atomic::AtomicBool>,
        /// While set, a DELETE is counted but not answered.
        holding: Arc<std::sync::atomic::AtomicBool>,
        /// Whether it holds a marker under the version id `assigned`.
        stores: Arc<std::sync::atomic::AtomicBool>,
    }

    impl MarkerTarget {
        fn new(bucket: &str) -> Self {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

            let deletes = Arc::new(AtomicUsize::new(0));
            let [refusing, holding, stores] = [(); 3].map(|()| Arc::new(AtomicBool::new(false)));
            let (endpoint, server) = spawn_scripted_target_server(usize::MAX, {
                let (deletes, refusing, holding, stores) = (deletes.clone(), refusing.clone(), holding.clone(), stores.clone());
                move |line| {
                    if !line.starts_with("DELETE ") {
                        return if line.contains("versionId=assigned") && stores.load(Ordering::SeqCst) {
                            "HTTP/1.1 405 Method Not Allowed\r\nx-amz-delete-marker: true\r\nx-amz-version-id: assigned\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned()
                        } else {
                            empty_response("404 Not Found")
                        };
                    }
                    deletes.fetch_add(1, Ordering::SeqCst);
                    while holding.load(Ordering::SeqCst) {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    if refusing.load(Ordering::SeqCst) {
                        empty_response("403 Forbidden")
                    } else {
                        stores.store(true, Ordering::SeqCst);
                        "HTTP/1.1 204 No Content\r\nx-amz-delete-marker: true\r\nx-amz-version-id: assigned\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned()
                    }
                }
            });
            let mut client = test_target_client(endpoint.clone());
            Arc::get_mut(&mut client).expect("unique test client").source_bucket = bucket.to_owned();
            Self {
                client,
                endpoint,
                server,
                deletes,
                refusing,
                holding,
                stores,
            }
        }

        fn stop(self) {
            stop_scripted_target_server(&self.endpoint);
            self.server.join().expect("marker target server");
        }
    }

    /// How a delete marker comes to be replicated outside the retry journal.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum MarkerPath {
        Live,
        Heal,
        MrfReplay,
    }

    /// A source with two targets: `kept` always has its rule, that of `old`
    /// comes and goes.
    struct MarkerLab {
        _dirs: Vec<tempfile::TempDir>,
        store: Arc<ReplicationObjectStore>,
        bucket: String,
        kept: MarkerTarget,
        old: MarkerTarget,
        markers: usize,
    }

    /// One marker on the source and the work that is queued for it.
    #[derive(Clone)]
    struct MarkerWork {
        object: String,
        version: Uuid,
        path: MarkerPath,
        task: DeletedObjectReplicationInfo,
    }

    impl MarkerLab {
        async fn new() -> Self {
            let bucket = format!("marker-lab-{}", Uuid::new_v4());
            let (kept, old) = (MarkerTarget::new(&bucket), MarkerTarget::new(&bucket));
            let (dirs, store) = install_owed_targets(&bucket, &[&kept.client.arn]).await;
            Self {
                _dirs: dirs,
                store,
                bucket,
                kept,
                old,
                markers: 0,
            }
        }

        /// Whether the rule of `old` exists, or `None` for a configuration that
        /// cannot be read.
        async fn set_rule(&self, old: Option<bool>) {
            let arns = [self.kept.client.arn.as_str(), self.old.client.arn.as_str()];
            match old {
                Some(true) => set_owed_targets(&self.store, &self.bucket, &arns).await,
                Some(false) => set_owed_targets(&self.store, &self.bucket, &arns[..1]).await,
                None => make_owed_targets_unreadable(&self.store, &self.bucket).await,
            }
            // Installing a configuration republishes the bucket's targets.
            for target in [&self.kept, &self.old] {
                register_test_target(&target.client).await;
            }
        }

        fn statuses(
            &self,
            kept: ReplicationStatusType,
            old: Option<ReplicationStatusType>,
        ) -> HashMap<String, ReplicationStatusType> {
            let mut statuses = HashMap::from([(self.kept.client.arn.clone(), kept)]);
            statuses.extend(old.map(|old| (self.old.client.arn.clone(), old)));
            statuses
        }

        /// Queue work for both targets of a marker that records `recorded` by
        /// now and recorded `queued` when the work was queued.
        async fn queue(
            &mut self,
            path: MarkerPath,
            recorded: HashMap<String, ReplicationStatusType>,
            queued: HashMap<String, ReplicationStatusType>,
        ) -> MarkerWork {
            use super::super::replication_storage_boundary::ObjectOperations;

            self.markers += 1;
            let object = format!("marker-{}", self.markers);
            let state = |statuses: &HashMap<String, ReplicationStatusType>| {
                let mut state = ReplicationState::default();
                state.merge_target_statuses(statuses);
                state
            };
            let marker = self
                .store
                .delete_object(
                    &self.bucket,
                    &object,
                    ObjectOptions {
                        versioned: true,
                        delete_replication: Some(state(&recorded)),
                        ..Default::default()
                    },
                )
                .await
                .expect("create source marker");
            let version = marker.version_id.expect("marker version");
            let both = [self.kept.client.arn.clone(), self.old.client.arn.clone()];
            let mut queued = state(&queued);
            queued.replicate_decision_str = replicate_decision_for_admitted_targets(&both).to_string();
            let task = DeletedObjectReplicationInfo {
                bucket: self.bucket.clone(),
                delete_object: ReplicationDeletedObject {
                    object_name: object.clone(),
                    delete_marker: true,
                    delete_marker_version_id: Some(version),
                    delete_marker_mtime: marker.mod_time,
                    replication_state: Some(queued),
                    ..Default::default()
                },
                op_type: if path == MarkerPath::Live {
                    ReplicationType::Delete
                } else {
                    ReplicationType::Heal
                },
                heal_target_arns: if path == MarkerPath::Heal { both.to_vec() } else { Vec::new() },
                ..Default::default()
            };
            for target in [&self.kept, &self.old] {
                target.deletes.store(0, std::sync::atomic::Ordering::SeqCst);
            }
            MarkerWork {
                object,
                version,
                path,
                task,
            }
        }

        fn start(&self, work: &MarkerWork) -> tokio::task::JoinHandle<DeleteReplicationAttempt> {
            use super::super::replication_filemeta_boundary::ReplicationWorkerOperation;

            let (store, work) = (self.store.clone(), work.clone());
            tokio::spawn(async move {
                if work.path != MarkerPath::MrfReplay {
                    return replicate_delete_attempt(&work.task, store, false).await;
                }
                let entry = work.task.to_mrf_entry();
                let mut retained = Vec::new();
                match super::super::replication_pool::replay_mrf_reconstructed_delete(&entry, &store, &mut retained).await {
                    Some(ReplicationQueueAdmission::Queued) if retained.is_empty() => DeleteReplicationAttempt::Completed,
                    _ => DeleteReplicationAttempt::SourceDeferred,
                }
            })
        }

        async fn run(&self, work: &MarkerWork) -> DeleteReplicationAttempt {
            self.start(work).await.expect("marker attempt")
        }

        async fn source(&self, work: &MarkerWork) -> ReplicationState {
            read_source_delete_marker(&*self.store, &self.bucket, &work.object, work.version)
                .await
                .expect("source marker")
                .replication_state()
        }

        /// DELETE requests that `kept` and `old` received.
        fn deletes(&self) -> (usize, usize) {
            let count = |target: &MarkerTarget| target.deletes.load(std::sync::atomic::Ordering::SeqCst);
            (count(&self.kept), count(&self.old))
        }

        fn stop(self) {
            self.kept.stop();
            self.old.stop();
        }
    }

    const MARKER_PATHS: [MarkerPath; 3] = [MarkerPath::Live, MarkerPath::Heal, MarkerPath::MrfReplay];

    /// The rule of a target is removed while its marker is queued, or while the
    /// attempt waits for the replication lock. The target is not sent the
    /// marker, and its status is dropped. Removed after the marker was sent, the
    /// rule still keeps the result out of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_marker_is_not_sent_to_a_target_whose_rule_is_gone() {
        use super::super::replication_storage_boundary::StorageNamespaceLocking;
        use ReplicationStatusType::{Completed, Pending};
        use std::sync::atomic::Ordering;

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Removed {
            Queued,
            Waiting,
            Sent,
        }

        let mut lab = MarkerLab::new().await;
        for path in MARKER_PATHS {
            for removed in [Removed::Queued, Removed::Waiting, Removed::Sent] {
                for recorded in [true, false] {
                    let case = format!("{path:?}, rule removed: {removed:?}, target recorded: {recorded}");
                    lab.set_rule(Some(true)).await;
                    let stored = lab.statuses(Completed, recorded.then_some(Pending));
                    let queued = lab.statuses(Completed, Some(Pending));
                    let work = lab.queue(path, stored, queued).await;
                    let outcome = match removed {
                        Removed::Queued => {
                            lab.set_rule(Some(false)).await;
                            lab.run(&work).await
                        }
                        Removed::Waiting => {
                            let held = lab
                                .store
                                .new_ns_lock(&lab.bucket, &replication_lock_key(&work.object, Some(work.version)))
                                .await
                                .expect("replication lock")
                                .get_write_lock_quiet(TokioDuration::from_secs(5))
                                .await
                                .expect("hold replication lock");
                            let attempt = lab.start(&work);
                            tokio::time::sleep(TokioDuration::from_millis(300)).await;
                            assert!(!attempt.is_finished(), "{case}: the attempt must wait for the lock");
                            lab.set_rule(Some(false)).await;
                            drop(held);
                            attempt.await.expect("marker attempt")
                        }
                        Removed::Sent => {
                            lab.old.holding.store(true, Ordering::SeqCst);
                            let attempt = lab.start(&work);
                            while lab.deletes().1 == 0 {
                                tokio::time::sleep(TokioDuration::from_millis(5)).await;
                            }
                            lab.set_rule(Some(false)).await;
                            lab.old.holding.store(false, Ordering::SeqCst);
                            attempt.await.expect("marker attempt")
                        }
                    };
                    let sent = removed == Removed::Sent;
                    assert_eq!(outcome, DeleteReplicationAttempt::Completed, "{case}");
                    assert_eq!(lab.deletes(), (0, usize::from(sent)), "{case}");
                    let source = lab.source(&work).await;
                    assert_eq!(source.targets, lab.statuses(Completed, None), "{case}");
                    assert_eq!(
                        source
                            .target_delete_marker_version_ids
                            .get(&lab.old.client.arn)
                            .map(String::as_str),
                        sent.then_some("assigned"),
                        "{case}: a later purge needs the version id that the target assigned"
                    );
                }
            }
        }
        lab.stop();
    }

    /// A marker from before its rule has no status at all. The result of its
    /// first target is recorded, with the version id that the target assigned,
    /// even if the configuration cannot be read by then: nothing else would
    /// keep the marker from being sent again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_marker_without_a_status_records_its_first_target() {
        use ReplicationStatusType::Completed;
        use std::sync::atomic::Ordering;

        let mut lab = MarkerLab::new().await;
        lab.set_rule(Some(true)).await;
        let mut work = lab.queue(MarkerPath::Heal, HashMap::new(), HashMap::new()).await;
        work.task.heal_target_arns = vec![lab.old.client.arn.clone()];
        lab.old.holding.store(true, Ordering::SeqCst);
        let attempt = lab.start(&work);
        while lab.deletes().1 == 0 {
            tokio::time::sleep(TokioDuration::from_millis(5)).await;
        }
        lab.set_rule(None).await;
        lab.old.holding.store(false, Ordering::SeqCst);
        assert_eq!(attempt.await.expect("marker attempt"), DeleteReplicationAttempt::Completed);
        let source = lab.source(&work).await;
        assert_eq!(source.targets, HashMap::from([(lab.old.client.arn.clone(), Completed)]));
        assert_eq!(
            source
                .target_delete_marker_version_ids
                .get(&lab.old.client.arn)
                .map(String::as_str),
            Some("assigned")
        );
        lab.stop();
    }

    /// The only target of a marker loses its rule while the marker is being
    /// sent. The marker keeps a status, and that is the result.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn the_last_status_of_a_marker_takes_its_result() {
        use ReplicationStatusType::{Completed, Failed, Pending};
        use std::sync::atomic::Ordering;

        let mut lab = MarkerLab::new().await;
        for refuses in [false, true] {
            lab.set_rule(Some(true)).await;
            lab.old.refusing.store(refuses, Ordering::SeqCst);
            let only = |status| HashMap::from([(lab.old.client.arn.clone(), status)]);
            let (pending, result) = (only(Pending), only(if refuses { Failed } else { Completed }));
            let mut work = lab.queue(MarkerPath::Live, pending.clone(), pending).await;
            work.task
                .delete_object
                .replication_state
                .get_or_insert_default()
                .replicate_decision_str =
                replicate_decision_for_admitted_targets(std::slice::from_ref(&lab.old.client.arn)).to_string();
            lab.old.holding.store(true, Ordering::SeqCst);
            let attempt = lab.start(&work);
            while lab.deletes().1 == 0 {
                tokio::time::sleep(TokioDuration::from_millis(5)).await;
            }
            set_owed_targets(&lab.store, &lab.bucket, &["arn:rustfs:replication::other:dst"]).await;
            lab.old.holding.store(false, Ordering::SeqCst);
            attempt.await.expect("marker attempt");
            assert_eq!(lab.source(&work).await.targets, result, "refuses {refuses}");
        }
        lab.stop();
    }

    /// While the configuration cannot be read, a marker is sent to the targets
    /// it records. One that it does not record may have been given up: it is
    /// sent nothing and the work is kept, also beside a target that is served.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn an_unreadable_configuration_keeps_the_marker_for_a_lost_target() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        let mut lab = MarkerLab::new().await;
        for path in MARKER_PATHS {
            for kept in [Completed, Failed] {
                for recorded in [true, false] {
                    let case = format!("{path:?}, kept {kept:?}, target recorded: {recorded}");
                    lab.set_rule(Some(true)).await;
                    let stored = lab.statuses(kept.clone(), recorded.then_some(Pending));
                    let queued = lab.statuses(kept.clone(), Some(Pending));
                    let work = lab.queue(path, stored, queued).await;
                    lab.set_rule(None).await;
                    let outcome = lab.run(&work).await;
                    let expected = if recorded {
                        DeleteReplicationAttempt::Completed
                    } else {
                        DeleteReplicationAttempt::SourceDeferred
                    };
                    assert_eq!(outcome, expected, "{case}");
                    assert_eq!(lab.deletes(), (usize::from(kept == Failed), usize::from(recorded)), "{case}");
                    assert_eq!(
                        lab.source(&work).await.targets,
                        lab.statuses(Completed, recorded.then_some(Completed)),
                        "{case}"
                    );
                }
            }
        }
        lab.stop();
    }

    /// A marker lost the status of a target whose rule was removed and
    /// restored. The target is sent the marker, unless it had completed before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_marker_reaches_a_target_that_is_owed_again() {
        use ReplicationStatusType::{Completed, Failed, Pending};
        use std::sync::atomic::Ordering;

        let mut lab = MarkerLab::new().await;
        lab.set_rule(Some(true)).await;
        for path in MARKER_PATHS {
            for (queued, refuses) in [(Pending, false), (Failed, false), (Failed, true), (Completed, false)] {
                // An MRF entry does not say what was recorded when it was queued.
                if path == MarkerPath::MrfReplay && queued == Completed {
                    continue;
                }
                let case = format!("{path:?}, queued as {queued:?}, target refuses: {refuses}");
                lab.old.refusing.store(refuses, Ordering::SeqCst);
                let stored = lab.statuses(Completed, None);
                let sent = queued != Completed;
                let queued = lab.statuses(Completed, Some(queued));
                let work = lab.queue(path, stored, queued).await;
                let outcome = lab.run(&work).await;
                assert_eq!(outcome == DeleteReplicationAttempt::Completed, !refuses, "{case}");
                assert_eq!(lab.deletes(), (0, usize::from(sent)), "{case}");
                let result = if refuses { Failed } else { Completed };
                assert_eq!(lab.source(&work).await.targets, lab.statuses(Completed, Some(result)), "{case}");
            }
        }
        lab.stop();
    }

    /// The rule of a target goes while the marker is being sent and comes back
    /// later. The marker kept the version id that the target assigned, and the
    /// target is asked for it first: one that assigns its own ids would add
    /// another marker for a second request. The id alone proves nothing, since
    /// the target may have been emptied or replaced in the meantime.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_marker_with_a_known_target_version_is_not_sent_again() {
        use ReplicationStatusType::{Completed, Pending};
        use std::sync::atomic::Ordering;

        let mut lab = MarkerLab::new().await;
        for path in MARKER_PATHS {
            for later in [Some(false), None] {
                for emptied in [false, true] {
                    let case = format!("{path:?}, rule after sending: {later:?}, target emptied: {emptied}");
                    lab.set_rule(Some(true)).await;
                    let stored = lab.statuses(Completed, None);
                    let queued = lab.statuses(Completed, Some(Pending));
                    let work = lab.queue(path, stored, queued).await;
                    lab.old.holding.store(true, Ordering::SeqCst);
                    let attempt = lab.start(&work);
                    while lab.deletes().1 == 0 {
                        tokio::time::sleep(TokioDuration::from_millis(5)).await;
                    }
                    lab.set_rule(later).await;
                    lab.old.holding.store(false, Ordering::SeqCst);
                    // A result that may not be recorded keeps the work.
                    let expected = match later {
                        Some(_) => DeleteReplicationAttempt::Completed,
                        None => DeleteReplicationAttempt::SourceDeferred,
                    };
                    assert_eq!(attempt.await.expect("marker attempt"), expected, "{case}");
                    assert_eq!(lab.source(&work).await.targets, lab.statuses(Completed, None), "{case}");

                    lab.old.stores.store(!emptied, Ordering::SeqCst);
                    lab.set_rule(Some(true)).await;
                    lab.old
                        .client
                        .record_version_identity_capability(VersionIdentityCapability::MintsOwn);
                    assert_eq!(lab.run(&work).await, DeleteReplicationAttempt::Completed, "{case}");
                    assert_eq!(lab.deletes(), (0, 1 + usize::from(emptied)), "{case}");
                    let source = lab.source(&work).await;
                    assert_eq!(source.targets, lab.statuses(Completed, Some(Completed)), "{case}");
                    assert_eq!(
                        source
                            .target_delete_marker_version_ids
                            .get(&lab.old.client.arn)
                            .map(String::as_str),
                        Some("assigned"),
                        "{case}"
                    );
                }
            }
        }
        lab.stop();
    }

    /// What the target answers for the version it assigned decides whether the
    /// marker is sent again. A resync is finished either way once the target
    /// holds the marker.
    #[tokio::test]
    async fn a_marker_is_sent_again_only_if_the_target_has_definitely_lost_it() {
        use ReplicationStatusType::{Completed, Failed};

        for op_type in [ReplicationType::Heal, ReplicationType::ExistingObject] {
            for (answer, marker, sent, status) in [
                ("405 Method Not Allowed", true, false, Completed),
                ("200 OK", true, false, Completed),
                // Not a marker: sending one would hide what is there.
                ("200 OK", false, false, Failed),
                ("404 Not Found", false, true, Completed),
                // An id of another target.
                ("400 Bad Request", false, true, Completed),
                ("403 Forbidden", false, false, Failed),
            ] {
                let case = format!("{op_type:?}, HEAD answers {answer}, marker {marker}");
                let (endpoint, server) = spawn_scripted_target_server(usize::MAX, move |line| {
                    if line.starts_with("HEAD ") {
                        let marker = if marker { "x-amz-delete-marker: true\r\n" } else { "" };
                        format!("HTTP/1.1 {answer}\r\n{marker}Content-Length: 0\r\nConnection: close\r\n\r\n")
                    } else {
                        "HTTP/1.1 204 No Content\r\nx-amz-version-id: second\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_owned()
                    }
                });
                let mut target = test_target_client(endpoint.clone());
                Arc::get_mut(&mut target).expect("unique test client").reset_id = "reset".to_owned();
                target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
                register_test_target(&target).await;
                let work = DeletedObjectReplicationInfo {
                    bucket: "source".to_owned(),
                    delete_object: ReplicationDeletedObject {
                        object_name: "marker".to_owned(),
                        delete_marker: true,
                        delete_marker_version_id: Some(Uuid::new_v4()),
                        delete_marker_mtime: Some(OffsetDateTime::now_utc()),
                        replication_state: Some(ReplicationState {
                            target_delete_marker_version_ids: HashMap::from([(target.arn.clone(), "first".to_owned())]),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    op_type,
                    ..Default::default()
                };
                let result = replicate_delete_to_target(&work, target, None).await;
                stop_scripted_target_server(&endpoint);
                let seen = server.join().expect("marker target server");
                assert_eq!(result.replication_status, status, "{case}: {:?}", result.error);
                assert_eq!(seen.iter().any(|line| line.starts_with("DELETE ")), sent, "{case}: {seen:?}");
                assert!(seen.iter().any(|line| line.contains("versionId=first")), "{case}: {seen:?}");
                let resynced = op_type == ReplicationType::ExistingObject && status == Completed;
                assert_eq!(result.resync_timestamp.ends_with(";reset"), resynced, "{case}");
            }
        }
    }

    /// Where to look for a marker that was sent before.
    #[test]
    fn a_recorded_target_version_locates_only_the_same_marker() {
        use VersionIdentityCapability::{Adopts, MintsOwn};

        let marker = |version: Option<Uuid>, corrupt: bool| ReplicationDeletedObject {
            delete_marker: true,
            delete_marker_version_id: version,
            replication_state: Some(ReplicationState {
                target_delete_marker_version_ids: HashMap::from([("arn:a".to_owned(), "assigned".to_owned())]),
                target_delete_marker_version_ids_corrupt: corrupt,
                ..Default::default()
            }),
            ..Default::default()
        };
        let version = Some(Uuid::from_u128(1));
        let mut purge = marker(None, false);
        purge.version_id = version;
        for (case, delete, arn, capability, found) in [
            ("sent before", marker(version, false), "arn:a", MintsOwn, true),
            ("another target", marker(version, false), "arn:b", MintsOwn, false),
            ("addressed by the source id", marker(version, false), "arn:a", Adopts, false),
            ("a null marker", marker(Some(Uuid::nil()), false), "arn:a", MintsOwn, false),
            ("inconsistent ids", marker(version, true), "arn:a", MintsOwn, false),
            ("a purge", purge, "arn:a", MintsOwn, false),
        ] {
            let expected = found.then(|| "assigned".to_owned());
            assert_eq!(assigned_marker_version(&delete, arn, capability), expected, "{case}");
        }
    }

    /// A marker that is removed from the source is purged from the targets it
    /// was sent to, right after the attempt and by a later replay. A target
    /// without a rule was not sent it, or was given up since.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_removed_marker_is_not_purged_from_a_given_up_target() {
        use super::super::replication_storage_boundary::ObjectOperations;
        use ReplicationStatusType::{Completed, Failed};

        let mut lab = MarkerLab::new().await;
        for owed in [false, true] {
            lab.set_rule(Some(owed)).await;
            let statuses = lab.statuses(Failed, Some(Failed));
            let work = lab.queue(MarkerPath::Heal, statuses.clone(), statuses).await;
            assert_eq!(lab.run(&work).await, DeleteReplicationAttempt::Completed);
            assert_eq!(lab.deletes(), (1, usize::from(owed)));
            assert_eq!(lab.source(&work).await.targets, lab.statuses(Completed, owed.then_some(Completed)));
            lab.store
                .delete_object(
                    &lab.bucket,
                    &work.object,
                    ObjectOptions {
                        versioned: true,
                        version_id: Some(work.version.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("remove the source marker");
            let purged = async {
                while lab.deletes().0 < 2 || lab.deletes().1 < usize::from(owed) * 2 {
                    tokio::time::sleep(TokioDuration::from_millis(20)).await;
                }
            };
            tokio::time::timeout(DELETE_MARKER_PURGE_WATCH_INTERVAL * 5, purged)
                .await
                .expect("the marker must be purged from the targets that were sent it");
            // The other target would follow in the same pass.
            tokio::time::sleep(TokioDuration::from_millis(300)).await;
            assert_eq!(lab.deletes(), (2, usize::from(owed) * 2), "watched, owed {owed}");

            let replay = MarkerWork {
                path: MarkerPath::MrfReplay,
                ..work
            };
            assert_eq!(lab.run(&replay).await, DeleteReplicationAttempt::Completed);
            assert_eq!(lab.deletes(), (3, usize::from(owed) * 3), "replayed, owed {owed}");
        }
        lab.stop();
    }

    /// The marker can be removed, or replaced by an object, while an attempt
    /// waits for the replication lock. The attempt sent the marker all the same,
    /// which on a suspended bucket hides the new object on the target. It must
    /// neither send the marker nor touch what the source holds now.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_marker_that_changes_before_the_lock_is_neither_sent_nor_written_back() {
        use super::super::replication_metadata_boundary::{
            bucket_metadata_sys_of, init_bucket_metadata_sys, set_bucket_metadata_in,
            test_support::isolated_store_over_temp_disks,
        };
        use super::super::replication_storage_boundary::{
            BucketOperations, MakeBucketOptions, ObjectIO, ObjectOperations, PutObjReader, StorageNamespaceLocking,
        };

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        runtime_sources::set_test_object_layer(store.clone()).await;

        for replaced in [false, true] {
            let case = if replaced { "replaced" } else { "removed" };
            let bucket = format!("marker-{case}-{}", Uuid::new_v4());
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        versioning_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create source bucket");
            let (endpoint, server) = spawn_scripted_target_server(usize::MAX, |line| {
                empty_response(if line.starts_with("HEAD ") {
                    "404 Not Found"
                } else {
                    "204 No Content"
                })
            });
            let mut target = test_target_client(endpoint.clone());
            Arc::get_mut(&mut target).expect("unique test client").source_bucket = bucket.clone();
            target.record_version_identity_capability(VersionIdentityCapability::Adopts);
            let arn = target.arn.clone();

            let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
            let mut metadata = (*sys.read().await.get(&bucket).await.expect("bucket metadata")).clone();
            metadata.replication_config_xml = format!(
                "<ReplicationConfiguration><Role></Role><Rule><ID>rule</ID><Priority>1</Priority><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><Destination><Bucket>{arn}</Bucket></Destination></Rule></ReplicationConfiguration>"
            )
            .into_bytes();
            if replaced {
                metadata.versioning_config_xml =
                    b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec();
            }
            set_bucket_metadata_in(&store.ctx, metadata)
                .await
                .expect("install bucket configuration");
            register_test_target(&target).await;

            let versioning = ObjectOptions {
                versioned: !replaced,
                version_suspended: replaced,
                ..Default::default()
            };
            let marker = store
                .delete_object(&bucket, "held", versioning.clone())
                .await
                .expect("create source marker");
            let version = marker.version_id.unwrap_or_default();
            assert_eq!(version.is_nil(), replaced, "{case}: only a suspended bucket writes the null marker");
            let current = read_source_delete_marker(&*store, &bucket, "held", version)
                .await
                .expect("read source marker");
            assert!(
                current.delete_marker && current.version_id == Some(version),
                "{case}: the check before the lock must accept the marker"
            );
            let work = DeletedObjectReplicationInfo {
                bucket: bucket.clone(),
                delete_object: ReplicationDeletedObject {
                    object_name: "held".to_owned(),
                    delete_marker: true,
                    delete_marker_version_id: Some(version),
                    delete_marker_mtime: marker.mod_time,
                    replication_state: Some(ReplicationState {
                        replicate_decision_str: replicate_decision_for_admitted_targets(std::slice::from_ref(&arn)).to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                op_type: ReplicationType::Heal,
                heal_target_arns: vec![arn.clone()],
                ..Default::default()
            };

            // Hold the replication lock until the attempt has passed its first
            // check and waits, then change the source.
            let held = store
                .new_ns_lock(&bucket, &replication_lock_key("held", Some(version).filter(|id| !id.is_nil())))
                .await
                .expect("replication lock")
                .get_write_lock_quiet(TokioDuration::from_secs(5))
                .await
                .expect("hold replication lock");
            let attempt = tokio::spawn({
                let store = store.clone();
                async move { replicate_delete_attempt(&work, store, false).await }
            });
            tokio::time::sleep(TokioDuration::from_millis(500)).await;
            assert!(!attempt.is_finished(), "{case}: the attempt must wait for the lock");
            if replaced {
                let mut body = PutObjReader::from_vec(b"new object".to_vec());
                store
                    .put_object(&bucket, "held", &mut body, &versioning)
                    .await
                    .expect("replace the null marker");
            } else {
                store
                    .delete_object(
                        &bucket,
                        "held",
                        ObjectOptions {
                            version_id: Some(version.to_string()),
                            ..versioning.clone()
                        },
                    )
                    .await
                    .expect("remove the marker");
            }
            drop(held);
            let outcome = attempt.await.expect("attempt task");

            let source = read_source_delete_marker(&*store, &bucket, "held", version).await;
            stop_scripted_target_server(&endpoint);
            let seen = server.join().expect("target requests");
            if replaced {
                let source = source.expect("the new object must survive");
                assert!(!source.delete_marker, "the null marker must not replace the new object");
                assert_eq!(source.size, b"new object".len() as i64);
                assert!(seen.is_empty(), "a replaced marker must not be sent: {seen:?}");
            } else {
                let error = source.expect_err("a removed marker must not come back");
                assert!(is_err_object_not_found(&error) || is_err_version_not_found(&error), "{error}");
                // Only the purge of a copy delivered earlier, by version id.
                assert!(!seen.is_empty(), "the removed marker must be purged from the target");
                assert!(
                    seen.iter()
                        .all(|line| line.starts_with("DELETE ") && line.contains("versionId=")),
                    "a removed marker must not be sent: {seen:?}"
                );
            }
            assert_eq!(outcome, DeleteReplicationAttempt::Completed, "{case}");
        }
    }

    /// An attempt for some of a marker's targets reports the marker's status,
    /// whatever kind of attempt it is: a later target succeeding while the
    /// first still fails leaves the marker FAILED.
    #[test]
    fn a_partial_marker_attempt_reports_the_merged_status() {
        use ReplicationStatusType::{Completed, Failed};

        let merged = ReplicationState {
            replication_status_internal: Some("arn:first=FAILED;arn:later=COMPLETED;".to_owned()),
            targets: HashMap::from([("arn:first".to_owned(), Failed), ("arn:later".to_owned(), Completed)]),
            ..Default::default()
        };
        for scoped in [false, true] {
            assert_eq!(reported_delete_status(scoped, false, &merged, &Completed), Failed);
        }
        // A version purge outside the journal keeps reporting its own result.
        assert_eq!(reported_delete_status(false, true, &merged, &Completed), Completed);
    }

    #[tokio::test]
    async fn resync_verification_preserves_latest_head_error() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.contains("versionId=") {
                empty_response("404 Not Found")
            } else {
                empty_response("403 Forbidden")
            }
        });
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let mut roi = delete_marker_roi();
        roi.target_statuses
            .insert(target.arn.clone(), ReplicationStatusType::Completed);
        let head = head_object_for_worker(&target, &target.bucket, &roi.name, resync_head_version(&roi, &target.arn)).await;
        let mut st = TargetReplicationResyncStatus::default();
        let (_, err) = verify_resync_head_result(head, &roi, None, &mut st, &target).await;
        assert_eq!((st.replicated_count, st.failed_count), (0, 1));
        assert!(matches!(err, Some(ResyncVerificationError::Head(err)) if has_raw_status(&err, 403)));
        assert!(!server.join().expect("target requests")[1].contains("versionId="));
    }

    #[tokio::test]
    async fn resync_verification_fails_missing_delete_marker() {
        for capability in [VersionIdentityCapability::Unknown, VersionIdentityCapability::Adopts] {
            let (endpoint, server) = spawn_scripted_target_server(1, |_| empty_response("404 Not Found"));
            let target = test_target_client(endpoint);
            target.record_version_identity_capability(capability);
            let roi = delete_marker_roi();
            let mut st = TargetReplicationResyncStatus::default();
            let version = roi.version_id.expect("marker version").to_string();
            let head = head_object_for_worker(&target, &target.bucket, &roi.name, Some(version.clone())).await;
            let (size, err) = verify_resync_head_result(head, &roi, None, &mut st, &target).await;

            assert!(err.is_some(), "a missing marker must fail resync for {capability:?}");
            assert_eq!((size, st.replicated_count, st.failed_count), (0, 0, 1));
            assert!(server.join().expect("target requests")[0].contains(&format!("versionId={version}")));
        }
    }

    #[tokio::test]
    async fn resync_verification_requires_marker_evidence_on_successful_head() {
        let target = test_target_client("http://127.0.0.1:1".to_string());
        for (roi, marker, success) in [
            (delete_marker_roi(), None, false),
            (delete_marker_roi(), Some(true), true),
            (marker_purge_roi(VersionPurgeStatusType::Pending), None, false),
            (marker_purge_roi(VersionPurgeStatusType::Failed), Some(true), false),
        ] {
            let head = HeadObjectOutput::builder().set_delete_marker(marker).build();
            let mut st = TargetReplicationResyncStatus::default();
            let (size, err) = verify_resync_head_result(Ok(head), &roi, None, &mut st, &target).await;
            assert_eq!(err.is_none(), success);
            assert_eq!((size, st.replicated_count, st.failed_count), (0, i64::from(success), i64::from(!success)));
        }
    }

    #[tokio::test]
    async fn resync_verification_checks_latest_after_404_only_on_own_id_targets() {
        for (latest, success) in [
            (empty_response("404 Not Found"), false),
            (empty_response("200 OK"), false),
            (
                "HTTP/1.1 404 Not Found\r\nX-Amz-Delete-Marker: true\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_owned(),
                true,
            ),
        ] {
            let (endpoint, server) = spawn_scripted_target_server(2, move |line| {
                if line.contains("versionId=") {
                    empty_response("404 Not Found")
                } else {
                    latest.clone()
                }
            });
            let target = test_target_client(endpoint);
            target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
            let mut roi = delete_marker_roi();
            roi.target_statuses
                .insert(target.arn.clone(), ReplicationStatusType::Completed);
            let mut st = TargetReplicationResyncStatus::default();
            let head = head_object_for_worker(&target, &target.bucket, &roi.name, roi.version_id.map(|id| id.to_string())).await;
            let (_, err) = verify_resync_head_result(head, &roi, None, &mut st, &target).await;
            assert_eq!(err.is_none(), success);
            assert_eq!((st.replicated_count, st.failed_count), (i64::from(success), i64::from(!success)));
            assert!(!server.join().expect("target requests")[1].contains("versionId="));
        }
    }

    #[tokio::test]
    async fn resync_verification_uses_recorded_marker_id_for_creation_and_purge() {
        for (roi, success) in [
            (delete_marker_roi(), false),
            (marker_purge_roi(VersionPurgeStatusType::Pending), true),
        ] {
            let (endpoint, server) = spawn_scripted_target_server(1, |_| empty_response("404 Not Found"));
            let target = test_target_client(endpoint);
            target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
            let mut roi = roi;
            let mut state = ReplicationState::default();
            state
                .target_delete_marker_version_ids
                .insert(target.arn.clone(), "assigned-marker".to_owned());
            roi.replication_state = Some(state);
            let mut st = TargetReplicationResyncStatus::default();
            let head = head_object_for_worker(&target, &target.bucket, &roi.name, resync_head_version(&roi, &target.arn)).await;
            let (_, err) = verify_resync_head_result(head, &roi, None, &mut st, &target).await;
            assert_eq!(err.is_none(), success);
            assert_eq!((st.replicated_count, st.failed_count), (i64::from(success), i64::from(!success)));
            assert!(server.join().expect("target requests")[0].contains("versionId=assigned-marker"));
        }
    }

    #[tokio::test]
    async fn resync_verification_requires_marker_header_on_versionless_head() {
        for (marker, confirmed, success) in [
            ("", true, false),
            ("X-Amz-Delete-Marker: true\r\n", false, false),
            ("X-Amz-Delete-Marker: true\r\n", true, true),
        ] {
            let (endpoint, server) = spawn_scripted_target_server(1, move |_| {
                format!("HTTP/1.1 404 Not Found\r\n{marker}Content-Length: 0\r\nConnection: close\r\n\r\n")
            });
            let target = test_target_client(endpoint);
            let mut roi = ReplicateObjectInfo {
                version_id: None,
                ..delete_marker_roi()
            };
            if confirmed {
                roi.target_statuses
                    .insert(target.arn.clone(), ReplicationStatusType::Completed);
            }
            let head = head_object_for_worker(&target, &target.bucket, &roi.name, resync_head_version(&roi, &target.arn)).await;
            assert_eq!(verify_resync_marker_head(head, &roi, &target).await.is_ok(), success);
            assert!(!server.join().expect("target requests")[0].contains("versionId="));
        }
    }

    /// A target answers `HEAD ?versionId=<delete marker>` with a bodiless
    /// 405, so the SDK reports no error code. That is the marker having
    /// propagated, not a failure (rustfs/backlog#2479).
    #[tokio::test]
    async fn resync_verification_accepts_bodiless_405_for_delete_marker() {
        let (endpoint, server) = spawn_head_status_server(405);
        let target = test_target_client(endpoint);
        let roi = delete_marker_roi();
        let mut st = TargetReplicationResyncStatus::default();

        let head_result =
            head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, roi.version_id.map(|v| v.to_string())).await;
        assert_eq!(
            head_result
                .as_ref()
                .err()
                .and_then(|err| err.as_service_error())
                .and_then(|se| se.code()),
            None,
            "the fixture must reproduce the codeless 405 the SDK yields for a bodiless HEAD"
        );
        let (size, err) = verify_resync_head_result(head_result, &roi, None, &mut st, &target).await;

        assert!(err.is_none(), "{err:?}");
        assert_eq!((size, st.replicated_count, st.failed_count), (0, 1, 0));
        server.join().expect("test HTTP server should finish");
    }

    fn marker_purge_roi(status: VersionPurgeStatusType) -> ReplicateObjectInfo {
        ReplicateObjectInfo {
            version_purge_status: status,
            ..delete_marker_roi()
        }
    }

    /// A pending or failed marker-version purge is verified by absence: the
    /// same bodiless 405 that proves a created marker propagated proves a
    /// purged marker is still on the target, so it must stay failed.
    #[tokio::test]
    async fn resync_verification_keeps_marker_purge_failed_when_target_still_answers_405() {
        for status in [VersionPurgeStatusType::Pending, VersionPurgeStatusType::Failed] {
            let (endpoint, server) = spawn_head_status_server(405);
            let target = test_target_client(endpoint);
            let roi = marker_purge_roi(status.clone());
            let mut st = TargetReplicationResyncStatus::default();

            let head_result =
                head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, roi.version_id.map(|v| v.to_string())).await;
            let (size, err) = verify_resync_head_result(head_result, &roi, None, &mut st, &target).await;

            assert!(err.is_some(), "a 405 must not count as a completed purge ({status:?})");
            assert_eq!((size, st.replicated_count, st.failed_count), (0, 0, 1), "{status:?}");
            server.join().expect("test HTTP server should finish");
        }
    }

    /// Absence on the target is what completes a marker-version purge.
    #[tokio::test]
    async fn resync_verification_accepts_marker_purge_when_target_answers_404() {
        let (endpoint, server) = spawn_head_status_server(404);
        let target = test_target_client(endpoint);
        let roi = marker_purge_roi(VersionPurgeStatusType::Pending);
        let mut st = TargetReplicationResyncStatus::default();

        let head_result =
            head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, roi.version_id.map(|v| v.to_string())).await;
        let (size, err) = verify_resync_head_result(head_result, &roi, None, &mut st, &target).await;

        assert!(err.is_none(), "{err:?}");
        assert_eq!((size, st.replicated_count, st.failed_count), (0, 1, 0));
        server.join().expect("test HTTP server should finish");
    }

    /// Ambiguous HEAD failures still leave the delete marker unverified.
    #[tokio::test]
    async fn resync_verification_still_fails_delete_marker_on_ambiguous_head_error() {
        let (endpoint, server) = spawn_head_status_server(503);
        let target = test_target_client(endpoint);
        let roi = delete_marker_roi();
        let mut st = TargetReplicationResyncStatus::default();

        let head_result =
            head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, roi.version_id.map(|v| v.to_string())).await;
        let (size, err) = verify_resync_head_result(head_result, &roi, None, &mut st, &target).await;

        assert!(err.is_some(), "a 503 must not count as a propagated delete marker");
        assert_eq!((size, st.replicated_count, st.failed_count), (0, 0, 1));
        server.join().expect("test HTTP server should finish");
    }

    /// A force-delete the peer rejects must reach the replication failure
    /// counters. A replicated force-delete used to only log the rejection, so
    /// `replication status` reported zero failures while the sites diverged.
    #[tokio::test]
    async fn force_delete_target_outcomes_reach_replication_stats() {
        let stats = super::super::replication_state::ReplicationStats::new();
        let denied = force_delete_target_info(
            ReplicationType::Delete,
            "arn:rustfs:replication::denied:bucket",
            "http://peer-a:9000",
            false,
            Err("remove_object failed: AccessDenied".to_string()),
        );
        assert_eq!(denied.replication_status, ReplicationStatusType::Failed);
        assert_eq!(denied.prev_replication_status, ReplicationStatusType::Pending);
        assert_eq!(denied.error.as_deref(), Some("remove_object failed: AccessDenied"));

        let accepted = force_delete_target_info(
            ReplicationType::Heal,
            "arn:rustfs:replication::accepted:bucket",
            "https://peer-b:9000",
            true,
            Ok(std::time::Duration::from_millis(3)),
        );
        assert_eq!(accepted.replication_status, ReplicationStatusType::Completed);
        assert!(accepted.error.is_none());

        for target in [&denied, &accepted] {
            stats
                .update(
                    "bucket",
                    target,
                    target.replication_status.clone(),
                    target.prev_replication_status.clone(),
                )
                .await;
        }

        let bucket_stats = stats.get("bucket").await;
        let denied_stat = bucket_stats.stats.get(&denied.arn).expect("denied target: stats entry");
        assert_eq!((denied_stat.failed.count, denied_stat.replicated_count), (1, 0));
        let accepted_stat = bucket_stats.stats.get(&accepted.arn).expect("accepted target: stats entry");
        assert_eq!((accepted_stat.failed.count, accepted_stat.replicated_count), (0, 1));
    }

    /// AWS answers `HEAD ?versionId=<source marker id>` with a bodiless 400.
    /// After an acknowledged delivery, verify the latest marker through
    /// the versionless 404 with `x-amz-delete-marker: true`.
    #[tokio::test]
    async fn resync_verification_accepts_latest_delete_marker_when_target_rejects_source_id() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.contains("versionId=") {
                empty_response("400 Bad Request")
            } else {
                "HTTP/1.1 404 Not Found\r\nX-Amz-Delete-Marker: true\r\nX-Amz-Version-Id: target-marker\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string()
            }
        });
        let target = test_target_client(endpoint);
        let mut roi = delete_marker_roi();
        roi.target_statuses
            .insert(target.arn.clone(), ReplicationStatusType::Completed);
        let mut st = TargetReplicationResyncStatus::default();

        let head_result =
            head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, roi.version_id.map(|v| v.to_string())).await;
        let (size, err) = verify_resync_head_result(head_result, &roi, None, &mut st, &target).await;

        assert!(err.is_none(), "{err:?}");
        assert_eq!((size, st.replicated_count, st.failed_count), (0, 1, 0));
        let seen = server.join().expect("test HTTP server should finish");
        assert!(!seen[1].contains("versionId="), "the re-check must address the latest version: {seen:?}");
    }

    /// A live latest version on a target that rejects the source id means the
    /// marker has not propagated: the verification stays failed.
    #[tokio::test]
    async fn resync_verification_fails_delete_marker_when_latest_target_version_is_live() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.contains("versionId=") {
                empty_response("400 Bad Request")
            } else {
                empty_response("200 OK")
            }
        });
        let target = test_target_client(endpoint);
        let mut roi = delete_marker_roi();
        roi.target_statuses
            .insert(target.arn.clone(), ReplicationStatusType::Completed);
        let mut st = TargetReplicationResyncStatus::default();

        let head_result =
            head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, roi.version_id.map(|v| v.to_string())).await;
        let (size, err) = verify_resync_head_result(head_result, &roi, None, &mut st, &target).await;

        assert!(err.is_some(), "a live latest version must not verify the marker");
        assert_eq!((size, st.replicated_count, st.failed_count), (0, 0, 1));
        server.join().expect("test HTTP server should finish");
    }

    /// A bodiless 403 may be a genuine permission denial: it is not evidence
    /// that the target mints its own ids, so no latest-version re-check runs.
    #[tokio::test]
    async fn resync_verification_keeps_delete_marker_failed_on_bodiless_403() {
        let (endpoint, server) = spawn_scripted_target_server(1, |_| empty_response("403 Forbidden"));
        let target = test_target_client(endpoint);
        let roi = delete_marker_roi();
        let mut st = TargetReplicationResyncStatus::default();

        let head_result =
            head_object_for_worker(target.as_ref(), &target.bucket, &roi.name, roi.version_id.map(|v| v.to_string())).await;
        let (size, err) = verify_resync_head_result(head_result, &roi, None, &mut st, &target).await;

        assert!(err.is_some(), "a 403 must not count as a propagated delete marker");
        assert_eq!((size, st.replicated_count, st.failed_count), (0, 0, 1));
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "{seen:?}");
    }

    /// Serves exactly `requests` connections, answering each from
    /// `respond(request_line)`, and returns the request lines it saw. Reads
    /// the whole request (headers plus `Content-Length` body, honoring
    /// `Expect: 100-continue`) so a PUT with a body is not cut off.
    fn spawn_scripted_target_server(
        requests: usize,
        respond: impl Fn(&str) -> String + Send + 'static,
    ) -> (String, std::thread::JoinHandle<Vec<String>>) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("test HTTP listener should bind");
        let endpoint = format!("http://{}", listener.local_addr().expect("test HTTP listener should have an address"));
        let handle = std::thread::spawn(move || {
            let mut seen = Vec::new();
            while seen.len() < requests {
                let (mut stream, _) = listener.accept().expect("test HTTP client should connect");
                let mut raw = Vec::new();
                let mut chunk = [0_u8; 8192];
                let header_end = loop {
                    let bytes_read = stream.read(&mut chunk).expect("test HTTP request should be read");
                    if bytes_read == 0 {
                        break raw.len();
                    }
                    raw.extend_from_slice(&chunk[..bytes_read]);
                    if let Some(position) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
                        break position + 4;
                    }
                };
                let head = String::from_utf8_lossy(&raw[..header_end]).to_string();
                let content_length = head
                    .lines()
                    .find_map(|line| {
                        line.split_once(':')
                            .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    })
                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if head.lines().any(|line| line.to_ascii_lowercase().starts_with("expect:")) && content_length > 0 {
                    stream
                        .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                        .expect("test HTTP continue should be written");
                }
                while raw.len() < header_end + content_length {
                    let bytes_read = stream.read(&mut chunk).expect("test HTTP body should be read");
                    if bytes_read == 0 {
                        break;
                    }
                    raw.extend_from_slice(&chunk[..bytes_read]);
                }
                let request_line = head.lines().next().unwrap_or_default().to_string();
                if request_line.starts_with(&format!("GET {SCRIPTED_SERVER_STOP_PATH} ")) {
                    break;
                }
                // Bucket heartbeats can interleave with the scripted object requests.
                if let Some(path) = request_line.strip_prefix("HEAD ")
                    && matches!(path.split([' ', '?']).next(), Some("/target-bucket" | "/target-bucket/"))
                {
                    stream
                        .write_all(empty_response("200 OK").as_bytes())
                        .expect("respond to heartbeat");
                    continue;
                }
                stream
                    .write_all(respond(&request_line).as_bytes())
                    .expect("test HTTP response should be written");
                seen.push(request_line);
            }
            seen
        });
        (endpoint, handle)
    }

    const SCRIPTED_SERVER_STOP_PATH: &str = "/__stop-scripted-server";

    /// Ends a [`spawn_scripted_target_server`] started with `usize::MAX`
    /// requests, for tests where the request count depends on SDK retries.
    fn stop_scripted_target_server(endpoint: &str) {
        use std::io::Write;

        let mut stream = std::net::TcpStream::connect(endpoint.trim_start_matches("http://"))
            .expect("test HTTP server should accept the stop request");
        stream
            .write_all(format!("GET {SCRIPTED_SERVER_STOP_PATH} HTTP/1.1\r\nHost: stop\r\n\r\n").as_bytes())
            .expect("stop request should be written");
    }

    fn empty_response(status: &str) -> String {
        format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
    }

    fn xml_response(status: &str, body: String) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn list_versions_response(version_ids: &[&str]) -> String {
        let versions = version_ids
            .iter()
            .enumerate()
            .map(|(index, version_id)| {
                format!(
                    "<Version><Key>object</Key><VersionId>{version_id}</VersionId><IsLatest>{}</IsLatest><LastModified>2026-09-06T10:00:0{index}.000Z</LastModified><ETag>&quot;{DRIFTED_ETAG}&quot;</ETag><Size>4</Size><StorageClass>STANDARD</StorageClass></Version>",
                    index == 0
                )
            })
            .collect::<String>();
        xml_response(
            "200 OK",
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>target-bucket</Name><Prefix>object</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{versions}</ListVersionsResult>"
            ),
        )
    }

    fn version_purge_dobj(arn: &str) -> DeletedObjectReplicationInfo {
        let mut state = ReplicationState::default();
        state.purge_targets.insert(arn.to_string(), VersionPurgeStatusType::Pending);
        DeletedObjectReplicationInfo {
            bucket: "source".to_string(),
            target_arn: arn.to_string(),
            delete_object: ReplicationDeletedObject {
                object_name: "object".to_string(),
                version_id: Some(Uuid::new_v4()),
                replication_state: Some(state),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn purge_source(ledger: &[(&str, &str)]) -> Arc<VersionPurgeSource> {
        Arc::new(VersionPurgeSource {
            info: ObjectInfo {
                etag: Some(DRIFTED_ETAG.to_string()),
                ..Default::default()
            },
            ledger: ledger
                .iter()
                .map(|(arn, version_id)| (arn.to_string(), version_id.to_string()))
                .collect(),
            ledger_corrupt: false,
            claimed_by_siblings: HashMap::new(),
        })
    }

    #[tokio::test]
    async fn version_purge_addresses_the_ledger_version_on_a_target_that_mints_own_ids() {
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            if line.starts_with("DELETE ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                empty_response("204 No Content")
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = version_purge_dobj(&target.arn);

        let rinfo =
            replicate_delete_to_target(&dobj, target.clone(), Some(purge_source(&[(&target.arn, DRIFTED_ASSIGNED_VERSION_ID)])))
                .await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", rinfo.error);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "the ledger id is addressed directly, without a lookup: {seen:?}");
        assert!(
            !seen[0].contains(&dobj.delete_object.version_id.unwrap().to_string()),
            "the source uuid must not be sent to a target that never had it: {}",
            seen[0]
        );
        assert!(
            target.version_identity_capability().version_addressing_unreliable(),
            "a ledger entry proves the target mints its own ids"
        );
    }

    #[tokio::test]
    async fn scanner_purge_of_hidden_data_uses_the_ledger_or_remains_pending() {
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            assert!(line.starts_with("DELETE ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")));
            empty_response("204 No Content")
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let mut delete = version_purge_dobj(&target.arn);
        delete.delete_object.delete_marker = true;
        delete.op_type = ReplicationType::Heal;
        let version = delete.delete_object.version_id.unwrap();
        assert_eq!(data_purge_version(&delete), Some(version));
        let missing = replicate_delete_to_target(&delete, target.clone(), None).await;
        assert_eq!(missing.version_purge_status, VersionPurgeStatusType::Failed);

        let mut metadata = HashMap::new();
        insert_str(
            &mut metadata,
            &format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{}", target.arn),
            DRIFTED_ASSIGNED_VERSION_ID.to_owned(),
        );
        let info = ObjectInfo {
            version_id: Some(version),
            delete_marker: true,
            data_blocks: 1,
            user_defined: Arc::new(metadata),
            ..Default::default()
        };
        assert!(matches!(
            purge_payload(&delete, version, Err(Error::FileVersionNotFound)),
            Err(DeleteReplicationAttempt::Completed)
        ));
        assert!(matches!(
            purge_payload(&delete, version, Err(Error::ErasureReadQuorum)),
            Err(DeleteReplicationAttempt::SourceDeferred)
        ));
        let source = purge_payload(&delete, version, Ok(info)).unwrap().map(Arc::new);
        let done = replicate_delete_to_target(&delete, target, source).await;
        assert_eq!(done.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", done.error);
        assert_eq!(server.join().unwrap().len(), 1);
        delete.delete_object.delete_marker_version_id = Some(version);
        assert_eq!(data_purge_version(&delete), None);
    }

    #[tokio::test]
    async fn purge_before_reconciliation_does_not_delete_an_independent_identical_version() {
        let (endpoint, server) = spawn_scripted_target_server(3, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
            } else if line.starts_with("HEAD ") {
                computed_etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, 4)
            } else {
                panic!("unexpected target mutation: {line}");
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let delete = version_purge_dobj(&target.arn);
        let version = delete.delete_object.version_id.unwrap();
        let baseline = target.replica_history_before_write("object").await.unwrap();
        let mut metadata = HashMap::new();
        insert_str(
            &mut metadata,
            &target.replica_history_suffix(version),
            format!("2:{}:{baseline}", Uuid::new_v4()),
        );
        let info = ObjectInfo {
            version_id: Some(version),
            size: 4,
            data_blocks: 1,
            etag: Some(DRIFTED_ETAG.to_owned()),
            user_defined: Arc::new(metadata),
            ..Default::default()
        };
        let decision = replicate_decision_for_admitted_targets(std::slice::from_ref(&target.arn));
        let source = scoped_version_purge_source(&delete, &info, &[], &decision).map(Arc::new);
        let done = replicate_delete_to_target(&delete, target, source).await;
        assert_eq!(done.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", done.error);
        assert_eq!(server.join().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn replica_head_fallback_requires_a_recorded_write_before_claiming_a_source_marker() {
        for (status, record, marked) in [
            ("PENDING", None, false),
            ("FAILED", None, true),
            ("FAILED", Some("unknown"), true),
        ] {
            let (roi, mut info) = drifted_roi_and_object();
            let version = roi.version_id.unwrap();
            let (endpoint, server) = spawn_scripted_target_server(3, move |line| {
                if line.starts_with("HEAD ") && line.contains(&version.to_string()) {
                    empty_response("404 Not Found")
                } else if line.starts_with("HEAD ") {
                    let head =
                        computed_etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, 4).replace(COMPUTED_REPLICA_ETAG, DRIFTED_ETAG);
                    if marked {
                        head.replace(
                            "Connection:",
                            &format!("x-amz-meta-rustfs-replication-source-version: {version}\r\nConnection:"),
                        )
                    } else {
                        head
                    }
                } else if line.starts_with("GET ") && line.contains("versions") {
                    list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
                } else {
                    panic!("unexpected target mutation: {line}");
                }
            });
            let target = test_target_client(endpoint);
            target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
            info.replication_status_internal = Some(format!("{}={status};", target.arn));
            if let Some(value) = record {
                insert_str(
                    Arc::make_mut(&mut info.user_defined),
                    &target.replica_history_suffix(version),
                    value.to_owned(),
                );
            }
            let mut rinfo = replicate_all_target_info(&roi, &target);
            let action = resolve_heal_action(&target, &roi, info, &mut rinfo).await;
            assert!(action.is_none());
            assert_eq!(rinfo.error.as_deref(), Some(REPLICA_ORIGIN_INDETERMINATE));
            assert!(
                rinfo.target_version_id.is_none(),
                "an unrecorded public source id must never populate the version ledger"
            );
            assert_eq!(server.join().unwrap().len(), 3);
        }
    }

    #[tokio::test]
    async fn heal_redrive_recognizes_a_lost_reply_after_an_unrecorded_attempt() {
        for op_type in [
            ReplicationType::Heal,
            ReplicationType::Metadata,
            ReplicationType::ExistingObject,
        ] {
            let (mut roi, mut info) = drifted_roi_and_object();
            roi.op_type = op_type;
            let version = roi.version_id.unwrap();
            let committed = Arc::new(std::sync::OnceLock::<String>::new());
            let observed = committed.clone();
            let (endpoint, server) = spawn_scripted_target_server(6, move |line| {
                if line.starts_with("GET ") && line.contains("versions") {
                    return if observed.get().is_some() {
                        list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
                    } else {
                        list_versions_response(&[])
                    };
                }
                assert!(line.starts_with("HEAD "), "unexpected target mutation: {line}");
                if !line.contains(&version.to_string())
                    && let Some(marker) = observed.get()
                {
                    return computed_etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, 4)
                        .replace(COMPUTED_REPLICA_ETAG, DRIFTED_ETAG)
                        .replace(
                            "Connection:",
                            &format!("x-amz-meta-rustfs-replication-source-version: {marker}\r\nConnection:"),
                        );
                }
                empty_response("404 Not Found")
            });
            let target = test_target_client(endpoint);
            target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
            let suffix = target.replica_history_suffix(version);
            info.replication_status_internal = Some(format!("{}=FAILED;", target.arn));
            let mut metadata = HashMap::new();
            stage_replica_replay_marker(&info, &target.arn, &suffix, &mut metadata);
            info.user_defined = Arc::new(metadata);
            let mut rinfo = replicate_all_target_info(&roi, &target);
            let action = resolve_heal_action(&target, &roi, info.clone(), &mut rinfo).await;
            assert!(matches!(action, Some((ReplicationAction::All, _))));
            let (opts, _) = replication_put_object_options_for_target(&target, &info, false).unwrap();
            let marker = opts.custom_header["x-amz-meta-rustfs-replication-source-version"]
                .to_str()
                .unwrap();
            assert_ne!(Uuid::parse_str(marker).unwrap(), version);
            committed.set(marker.to_owned()).unwrap();

            let mut changes = HashMap::new();
            stage_replica_replay_marker(&info, &target.arn, &suffix, &mut changes);
            assert!(changes.is_empty(), "retry must reuse the original write id");
            let mut retry = replicate_all_target_info(&roi, &target);
            let action = resolve_heal_action(&target, &roi, info, &mut retry).await;
            assert!(matches!(action, Some((ReplicationAction::None, _))), "{:?}", retry.error);
            assert_eq!(retry.target_version_id.as_deref(), Some(DRIFTED_ASSIGNED_VERSION_ID));
            assert_eq!(server.join().unwrap().len(), 6);
        }
    }

    #[tokio::test]
    async fn purge_before_initial_delivery_cannot_claim_a_version_by_etag_or_public_source_id() {
        for (status, marked) in [("PENDING", false), ("FAILED", true)] {
            let version = Uuid::new_v4();
            let (endpoint, server) = spawn_scripted_target_server(2, move |line| {
                if line.starts_with("HEAD ") {
                    let head =
                        computed_etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, 4).replace(COMPUTED_REPLICA_ETAG, DRIFTED_ETAG);
                    if marked {
                        head.replace(
                            "Connection:",
                            &format!("x-amz-meta-rustfs-replication-source-version: {version}\r\nConnection:"),
                        )
                    } else {
                        head
                    }
                } else if line.starts_with("GET ") && line.contains("versions") {
                    list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
                } else {
                    panic!("unexpected target mutation: {line}");
                }
            });
            let target = test_target_client(endpoint);
            let mut source = purge_source(&[]);
            let info = &mut Arc::get_mut(&mut source).unwrap().info;
            info.version_id = Some(version);
            info.replication_status_internal = Some(format!("{}={status};", target.arn));
            let result = resolve_purge_replica(&target, "object", &source, VersionIdentityCapability::MintsOwn).await;
            if marked {
                assert!(matches!(result, PurgeReplicaResolution::Ambiguous));
            } else {
                assert!(matches!(result, PurgeReplicaResolution::LookupFailed(reason) if reason == REPLICA_ORIGIN_INDETERMINATE));
            }
            assert_eq!(server.join().unwrap().len(), 2);
        }
    }

    #[tokio::test]
    async fn purge_with_unknown_baseline_ignores_unrelated_preexisting_target_version() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
            } else if line.starts_with("HEAD ") {
                computed_etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, 4)
            } else {
                panic!("unexpected target mutation: {line}");
            }
        });
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let mut source = purge_source(&[]);
        let version = Uuid::new_v4();
        let info = &mut Arc::get_mut(&mut source).unwrap().info;
        info.version_id = Some(version);
        let mut metadata = HashMap::new();
        insert_str(
            &mut metadata,
            &target.replica_history_suffix(version),
            format!("2:{}:unknown", Uuid::new_v4()),
        );
        info.user_defined = Arc::new(metadata);

        let result = resolve_purge_replica(&target, "object", &source, VersionIdentityCapability::MintsOwn).await;
        assert!(matches!(result, PurgeReplicaResolution::Absent));
        assert_eq!(server.join().unwrap().len(), 2);
    }

    use super::super::replication_filemeta_boundary::MrfReplicateEntry;
    use super::super::replication_storage_boundary::{
        DeletedObject, FileInfo, ListOperations, ObjectIO, ObjectOperations, PutObjReader, StorageListObjectVersionsInfo,
        StorageListObjectsV2Info, StorageNamespaceLocking as NamespaceLocking,
    };

    #[derive(Debug)]
    struct ReplayTestStorage {
        lock_manager: Arc<rustfs_lock::GlobalLockManager>,
        current_info: StdMutex<ObjectInfo>,
        info_queue: StdMutex<std::collections::VecDeque<ObjectInfo>>,
        siblings: StdMutex<Vec<ObjectInfo>>,
        put_metadata_result: StdMutex<Option<Error>>,
        put_metadata_queue: StdMutex<std::collections::VecDeque<Option<Error>>>,
        last_put_eval: StdMutex<Option<HashMap<String, String>>>,
        last_put_generation: StdMutex<Option<ReplicationGenerationSnapshot>>,
        stateful_writeback: bool,
        faults: StdMutex<ReplayTestFaults>,
    }

    #[derive(Debug, Default)]
    struct ReplayTestFaults {
        /// Whether each of the next reads of the source fails.
        reads: std::collections::VecDeque<bool>,
        /// Whether results cannot be written back.
        writebacks: bool,
        /// Whether every read fails once results have been written back or
        /// rejected.
        reads_after_writeback: bool,
        written_back: bool,
    }

    impl ReplayTestStorage {
        fn apply_writeback(&self, eval: Option<&HashMap<String, String>>) -> ObjectInfo {
            let mut current = self.current_info.lock().expect("info lock").clone();
            if let Some(eval) = eval {
                let mut metadata = (*current.user_defined).clone();
                for (key, value) in eval {
                    metadata.insert(key.clone(), value.clone());
                }
                if let Some(status) =
                    rustfs_utils::http::metadata_compat::get_str(eval, rustfs_utils::http::SUFFIX_REPLICATION_STATUS)
                {
                    current.replication_status_internal = Some(status);
                }
                current.user_defined = Arc::new(metadata);
            }
            *self.current_info.lock().expect("info lock") = current.clone();
            current
        }
    }

    #[async_trait::async_trait]
    impl ObjectIO for ReplayTestStorage {
        type Error = Error;
        type RangeSpec = HTTPRangeSpec;
        type HeaderMap = HeaderMap;
        type ObjectOptions = ObjectOptions;
        type ObjectInfo = ObjectInfo;
        type GetObjectReader = GetObjectReader;
        type PutObjectReader = PutObjReader;

        async fn get_object_reader(
            &self,
            _bucket: &str,
            _object: &str,
            _range: Option<Self::RangeSpec>,
            _h: Self::HeaderMap,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::GetObjectReader> {
            let info = self.current_info.lock().expect("info lock").clone();
            Ok(GetObjectReader {
                stream: Box::new(std::io::Cursor::new(b"body".to_vec())),
                object_info: info,
                buffered_body: None,
                body_source: Default::default(),
            })
        }

        async fn put_object(
            &self,
            _bucket: &str,
            _object: &str,
            _data: &mut Self::PutObjectReader,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo> {
            Err(Error::NotImplemented)
        }
    }

    #[async_trait::async_trait]
    impl ObjectOperations for ReplayTestStorage {
        type Error = Error;
        type ObjectInfo = ObjectInfo;
        type ObjectOptions = ObjectOptions;
        type FileInfo = FileInfo;
        type ObjectToDelete = ObjectToDelete;
        type DeletedObject = DeletedObject;

        async fn get_object_info(&self, _bucket: &str, _object: &str, _opts: &Self::ObjectOptions) -> Result<Self::ObjectInfo> {
            {
                let mut faults = self.faults.lock().expect("faults lock");
                if faults.reads.pop_front() == Some(true) || (faults.reads_after_writeback && faults.written_back) {
                    return Err(Error::ErasureReadQuorum);
                }
            }
            if let Some(next) = self.info_queue.lock().expect("info queue lock").pop_front() {
                return Ok(next);
            }
            Ok(self.current_info.lock().expect("info lock").clone())
        }

        async fn verify_object_integrity(&self, _bucket: &str, _object: &str, _opts: &Self::ObjectOptions) -> Result<()> {
            Err(Error::NotImplemented)
        }

        async fn copy_object(
            &self,
            _src_bucket: &str,
            _src_object: &str,
            _dst_bucket: &str,
            _dst_object: &str,
            _src_info: &mut Self::ObjectInfo,
            _src_opts: &Self::ObjectOptions,
            _dst_opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo> {
            Err(Error::NotImplemented)
        }

        async fn delete_object_version(
            &self,
            _bucket: &str,
            _object: &str,
            _fi: &Self::FileInfo,
            _force_del_marker: bool,
        ) -> Result<()> {
            Err(Error::NotImplemented)
        }

        async fn delete_object(&self, _bucket: &str, _object: &str, _opts: Self::ObjectOptions) -> Result<Self::ObjectInfo> {
            Err(Error::NotImplemented)
        }

        async fn delete_objects(
            &self,
            _bucket: &str,
            _objects: Vec<Self::ObjectToDelete>,
            _opts: Self::ObjectOptions,
        ) -> (Vec<Self::DeletedObject>, Vec<Option<Self::Error>>) {
            (Vec::new(), Vec::new())
        }

        async fn put_object_metadata(
            &self,
            _bucket: &str,
            _object: &str,
            opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo> {
            let results = opts
                .replication_status_writeback
                .as_ref()
                .is_some_and(|condition| condition.expected_state.is_some());
            {
                let mut faults = self.faults.lock().expect("faults lock");
                faults.written_back |= results;
                if faults.writebacks && results {
                    return Err(Error::ErasureWriteQuorum);
                }
            }
            let mut eval_metadata = opts.eval_metadata.clone();
            *self.last_put_eval.lock().expect("eval lock") = opts.eval_metadata.clone();
            *self.last_put_generation.lock().expect("generation lock") = opts
                .replication_status_writeback
                .as_ref()
                .map(|condition| condition.expected_generation.clone());
            if self.stateful_writeback
                && let Some(condition) = opts.replication_status_writeback.as_deref()
            {
                let current = self.current_info.lock().expect("info lock").clone();
                eval_metadata =
                    crate::set_disk::replication_writeback_metadata(&current, condition, opts.eval_metadata.as_ref())?
                        .map(Cow::into_owned);
            }
            if opts
                .replication_status_writeback
                .as_ref()
                .is_some_and(|condition| condition.mode == ReplicationStatusWritebackMode::ValidateOnly)
            {
                eval_metadata = None;
            }
            if let Some(result) = self.put_metadata_queue.lock().expect("queue lock").pop_front() {
                return match result {
                    Some(err) => Err(err),
                    None => Ok(self.apply_writeback(eval_metadata.as_ref())),
                };
            }
            if let Some(err) = self.put_metadata_result.lock().expect("result lock").clone() {
                return Err(err);
            }
            Ok(self.apply_writeback(eval_metadata.as_ref()))
        }

        async fn get_object_tags(&self, _bucket: &str, _object: &str, _opts: &Self::ObjectOptions) -> Result<String> {
            Err(Error::NotImplemented)
        }

        async fn put_object_tags(
            &self,
            _bucket: &str,
            _object: &str,
            _tags: &str,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo> {
            Err(Error::NotImplemented)
        }

        async fn delete_object_tags(
            &self,
            _bucket: &str,
            _object: &str,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo> {
            Err(Error::NotImplemented)
        }

        async fn add_partial(&self, _bucket: &str, _object: &str, _version_id: &str) -> Result<()> {
            Err(Error::NotImplemented)
        }

        async fn transition_object(&self, _bucket: &str, _object: &str, _opts: &Self::ObjectOptions) -> Result<()> {
            Err(Error::NotImplemented)
        }

        async fn restore_transitioned_object(
            self: Arc<Self>,
            _bucket: &str,
            _object: &str,
            _opts: &Self::ObjectOptions,
        ) -> Result<()> {
            Err(Error::NotImplemented)
        }
    }

    #[async_trait::async_trait]
    impl ListOperations for ReplayTestStorage {
        type Error = Error;
        type ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>;
        type ListObjectVersionsInfo = StorageListObjectVersionsInfo<ObjectInfo>;
        type ObjectInfoOrErr = StorageObjectInfoOrErr<ObjectInfo, Error>;
        type WalkOptions = WalkOptions;
        type WalkCancellation = CancellationToken;
        type WalkResultSender = tokio::sync::mpsc::Sender<StorageObjectInfoOrErr<ObjectInfo, Error>>;

        async fn list_objects_v2(
            self: Arc<Self>,
            _bucket: &str,
            _prefix: &str,
            _continuation_token: Option<String>,
            _delimiter: Option<String>,
            _max_keys: i32,
            _fetch_owner: bool,
            _start_after: Option<String>,
            _incl_deleted: bool,
        ) -> Result<Self::ListObjectsV2Info> {
            Err(Error::NotImplemented)
        }

        async fn list_object_versions(
            self: Arc<Self>,
            _bucket: &str,
            _prefix: &str,
            _marker: Option<String>,
            _version_marker: Option<String>,
            _delimiter: Option<String>,
            _max_keys: i32,
        ) -> Result<Self::ListObjectVersionsInfo> {
            Ok(StorageListObjectVersionsInfo {
                objects: self.siblings.lock().expect("siblings lock").clone(),
                ..Default::default()
            })
        }

        async fn walk(
            self: Arc<Self>,
            _rx: Self::WalkCancellation,
            _bucket: &str,
            _prefix: &str,
            _result: Self::WalkResultSender,
            _opts: Self::WalkOptions,
        ) -> Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl NamespaceLocking for ReplayTestStorage {
        type Error = Error;
        type NamespaceLock = rustfs_lock::NamespaceLockWrapper;

        async fn new_ns_lock(&self, bucket: &str, object: &str) -> Result<Self::NamespaceLock> {
            let lock = rustfs_lock::NamespaceLock::with_local_manager("replay-test".to_string(), self.lock_manager.clone());
            Ok(rustfs_lock::NamespaceLockWrapper::new(
                lock,
                rustfs_lock::ObjectKey::new(bucket.to_string(), object.to_string()),
                "replay-test".to_string(),
            ))
        }
    }

    fn spawn_mixed_target(reset_id: &str) -> (String, Arc<TargetClient>, std::thread::JoinHandle<Vec<String>>) {
        let (endpoint, server) = spawn_scripted_target_server(usize::MAX, |line| {
            if line.starts_with("HEAD ") {
                empty_response("404 Not Found")
            } else if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[])
            } else if line.starts_with("GET ") && line.contains("versioning") {
                xml_response(
                    "200 OK",
                    "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_string(),
                )
            } else if line.starts_with("PUT ") {
                "HTTP/1.1 200 OK\r\nETag: \"9a0364b9e99bb480dd25e1f0284c8555\"\r\nx-amz-version-id: target-assigned\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
            } else {
                panic!("unexpected mixed target request: {line}")
            }
        });
        let mut target = test_target_client(endpoint.clone());
        Arc::get_mut(&mut target).expect("fresh test target").reset_id = reset_id.to_owned();
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        (endpoint, target, server)
    }

    fn mixed_source(version: Uuid, sync_arn: &str, async_arn: &str) -> ObjectInfo {
        let mut metadata = HashMap::new();
        insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
            "2026-12-18T00:00:00Z".to_string(),
        );
        insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
            Uuid::new_v4().to_string(),
        );
        ObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version),
            replication_status_internal: Some(format!("{sync_arn}=PENDING;{async_arn}=PENDING;")),
            etag: Some(DRIFTED_ETAG.to_string()),
            size: 4,
            actual_size: 4,
            user_defined: Arc::new(metadata),
            ..Default::default()
        }
    }

    fn stateful_attempt_storage(source: ObjectInfo) -> Arc<ReplayTestStorage> {
        Arc::new(ReplayTestStorage {
            lock_manager: Arc::new(rustfs_lock::GlobalLockManager::new()),
            current_info: StdMutex::new(source),
            info_queue: StdMutex::new(std::collections::VecDeque::new()),
            siblings: StdMutex::new(Vec::new()),
            put_metadata_result: StdMutex::new(None),
            put_metadata_queue: StdMutex::new(std::collections::VecDeque::from([None, Some(Error::ErasureReadQuorum)])),
            last_put_eval: StdMutex::new(None),
            last_put_generation: StdMutex::new(None),
            stateful_writeback: true,
            faults: Default::default(),
        })
    }

    fn stateful_replay_storage(source: ObjectInfo) -> Arc<ReplayTestStorage> {
        Arc::new(ReplayTestStorage {
            lock_manager: Arc::new(rustfs_lock::GlobalLockManager::new()),
            current_info: StdMutex::new(source),
            info_queue: StdMutex::new(std::collections::VecDeque::new()),
            siblings: StdMutex::new(Vec::new()),
            put_metadata_result: StdMutex::new(None),
            put_metadata_queue: StdMutex::new(std::collections::VecDeque::new()),
            last_put_eval: StdMutex::new(None),
            last_put_generation: StdMutex::new(None),
            stateful_writeback: true,
            faults: Default::default(),
        })
    }

    struct MixedSyncAsyncFixture {
        version: Uuid,
        op_type: ReplicationType,
        source: ObjectInfo,
        sync_arn: String,
        async_arn: String,
        target_sync: Arc<TargetClient>,
        target_async: Arc<TargetClient>,
        pending_sync: PendingReplicationStatusWriteback,
        pending_async: PendingReplicationStatusWriteback,
        ri_async: ReplicateObjectInfo,
        endpoint_sync: String,
        endpoint_async: String,
        server_sync: std::thread::JoinHandle<Vec<String>>,
        server_async: std::thread::JoinHandle<Vec<String>>,
    }

    impl MixedSyncAsyncFixture {
        fn stop(self) {
            stop_scripted_target_server(&self.endpoint_sync);
            stop_scripted_target_server(&self.endpoint_async);
            let _ = self.server_sync.join().expect("sync target server must finish");
            let _ = self.server_async.join().expect("async target server must finish");
        }
    }

    async fn replay_pending_writeback(
        storage: &Arc<ReplayTestStorage>,
        version: Uuid,
        op_type: ReplicationType,
        pending: &PendingReplicationStatusWriteback,
    ) -> ReplicationAttemptDisposition {
        let oi = storage.current_info.lock().expect("info lock").clone();
        persist_pending_replication_status_writeback("source", "object", Some(version), op_type, pending, storage.clone(), &oi)
            .await
    }

    fn assert_pending_writeback_metadata_map(metadata: &HashMap<String, String>, pending: &PendingReplicationStatusWriteback) {
        for (arn, version_id) in &pending.target_version_ledger {
            let key = format!("{}{arn}", rustfs_utils::http::SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX);
            assert_eq!(
                rustfs_utils::http::metadata_compat::get_str(metadata, &key).as_deref(),
                Some(version_id.as_str()),
                "target version ledger was lost for {arn}"
            );
        }
        for (arn, stamp) in &pending.resync_stamps {
            let key = format!("{}{arn}", rustfs_utils::http::SUFFIX_REPLICATION_RESET_ARN_PREFIX);
            assert_eq!(
                rustfs_utils::http::metadata_compat::get_str(metadata, &key).as_deref(),
                Some(stamp.as_str()),
                "resync stamp was lost for {arn}"
            );
        }
        for (arn, deadline) in &pending.expired_retention_rejections {
            let key = format!("{}{arn}", rustfs_utils::http::SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX);
            assert_eq!(
                rustfs_utils::http::metadata_compat::get_str(metadata, &key).as_deref(),
                Some(deadline.as_str()),
                "expired-retention deadline was lost for {arn}"
            );
        }
    }

    fn assert_pending_writeback_metadata(info: &ObjectInfo, pending: &PendingReplicationStatusWriteback) {
        assert_pending_writeback_metadata_map(info.user_defined.as_ref(), pending);
    }

    fn assert_mixed_final(info: &ObjectInfo, sync_arn: &str, async_arn: &str, pending: &[&PendingReplicationStatusWriteback]) {
        let targets = info.replication_state().targets;
        assert_eq!(
            targets.get(sync_arn),
            Some(&ReplicationStatusType::Completed),
            "sync verdict must be preserved: {targets:?}"
        );
        assert_eq!(
            targets.get(async_arn),
            Some(&ReplicationStatusType::Completed),
            "async verdict must be preserved: {targets:?}"
        );
        for pending in pending {
            assert_pending_writeback_metadata(info, pending);
        }
    }

    async fn mixed_sync_async_fixture() -> MixedSyncAsyncFixture {
        let (endpoint_sync, target_sync, server_sync) = spawn_mixed_target("sync-reset");
        register_test_target(&target_sync).await;
        let (endpoint_async, target_async, server_async) = spawn_mixed_target("async-reset");
        register_test_target(&target_async).await;
        let version = Uuid::new_v4();
        let op_type = ReplicationType::ExistingObject;
        let source = mixed_source(version, &target_sync.arn, &target_async.arn);
        let mut dsc = ReplicateDecision::default();
        dsc.set(ReplicateTargetDecision::new(target_sync.arn.clone(), true, true));
        dsc.set(ReplicateTargetDecision::new(target_async.arn.clone(), true, false));
        let (synchronous, asynchronous) = dsc.partition_by_sync();

        let sync_ri =
            super::super::replication_pool::replicate_object_info_from_object_info(source.clone(), synchronous, op_type, None)
                .await;
        let sync_storage = stateful_attempt_storage(source.clone());
        let (sync_state, _, pending_sync) =
            replicate_object_with_outcome(&sync_ri, sync_storage, ReplicationAttemptOrigin::Live).await;
        let pending_sync = pending_sync.expect("sync status write failure must retain its verdict");
        let carried_target_statuses: HashMap<String, ReplicationStatusType> = sync_state
            .targets
            .iter()
            .filter(|(arn, _)| arn.as_str() == target_sync.arn.as_str())
            .map(|(arn, status)| (arn.clone(), status.clone()))
            .collect();
        let ri_async = super::super::replication_pool::build_async_replication_info(
            source.clone(),
            asynchronous,
            op_type,
            None,
            Some(&pending_sync),
            carried_target_statuses,
        )
        .await;
        let async_storage = stateful_attempt_storage(source.clone());
        let (_, _, pending_async) = replicate_object_with_outcome(&ri_async, async_storage, ReplicationAttemptOrigin::Live).await;
        let pending_async = pending_async.expect("async status write failure must retain its verdict");

        MixedSyncAsyncFixture {
            version,
            op_type,
            source,
            sync_arn: target_sync.arn.clone(),
            async_arn: target_async.arn.clone(),
            target_sync,
            target_async,
            pending_sync,
            pending_async,
            ri_async,
            endpoint_sync,
            endpoint_async,
            server_sync,
            server_async,
        }
    }

    #[tokio::test]
    async fn mixed_sync_async_failed_status_writes_replay_out_of_order_without_loss() {
        let fixture = mixed_sync_async_fixture().await;
        assert_eq!(
            fixture.pending_async.expected_target_statuses,
            HashMap::from([
                (fixture.sync_arn.clone(), ReplicationStatusType::Pending),
                (fixture.async_arn.clone(), ReplicationStatusType::Pending),
            ]),
            "async pending state must expect the durable pre-attempt statuses"
        );
        assert_eq!(
            fixture.pending_async.target_statuses.get(&fixture.sync_arn),
            Some(&ReplicationStatusType::Completed),
            "async completion must carry the sync target verdict"
        );
        assert!(
            !fixture.pending_sync.resync_stamps.is_empty(),
            "existing-object sync completion must carry a resync stamp"
        );

        let sync_first = stateful_replay_storage(fixture.source.clone());
        assert_eq!(
            replay_pending_writeback(&sync_first, fixture.version, fixture.op_type, &fixture.pending_sync).await,
            ReplicationAttemptDisposition::Persisted
        );
        assert_eq!(
            replay_pending_writeback(&sync_first, fixture.version, fixture.op_type, &fixture.pending_async).await,
            ReplicationAttemptDisposition::Persisted
        );
        let final_info = sync_first.current_info.lock().expect("info lock").clone();
        assert_mixed_final(
            &final_info,
            &fixture.sync_arn,
            &fixture.async_arn,
            &[&fixture.pending_sync, &fixture.pending_async],
        );

        let async_first = stateful_replay_storage(fixture.source.clone());
        assert_eq!(
            replay_pending_writeback(&async_first, fixture.version, fixture.op_type, &fixture.pending_async).await,
            ReplicationAttemptDisposition::Persisted
        );
        assert_eq!(
            replay_pending_writeback(&async_first, fixture.version, fixture.op_type, &fixture.pending_sync).await,
            ReplicationAttemptDisposition::Superseded,
            "sync replay after the combined async write must be superseded without reverting it"
        );
        let final_info = async_first.current_info.lock().expect("info lock").clone();
        assert_mixed_final(
            &final_info,
            &fixture.sync_arn,
            &fixture.async_arn,
            &[&fixture.pending_sync, &fixture.pending_async],
        );
        fixture.stop();
    }

    #[tokio::test]
    async fn pending_writeback_with_same_status_does_not_overwrite_newer_ledger() {
        let version = Uuid::new_v4();
        let arn = "arn:rustfs:replication:us-east-1:target:pending-ledger";
        let mut metadata = HashMap::new();
        insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
            "2026-12-18T00:00:00Z".to_string(),
        );
        insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
            Uuid::new_v4().to_string(),
        );
        insert_str(&mut metadata, rustfs_utils::http::SUFFIX_REPLICATION_STATUS, format!("{arn}=PENDING;"));
        let source = ObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version),
            replication_status_internal: Some(format!("{arn}=PENDING;")),
            user_defined: Arc::new(metadata),
            ..Default::default()
        };
        let state = source.replication_state();
        let generation = source.replication_generation_snapshot();
        let pending = |ledger: &str| PendingReplicationStatusWriteback {
            replication_generation: generation.clone(),
            replication_status_internal: Some(format!("{arn}=COMPLETED;")),
            expected_target_statuses: state.targets.clone(),
            expected_resync_stamps: HashMap::new(),
            expected_target_version_ledger: HashMap::from([(arn.to_string(), None)]),
            expected_expired_retention_rejections: HashMap::new(),
            target_version_ledger: vec![(arn.to_string(), ledger.to_string())],
            resync_stamps: Vec::new(),
            expired_retention_rejections: Vec::new(),
            target_statuses: HashMap::from([(arn.to_string(), ReplicationStatusType::Completed)]),
            replication_status: ReplicationStatusType::Completed,
        };
        let storage = stateful_replay_storage(source.clone());
        assert_eq!(
            replay_pending_writeback(&storage, version, ReplicationType::Object, &pending("version-a")).await,
            ReplicationAttemptDisposition::Persisted
        );
        assert_eq!(
            replay_pending_writeback(&storage, version, ReplicationType::Object, &pending("version-b")).await,
            ReplicationAttemptDisposition::Superseded
        );
        let ledger_key = format!("{}{arn}", rustfs_utils::http::SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX);
        let current = storage.current_info.lock().expect("info lock").clone();
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&current.user_defined, &ledger_key).as_deref(),
            Some("version-a"),
            "a same-status pending writeback must not overwrite the newer target version ledger"
        );
    }

    #[tokio::test]
    async fn mixed_sync_async_async_mrf_fallback_preserves_sync_verdict_and_metadata() {
        let fixture = mixed_sync_async_fixture().await;
        let entry = fixture.ri_async.to_mrf_entry();
        assert_eq!(
            entry.carried_replication_generation,
            Some(fixture.source.replication_generation_snapshot())
        );
        assert_eq!(
            entry.carried_target_statuses.get(&fixture.sync_arn),
            Some(&ReplicationStatusType::Completed)
        );
        assert_eq!(entry.carried_target_version_ledger, fixture.pending_sync.target_version_ledger);
        assert_eq!(entry.carried_resync_stamps, fixture.pending_sync.resync_stamps);
        assert_eq!(
            entry.carried_expired_retention_rejections,
            fixture.pending_sync.expired_retention_rejections
        );
        let encoded = super::super::replication_resync_boundary::encode_mrf_file(std::slice::from_ref(&entry))
            .expect("mixed async MRF entry must encode");
        let decoded =
            super::super::replication_resync_boundary::decode_mrf_file(&encoded).expect("mixed async MRF entry must decode");
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].carried_replication_generation, entry.carried_replication_generation);
        assert_eq!(decoded[0].carried_target_statuses, entry.carried_target_statuses);
        assert_eq!(decoded[0].carried_target_version_ledger, entry.carried_target_version_ledger);
        assert_eq!(decoded[0].carried_resync_stamps, entry.carried_resync_stamps);
        assert_eq!(
            decoded[0].carried_expired_retention_rejections,
            entry.carried_expired_retention_rejections
        );

        let mrf_storage = stateful_replay_storage(fixture.source.clone());
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&decoded[0], &mrf_storage, &mut retained).await;
        assert_eq!(admission, Some(ReplicationQueueAdmission::Queued));
        assert!(retained.is_empty());
        let after_async = mrf_storage.current_info.lock().expect("info lock").clone();
        assert_mixed_final(&after_async, &fixture.sync_arn, &fixture.async_arn, &[&fixture.pending_sync]);
        assert_eq!(
            replay_pending_writeback(&mrf_storage, fixture.version, fixture.op_type, &fixture.pending_sync).await,
            ReplicationAttemptDisposition::Superseded,
            "sync verdict and metadata are already preserved by the replayed async entry"
        );
        let after_sync = mrf_storage.current_info.lock().expect("info lock").clone();
        assert_mixed_final(&after_sync, &fixture.sync_arn, &fixture.async_arn, &[&fixture.pending_sync]);
        fixture.stop();
    }

    #[tokio::test]
    async fn mixed_sync_async_retry_preserves_sync_state_across_both_replay_orders() {
        let fixture = mixed_sync_async_fixture().await;
        let target_async = ReplicationTargetStore::remote_target_client("source", &fixture.async_arn)
            .await
            .expect("async test target should be registered");
        ReplicationTargetStore::mark_target_offline_for_test(&target_async).await;
        let entry = fixture.ri_async.to_mrf_entry();
        let retry_storage = stateful_replay_storage(fixture.source.clone());
        *retry_storage.put_metadata_result.lock().expect("result lock") = Some(Error::ErasureReadQuorum);
        let mut retained = Vec::new();
        assert_eq!(
            super::super::replication_pool::replay_mrf_object_entry(&entry, &retry_storage, &mut retained).await,
            None
        );
        assert_eq!(retained.len(), 1, "MRF Retry must retain the carried async admission");
        assert_eq!(retained[0].carried_target_statuses, entry.carried_target_statuses);
        assert_eq!(retained[0].carried_target_version_ledger, entry.carried_target_version_ledger);
        assert_eq!(retained[0].carried_resync_stamps, entry.carried_resync_stamps);
        assert_eq!(
            retained[0].carried_expired_retention_rejections,
            entry.carried_expired_retention_rejections
        );
        assert_eq!(retained[0].carried_expected_target_statuses, entry.carried_expected_target_statuses);
        assert_eq!(retained[0].carried_expected_resync_stamps, entry.carried_expected_resync_stamps);
        assert_eq!(
            retained[0].carried_expected_target_version_ledger,
            entry.carried_expected_target_version_ledger
        );
        assert_eq!(
            retained[0].carried_expected_expired_retention_rejections,
            entry.carried_expected_expired_retention_rejections
        );

        // Order 1: the pending sync verdict is persisted before the async Retry replays.
        let sync_first = stateful_replay_storage(fixture.source.clone());
        assert_eq!(
            replay_pending_writeback(&sync_first, fixture.version, fixture.op_type, &fixture.pending_sync).await,
            ReplicationAttemptDisposition::Persisted
        );
        let mut retried_after_sync = Vec::new();
        assert_eq!(
            super::super::replication_pool::replay_mrf_object_entry(&retained[0], &sync_first, &mut retried_after_sync).await,
            None
        );
        let retry_eval = sync_first
            .last_put_eval
            .lock()
            .expect("eval lock")
            .clone()
            .expect("async Retry must persist its writeback");
        let retry_statuses = super::super::replication_filemeta_boundary::replication_statuses_map(
            &rustfs_utils::http::metadata_compat::get_str(&retry_eval, rustfs_utils::http::SUFFIX_REPLICATION_STATUS)
                .expect("async Retry writeback status"),
        );
        assert_eq!(
            retry_statuses.get(&fixture.sync_arn),
            Some(&ReplicationStatusType::Completed),
            "async Retry writeback must include the carried sync verdict"
        );
        assert_eq!(
            retry_statuses.get(&fixture.async_arn),
            Some(&ReplicationStatusType::Failed),
            "async Retry must persist the offline target result instead of being superseded"
        );
        let after_sync_retry = sync_first.current_info.lock().expect("info lock").clone();
        assert_eq!(
            after_sync_retry.replication_state().targets.get(&fixture.sync_arn),
            Some(&ReplicationStatusType::Completed),
            "async Retry must not revert the persisted sync verdict"
        );
        assert_eq!(
            after_sync_retry.replication_state().targets.get(&fixture.async_arn),
            Some(&ReplicationStatusType::Failed),
            "the offline async Retry result must persist after the sync verdict"
        );
        assert_pending_writeback_metadata(&after_sync_retry, &fixture.pending_sync);

        // Order 2: the async Retry commits before the pending sync verdict replays.
        let async_first = stateful_replay_storage(fixture.source.clone());
        let mut retried_after_async = Vec::new();
        assert_eq!(
            super::super::replication_pool::replay_mrf_object_entry(&retained[0], &async_first, &mut retried_after_async).await,
            None
        );
        let after_async_retry = async_first.current_info.lock().expect("info lock").clone();
        assert_eq!(
            after_async_retry.replication_state().targets.get(&fixture.sync_arn),
            Some(&ReplicationStatusType::Completed),
            "async Retry must commit the carried sync verdict"
        );
        assert_pending_writeback_metadata(&after_async_retry, &fixture.pending_sync);
        assert_eq!(
            replay_pending_writeback(&async_first, fixture.version, fixture.op_type, &fixture.pending_sync).await,
            ReplicationAttemptDisposition::Superseded,
            "the later sync replay must not overwrite the async commit"
        );
        let final_async_first = async_first.current_info.lock().expect("info lock").clone();
        assert_eq!(
            final_async_first.replication_state().targets.get(&fixture.sync_arn),
            Some(&ReplicationStatusType::Completed)
        );
        assert_pending_writeback_metadata(&final_async_first, &fixture.pending_sync);
        fixture.stop();
    }

    /// Install a replication configuration on `bucket` with one enabled rule
    /// per ARN, which makes exactly those the owed targets. The returned
    /// guards keep the backing disks. Installing metadata republishes the
    /// bucket's targets, so test clients must be registered afterwards.
    async fn install_owed_targets(bucket: &str, arns: &[&str]) -> (Vec<tempfile::TempDir>, Arc<ReplicationObjectStore>) {
        use super::super::replication_metadata_boundary::{
            init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks,
        };
        use super::super::replication_storage_boundary::{BucketOperations, MakeBucketOptions};

        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        runtime_sources::set_test_object_layer(store.clone()).await;
        store
            .make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create source bucket");
        set_owed_targets(&store, bucket, arns).await;
        (dirs, store)
    }

    /// Replace the rules that [`install_owed_targets`] installed.
    async fn set_owed_targets(store: &Arc<ReplicationObjectStore>, bucket: &str, arns: &[&str]) {
        use super::super::replication_metadata_boundary::{bucket_metadata_sys_of, set_bucket_metadata_in};

        let rules: String = arns
            .iter()
            .enumerate()
            .map(|(index, arn)| {
                format!(
                    "<Rule><ID>rule-{index}</ID><Priority>{}</Priority><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><Destination><Bucket>{arn}</Bucket></Destination></Rule>",
                    index + 1
                )
            })
            .collect();
        let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let mut metadata = (*sys.read().await.get(bucket).await.expect("bucket metadata")).clone();
        metadata.replication_config_xml =
            format!("<ReplicationConfiguration><Role></Role>{rules}</ReplicationConfiguration>").into_bytes();
        set_bucket_metadata_in(&store.ctx, metadata)
            .await
            .expect("install replication configuration");
        assert_eq!(
            owed_replication_arns(bucket).await,
            Some(arns.iter().map(|arn| (*arn).to_owned()).collect())
        );
    }

    /// Break the stored configuration, so that what the bucket owes cannot be
    /// told.
    async fn make_owed_targets_unreadable(store: &Arc<ReplicationObjectStore>, bucket: &str) {
        use super::super::replication_metadata_boundary::{bucket_metadata_sys_of, set_bucket_metadata_in};

        let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let mut metadata = (*sys.read().await.get(bucket).await.expect("bucket metadata")).clone();
        metadata.replication_config_xml = b"<ReplicationConfiguration><Rule>".to_vec();
        set_bucket_metadata_in(&store.ctx, metadata)
            .await
            .expect("install broken replication configuration");
        assert_eq!(owed_replication_arns(bucket).await, None);
    }

    /// Install the configuration under a mixed fixture, keeping its clients.
    async fn install_owed_targets_for(
        fixture: &MixedSyncAsyncFixture,
        arns: &[&str],
    ) -> (Vec<tempfile::TempDir>, Arc<ReplicationObjectStore>) {
        let installed = install_owed_targets("source", arns).await;
        for client in [&fixture.target_sync, &fixture.target_async] {
            register_test_target(client).await;
        }
        installed
    }

    /// A retry entry of the asynchronous targets carries the result of the
    /// synchronous ones, which no other target's fate may decide. With an
    /// asynchronous target given up, the synchronous result must still reach
    /// the source by this entry too, since the separately journaled copy of it
    /// may be gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_given_up_async_target_does_not_lose_the_carried_sync_result() {
        use ReplicationStatusType::Completed;

        const GIVEN_UP: &str = "arn:rustfs:replication:us-east-1:target:given-up";
        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let _installed = install_owed_targets_for(&fixture, &[sync_arn, async_arn]).await;
        // The write was also admitted for a target whose rule is gone since.
        let mut source = fixture.source.clone();
        source.replication_status_internal = Some(format!("{sync_arn}=PENDING;{async_arn}=PENDING;{GIVEN_UP}=PENDING;"));
        let mut mixed = fixture.ri_async.to_mrf_entry();
        mixed.target_arns.push(GIVEN_UP.to_owned());
        // The generation covers the set of targets the source records.
        mixed.carried_replication_generation = Some(source.replication_generation_snapshot());
        let mut given_up_only = mixed.clone();
        given_up_only.target_arns = vec![GIVEN_UP.to_owned()];

        for (case, entry, async_status) in [
            ("another target left", &mixed, Completed),
            ("no target left", &given_up_only, ReplicationStatusType::Pending),
        ] {
            let storage = stateful_replay_storage(source.clone());
            let mut retained = Vec::new();
            let admission = super::super::replication_pool::replay_mrf_object_entry(entry, &storage, &mut retained).await;
            assert_eq!(admission, Some(ReplicationQueueAdmission::Queued), "{case}");
            assert!(retained.is_empty(), "{case}");
            let written = storage.current_info.lock().expect("info lock").clone();
            assert_eq!(
                written.replication_state().targets,
                HashMap::from([(sync_arn.to_owned(), Completed), (async_arn.to_owned(), async_status)]),
                "{case}"
            );
            assert_pending_writeback_metadata(&written, &fixture.pending_sync);
        }

        // A source that cannot be written keeps the result for the next replay.
        let storage = stateful_replay_storage(source.clone());
        *storage.put_metadata_result.lock().expect("result lock") = Some(Error::ErasureReadQuorum);
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&given_up_only, &storage, &mut retained).await;
        assert_eq!((admission, retained.len()), (None, 1));
        *storage.put_metadata_result.lock().expect("result lock") = None;
        let mut drained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&retained[0], &storage, &mut drained).await;
        assert_eq!(admission, Some(ReplicationQueueAdmission::Queued));
        let written = storage.current_info.lock().expect("info lock").clone();
        assert_eq!(written.replication_state().targets.get(sync_arn), Some(&Completed));
        assert_pending_writeback_metadata(&written, &fixture.pending_sync);
        fixture.stop();
    }

    /// A write admitted for the fixture's two targets and for `EXTRA`.
    const EXTRA: &str = "arn:rustfs:replication:us-east-1:target:extra";

    fn three_target_source(fixture: &MixedSyncAsyncFixture) -> ObjectInfo {
        let mut source = fixture.source.clone();
        source.replication_status_internal =
            Some(format!("{}=PENDING;{}=PENDING;{EXTRA}=PENDING;", fixture.sync_arn, fixture.async_arn));
        source
    }

    /// `pending`, had its attempt started from [`three_target_source`].
    fn three_target_pending(
        source: &ObjectInfo,
        pending: &PendingReplicationStatusWriteback,
    ) -> PendingReplicationStatusWriteback {
        let mut pending = pending.clone();
        pending.replication_generation = source.replication_generation_snapshot();
        pending
            .expected_target_statuses
            .insert(EXTRA.to_owned(), ReplicationStatusType::Pending);
        pending
            .target_statuses
            .insert(EXTRA.to_owned(), ReplicationStatusType::Pending);
        pending
            .replication_status_internal
            .get_or_insert_default()
            .push_str(&format!("{EXTRA}=PENDING;"));
        pending
    }

    /// The asynchronous task of that write, carrying the synchronous result.
    async fn three_target_async_task(fixture: &MixedSyncAsyncFixture, source: &ObjectInfo) -> ReplicateObjectInfo {
        super::super::replication_pool::build_async_replication_info(
            source.clone(),
            replicate_decision_for_admitted_targets(std::slice::from_ref(&fixture.async_arn)),
            fixture.op_type,
            None,
            Some(&three_target_pending(source, &fixture.pending_sync)),
            HashMap::from([(fixture.sync_arn.clone(), ReplicationStatusType::Completed)]),
        )
        .await
    }

    /// Only the targets in `owed` have a status on the source.
    fn assert_only_recorded_targets(storage: &ReplayTestStorage, owed: &[&str], case: &str) {
        let recorded = storage.current_info.lock().expect("info lock").replication_state().targets;
        let mut recorded: Vec<&str> = recorded.keys().map(String::as_str).collect();
        let mut owed = owed.to_vec();
        recorded.sort_unstable();
        owed.sort_unstable();
        assert_eq!(recorded, owed, "{case}");
    }

    /// The status, target version and resync stamp that `results` hold for the
    /// targets in `owed` were all recorded.
    fn assert_recorded(storage: &ReplayTestStorage, results: &[&PendingReplicationStatusWriteback], owed: &[&str], case: &str) {
        let written = storage.current_info.lock().expect("info lock").clone();
        for arn in owed {
            assert_eq!(
                written.replication_state().targets.get(*arn),
                Some(&ReplicationStatusType::Completed),
                "{case}: {arn}"
            );
        }
        for result in results {
            let mut owed_only = (*result).clone();
            for entries in [
                &mut owed_only.target_version_ledger,
                &mut owed_only.resync_stamps,
                &mut owed_only.expired_retention_rejections,
            ] {
                entries.retain(|(arn, _)| owed.contains(&arn.as_str()));
            }
            assert_pending_writeback_metadata(&written, &owed_only);
        }
    }

    /// Two results of one write wait in the journal while a target is given
    /// up: before both are written, or between the two. Whichever is written
    /// first, the other one's result for the targets still owed is recorded.
    async fn assert_pending_results_survive(given_up: impl Fn(&MixedSyncAsyncFixture) -> String) {
        let fixture = mixed_sync_async_fixture().await;
        let given_up = given_up(&fixture);
        let all = [fixture.sync_arn.as_str(), fixture.async_arn.as_str(), EXTRA];
        // The third target never reports, so it is owed until it is given up.
        let owed: Vec<&str> = all[..2].iter().copied().filter(|arn| *arn != given_up).collect();
        let source = three_target_source(&fixture);
        let entry = |pending: &PendingReplicationStatusWriteback| {
            let mut entry = fixture.ri_async.to_mrf_entry();
            entry.pending_replication_status_writeback = Some(three_target_pending(&source, pending));
            entry
        };
        let (sync, asynchronous) = (entry(&fixture.pending_sync), entry(&fixture.pending_async));
        let (_dirs, store) = install_owed_targets_for(&fixture, &all).await;

        for (order, entries) in [
            ("sync first", [&sync, &asynchronous]),
            ("async first", [&asynchronous, &sync]),
        ] {
            for removed_between in [false, true] {
                let case = format!("{order}, removed between: {removed_between}");
                set_owed_targets(&store, "source", if removed_between { &all } else { &owed }).await;
                let storage = stateful_replay_storage(source.clone());
                for (index, entry) in entries.into_iter().enumerate() {
                    if index == 1 {
                        set_owed_targets(&store, "source", &owed).await;
                    }
                    let mut retained = Vec::new();
                    let admission = super::super::replication_pool::replay_mrf_object_entry(entry, &storage, &mut retained).await;
                    assert_eq!(admission, Some(ReplicationQueueAdmission::Queued), "{case}");
                    assert!(retained.is_empty(), "{case}");
                }
                assert_recorded(&storage, &[&fixture.pending_sync, &fixture.pending_async], &owed, &case);
                // The asynchronous result carries the synchronous one. Written
                // while the target was still owed, it leaves the second entry
                // nothing to add, and the next attempt drops the target.
                if order == "sync first" || !removed_between {
                    assert_only_recorded_targets(&storage, &owed, &case);
                }
            }
        }
        fixture.stop();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn pending_results_survive_a_third_target_given_up() {
        assert_pending_results_survive(|_| EXTRA.to_owned()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn pending_results_survive_a_given_up_sync_target() {
        assert_pending_results_survive(|fixture| fixture.sync_arn.clone()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn pending_results_survive_a_given_up_async_target() {
        assert_pending_results_survive(|fixture| fixture.async_arn.clone()).await;
    }

    /// A pending result that still names a target the source has lost, with a
    /// configuration that cannot be read to tell so. The source itself shows
    /// that the target was given up.
    #[tokio::test]
    async fn a_pending_result_survives_an_unreadable_configuration() {
        let fixture = mixed_sync_async_fixture().await;
        let source = three_target_source(&fixture);
        assert_eq!(owed_replication_arns("source").await, None);
        let storage = stateful_replay_storage(fixture.source.clone());
        for pending in [&fixture.pending_async, &fixture.pending_sync] {
            let mut entry = fixture.ri_async.to_mrf_entry();
            entry.pending_replication_status_writeback = Some(three_target_pending(&source, pending));
            let mut retained = Vec::new();
            let admission = super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await;
            assert_eq!(admission, Some(ReplicationQueueAdmission::Queued));
            assert!(retained.is_empty());
        }
        assert_recorded(
            &storage,
            &[&fixture.pending_sync, &fixture.pending_async],
            &[&fixture.sync_arn, &fixture.async_arn],
            "pruned source",
        );
        assert_only_recorded_targets(&storage, &[&fixture.sync_arn, &fixture.async_arn], "pruned source");
        fixture.stop();
    }

    /// A task built before another writeback dropped a given-up target runs
    /// against the source that lost it, live and as a journal entry. It is the
    /// same generation, so the upload starts and every result is recorded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_queued_task_survives_a_target_given_up_since() {
        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let _installed = install_owed_targets_for(&fixture, &[sync_arn, async_arn]).await;
        let source = three_target_source(&fixture);
        let task = three_target_async_task(&fixture, &source).await;
        let mut first_put = task.clone();
        first_put.op_type = ReplicationType::Object;

        for (case, task) in [("existing object", &task), ("first PUT", &first_put)] {
            let live = stateful_replay_storage(fixture.source.clone());
            let (_, disposition, pending) =
                replicate_object_with_outcome(task, live.clone(), ReplicationAttemptOrigin::Live).await;
            assert_eq!(
                (disposition, pending.is_some()),
                (ReplicationAttemptDisposition::Persisted, false),
                "{case}"
            );
            assert_recorded(&live, &[&fixture.pending_sync], &[sync_arn, async_arn], case);
            assert_only_recorded_targets(&live, &[sync_arn, async_arn], case);
        }

        let replayed = stateful_replay_storage(fixture.source.clone());
        let mut retained = Vec::new();
        let admission =
            super::super::replication_pool::replay_mrf_object_entry(&task.to_mrf_entry(), &replayed, &mut retained).await;
        assert_eq!(admission, Some(ReplicationQueueAdmission::Queued));
        assert!(retained.is_empty());
        assert_recorded(&replayed, &[&fixture.pending_sync], &[sync_arn, async_arn], "journal entry");
        assert_only_recorded_targets(&replayed, &[sync_arn, async_arn], "journal entry");

        fixture.stop();
    }

    /// Two tasks of a write admitted for the fixture's targets and for `lost`,
    /// reaching the asynchronous target and `lost`: one carries the result of
    /// the synchronous target, the other carries nothing.
    async fn tasks_reaching(fixture: &MixedSyncAsyncFixture, lost: &str) -> (ReplicateObjectInfo, ReplicateObjectInfo) {
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let mut queued = fixture.source.clone();
        queued.replication_status_internal = Some(format!("{sync_arn}=PENDING;{async_arn}=PENDING;{lost}=PENDING;"));
        let mut pending = fixture.pending_sync.clone();
        pending.replication_generation = queued.replication_generation_snapshot();
        pending.expected_target_statuses = queued.replication_state().targets;
        let reached = replicate_decision_for_admitted_targets(&[async_arn.to_owned(), lost.to_owned()]);
        let carrying = super::super::replication_pool::build_async_replication_info(
            queued.clone(),
            reached.clone(),
            fixture.op_type,
            None,
            Some(&pending),
            HashMap::from([(sync_arn.to_owned(), ReplicationStatusType::Completed)]),
        )
        .await;
        let plain =
            super::super::replication_pool::replicate_object_info_from_object_info(queued, reached, fixture.op_type, None).await;
        (carrying, plain)
    }

    /// An attempt has a result for a target that the source lost while the task
    /// was queued. The result is recorded if the target's rule is back, and
    /// dropped if the target is still given up, whether the attempt carries a
    /// sibling's result (and reads the source again) or not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_reached_target_the_source_lost_is_recorded_only_if_owed_again() {
        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let (endpoint, lost, server) = spawn_mixed_target("lost-reset");
        let lost_arn = lost.arn.as_str();
        let (_dirs, store) = install_owed_targets_for(&fixture, &[sync_arn, async_arn]).await;
        let (mut carrying, mut plain) = tasks_reaching(&fixture, lost_arn).await;

        let mut source = fixture.source.clone();
        for owed_again in [false, true] {
            let mut owed = vec![sync_arn, async_arn];
            if owed_again {
                owed.push(lost_arn);
            }
            set_owed_targets(&store, "source", &owed).await;
            for client in [&fixture.target_sync, &fixture.target_async, &lost] {
                register_test_target(client).await;
            }
            for op_type in [fixture.op_type, ReplicationType::Object] {
                for task in [&mut carrying, &mut plain] {
                    let case = format!("{op_type:?}, owed again: {owed_again}, carrying: {}", has_carried_writeback(task));
                    task.op_type = op_type;
                    source.replication_status_internal = Some(format!("{sync_arn}=PENDING;{async_arn}=PENDING;"));
                    let storage = stateful_replay_storage(source.clone());
                    let (_, disposition, _) =
                        replicate_object_with_outcome(task, storage.clone(), ReplicationAttemptOrigin::Live).await;
                    assert_eq!(disposition, ReplicationAttemptDisposition::Persisted, "{case}");
                    let recorded = storage.current_info.lock().expect("info lock").replication_state().targets;
                    assert_eq!(recorded.get(async_arn), Some(&ReplicationStatusType::Completed), "{case}");
                    assert_eq!(recorded.get(lost_arn), owed_again.then_some(&ReplicationStatusType::Completed), "{case}");
                }
            }
        }
        stop_scripted_target_server(&endpoint);
        server.join().expect("lost target server must finish");
        fixture.stop();
    }

    /// The rule of a target was removed and restored while its task was queued,
    /// and the source lost the target in between. The task fails there again,
    /// which is what it was queued with: the FAILED must still be written back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn an_unchanged_result_is_written_when_the_source_lost_the_target() {
        use ReplicationStatusType::{Completed, Failed};

        let fixture = mixed_sync_async_fixture().await;
        let async_arn = fixture.async_arn.as_str();
        let (endpoint, server) = spawn_scripted_target_server(usize::MAX, |line| {
            if line.starts_with("HEAD ") {
                empty_response("404 Not Found")
            } else if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[])
            } else {
                empty_response("403 Forbidden")
            }
        });
        let refusing = test_target_client(endpoint.clone());
        refusing.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let _installed = install_owed_targets("source", &[async_arn, &refusing.arn]).await;
        register_test_target(&refusing).await;
        let mut queued = fixture.source.clone();
        queued.replication_status_internal = Some(format!("{async_arn}=COMPLETED;{}=FAILED;", refusing.arn));
        let task = super::super::replication_pool::replicate_object_info_from_object_info(
            queued,
            replicate_decision_for_admitted_targets(std::slice::from_ref(&refusing.arn)),
            ReplicationType::Heal,
            None,
        )
        .await;
        let mut source = fixture.source.clone();
        source.replication_status_internal = Some(format!("{async_arn}=COMPLETED;"));
        // Whether the result reads the same as the queued status depends on
        // the order in which the targets are listed.
        for round in 0..12 {
            let storage = stateful_replay_storage(source.clone());
            let (_, disposition, _) = replicate_object_with_outcome(&task, storage.clone(), ReplicationAttemptOrigin::Live).await;
            assert_eq!(disposition, ReplicationAttemptDisposition::Persisted, "round {round}");
            assert_eq!(
                storage.current_info.lock().expect("info lock").replication_state().targets,
                HashMap::from([(async_arn.to_owned(), Completed), (refusing.arn.clone(), Failed)]),
                "round {round}"
            );
        }
        stop_scripted_target_server(&endpoint);
        server.join().expect("refusing target server must finish");
        fixture.stop();
    }

    /// The carried result of a target whose rule was removed and restored
    /// before the task ran. The task may be the last one to hold it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_carried_result_is_recorded_for_a_target_owed_again() {
        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let _installed = install_owed_targets_for(&fixture, &[sync_arn, async_arn]).await;
        let mut source = fixture.source.clone();
        source.replication_status_internal = Some(format!("{async_arn}=PENDING;"));
        let storage = stateful_replay_storage(source);
        let (_, disposition, _) =
            replicate_object_with_outcome(&fixture.ri_async, storage.clone(), ReplicationAttemptOrigin::Live).await;
        assert_eq!(disposition, ReplicationAttemptDisposition::Persisted);
        assert_recorded(&storage, &[&fixture.pending_sync], &[sync_arn, async_arn], "owed again");
        fixture.stop();
    }

    fn recorded_statuses(storage: &ReplayTestStorage) -> HashMap<String, ReplicationStatusType> {
        storage.current_info.lock().expect("info lock").replication_state().targets
    }

    fn pending_entry(fixture: &MixedSyncAsyncFixture, pending: PendingReplicationStatusWriteback) -> MrfReplicateEntry {
        let mut entry = fixture.ri_async.to_mrf_entry();
        entry.pending_replication_status_writeback = Some(pending);
        entry
    }

    async fn assert_replayed(storage: &Arc<ReplayTestStorage>, entry: &MrfReplicateEntry, case: &str) {
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(entry, storage, &mut retained).await;
        assert_eq!((admission, retained.len()), (Some(ReplicationQueueAdmission::Queued), 0), "{case}");
    }

    /// An attempt runs while the rule of another target is removed, leaves that
    /// target out of its result, and the result waits in the journal. By the
    /// time it is written the rule is back: the version still owes the target,
    /// and its status is what says so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_pending_result_keeps_the_status_of_a_target_owed_again() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let (_dirs, store) = install_owed_targets_for(&fixture, &[async_arn]).await;
        let task = super::super::replication_pool::replicate_object_info_from_object_info(
            fixture.source.clone(),
            replicate_decision_for_admitted_targets(std::slice::from_ref(&fixture.async_arn)),
            fixture.op_type,
            None,
        )
        .await;
        let storage = stateful_attempt_storage(fixture.source.clone());
        let (_, _, pending) = replicate_object_with_outcome(&task, storage, ReplicationAttemptOrigin::Live).await;
        let entry = pending_entry(&fixture, pending.expect("unwritten result"));
        assert_eq!(
            entry.pending_replication_status_writeback.as_ref().unwrap().target_statuses,
            HashMap::from([(async_arn.to_owned(), Completed)]),
            "the attempt must have left out the target without a rule"
        );

        for (owed, kept) in [([sync_arn, async_arn].as_slice(), true), ([async_arn].as_slice(), false)] {
            set_owed_targets(&store, "source", owed).await;
            for status in [Pending, Failed, Completed] {
                let case = format!("sync {status:?}, owed: {kept}");
                let mut source = fixture.source.clone();
                source.replication_status_internal = Some(format!("{sync_arn}={};{async_arn}=PENDING;", status.as_str()));
                let storage = stateful_replay_storage(source);
                assert_replayed(&storage, &entry, &case).await;
                let mut expected = HashMap::from([(async_arn.to_owned(), Completed)]);
                if kept {
                    expected.insert(sync_arn.to_owned(), status);
                }
                assert_eq!(recorded_statuses(&storage), expected, "{case}");
            }
        }
        fixture.stop();
    }

    /// The same result, written while the configuration cannot be read.
    #[tokio::test]
    async fn a_pending_result_keeps_the_status_of_a_target_that_may_be_owed() {
        use ReplicationStatusType::{Completed, Failed};

        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        assert_eq!(owed_replication_arns("source").await, None);
        let mut pending = fixture.pending_async.clone();
        pending.target_statuses.remove(sync_arn);
        pending.replication_status_internal = Some(format!("{async_arn}=COMPLETED;"));
        let mut source = fixture.source.clone();
        source.replication_status_internal = Some(format!("{sync_arn}=FAILED;{async_arn}=PENDING;"));
        let storage = stateful_replay_storage(source);
        assert_replayed(&storage, &pending_entry(&fixture, pending), "unreadable").await;
        assert_eq!(
            recorded_statuses(&storage),
            HashMap::from([(sync_arn.to_owned(), Failed), (async_arn.to_owned(), Completed)])
        );
        fixture.stop();
    }

    /// A target was given up and is owed again, and its result is carried by an
    /// attempt whose own result then waits in the journal. What the version
    /// records by the time that one is written, without a third target or with
    /// the first one's own result, supersedes nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_carried_result_for_a_target_owed_again_survives_in_the_journal() {
        use ReplicationStatusType::{Completed, Pending};

        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let (_dirs, store) = install_owed_targets_for(&fixture, &[sync_arn, async_arn, EXTRA]).await;
        let queued = three_target_source(&fixture);
        let task = three_target_async_task(&fixture, &queued).await;
        let mut lost_sync = fixture.source.clone();
        lost_sync.replication_status_internal = Some(format!("{async_arn}=PENDING;{EXTRA}=PENDING;"));
        let storage = stateful_attempt_storage(lost_sync.clone());
        let (_, _, pending) = replicate_object_with_outcome(&task, storage, ReplicationAttemptOrigin::Live).await;
        let pending = pending.expect("unwritten result");
        assert_eq!(
            pending.expected_target_statuses,
            HashMap::from([(async_arn.to_owned(), Pending), (EXTRA.to_owned(), Pending)]),
            "exactly the targets that the version recorded"
        );
        assert_eq!(pending.target_statuses.get(sync_arn), Some(&Completed));
        let asynchronous = pending_entry(&fixture, pending);
        let sync = pending_entry(&fixture, three_target_pending(&queued, &fixture.pending_sync));

        let mut lost_both = lost_sync.clone();
        lost_both.replication_status_internal = Some(format!("{async_arn}=PENDING;"));
        for (case, source, entries, owed) in [
            (
                "third target dropped",
                &lost_both,
                [&asynchronous].as_slice(),
                [sync_arn, async_arn].as_slice(),
            ),
            ("sync result first", &lost_sync, &[&sync, &asynchronous], &[sync_arn, async_arn, EXTRA]),
            ("async result first", &lost_sync, &[&asynchronous], &[sync_arn, async_arn, EXTRA]),
        ] {
            set_owed_targets(&store, "source", owed).await;
            let storage = stateful_replay_storage(source.clone());
            for entry in entries {
                assert_replayed(&storage, entry, case).await;
            }
            assert_recorded(&storage, &[&fixture.pending_sync], &[sync_arn, async_arn], case);
            assert_only_recorded_targets(&storage, owed, case);
        }
        fixture.stop();
    }

    /// The version never recorded the target of a carried result. That is no
    /// sign of a target given up, so the result is recorded even while the
    /// configuration cannot be read.
    #[tokio::test]
    async fn a_carried_result_for_a_target_never_recorded_is_recorded() {
        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        assert_eq!(owed_replication_arns("source").await, None);
        let mut source = fixture.source.clone();
        source.replication_status_internal = Some(format!("{async_arn}=PENDING;"));
        let mut sync = fixture.pending_sync.clone();
        sync.replication_generation = source.replication_generation_snapshot();
        sync.expected_target_statuses = source.replication_state().targets;
        let task = super::super::replication_pool::build_async_replication_info(
            source.clone(),
            replicate_decision_for_admitted_targets(std::slice::from_ref(&fixture.async_arn)),
            fixture.op_type,
            None,
            Some(&sync),
            HashMap::from([(sync_arn.to_owned(), ReplicationStatusType::Completed)]),
        )
        .await;
        let storage = stateful_replay_storage(source);
        let (_, disposition, _) = replicate_object_with_outcome(&task, storage.clone(), ReplicationAttemptOrigin::Live).await;
        assert_eq!(disposition, ReplicationAttemptDisposition::Persisted);
        assert_recorded(&storage, &[&fixture.pending_sync], &[sync_arn, async_arn], "never recorded");
        fixture.stop();
    }

    /// The only target an attempt reached was dropped from the source and
    /// failed, and nothing else is left to record. While the configuration
    /// cannot be read the target may be owed again, so the task is retried.
    #[tokio::test]
    async fn an_unreadable_configuration_keeps_the_retry_without_a_result_to_record() {
        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let lost = test_target_client("http://127.0.0.1:1".to_string());
        register_test_target(&lost).await;
        ReplicationTargetStore::mark_target_offline_for_test(&lost).await;
        assert_eq!(owed_replication_arns("source").await, None);
        let (mut task, _) = tasks_reaching(&fixture, &lost.arn).await;
        task.dsc = replicate_decision_for_admitted_targets(std::slice::from_ref(&lost.arn));
        task.existing_obj_resync = Default::default();
        // The carried result was recorded by its own journal entry.
        let mut source = fixture.source.clone();
        source.replication_status_internal = Some(format!("{sync_arn}=COMPLETED;{async_arn}=COMPLETED;"));
        let mut metadata = (*source.user_defined).clone();
        for (prefix, entries) in [
            (
                rustfs_utils::http::SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX,
                &task.carried_target_version_ledger,
            ),
            (rustfs_utils::http::SUFFIX_REPLICATION_RESET_ARN_PREFIX, &task.carried_resync_stamps),
            (
                rustfs_utils::http::SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX,
                &task.carried_expired_retention_rejections,
            ),
        ] {
            for (arn, value) in entries {
                insert_str(&mut metadata, &format!("{prefix}{arn}"), value.clone());
            }
        }
        source.user_defined = Arc::new(metadata);

        let live = stateful_replay_storage(source.clone());
        let (state, disposition, pending) = replicate_object_with_outcome(&task, live, ReplicationAttemptOrigin::Live).await;
        assert_eq!((disposition, pending.is_some()), (ReplicationAttemptDisposition::Retry, false));
        assert_eq!(state.targets, source.replication_state().targets, "the state the version records");
        fixture.stop();
    }

    /// The version gained a target after the task was queued. The attempt does
    /// not know it, keeps its status and reports it: the version is not
    /// COMPLETED while that target is not.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn an_attempt_reports_the_statuses_that_the_version_records() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let _installed = install_owed_targets_for(&fixture, &[sync_arn, async_arn, EXTRA]).await;
        for async_status in [Pending, Completed] {
            let statuses = format!("{sync_arn}=COMPLETED;{async_arn}={};", async_status.as_str());
            let mut queued = fixture.source.clone();
            queued.replication_status_internal = Some(statuses.clone());
            let task = super::super::replication_pool::replicate_object_info_from_object_info(
                queued.clone(),
                replicate_decision_for_admitted_targets(std::slice::from_ref(&fixture.async_arn)),
                fixture.op_type,
                None,
            )
            .await;
            queued.replication_status_internal = Some(format!("{statuses}{EXTRA}=FAILED;"));
            let storage = stateful_replay_storage(queued);
            let (state, disposition, _) =
                replicate_object_with_outcome(&task, storage.clone(), ReplicationAttemptOrigin::Live).await;
            assert_eq!(disposition, ReplicationAttemptDisposition::Persisted, "{async_status:?}");
            assert_eq!(
                recorded_statuses(&storage),
                HashMap::from([
                    (sync_arn.to_owned(), Completed),
                    (async_arn.to_owned(), Completed),
                    (EXTRA.to_owned(), Failed),
                ]),
                "{async_status:?}"
            );
            assert_eq!(state.targets, recorded_statuses(&storage), "{async_status:?}");
            assert_eq!(state.composite_replication_status(), Failed, "{async_status:?}");
        }
        fixture.stop();
    }

    /// With an unreadable configuration a target the source lost is not put
    /// back, but it may be owed again, so a failure to reach it is retried,
    /// whatever the failure was. A journal entry does not know what the source
    /// had recorded, so it waits until the configuration can be read.
    #[tokio::test]
    async fn an_unreadable_configuration_keeps_the_retry_of_a_lost_target() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let offline = test_target_client("http://127.0.0.1:1".to_string());
        register_test_target(&offline).await;
        ReplicationTargetStore::mark_target_offline_for_test(&offline).await;
        let (endpoint, server) = spawn_scripted_target_server(usize::MAX, |line| {
            empty_response(if line.starts_with("HEAD ") {
                "404 Not Found"
            } else {
                "403 Forbidden"
            })
        });
        let refusing = test_target_client(endpoint.clone());
        refusing.record_version_identity_capability(VersionIdentityCapability::Adopts);
        register_test_target(&refusing).await;
        assert_eq!(owed_replication_arns("source").await, None);
        for (failure, lost) in [("offline", &offline), ("refused", &refusing)] {
            let (mut carrying, mut plain) = tasks_reaching(&fixture, &lost.arn).await;
            for task in [&mut carrying, &mut plain] {
                task.op_type = ReplicationType::Object;
                let case = format!("{failure}, carrying: {}", has_carried_writeback(task));
                let storage = stateful_replay_storage(fixture.source.clone());
                let (_, disposition, _) =
                    replicate_object_with_outcome(task, storage.clone(), ReplicationAttemptOrigin::Live).await;
                assert_eq!(disposition, ReplicationAttemptDisposition::PersistedTargetNeedsRetry, "{case}");
                assert_recorded(&storage, &[], &[async_arn], &case);
                assert_only_recorded_targets(&storage, &[sync_arn, async_arn], &case);

                let entry = task.to_mrf_entry();
                let mut retained = Vec::new();
                let admission = super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await;
                assert_eq!((admission, retained), (None, vec![entry]), "{case}");
                assert_only_recorded_targets(&storage, &[sync_arn, async_arn], &case);
            }

            // The same failure in a result that waits in the journal.
            let source = three_target_source(&fixture);
            let mut pending = three_target_pending(&source, &fixture.pending_async);
            pending.target_statuses.insert(EXTRA.to_owned(), Failed);
            pending.replication_status_internal = Some(format!("{sync_arn}=COMPLETED;{async_arn}=COMPLETED;{EXTRA}=FAILED;"));
            let storage = stateful_replay_storage(fixture.source.clone());
            let disposition = replay_pending_writeback(&storage, fixture.version, fixture.op_type, &pending).await;
            assert_eq!(disposition, ReplicationAttemptDisposition::Retry);
            assert_eq!(
                recorded_statuses(&storage),
                HashMap::from([(sync_arn.to_owned(), Completed), (async_arn.to_owned(), Completed)])
            );
        }

        // And in the result of a synchronous target that a task carries.
        let mut task = fixture.ri_async.clone();
        task.carried_target_statuses.insert(sync_arn.to_owned(), Failed);
        let mut source = fixture.source.clone();
        for async_status in [Pending, Completed] {
            source.replication_status_internal = Some(format!("{async_arn}={};", async_status.as_str()));
            let storage = stateful_replay_storage(source.clone());
            let (_, disposition, _) = replicate_object_with_outcome(&task, storage.clone(), ReplicationAttemptOrigin::Live).await;
            assert_eq!(disposition, ReplicationAttemptDisposition::Retry, "{async_status:?}");
            assert_eq!(recorded_statuses(&storage), HashMap::from([(async_arn.to_owned(), Completed)]));
        }
        stop_scripted_target_server(&endpoint);
        server.join().expect("refusing target server must finish");
        fixture.stop();
    }

    /// How the results of an attempt reach the source.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ResultPath {
        /// A queue worker runs the task.
        Live,
        /// The task is replayed from mrf.bin.
        Replay,
        /// The finished result waits in mrf.bin.
        Pending,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ResultFault {
        None,
        /// The attempt cannot read the source under the version's lock.
        Read,
        /// The attempt cannot write its results.
        Write,
    }

    /// How `b` answers.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Answer {
        Stores,
        Refuses,
        Unreachable,
    }

    /// A write was admitted for `a`, `b` and `KEPT`, which completed. The
    /// attempt has a result for `b`, and carries one of `a` if there is one.
    #[derive(Clone, Debug)]
    struct ResultCase {
        path: ResultPath,
        fault: ResultFault,
        a: Option<ReplicationStatusType>,
        b: ReplicationStatusType,
        /// What the source records for `a` and `b` by now.
        stored: [Option<ReplicationStatusType>; 2],
    }

    struct ResultLab {
        fixture: MixedSyncAsyncFixture,
        _dirs: Vec<tempfile::TempDir>,
        store: Arc<ReplicationObjectStore>,
        refusing: Arc<TargetClient>,
        unreachable: Arc<TargetClient>,
        refusing_endpoint: String,
        refusing_server: std::thread::JoinHandle<Vec<String>>,
    }

    const KEPT: &str = "arn:rustfs:replication:us-east-1:target:kept";

    impl ResultLab {
        async fn new() -> Self {
            let fixture = mixed_sync_async_fixture().await;
            let (dirs, store) = install_owed_targets("source", &[KEPT]).await;
            let (refusing_endpoint, refusing_server) = spawn_scripted_target_server(usize::MAX, |line| {
                if line.starts_with("HEAD ") {
                    empty_response("404 Not Found")
                } else if line.starts_with("GET ") && line.contains("versions") {
                    list_versions_response(&[])
                } else {
                    empty_response("403 Forbidden")
                }
            });
            let mut refusing = test_target_client(refusing_endpoint.clone());
            Arc::get_mut(&mut refusing).expect("fresh test target").arn = fixture.async_arn.clone();
            refusing.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
            let mut unreachable = test_target_client("http://127.0.0.1:1".to_string());
            Arc::get_mut(&mut unreachable).expect("fresh test target").arn = fixture.async_arn.clone();
            Self {
                fixture,
                _dirs: dirs,
                store,
                refusing,
                unreachable,
                refusing_endpoint,
                refusing_server,
            }
        }

        /// Which of `a` and `b` the bucket owes, `None` if that cannot be read,
        /// and what `b` answers.
        async fn set(&self, owed: Option<[bool; 2]>, b: Answer) {
            let arns = [self.fixture.sync_arn.as_str(), self.fixture.async_arn.as_str()];
            match owed {
                Some(owed) => {
                    let mut rules = vec![KEPT];
                    rules.extend(arns.iter().zip(owed).filter(|(_, owed)| *owed).map(|(arn, _)| *arn));
                    set_owed_targets(&self.store, "source", &rules).await;
                }
                None => make_owed_targets_unreadable(&self.store, "source").await,
            }
            let client = match b {
                Answer::Stores => &self.fixture.target_async,
                Answer::Refuses => &self.refusing,
                Answer::Unreachable => &self.unreachable,
            };
            register_test_target(client).await;
            if b == Answer::Unreachable {
                ReplicationTargetStore::mark_target_offline_for_test(client).await;
            }
        }

        fn source(&self, statuses: &[Option<ReplicationStatusType>; 2]) -> ObjectInfo {
            let mut source = self.fixture.source.clone();
            let mut internal = format!("{KEPT}=COMPLETED;");
            for (arn, status) in [&self.fixture.sync_arn, &self.fixture.async_arn].into_iter().zip(statuses) {
                if let Some(status) = status {
                    internal.push_str(&format!("{arn}={};", status.as_str()));
                }
            }
            source.replication_status_internal = Some(internal);
            source
        }

        /// The unwritten `results`, with the stamps of the completed targets.
        fn unwritten(&self, results: &[(&str, &ReplicationStatusType)]) -> PendingReplicationStatusWriteback {
            use ReplicationStatusType::{Completed, Pending};

            let queued = self.source(&[Some(Pending), Some(Pending)]);
            let mut state = queued.replication_state();
            let mut pending = self.fixture.pending_async.clone();
            pending.replication_generation = queued.replication_generation_snapshot();
            pending.expected_target_statuses = state.targets.clone();
            state.merge_target_statuses(
                &results
                    .iter()
                    .map(|(arn, status)| ((*arn).to_owned(), (*status).clone()))
                    .collect(),
            );
            pending.replication_status = state.composite_replication_status();
            pending.replication_status_internal = state.replication_status_internal;
            pending.target_statuses = state.targets;
            let completed = |arn: &String| results.iter().any(|(result, status)| result == arn && **status == Completed);
            pending.target_version_ledger.retain(|(arn, _)| completed(arn));
            pending.resync_stamps.retain(|(arn, _)| completed(arn));
            pending.expected_target_version_ledger.retain(|arn, _| completed(arn));
            pending.expected_resync_stamps.retain(|arn, _| completed(arn));
            pending
        }

        /// Run the case once. Returns the source and the entries that are kept.
        async fn run(&self, case: &ResultCase) -> (Arc<ReplayTestStorage>, Vec<MrfReplicateEntry>) {
            use ReplicationStatusType::Pending;

            let (a, b) = (self.fixture.sync_arn.as_str(), self.fixture.async_arn.as_str());
            let sync = case.a.as_ref().map(|status| self.unwritten(&[(a, status)]));
            let task = super::super::replication_pool::build_async_replication_info(
                self.source(&[Some(Pending), Some(Pending)]),
                replicate_decision_for_admitted_targets(std::slice::from_ref(&self.fixture.async_arn)),
                self.fixture.op_type,
                None,
                sync.as_ref(),
                case.a.iter().map(|status| (a.to_owned(), status.clone())).collect(),
            )
            .await;
            let storage = stateful_replay_storage(self.source(&case.stored));
            *storage.faults.lock().expect("faults lock") = ReplayTestFaults {
                reads: match (case.fault, case.path) {
                    (ResultFault::Read, ResultPath::Replay) => [false, true].into(),
                    (ResultFault::Read, _) => [true].into(),
                    _ => Default::default(),
                },
                writebacks: case.fault == ResultFault::Write,
                ..Default::default()
            };
            let kept = match case.path {
                ResultPath::Live => {
                    super::super::replication_pool::journaled_by_object_worker_for_test(task, storage.clone()).await
                }
                ResultPath::Replay => replay_once(&task.to_mrf_entry(), &storage).await,
                ResultPath::Pending => {
                    let mut results = vec![(b, &case.b)];
                    results.extend(case.a.as_ref().map(|status| (a, status)));
                    let mut entry = task.to_mrf_entry();
                    entry.pending_replication_status_writeback = Some(self.unwritten(&results));
                    entry.carried_target_statuses.clear();
                    replay_once(&entry, &storage).await
                }
            };
            *storage.faults.lock().expect("faults lock") = Default::default();
            (storage, kept)
        }

        fn stop(self) {
            stop_scripted_target_server(&self.refusing_endpoint);
            self.refusing_server.join().expect("refusing target server must finish");
            self.fixture.stop();
        }
    }

    /// Replay one entry the way the journal does. Returns what stays in it.
    async fn replay_once(entry: &MrfReplicateEntry, storage: &Arc<ReplayTestStorage>) -> Vec<MrfReplicateEntry> {
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(entry, storage, &mut retained).await;
        if admission == Some(ReplicationQueueAdmission::Missed) {
            retained.push(entry.clone());
        }
        retained
    }

    /// The stamps of the completed `arn` as the source or an entry holds them.
    fn stamps_of(arn: &str, ledger: &[(String, String)], stamps: &[(String, String)]) -> [bool; 2] {
        [ledger, stamps].map(|entries| entries.iter().any(|(entry, _)| entry == arn))
    }

    fn stamps_on_source(arn: &str, storage: &ReplayTestStorage) -> [bool; 2] {
        let source = storage.current_info.lock().expect("info lock").clone();
        [
            rustfs_utils::http::SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX,
            rustfs_utils::http::SUFFIX_REPLICATION_RESET_ARN_PREFIX,
        ]
        .map(|prefix| rustfs_utils::http::metadata_compat::get_str(&source.user_defined, &format!("{prefix}{arn}")).is_some())
    }

    /// No result of an attempt gets lost. When the attempt is over, each one is
    /// on the version, superseded by a newer status there, known to belong to a
    /// target that is not owed, or still in an entry that will be replayed. A
    /// target that is known not to be owed never gets a new status. And once
    /// the configuration can be read and nothing fails, the entries deliver
    /// what was still owed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn every_result_of_an_attempt_ends_up_somewhere() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        let lab = ResultLab::new().await;
        let arns = [lab.fixture.sync_arn.clone(), lab.fixture.async_arn.clone()];
        let stored = [None, Some(Pending), Some(Completed)];
        let mut checked = 0;
        for answer in [Answer::Stores, Answer::Refuses, Answer::Unreachable] {
            let b = if answer == Answer::Stores { Completed } else { Failed };
            for owed in [
                Some([true, true]),
                Some([true, false]),
                Some([false, true]),
                Some([false, false]),
                None,
            ] {
                lab.set(owed, answer).await;
                let mut unfinished = Vec::new();
                for path in [ResultPath::Live, ResultPath::Replay, ResultPath::Pending] {
                    for fault in [ResultFault::None, ResultFault::Read, ResultFault::Write] {
                        for a in [None, Some(Completed), Some(Failed)] {
                            for stored_a in &stored {
                                for stored_b in &stored {
                                    let case = ResultCase {
                                        path,
                                        fault,
                                        a: a.clone(),
                                        b: b.clone(),
                                        stored: [stored_a.clone(), stored_b.clone()],
                                    };
                                    let (storage, kept) = lab.run(&case).await;
                                    let case = format!("{case:?}, b {answer:?}, owed {owed:?}");
                                    let now = recorded_statuses(&storage);
                                    assert_eq!(now.get(KEPT), Some(&Completed), "{case}");
                                    for (index, (arn, result)) in arns.iter().zip([a.as_ref(), Some(&b)]).enumerate() {
                                        let before = [stored_a, stored_b][index].as_ref();
                                        let given_up = owed.is_some_and(|owed| !owed[index]);
                                        if given_up {
                                            let status = now.get(arn);
                                            assert!(status.is_none() || status == before, "{case}: {arn} is {status:?}");
                                            continue;
                                        }
                                        assert!(before.is_none() || now.contains_key(arn), "{case}: {arn} vanished");
                                        let Some(result) = result else {
                                            continue;
                                        };
                                        let recorded = now.get(arn) == Some(result);
                                        let newer = before == Some(&Completed) && now.get(arn) == before;
                                        let stamped = |stamps: [bool; 2]| *result != Completed || stamps == [true, true];
                                        let recorded =
                                            recorded && (before == Some(&Completed) || stamped(stamps_on_source(arn, &storage)));
                                        let waits = kept.iter().any(|entry| match &entry.pending_replication_status_writeback {
                                            Some(pending) => {
                                                pending.target_statuses.get(arn) == Some(result)
                                                    && stamped(stamps_of(
                                                        arn,
                                                        &pending.target_version_ledger,
                                                        &pending.resync_stamps,
                                                    ))
                                            }
                                            None => {
                                                (entry.carried_target_statuses.get(arn) == Some(result)
                                                    && stamped(stamps_of(
                                                        arn,
                                                        &entry.carried_target_version_ledger,
                                                        &entry.carried_resync_stamps,
                                                    )))
                                                    || entry.target_arns.contains(arn)
                                            }
                                        });
                                        assert!(
                                            recorded || newer || waits,
                                            "{case}: {result:?} of {arn} is lost, the source has {now:?}, kept {kept:?}"
                                        );
                                    }
                                    let superseded_only = path != ResultPath::Replay && fault == ResultFault::None;
                                    unfinished.push((
                                        superseded_only,
                                        case,
                                        a.clone(),
                                        [stored_a.clone(), stored_b.clone()],
                                        storage,
                                        kept,
                                    ));
                                    checked += 1;
                                }
                            }
                        }
                    }
                }

                lab.set(Some([true, true]), answer).await;
                for (superseded_only, case, a, before, storage, mut kept) in unfinished {
                    for _ in 0..3 {
                        let mut left = Vec::new();
                        for entry in &kept {
                            left.extend(replay_once(entry, &storage).await);
                        }
                        kept = left;
                    }
                    // Work for a target that stays unreachable is kept.
                    let retired = kept.is_empty() || answer == Answer::Unreachable;
                    assert!(retired, "{case}: an entry never retires: {kept:?}");
                    let now = recorded_statuses(&storage);
                    for (index, (arn, result)) in arns.iter().zip([a.as_ref(), Some(&b)]).enumerate() {
                        let Some(result) = result.filter(|_| owed.is_none_or(|owed| owed[index])) else {
                            continue;
                        };
                        let newer = before[index] == Some(Completed) && now.get(arn) == before[index].as_ref();
                        // A superseded failure is not tried again. (A replay
                        // starts from the newer status, and a task that is kept
                        // after a fault or for its carried result is repeated
                        // as a whole.)
                        if before[index] == Some(Completed) && superseded_only && a.is_none() {
                            assert!(newer, "{case}: finally {arn} went back to {:?}", now.get(arn));
                        }
                        assert!(
                            newer || now.get(arn) == Some(result),
                            "{case}: finally {arn} is {:?}, not {result:?}",
                            now.get(arn)
                        );
                    }
                }
            }
        }
        assert_eq!(checked, 3 * 5 * 3 * 3 * 3 * 3 * 3);
        lab.stop();
    }

    /// Every way that one target's part of a writeback can meet the version: the
    /// status that the version recorded when the attempt started and records
    /// now, the result's status for the target or none, whether the bucket owes
    /// the target, and for each kind of stamp whether the result writes it and
    /// how the version's stamp compares; beside it, another target whose result
    /// is recorded, leaves its status as it is, or meets a newer status. Both
    /// the commit and the filter of a carried result follow one rule: none of
    /// the result's stamps for the target is written once the version records a
    /// newer status (one that is neither expected nor the result's) or a newer
    /// stamp (one of the kinds that the result writes, neither expected nor the
    /// result's, or one that cannot be told); the version then keeps its
    /// status; and otherwise every stamp is written, whatever becomes of the
    /// status. A writeback that leaves nothing else to record is rejected.
    #[test]
    fn a_result_writes_its_stamps_only_where_the_version_records_nothing_newer() {
        use ReplicationStatusType::{Completed, Failed, Pending};
        use rustfs_utils::http::{
            SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX as REJECTION, SUFFIX_REPLICATION_GENERATION,
            SUFFIX_REPLICATION_RESET_ARN_PREFIX as RESYNC, SUFFIX_REPLICATION_STATUS,
            SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX as LEDGER, SUFFIX_REPLICATION_TIMESTAMP, metadata_compat::get_str,
        };

        const T: &str = "arn:t";
        // Owed and PENDING when the attempt started: the other target.
        const A: &str = "arn:a";
        // In the order the filter of a carried result takes them.
        const KINDS: [&str; 3] = [RESYNC, LEDGER, REJECTION];

        /// One kind of stamp: (written by the result, expected, now).
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Stamp {
            NotWritten,
            Unset,
            Same,
            Newer,
            NewerThanUnset,
            Removed,
            Already,
            /// The version's two aliases of the stamp disagree. Only the
            /// commit reads them.
            Conflicting,
            /// A carried stamp without its expected value. Only a carried
            /// result can have one.
            NoExpectation,
        }
        impl Stamp {
            fn values(self) -> (bool, Option<&'static str>, Option<&'static str>) {
                match self {
                    // A stamp the result does not write is not compared.
                    Stamp::NotWritten => (false, None, Some("unrelated")),
                    Stamp::Unset => (true, None, None),
                    Stamp::Same | Stamp::Conflicting | Stamp::NoExpectation => (true, Some("old"), Some("old")),
                    Stamp::Newer => (true, Some("old"), Some("newer")),
                    Stamp::NewerThanUnset => (true, None, Some("newer")),
                    Stamp::Removed => (true, Some("old"), None),
                    Stamp::Already => (true, Some("old"), Some("result")),
                }
            }
            /// Whether the version records something else than expected.
            fn newer(self) -> bool {
                let (written, expected, now) = self.values();
                let unknown = matches!(self, Stamp::Conflicting | Stamp::NoExpectation);
                written && (unknown || now != expected) && now != Some("result")
            }
        }
        /// The other target, A: (its status now, its result).
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Other {
            Records,
            Unchanged,
            Newer,
        }
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum ResultStatus {
            /// The writeback records no status at all.
            NoStatuses,
            /// It records statuses, but none for the target.
            NoStatus,
            Status,
        }

        let stamp_kinds = [
            Stamp::NotWritten,
            Stamp::Unset,
            Stamp::Same,
            Stamp::Newer,
            Stamp::NewerThanUnset,
            Stamp::Removed,
            Stamp::Already,
            Stamp::Conflicting,
            Stamp::NoExpectation,
        ];
        let statuses = |a: Option<ReplicationStatusType>, t: Option<&ReplicationStatusType>| {
            let mut internal = String::new();
            for (arn, status) in [(A, a.as_ref()), (T, t)] {
                if let Some(status) = status {
                    internal.push_str(&format!("{arn}={};", status.as_str()));
                }
            }
            internal
        };
        let version = |internal: &str, stamps: &[(&str, &str)], conflicting: &[&str]| {
            let mut metadata = HashMap::new();
            insert_str(&mut metadata, SUFFIX_REPLICATION_TIMESTAMP, "same".to_owned());
            insert_str(&mut metadata, SUFFIX_REPLICATION_GENERATION, Uuid::from_u128(1).to_string());
            insert_str(&mut metadata, SUFFIX_REPLICATION_STATUS, internal.to_owned());
            for (prefix, value) in stamps {
                insert_str(&mut metadata, &format!("{prefix}{T}"), (*value).to_owned());
            }
            for prefix in conflicting {
                metadata.insert(
                    format!("{}{prefix}{T}", rustfs_utils::http::metadata_compat::MINIO_INTERNAL_PREFIX),
                    "newer".to_owned(),
                );
            }
            ObjectInfo {
                replication_status_internal: Some(internal.to_owned()),
                user_defined: Arc::new(metadata),
                ..Default::default()
            }
        };

        let combinations: Vec<[Stamp; 3]> = stamp_kinds
            .iter()
            .flat_map(|s0| stamp_kinds.iter().flat_map(|s1| stamp_kinds.iter().map(|s2| [*s0, *s1, *s2])))
            .collect();
        let (mut checked, mut superseded_cases, mut written_cases, mut rejected_cases) = (0, 0, 0, 0);
        let mut broken = Vec::new();
        for other in [Other::Records, Other::Unchanged, Other::Newer] {
            for expected_status in [None, Some(Pending)] {
                for current_status in [None, Some(Pending), Some(Failed), Some(Completed)] {
                    for result in [ResultStatus::NoStatuses, ResultStatus::NoStatus, ResultStatus::Status] {
                        for owed in [Some(true), Some(false), None] {
                            for kinds in combinations.iter().copied() {
                                let stamps = kinds.map(Stamp::values);
                                let result_status = (result == ResultStatus::Status).then_some(Completed);
                                let (other_now, other_result) = match other {
                                    Other::Records => (Pending, Completed),
                                    Other::Unchanged => (Pending, Pending),
                                    Other::Newer => (Failed, Completed),
                                };
                                let case = format!(
                                    "other {other:?}, expected {expected_status:?}, now {current_status:?}, result {result:?}, owed {owed:?}, stamps {kinds:?}"
                                );

                                // The rule, stated independently.
                                let newer_status = current_status.as_ref().is_some_and(|now| {
                                    Some(now) != expected_status.as_ref() && Some(now) != result_status.as_ref()
                                });
                                let newer = newer_status || kinds.iter().any(|kind| kind.newer());
                                let written: Vec<&str> = KINDS
                                    .iter()
                                    .zip(&stamps)
                                    .filter(|(_, (written, _, _))| *written)
                                    .map(|(prefix, _)| *prefix)
                                    .collect();
                                // A result that has nothing for the target
                                // cannot be superseded there.
                                let superseded = newer && (result_status.is_some() || !written.is_empty());

                                // The version now, and the condition and
                                // metadata of the writeback.
                                let now_stamps: Vec<(&str, &str)> = KINDS
                                    .iter()
                                    .zip(&stamps)
                                    .filter_map(|(prefix, (_, _, now))| Some((*prefix, (*now)?)))
                                    .collect();
                                let conflicting: Vec<&str> = KINDS
                                    .iter()
                                    .zip(kinds)
                                    .filter(|(_, kind)| *kind == Stamp::Conflicting)
                                    .map(|(prefix, _)| *prefix)
                                    .collect();
                                let current = version(
                                    &statuses(Some(other_now.clone()), current_status.as_ref()),
                                    &now_stamps,
                                    &conflicting,
                                );
                                let expected_targets =
                                    replication_statuses_map(&statuses(Some(Pending), expected_status.as_ref()));
                                let expected_stamp = |kind: usize| -> HashMap<String, Option<String>> {
                                    let (written, expected, _) = stamps[kind];
                                    if written && kinds[kind] != Stamp::NoExpectation {
                                        HashMap::from([(T.to_owned(), expected.map(str::to_owned))])
                                    } else {
                                        HashMap::new()
                                    }
                                };
                                let owed_targets: Option<HashSet<String>> = owed.map(|owed| {
                                    let mut targets = HashSet::from([A.to_owned()]);
                                    if owed {
                                        targets.insert(T.to_owned());
                                    }
                                    targets
                                });

                                // The commit. Its expectation names every stamp
                                // it writes.
                                if !kinds.contains(&Stamp::NoExpectation) {
                                    let condition = ReplicationStatusWritebackCondition {
                                        expected_generation: version(
                                            &statuses(Some(Pending), expected_status.as_ref()),
                                            &[],
                                            &[],
                                        )
                                        .replication_generation_snapshot(),
                                        expected_state: Some(ReplicationWritebackStateExpectation {
                                            target_statuses: expected_targets.clone(),
                                            resync_stamps: expected_stamp(0),
                                            target_version_ledger: expected_stamp(1),
                                            expired_retention_rejections: expected_stamp(2),
                                            owed_targets: owed_targets.clone(),
                                        }),
                                        ..Default::default()
                                    };
                                    let mut metadata = HashMap::new();
                                    if result != ResultStatus::NoStatuses {
                                        insert_str(
                                            &mut metadata,
                                            SUFFIX_REPLICATION_STATUS,
                                            statuses(Some(other_result.clone()), result_status.as_ref()),
                                        );
                                    }
                                    for prefix in &written {
                                        insert_str(&mut metadata, &format!("{prefix}{T}"), "result".to_owned());
                                    }
                                    let committed =
                                        crate::set_disk::replication_writeback_metadata(&current, &condition, Some(&metadata));
                                    let stored_stamps = |stored: &HashMap<String, String>| -> Vec<&str> {
                                        written
                                            .iter()
                                            .copied()
                                            .filter(|prefix| {
                                                get_str(stored, &format!("{prefix}{T}")).as_deref() == Some("result")
                                            })
                                            .collect()
                                    };
                                    if result == ResultStatus::NoStatuses {
                                        // Without a status to record, anything
                                        // newer rejects it as a whole. A status
                                        // that is gone is not newer.
                                        let reject = newer || other == Other::Newer;
                                        match committed {
                                            Err(Error::PreconditionFailed) if reject => rejected_cases += 1,
                                            Ok(Some(stored)) if !reject && stored_stamps(&stored) == written => {}
                                            other => broken.push(format!("commit answered {other:?}: {case}")),
                                        }
                                    } else {
                                        let given_up = owed == Some(false);
                                        let status = match current_status.as_ref() {
                                            Some(now) => match result_status.as_ref() {
                                                Some(result) if !superseded => Some(result),
                                                _ => Some(now),
                                            },
                                            None => result_status
                                                .as_ref()
                                                .filter(|_| expected_status.is_none() || owed == Some(true)),
                                        }
                                        .filter(|_| !given_up);
                                        let other_status = if other == Other::Newer { &other_now } else { &other_result };
                                        // Whether anything is left to record.
                                        let records = status != current_status.as_ref()
                                            || other_status != &other_now
                                            || (!superseded
                                                && stamps.iter().any(|(written, _, now)| *written && *now != Some("result")));
                                        let reject = (superseded || other == Other::Newer) && !records;
                                        match committed {
                                            Err(Error::PreconditionFailed) if reject => rejected_cases += 1,
                                            Ok(Some(stored)) if !reject => {
                                                let stored_stamps = stored_stamps(&stored);
                                                if superseded && !stored_stamps.is_empty() {
                                                    broken.push(format!("commit wrote superseded {stored_stamps:?}: {case}"));
                                                }
                                                if !superseded && stored_stamps != written {
                                                    broken
                                                        .push(format!("commit dropped stamps, wrote {stored_stamps:?}: {case}"));
                                                }
                                                let stored_statuses = replication_statuses_map(
                                                    &get_str(&stored, SUFFIX_REPLICATION_STATUS).unwrap_or_default(),
                                                );
                                                if stored_statuses.get(T) != status
                                                    || stored_statuses.get(A) != Some(other_status)
                                                {
                                                    broken.push(format!(
                                                        "commit recorded {stored_statuses:?}, not {status:?}: {case}"
                                                    ));
                                                }
                                                if newer_status
                                                    && stored_statuses
                                                        .get(T)
                                                        .is_some_and(|stored| Some(stored) != current_status.as_ref())
                                                {
                                                    broken.push(format!("commit overwrote a newer status: {case}"));
                                                }
                                            }
                                            other => broken.push(format!("commit answered {other:?}: {case}")),
                                        }
                                    }
                                }

                                // The filter of a carried result with the same
                                // expectations. It reads the version's stamps
                                // from maps that hold one value per target.
                                if other == Other::Records
                                    && result != ResultStatus::NoStatuses
                                    && !kinds.contains(&Stamp::Conflicting)
                                {
                                    let carried = |kind: usize| -> Vec<(String, String)> {
                                        if stamps[kind].0 {
                                            vec![(T.to_owned(), "result".to_owned())]
                                        } else {
                                            Vec::new()
                                        }
                                    };
                                    let roi = ReplicateObjectInfo {
                                        carried_target_statuses: result_status
                                            .iter()
                                            .map(|status| (T.to_owned(), status.clone()))
                                            .collect(),
                                        carried_resync_stamps: carried(0),
                                        carried_target_version_ledger: carried(1),
                                        carried_expired_retention_rejections: carried(2),
                                        carried_expected_target_statuses: expected_targets,
                                        carried_expected_resync_stamps: expected_stamp(0),
                                        carried_expected_target_version_ledger: expected_stamp(1),
                                        carried_expected_expired_retention_rejections: expected_stamp(2),
                                        ..Default::default()
                                    };
                                    let (ledger, deadlines) = replication_writeback_baselines(&current.user_defined);
                                    let active = filter_carried_writeback(
                                        &roi,
                                        &current.replication_state(),
                                        &ledger,
                                        &deadlines,
                                        owed_targets.as_ref(),
                                    );
                                    let kept: Vec<&str> = KINDS
                                        .iter()
                                        .zip([
                                            &active.resync_stamps,
                                            &active.target_version_ledger,
                                            &active.expired_retention_rejections,
                                        ])
                                        .filter(|(_, entries)| entries.iter().any(|(arn, value)| arn == T && value == "result"))
                                        .map(|(prefix, _)| *prefix)
                                        .collect();
                                    // The whole result waits while the target
                                    // may be owed again.
                                    let deferred = current_status.is_none()
                                        && expected_status.is_some()
                                        && result_status.is_some()
                                        && owed.is_none();
                                    let missing: Vec<&str> = KINDS
                                        .iter()
                                        .zip(&stamps)
                                        .filter(|(_, (written, _, now))| *written && *now != Some("result"))
                                        .map(|(prefix, _)| *prefix)
                                        .collect();
                                    let expected_kept = if superseded || deferred { Vec::new() } else { missing };
                                    if kept != expected_kept {
                                        broken.push(format!("filter kept {kept:?}, not {expected_kept:?}: {case}"));
                                    }
                                    let status_kept = result_status.as_ref().filter(|result| {
                                        current_status.as_ref() != Some(*result)
                                            && !(superseded && current_status.is_some())
                                            && !deferred
                                            && (current_status == expected_status
                                                || (current_status.is_none() && owed == Some(true)))
                                    });
                                    if active.target_statuses.get(T) != status_kept {
                                        broken.push(format!(
                                            "filter kept status {:?}, not {status_kept:?}: {case}",
                                            active.target_statuses.get(T)
                                        ));
                                    }
                                }

                                superseded_cases += usize::from(superseded);
                                written_cases += usize::from(!superseded && !written.is_empty());
                                checked += 1;
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(broken, Vec::<String>::new());
        assert_eq!(checked, 3 * 2 * 4 * 3 * 3 * 9 * 9 * 9);
        assert!(superseded_cases > 0 && written_cases > 0 && rejected_cases > 0);
    }

    /// While the configuration cannot be read, the failure that a task carries
    /// for a target the version has lost stays in the entry: of a replayed
    /// entry, when the source cannot be read under the lock, and when the
    /// result cannot be written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_carried_failure_of_a_lost_target_stays_in_the_entry() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        let lab = ResultLab::new().await;
        lab.set(None, Answer::Stores).await;
        let mut lost = Vec::new();
        for (path, fault) in [
            (ResultPath::Replay, ResultFault::None),
            (ResultPath::Live, ResultFault::Read),
            (ResultPath::Live, ResultFault::Write),
        ] {
            let case = ResultCase {
                path,
                fault,
                a: Some(Failed),
                b: Completed,
                stored: [None, Some(Pending)],
            };
            let (storage, kept) = lab.run(&case).await;
            assert_eq!(recorded_statuses(&storage).get(&lab.fixture.sync_arn), None, "{case:?}");
            if path == ResultPath::Replay {
                // The entry waits without sending anything again.
                assert_eq!(recorded_statuses(&storage).get(&lab.fixture.async_arn), Some(&Pending));
            }
            if !matches!(&kept[..], [entry] if entry.carried_target_statuses.get(&lab.fixture.sync_arn) == Some(&Failed)) {
                lost.push((path, fault));
            }
        }
        assert_eq!(lost, []);

        // The attempt is rejected before it starts, and the source cannot be
        // read to tell why.
        let mut task = lab.fixture.ri_async.clone();
        task.carried_target_statuses.insert(lab.fixture.sync_arn.clone(), Failed);
        let storage = stateful_replay_storage(lab.source(&[None, Some(Pending)]));
        *storage.put_metadata_queue.lock().expect("queue lock") = [Some(Error::PreconditionFailed)].into();
        storage.faults.lock().expect("faults lock").reads = [false, false, true].into();
        let (_, disposition, pending) = replicate_object_with_outcome(&task, storage, ReplicationAttemptOrigin::Live).await;
        assert_eq!((disposition, pending.is_some()), (ReplicationAttemptDisposition::Retry, false));
        lab.stop();
    }

    /// A carried result has no status to replace, and the version already knows
    /// a newer replica of its target. The status is recorded and the newer
    /// version id stays, or the entry would wait for ever. None of the other
    /// stamps of the result is written: they belong to the replica that the
    /// newer version id replaced.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_carried_result_is_recorded_beside_a_newer_stamp() {
        use ReplicationStatusType::{Completed, Pending};

        let lab = ResultLab::new().await;
        lab.set(Some([true, true]), Answer::Stores).await;
        let sync_arn = &lab.fixture.sync_arn;
        let ledger = format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{sync_arn}");
        let siblings = [
            format!("{SUFFIX_REPLICATION_RESET_ARN_PREFIX}{sync_arn}"),
            format!("{SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX}{sync_arn}"),
        ];
        for (stored, status) in [(None, Completed), (Some(Pending), Pending)] {
            let mut source = lab.source(&[stored.clone(), Some(Pending)]);
            insert_str(Arc::make_mut(&mut source.user_defined), &ledger, "newer".to_owned());
            let storage = stateful_replay_storage(source);
            let mut task = lab.fixture.ri_async.clone();
            let queued = lab.source(&[Some(Pending), Some(Pending)]);
            task.replication_generation = queued.replication_generation_snapshot();
            task.replication_status_internal = queued.replication_status_internal.clone();
            task.baseline_target_statuses = Some(queued.replication_state().targets);
            task.carried_expected_target_statuses = queued.replication_state().targets;
            // The carried result stamped its target three ways, and none of
            // the stamps was on the version then.
            task.carried_target_version_ledger = vec![(sync_arn.clone(), "carried".to_owned())];
            task.carried_resync_stamps = vec![(sync_arn.clone(), "carried".to_owned())];
            task.carried_expired_retention_rejections = vec![(sync_arn.clone(), "carried".to_owned())];
            task.carried_expected_target_version_ledger = HashMap::from([(sync_arn.clone(), None)]);
            task.carried_expected_resync_stamps = HashMap::from([(sync_arn.clone(), None)]);
            task.carried_expected_expired_retention_rejections = HashMap::from([(sync_arn.clone(), None)]);
            let (_, disposition, _) = replicate_object_with_outcome(&task, storage.clone(), ReplicationAttemptOrigin::Live).await;
            assert_eq!(disposition, ReplicationAttemptDisposition::Persisted);
            // A status on the version belongs to the newer stamp.
            assert_eq!(recorded_statuses(&storage).get(sync_arn), Some(&status));
            let written = storage.current_info.lock().expect("info lock").clone();
            assert_eq!(
                rustfs_utils::http::metadata_compat::get_str(&written.user_defined, &ledger).as_deref(),
                Some("newer")
            );
            for sibling in &siblings {
                assert_eq!(
                    rustfs_utils::http::metadata_compat::get_str(&written.user_defined, sibling),
                    None,
                    "{stored:?}: {sibling}"
                );
            }
        }
        lab.stop();
    }

    /// A result that is neither written nor held by a pending one is not in the
    /// state that the attempt reports, and the task is repeated as a whole.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn an_attempt_does_not_report_a_result_that_nothing_holds() {
        use ReplicationStatusType::{Completed, Pending};

        let lab = ResultLab::new().await;
        lab.set(Some([true, true]), Answer::Unreachable).await;
        let source = lab.source(&[Some(Completed), None]);
        let task = super::super::replication_pool::replicate_object_info_from_object_info(
            source.clone(),
            replicate_decision_for_admitted_targets(std::slice::from_ref(&lab.fixture.async_arn)),
            lab.fixture.op_type,
            None,
        )
        .await;
        let storage = stateful_replay_storage(source.clone());
        storage.faults.lock().expect("faults lock").writebacks = true;
        let (state, disposition, pending) =
            replicate_object_with_outcome(&task, storage, ReplicationAttemptOrigin::ManualResync).await;
        assert_eq!((disposition, pending.is_some()), (ReplicationAttemptDisposition::Retry, false));
        assert_eq!(state.targets, source.replication_state().targets);
        assert!(!state.targets.values().any(|status| *status == Pending));
        lab.stop();
    }

    /// A synchronous attempt and a manual resync have no queue behind them.
    /// The version has lost their target since they were queued, and their
    /// result cannot be recorded while the configuration cannot be read. When
    /// the attempt then cannot tell what the version records, because its
    /// writeback fails or the source cannot be read after a rejection, the work
    /// is journaled: the state that the task was queued with still names the
    /// target, but it is no evidence that the version does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn an_attempt_that_cannot_tell_what_the_version_records_is_journaled() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        let lab = ResultLab::new().await;
        let target = &lab.fixture.async_arn;
        let mut lost = Vec::new();
        for (origin, name) in [
            (ReplicationAttemptOrigin::Live, "synchronous"),
            (ReplicationAttemptOrigin::ManualResync, "resync"),
        ] {
            // (fault, the status of the target when the task was queued, what
            // the target answers, what the source records for `KEPT` by now)
            for (fault, queued, answer, kept) in [
                // The result waits in a pending writeback.
                ("writeback fails", Pending, Answer::Stores, Completed),
                ("writeback fails", Pending, Answer::Refuses, Completed),
                // The attempt has no result to hold back for the target.
                ("writeback fails", Pending, Answer::Unreachable, Completed),
                // A newer status of `KEPT` leaves nothing of the result to
                // record, and the source cannot be read to tell why.
                ("rejected, source unreadable", Pending, Answer::Refuses, Failed),
            ] {
                lab.set(None, answer).await;
                let task = super::super::replication_pool::replicate_object_info_from_object_info(
                    lab.source(&[None, Some(queued.clone())]),
                    replicate_decision_for_admitted_targets(std::slice::from_ref(target)),
                    lab.fixture.op_type,
                    None,
                )
                .await;
                let mut source = lab.source(&[None, None]);
                source.replication_status_internal = Some(format!("{KEPT}={};", kept.as_str()));
                let storage = stateful_replay_storage(source);
                {
                    let mut faults = storage.faults.lock().expect("faults lock");
                    faults.writebacks = fault == "writeback fails";
                    faults.reads_after_writeback = !faults.writebacks;
                }
                let (state, disposition, pending) = replicate_object_with_outcome(&task, storage.clone(), origin).await;
                assert_eq!(recorded_statuses(&storage).get(target), None, "{name}, {fault}, {queued:?}, {answer:?}");
                let entry =
                    super::super::replication_pool::unrecorded_targets_entry(&task, &state, disposition, pending.as_ref());
                if pending.is_none() && entry.is_none_or(|entry| !entry.target_arns.contains(target)) {
                    lost.push(format!("{name}, {fault}, {queued:?}, {answer:?}: {disposition:?}"));
                }
            }
        }
        assert_eq!(lost, Vec::<String>::new());
        lab.stop();
    }

    /// The only target that an attempt reached took the object, but may not be
    /// recorded while the configuration cannot be read. The version keeps the
    /// id that the target assigned, so that the repeated attempt finds it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_target_that_may_not_be_recorded_leaves_its_version_id() {
        use ReplicationStatusType::Completed;

        let lab = ResultLab::new().await;
        lab.set(None, Answer::Stores).await;
        let (sync, carried) = (&lab.fixture.sync_arn, &lab.fixture.pending_sync);
        let mut source = lab.source(&[Some(Completed), None]);
        let metadata = Arc::make_mut(&mut source.user_defined);
        for (prefix, entries) in [
            (SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX, &carried.target_version_ledger),
            (SUFFIX_REPLICATION_RESET_ARN_PREFIX, &carried.resync_stamps),
        ] {
            for (arn, value) in entries {
                insert_str(metadata, &format!("{prefix}{arn}"), value.clone());
            }
        }
        let task = super::super::replication_pool::build_async_replication_info(
            lab.source(&[Some(ReplicationStatusType::Pending), Some(ReplicationStatusType::Pending)]),
            replicate_decision_for_admitted_targets(std::slice::from_ref(&lab.fixture.async_arn)),
            lab.fixture.op_type,
            None,
            Some(&lab.unwritten(&[(sync, &Completed)])),
            HashMap::from([(sync.clone(), Completed)]),
        )
        .await;
        let storage = stateful_replay_storage(source);
        let (_, disposition, _) = replicate_object_with_outcome(&task, storage.clone(), ReplicationAttemptOrigin::Live).await;
        assert_eq!(disposition, ReplicationAttemptDisposition::PersistedTargetNeedsRetry);
        assert_eq!(recorded_statuses(&storage).get(&lab.fixture.async_arn), None);
        assert_eq!(stamps_on_source(&lab.fixture.async_arn, &storage), [true, true]);
        lab.stop();
    }

    /// Another target completed while a target stayed unreachable. The attempt
    /// has nothing new to write, which is no reason to give the target up.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn an_unreachable_target_is_retried_although_nothing_changed_for_it() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        let lab = ResultLab::new().await;
        lab.set(Some([true, true]), Answer::Unreachable).await;
        let task = super::super::replication_pool::replicate_object_info_from_object_info(
            lab.source(&[Some(Pending), Some(Failed)]),
            replicate_decision_for_admitted_targets(std::slice::from_ref(&lab.fixture.async_arn)),
            lab.fixture.op_type,
            None,
        )
        .await;
        let storage = stateful_replay_storage(lab.source(&[Some(Completed), Some(Failed)]));
        let (_, disposition, _) = replicate_object_with_outcome(&task, storage.clone(), ReplicationAttemptOrigin::Live).await;
        assert_eq!(disposition, ReplicationAttemptDisposition::PersistedTargetNeedsRetry);
        assert_eq!(recorded_statuses(&storage).get(&lab.fixture.sync_arn), Some(&Completed));
        lab.stop();
    }

    /// A failure that waited in the journal belongs to a target that was given
    /// up since. It is neither added to a version that has completed nor
    /// written over the status it still holds there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_waiting_failure_of_a_given_up_target_leaves_a_completed_version_alone() {
        use ReplicationStatusType::{Completed, Failed, Pending};

        let fixture = mixed_sync_async_fixture().await;
        let (given_up, owed) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let _installed = install_owed_targets_for(&fixture, &[owed]).await;
        let mut changed = Vec::new();
        for (case, queued, stored) in [
            ("added", None, format!("{owed}=COMPLETED;")),
            (
                "overwritten",
                Some(format!("{given_up}=PENDING;{owed}=COMPLETED;")),
                format!("{given_up}=PENDING;{owed}=COMPLETED;"),
            ),
        ] {
            let mut source = fixture.source.clone();
            source.replication_status_internal = queued;
            let expected = source.replication_state().targets;
            assert_eq!(expected.contains_key(given_up), expected.get(given_up) == Some(&Pending));
            let pending = PendingReplicationStatusWriteback {
                replication_generation: source.replication_generation_snapshot(),
                replication_status_internal: Some(format!("{given_up}=FAILED;")),
                expected_target_statuses: expected,
                target_statuses: HashMap::from([(given_up.to_owned(), Failed)]),
                replication_status: Failed,
                ..Default::default()
            };
            source.replication_status_internal = Some(stored);
            let storage = stateful_replay_storage(source);
            assert_replayed(&storage, &pending_entry(&fixture, pending), case).await;
            if recorded_statuses(&storage) != HashMap::from([(owed.to_owned(), Completed)]) {
                changed.push(case);
            }
        }
        assert!(changed.is_empty(), "{changed:?}");
        fixture.stop();
    }

    /// A pending result waits for the version's lock while its target's rule
    /// comes back. What is owed is decided once the lock is held.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_pending_result_reads_the_owed_targets_under_the_lock() {
        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let (_dirs, store) = install_owed_targets_for(&fixture, &[async_arn]).await;
        let mut source = fixture.source.clone();
        // The source already lost the synchronous target.
        source.replication_status_internal = Some(format!("{async_arn}=PENDING;"));
        let storage = stateful_replay_storage(source);
        let lock = storage
            .new_ns_lock("source", &replication_lock_key("object", Some(fixture.version)))
            .await
            .expect("version lock");
        let guard = lock
            .get_write_lock_quiet(std::time::Duration::from_secs(5))
            .await
            .expect("hold the version lock");
        let mut entry = fixture.ri_async.to_mrf_entry();
        entry.pending_replication_status_writeback = Some(fixture.pending_async.clone());
        let replay = tokio::spawn({
            let storage = storage.clone();
            async move {
                let mut retained = Vec::new();
                super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(!replay.is_finished(), "the replay must be waiting for the lock");
        set_owed_targets(&store, "source", &[sync_arn, async_arn]).await;
        drop(guard);
        assert_eq!(replay.await.expect("replay task"), Some(ReplicationQueueAdmission::Queued));
        assert_recorded(&storage, &[&fixture.pending_async], &[sync_arn, async_arn], "rule restored");
        fixture.stop();
    }

    /// A journal entry whose targets were all given up contacts none, but it
    /// still drops their statuses: the version may have no other attempt left
    /// that would.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_journal_entry_with_no_owed_target_left_settles_the_version() {
        use super::super::replication_filemeta_boundary::MrfOpKind;

        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let _installed = install_owed_targets_for(&fixture, &[sync_arn, async_arn]).await;
        let (endpoint, given_up, server) = spawn_mixed_target("given-up-reset");
        register_test_target(&given_up).await;
        let mut source = fixture.source.clone();
        source.replication_status_internal = Some(format!("{sync_arn}=COMPLETED;{async_arn}=COMPLETED;{}=FAILED;", given_up.arn));
        let entry = MrfReplicateEntry {
            bucket: "source".to_owned(),
            object: "object".to_owned(),
            version_id: Some(fixture.version),
            op: MrfOpKind::Heal,
            target_arns: vec![given_up.arn.clone()],
            ..Default::default()
        };
        let storage = stateful_replay_storage(source);
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await;
        assert_eq!((admission, retained.len()), (Some(ReplicationQueueAdmission::Queued), 0));
        assert_recorded(&storage, &[], &[sync_arn, async_arn], "settled");
        assert_only_recorded_targets(&storage, &[sync_arn, async_arn], "settled");
        stop_scripted_target_server(&endpoint);
        assert_eq!(server.join().expect("given-up target server"), Vec::<String>::new());
        fixture.stop();
    }

    /// An entry that only has a carried result left meets a busy version. It
    /// is kept as recorded: without its targets the next replay would take it
    /// for a legacy entry.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_busy_version_keeps_the_journal_entry_as_recorded() {
        let fixture = mixed_sync_async_fixture().await;
        let sync_arn = fixture.sync_arn.as_str();
        let _installed = install_owed_targets_for(&fixture, &[sync_arn]).await;
        let entry = fixture.ri_async.to_mrf_entry();
        let storage = stateful_replay_storage(fixture.source.clone());
        let lock = storage
            .new_ns_lock("source", &replication_lock_key("object", Some(fixture.version)))
            .await
            .expect("version lock");
        let guard = lock
            .get_write_lock_quiet(std::time::Duration::from_secs(5))
            .await
            .expect("hold the version lock");
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await;
        assert_eq!(admission, None);
        assert_eq!(retained, [entry]);
        drop(guard);
        let mut drained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&retained[0], &storage, &mut drained).await;
        assert_eq!((admission, drained.len()), (Some(ReplicationQueueAdmission::Queued), 0));
        assert_recorded(&storage, &[&fixture.pending_sync], &[sync_arn], "after the lock");
        assert_only_recorded_targets(&storage, &[sync_arn], "after the lock");
        fixture.stop();
    }

    /// A result that could not be stored after the source lost a target waits
    /// in the journal on the generation it was based on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_result_based_on_a_reread_source_can_wait_in_the_journal() {
        let fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.as_str(), fixture.async_arn.as_str());
        let _installed = install_owed_targets_for(&fixture, &[sync_arn, async_arn]).await;
        let task = three_target_async_task(&fixture, &three_target_source(&fixture)).await;
        let storage = stateful_replay_storage(fixture.source.clone());
        *storage.put_metadata_queue.lock().expect("queue lock") = [None, Some(Error::ErasureReadQuorum)].into();
        let (_, _, pending) = replicate_object_with_outcome(&task, storage.clone(), ReplicationAttemptOrigin::Live).await;
        let mut entry = task.to_mrf_entry();
        entry.pending_replication_status_writeback = Some(pending.expect("unwritten result"));
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await;
        assert_eq!(admission, Some(ReplicationQueueAdmission::Queued));
        assert_recorded(&storage, &[&fixture.pending_sync], &[sync_arn, async_arn], "waited");
        fixture.stop();
    }

    /// The other way round: a synchronous target given up while the
    /// asynchronous one is still owed. Neither the result an attempt carries
    /// nor one that waits in the journal may put it back on the source.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_given_up_sync_target_is_not_restored_from_a_carried_result() {
        let mut fixture = mixed_sync_async_fixture().await;
        let (sync_arn, async_arn) = (fixture.sync_arn.clone(), fixture.async_arn.clone());
        let _installed = install_owed_targets_for(&fixture, &[&async_arn]).await;
        fixture
            .ri_async
            .carried_target_statuses
            .insert(sync_arn.clone(), ReplicationStatusType::Failed);
        let assert_only_async = |storage: &ReplayTestStorage, case: &str| {
            let written = storage.current_info.lock().expect("info lock").clone();
            assert_eq!(
                written.replication_state().targets,
                HashMap::from([(async_arn.clone(), ReplicationStatusType::Completed)]),
                "{case}"
            );
            let ledger_key = format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{sync_arn}");
            assert_eq!(
                rustfs_utils::http::metadata_compat::get_str(&written.user_defined, &ledger_key).as_deref(),
                Some("target-assigned"),
                "{case}: where the replica is stays true, and a restored rule needs it"
            );
        };

        let mut lost = fixture.source.clone();
        lost.replication_status_internal = Some(format!("{async_arn}=PENDING;"));
        for (case, source) in [("live attempt", &fixture.source), ("already dropped", &lost)] {
            let live = stateful_replay_storage(source.clone());
            let (_, disposition, _) =
                replicate_object_with_outcome(&fixture.ri_async, live.clone(), ReplicationAttemptOrigin::Live).await;
            assert_eq!(disposition, ReplicationAttemptDisposition::Persisted, "{case}");
            assert_only_async(&live, case);
        }

        let carried = fixture.ri_async.to_mrf_entry();
        let mut pending = carried.clone();
        pending.pending_replication_status_writeback = Some(fixture.pending_async.clone());
        for (case, entry) in [("carried entry", carried), ("pending entry", pending)] {
            let storage = stateful_replay_storage(fixture.source.clone());
            let mut retained = Vec::new();
            let admission = super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await;
            assert_eq!(admission, Some(ReplicationQueueAdmission::Queued), "{case}");
            assert!(retained.is_empty(), "{case}");
            assert_only_async(&storage, case);
        }
        fixture.stop();
    }

    /// A delete marker replayed from mrf.bin follows the owed-target rule
    /// too. Its given-up target may still be defined, so it has a client, and
    /// while it is unreachable every replay wrote its FAILED back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn an_mrf_delete_marker_is_not_replayed_to_a_given_up_target() {
        use super::super::replication_filemeta_boundary::MrfOpKind;
        use super::super::replication_storage_boundary::ObjectOperations;
        use ReplicationStatusType::{Completed, Failed};

        let bucket = format!("mrf-marker-{}", Uuid::new_v4());
        let current = "arn:rustfs:replication::current:dst";
        let (_dirs, store) = install_owed_targets(&bucket, &[current]).await;
        let mut old = test_target_client("http://127.0.0.1:1".to_string());
        Arc::get_mut(&mut old).expect("unique test client").source_bucket = bucket.clone();
        register_test_target(&old).await;
        ReplicationTargetStore::mark_target_offline_for_test(&old).await;
        let recorded = HashMap::from([(old.arn.clone(), Failed), (current.to_owned(), Completed)]);
        let marker = store
            .delete_object(
                &bucket,
                "marker",
                ObjectOptions {
                    versioned: true,
                    delete_replication: Some(ReplicationState {
                        replication_status_internal: Some(format!("{}=FAILED;{current}=COMPLETED;", old.arn)),
                        targets: recorded.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("create source marker");
        let version = marker.version_id.expect("marker version");
        let entry = MrfReplicateEntry {
            bucket: bucket.clone(),
            object: "marker".to_owned(),
            op: MrfOpKind::Delete,
            delete_marker: true,
            delete_marker_version_id: Some(version),
            delete_marker_mtime: marker
                .mod_time
                .and_then(|mtime| i64::try_from(mtime.unix_timestamp_nanos()).ok()),
            target_arns: vec![old.arn.clone()],
            ..Default::default()
        };

        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_reconstructed_delete(&entry, &store, &mut retained).await;

        assert_eq!(
            admission,
            Some(ReplicationQueueAdmission::Queued),
            "nothing is owed: the entry is finished"
        );
        assert!(retained.is_empty());
        let source = read_source_delete_marker(&*store, &bucket, "marker", version)
            .await
            .expect("source marker");
        assert_eq!(
            source.replication_state().targets,
            HashMap::from([(current.to_owned(), Completed)]),
            "the status of the given-up target is dropped"
        );
    }

    #[tokio::test]
    async fn mixed_sync_async_fast_retry_replay_preserves_sync_verdict_in_both_orders() {
        let fixture = mixed_sync_async_fixture().await;
        let fast_retry_roi = super::super::replication_pool::fast_retry_requeued_object_for_test(fixture.ri_async.clone()).await;
        assert_eq!(fast_retry_roi.carried_target_statuses, fixture.ri_async.carried_target_statuses);
        assert_eq!(
            fast_retry_roi.carried_target_version_ledger,
            fixture.ri_async.carried_target_version_ledger
        );
        assert_eq!(fast_retry_roi.carried_resync_stamps, fixture.ri_async.carried_resync_stamps);

        // Order 1: sync persists first, then the fast-retried async object replays to completion.
        let sync_first = stateful_replay_storage(fixture.source.clone());
        assert_eq!(
            replay_pending_writeback(&sync_first, fixture.version, fixture.op_type, &fixture.pending_sync).await,
            ReplicationAttemptDisposition::Persisted
        );
        let (_, sync_first_disposition, _) =
            replicate_object_with_outcome(&fast_retry_roi, sync_first.clone(), ReplicationAttemptOrigin::Live).await;
        assert_eq!(sync_first_disposition, ReplicationAttemptDisposition::Persisted);
        let sync_first_final = sync_first.current_info.lock().expect("info lock").clone();
        assert_mixed_final(&sync_first_final, &fixture.sync_arn, &fixture.async_arn, &[&fixture.pending_sync]);

        // Order 2: the fast-retried async object commits first, then pending sync replay is superseded.
        let async_first = stateful_replay_storage(fixture.source.clone());
        let (_, async_first_disposition, _) =
            replicate_object_with_outcome(&fast_retry_roi, async_first.clone(), ReplicationAttemptOrigin::Live).await;
        assert_eq!(async_first_disposition, ReplicationAttemptDisposition::Persisted);
        let after_async = async_first.current_info.lock().expect("info lock").clone();
        assert_mixed_final(&after_async, &fixture.sync_arn, &fixture.async_arn, &[&fixture.pending_sync]);
        assert_eq!(
            replay_pending_writeback(&async_first, fixture.version, fixture.op_type, &fixture.pending_sync).await,
            ReplicationAttemptDisposition::Superseded
        );
        let final_info = async_first.current_info.lock().expect("info lock").clone();
        assert_mixed_final(&final_info, &fixture.sync_arn, &fixture.async_arn, &[&fixture.pending_sync]);
        fixture.stop();
    }

    #[tokio::test]
    async fn stale_snapshot_without_carried_writeback_cannot_overwrite_newer_same_generation_state() {
        let fixture = mixed_sync_async_fixture().await;
        let target_async = ReplicationTargetStore::remote_target_client("source", &fixture.async_arn)
            .await
            .expect("async test target should be registered");
        ReplicationTargetStore::mark_target_offline_for_test(&target_async).await;
        let mut stale = fixture.ri_async.clone();
        stale.carried_target_statuses.clear();
        stale.carried_target_version_ledger.clear();
        stale.carried_resync_stamps.clear();
        stale.carried_expired_retention_rejections.clear();
        stale.carried_expected_target_statuses.clear();
        stale.carried_expected_resync_stamps.clear();
        stale.carried_expected_target_version_ledger.clear();
        stale.carried_expected_expired_retention_rejections.clear();
        assert!(stale.replication_state.is_some(), "fast-retry snapshots carry the pre-attempt state");

        let ledger_key = format!("{}{}", rustfs_utils::http::SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX, fixture.sync_arn);
        let mut metadata = (*fixture.source.user_defined).clone();
        insert_str(&mut metadata, &ledger_key, "fresh-version".to_string());
        let resynced_source = ObjectInfo {
            replication_status_internal: Some(format!("{}=COMPLETED;{}=PENDING;", fixture.sync_arn, fixture.async_arn)),
            user_defined: Arc::new(metadata),
            ..fixture.source.clone()
        };
        let storage = stateful_replay_storage(resynced_source.clone());
        let (_, disposition, _) = replicate_object_with_outcome(&stale, storage.clone(), ReplicationAttemptOrigin::Live).await;
        // The attempt's own failure is recorded beside the newer verdict.
        assert_eq!(disposition, ReplicationAttemptDisposition::PersistedTargetNeedsRetry);
        let current = storage.current_info.lock().expect("info lock").clone();
        assert_eq!(
            current.replication_state().targets.get(&fixture.async_arn),
            Some(&ReplicationStatusType::Failed)
        );
        assert_eq!(
            current.replication_state().targets.get(&fixture.sync_arn),
            Some(&ReplicationStatusType::Completed),
            "a stale snapshot must not overwrite a newer same-generation sync verdict"
        );
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&current.user_defined, &ledger_key).as_deref(),
            Some("fresh-version")
        );
        fixture.stop();
    }

    #[tokio::test]
    async fn legacy_role_heal_roi_keeps_durable_target_baseline() {
        let role = "arn:rustfs:replication:us-east-1:target:legacy-role";
        let source = ObjectInfo {
            bucket: "source".to_string(),
            name: "legacy-object".to_string(),
            version_id: Some(Uuid::new_v4()),
            mod_time: Some(OffsetDateTime::now_utc()),
            replication_status: ReplicationStatusType::Replica,
            ..Default::default()
        };
        let rcfg = ReplicationConfig::new(
            Some(PersistedReplicationConfiguration {
                role: role.to_string(),
                rules: vec![],
            }),
            None,
        );
        let roi = get_heal_replicate_object_info(&source, &rcfg)
            .await
            .expect("legacy role heal classification should succeed");
        assert_eq!(roi.replication_status_internal, Some(format!("{role}=REPLICA;")));
        assert_eq!(
            roi.replication_state.as_ref().and_then(|state| state.targets.get(role)),
            Some(&ReplicationStatusType::Replica)
        );
        assert_eq!(
            roi.baseline_target_statuses,
            Some(HashMap::new()),
            "the synthesized legacy role must not become the durable writeback baseline"
        );
        assert_eq!(
            roi.replication_generation,
            source.replication_generation_snapshot(),
            "nor may it enter the generation, which covers the targets of that baseline"
        );
    }

    /// A writeback expects a status for exactly the targets its generation
    /// covers. With one more or less, the generation of a version that lost or
    /// gained a target can no longer be recognized.
    #[tokio::test]
    async fn every_task_expects_the_targets_its_generation_covers() {
        let fixture = mixed_sync_async_fixture().await;
        let source = three_target_source(&fixture);
        // It records none of the targets, so only the covered set can match.
        let mut changed = source.clone();
        changed.replication_status_internal = Some("arn:other=PENDING;".to_owned());
        let covers =
            |generation: &ReplicationGenerationSnapshot, expected: &HashMap<String, ReplicationStatusType>, case: &str| {
                assert!(changed.is_replication_generation(generation, expected.keys()), "{case}");
            };

        let task = three_target_async_task(&fixture, &source).await;
        covers(&task.replication_generation, &queued_target_statuses(&task), "queued task");
        covers(&task.replication_generation, &task.carried_expected_target_statuses, "carried result");
        let entry = task.to_mrf_entry();
        let carried_generation = entry.carried_replication_generation.as_ref().expect("carried generation");
        covers(carried_generation, &entry.carried_expected_target_statuses, "journal entry");
        let heal = get_heal_replicate_object_info(&source, &ReplicationConfig::new(None, None))
            .await
            .expect("heal task");
        covers(&heal.replication_generation, &queued_target_statuses(&heal), "heal task");
        let replayed = super::super::replication_pool::admitted_mrf_replicate_object(source, &entry, fixture.op_type).await;
        covers(&replayed.replication_generation, &queued_target_statuses(&replayed), "replayed task");
        for (pending, case) in [(&fixture.pending_sync, "sync"), (&fixture.pending_async, "async")] {
            covers(&pending.replication_generation, &pending.expected_target_statuses, case);
        }
        fixture.stop();
    }

    #[tokio::test]
    async fn synthesized_role_state_fences_against_durable_target_baseline() {
        let (endpoint, target, server) = spawn_mixed_target("legacy-role-baseline");
        register_test_target(&target).await;
        let role = target.arn.clone();
        let version = Uuid::new_v4();
        let mut metadata = HashMap::new();
        insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
            "2026-12-18T00:00:00Z".to_string(),
        );
        insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
            Uuid::new_v4().to_string(),
        );
        let source = ObjectInfo {
            bucket: "source".to_string(),
            name: "legacy-object".to_string(),
            version_id: Some(version),
            mod_time: Some(OffsetDateTime::now_utc()),
            replication_status: ReplicationStatusType::Replica,
            etag: Some(DRIFTED_ETAG.to_string()),
            size: 4,
            actual_size: 4,
            user_defined: Arc::new(metadata),
            ..Default::default()
        };
        let synthetic_status = Some(format!("{role}=REPLICA;"));
        let state = ReplicationState {
            replication_status_internal: synthetic_status.clone(),
            targets: HashMap::from([(role.clone(), ReplicationStatusType::Replica)]),
            ..Default::default()
        };
        let roi = ReplicateObjectInfo {
            bucket: source.bucket.clone(),
            name: source.name.clone(),
            version_id: source.version_id,
            op_type: ReplicationType::ExistingObject,
            replication_status: ReplicationStatusType::Replica,
            replication_status_internal: synthetic_status,
            replication_state: Some(state.clone()),
            target_statuses: state.targets.clone(),
            dsc: replicate_decision_for_admitted_targets(std::slice::from_ref(&role)),
            replication_generation: source.replication_generation_snapshot(),
            baseline_target_statuses: Some(HashMap::new()),
            etag: source.etag.clone(),
            size: source.size,
            actual_size: source.actual_size,
            ..Default::default()
        };
        let storage = stateful_replay_storage(source);
        let (_, disposition, _) =
            replicate_object_with_outcome(&roi, storage.clone(), ReplicationAttemptOrigin::ManualResync).await;
        assert_eq!(disposition, ReplicationAttemptDisposition::Persisted);
        let current = storage.current_info.lock().expect("info lock").clone();
        assert_eq!(
            current.replication_state().targets.get(&role),
            Some(&ReplicationStatusType::Completed),
            "existing-object resync must commit against the durable empty target baseline"
        );
        stop_scripted_target_server(&endpoint);
        let _ = server.join().expect("legacy role target server must finish");
    }

    #[tokio::test]
    async fn mrf_replay_drops_carried_writeback_for_a_newer_generation() {
        use super::super::replication_filemeta_boundary::replication_statuses_map;

        let fixture = mixed_sync_async_fixture().await;
        let entry = fixture.ri_async.to_mrf_entry();
        assert_eq!(
            entry.carried_replication_generation,
            Some(fixture.source.replication_generation_snapshot())
        );
        assert!(!entry.carried_target_statuses.is_empty());

        let mut metadata = (*fixture.source.user_defined).clone();
        insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
            Uuid::new_v4().to_string(),
        );
        let newer_source = ObjectInfo {
            user_defined: Arc::new(metadata),
            ..fixture.source.clone()
        };
        assert_ne!(
            newer_source.replication_generation_snapshot(),
            fixture.source.replication_generation_snapshot()
        );
        let target_async = ReplicationTargetStore::remote_target_client("source", &fixture.async_arn)
            .await
            .expect("async test target should be registered");
        ReplicationTargetStore::mark_target_offline_for_test(&target_async).await;

        let storage = stateful_replay_storage(newer_source.clone());
        *storage.put_metadata_result.lock().expect("result lock") = Some(Error::ErasureReadQuorum);
        let mut retained = Vec::new();
        assert_eq!(
            super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await,
            None
        );
        assert_eq!(retained.len(), 1, "a retry must retain the entry");
        assert!(retained[0].carried_target_statuses.is_empty());
        assert!(retained[0].carried_target_version_ledger.is_empty());
        assert!(retained[0].carried_resync_stamps.is_empty());
        assert!(retained[0].carried_expired_retention_rejections.is_empty());
        assert_eq!(retained[0].carried_replication_generation, None);

        *storage.put_metadata_result.lock().expect("result lock") = None;
        let mut retained_after = Vec::new();
        assert_eq!(
            super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained_after).await,
            None
        );
        let current = storage.current_info.lock().expect("info lock").clone();
        assert_eq!(
            current.replication_state().targets.get(&fixture.sync_arn),
            Some(&ReplicationStatusType::Pending),
            "the older generation's carried sync verdict must not mark the newer generation as completed"
        );
        assert_eq!(
            current.replication_state().targets.get(&fixture.async_arn),
            Some(&ReplicationStatusType::Failed)
        );
        let eval = storage
            .last_put_eval
            .lock()
            .expect("eval lock")
            .clone()
            .expect("newer generation writeback");
        let statuses = replication_statuses_map(
            &rustfs_utils::http::metadata_compat::get_str(&eval, rustfs_utils::http::SUFFIX_REPLICATION_STATUS)
                .expect("writeback status"),
        );
        assert_eq!(statuses.get(&fixture.sync_arn), Some(&ReplicationStatusType::Pending));
        assert_eq!(statuses.get(&fixture.async_arn), Some(&ReplicationStatusType::Failed));
        fixture.stop();
    }

    #[tokio::test]
    async fn mrf_object_target_retry_clears_persisted_carried_writeback() {
        use super::super::replication_filemeta_boundary::{MrfOpKind, replication_statuses_map};

        let version = Uuid::new_v4();
        let target = test_target_client("http://127.0.0.1:1".to_string());
        register_test_target(&target).await;
        ReplicationTargetStore::mark_target_offline_for_test(&target).await;
        let sync_arn = "arn:rustfs:replication:us-east-1:target:carried-sync".to_string();
        let source = mixed_source(version, &sync_arn, &target.arn);
        let ledger_key = format!("{}{sync_arn}", rustfs_utils::http::SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX);
        let mut metadata = (*source.user_defined).clone();
        insert_str(&mut metadata, &ledger_key, "fresh-version".to_string());
        let source = ObjectInfo {
            user_defined: Arc::new(metadata),
            ..source
        };
        let entry = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "object".to_string(),
            version_id: Some(version),
            op: MrfOpKind::Object,
            target_arns: vec![target.arn.clone()],
            carried_target_statuses: HashMap::from([(sync_arn.clone(), ReplicationStatusType::Failed)]),
            carried_target_version_ledger: vec![(sync_arn.clone(), "stale-version".to_string())],
            carried_resync_stamps: vec![(sync_arn.clone(), "stale-stamp".to_string())],
            carried_expired_retention_rejections: vec![(sync_arn.clone(), "stale-deadline".to_string())],
            carried_replication_generation: Some(source.replication_generation_snapshot()),
            ..Default::default()
        };

        let storage = stateful_replay_storage(source.clone());
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await;
        assert_eq!(admission, None);
        assert_eq!(retained.len(), 1, "target retry must retain the MRF entry");
        assert!(retained[0].carried_target_statuses.is_empty());
        assert!(retained[0].carried_target_version_ledger.is_empty());
        assert!(retained[0].carried_resync_stamps.is_empty());
        assert!(retained[0].carried_expired_retention_rejections.is_empty());
        assert!(retained[0].carried_expected_target_statuses.is_empty());
        assert!(retained[0].carried_expected_resync_stamps.is_empty());
        assert!(retained[0].carried_expected_target_version_ledger.is_empty());
        assert!(retained[0].carried_expected_expired_retention_rejections.is_empty());
        let after_first = storage.current_info.lock().expect("info lock").clone();
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(after_first.user_defined.as_ref(), &ledger_key).as_deref(),
            Some("fresh-version"),
            "stale carried metadata must not overwrite a newer same-generation ledger before the retry is journaled"
        );

        let mut resynced = storage.current_info.lock().expect("info lock").clone();
        resynced.replication_status_internal = Some(format!("{sync_arn}=COMPLETED;{}=PENDING;", target.arn));
        *storage.current_info.lock().expect("info lock") = resynced;
        *storage.last_put_eval.lock().expect("eval lock") = None;
        let mut retained_again = Vec::new();
        let admission =
            super::super::replication_pool::replay_mrf_object_entry(&retained[0], &storage, &mut retained_again).await;
        assert_eq!(admission, None);
        assert_eq!(retained_again.len(), 1);
        let eval = storage
            .last_put_eval
            .lock()
            .expect("eval lock")
            .clone()
            .expect("retry must write the current status");
        let statuses = replication_statuses_map(
            &rustfs_utils::http::metadata_compat::get_str(&eval, rustfs_utils::http::SUFFIX_REPLICATION_STATUS)
                .expect("writeback status"),
        );
        assert_eq!(
            statuses.get(&sync_arn),
            Some(&ReplicationStatusType::Completed),
            "replayed retry must keep the newer same-generation sync verdict"
        );
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&eval, &ledger_key).as_deref(),
            None,
            "cleared carried ledger must not overwrite the newer source ledger"
        );
    }

    #[tokio::test]
    async fn mrf_object_target_retry_applies_matching_carried_then_clears() {
        use super::super::replication_filemeta_boundary::{MrfOpKind, replication_statuses_map};

        let version = Uuid::new_v4();
        let target = test_target_client("http://127.0.0.1:1".to_string());
        register_test_target(&target).await;
        ReplicationTargetStore::mark_target_offline_for_test(&target).await;
        let sync_arn = "arn:rustfs:replication:us-east-1:target:carried-baseline".to_string();
        let source = mixed_source(version, &sync_arn, &target.arn);
        let ledger_key = format!("{}{sync_arn}", rustfs_utils::http::SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX);
        let stamp_key = format!("{}{sync_arn}", rustfs_utils::http::SUFFIX_REPLICATION_RESET_ARN_PREFIX);
        let deadline_key = format!("{}{sync_arn}", rustfs_utils::http::SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX);
        let entry = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "object".to_string(),
            version_id: Some(version),
            op: MrfOpKind::Object,
            target_arns: vec![target.arn.clone()],
            carried_target_statuses: HashMap::from([(sync_arn.clone(), ReplicationStatusType::Failed)]),
            carried_target_version_ledger: vec![(sync_arn.clone(), "stale-version".to_string())],
            carried_resync_stamps: vec![(sync_arn.clone(), "stale-stamp".to_string())],
            carried_expired_retention_rejections: vec![(sync_arn.clone(), "stale-deadline".to_string())],
            carried_expected_target_statuses: HashMap::from([(sync_arn.clone(), ReplicationStatusType::Pending)]),
            carried_expected_resync_stamps: HashMap::from([(sync_arn.clone(), None)]),
            carried_expected_target_version_ledger: HashMap::from([(sync_arn.clone(), None)]),
            carried_expected_expired_retention_rejections: HashMap::from([(sync_arn.clone(), None)]),
            carried_replication_generation: Some(source.replication_generation_snapshot()),
            ..Default::default()
        };

        let storage = stateful_replay_storage(source.clone());
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await;
        assert_eq!(admission, None);
        assert_eq!(retained.len(), 1, "target retry must retain the MRF entry");
        assert!(retained[0].carried_target_statuses.is_empty());
        assert!(retained[0].carried_target_version_ledger.is_empty());
        assert!(retained[0].carried_resync_stamps.is_empty());
        assert!(retained[0].carried_expired_retention_rejections.is_empty());
        assert!(retained[0].carried_expected_target_statuses.is_empty());
        assert!(retained[0].carried_expected_resync_stamps.is_empty());
        assert!(retained[0].carried_expected_target_version_ledger.is_empty());
        assert!(retained[0].carried_expected_expired_retention_rejections.is_empty());
        let first_eval = storage
            .last_put_eval
            .lock()
            .expect("eval lock")
            .clone()
            .expect("matching carried writeback");
        let first_statuses = replication_statuses_map(
            &rustfs_utils::http::metadata_compat::get_str(&first_eval, rustfs_utils::http::SUFFIX_REPLICATION_STATUS)
                .expect("writeback status"),
        );
        assert_eq!(first_statuses.get(&sync_arn), Some(&ReplicationStatusType::Failed));
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&first_eval, &ledger_key).as_deref(),
            Some("stale-version")
        );
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&first_eval, &stamp_key).as_deref(),
            Some("stale-stamp")
        );
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&first_eval, &deadline_key).as_deref(),
            Some("stale-deadline")
        );

        let mut resynced = storage.current_info.lock().expect("info lock").clone();
        let mut metadata = (*resynced.user_defined).clone();
        insert_str(&mut metadata, &ledger_key, "fresh-version".to_string());
        insert_str(&mut metadata, &stamp_key, "fresh-stamp".to_string());
        insert_str(&mut metadata, &deadline_key, "fresh-deadline".to_string());
        resynced.user_defined = Arc::new(metadata);
        resynced.replication_status_internal = Some(format!("{sync_arn}=COMPLETED;{}=PENDING;", target.arn));
        *storage.current_info.lock().expect("info lock") = resynced;
        *storage.last_put_eval.lock().expect("eval lock") = None;

        let mut retained_again = Vec::new();
        let admission =
            super::super::replication_pool::replay_mrf_object_entry(&retained[0], &storage, &mut retained_again).await;
        assert_eq!(admission, None);
        assert_eq!(retained_again.len(), 1);
        let eval = storage
            .last_put_eval
            .lock()
            .expect("eval lock")
            .clone()
            .expect("retry must write the current status");
        let statuses = replication_statuses_map(
            &rustfs_utils::http::metadata_compat::get_str(&eval, rustfs_utils::http::SUFFIX_REPLICATION_STATUS)
                .expect("writeback status"),
        );
        assert_eq!(statuses.get(&sync_arn), Some(&ReplicationStatusType::Completed));
        assert_eq!(rustfs_utils::http::metadata_compat::get_str(&eval, &ledger_key), None);
        assert_eq!(rustfs_utils::http::metadata_compat::get_str(&eval, &stamp_key), None);
        assert_eq!(rustfs_utils::http::metadata_compat::get_str(&eval, &deadline_key), None);
        let current = storage.current_info.lock().expect("info lock").clone();
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&current.user_defined, &ledger_key).as_deref(),
            Some("fresh-version")
        );
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&current.user_defined, &stamp_key).as_deref(),
            Some("fresh-stamp")
        );
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&current.user_defined, &deadline_key).as_deref(),
            Some("fresh-deadline")
        );
    }

    #[tokio::test]
    async fn live_replication_attempt_ignores_stale_carried_writeback() {
        use super::super::replication_filemeta_boundary::replication_statuses_map;

        let version = Uuid::new_v4();
        let target = test_target_client("http://127.0.0.1:1".to_string());
        register_test_target(&target).await;
        ReplicationTargetStore::mark_target_offline_for_test(&target).await;
        let sync_arn = "arn:rustfs:replication:us-east-1:target:live-carried".to_string();
        let source = mixed_source(version, &sync_arn, &target.arn);
        let ledger_key = format!("{}{sync_arn}", rustfs_utils::http::SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX);
        let stamp_key = format!("{}{sync_arn}", rustfs_utils::http::SUFFIX_REPLICATION_RESET_ARN_PREFIX);
        let deadline_key = format!("{}{sync_arn}", rustfs_utils::http::SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX);
        let mut metadata = (*source.user_defined).clone();
        insert_str(&mut metadata, &ledger_key, "fresh-version".to_string());
        insert_str(&mut metadata, &stamp_key, "fresh-stamp".to_string());
        insert_str(&mut metadata, &deadline_key, "fresh-deadline".to_string());
        let resynced_source = ObjectInfo {
            user_defined: Arc::new(metadata),
            replication_status_internal: Some(format!("{sync_arn}=COMPLETED;{}=PENDING;", target.arn)),
            ..source
        };
        let (baseline_target_version_ledger, baseline_expired_retention_rejections) =
            replication_writeback_baselines(&resynced_source.user_defined);
        let state = resynced_source.replication_state();
        let roi = ReplicateObjectInfo {
            bucket: resynced_source.bucket.clone(),
            name: resynced_source.name.clone(),
            size: resynced_source.size,
            actual_size: resynced_source.actual_size,
            version_id: resynced_source.version_id,
            etag: resynced_source.etag.clone(),
            op_type: ReplicationType::Object,
            replication_status: ReplicationStatusType::Pending,
            replication_status_internal: resynced_source.replication_status_internal.clone(),
            replication_state: Some(state.clone()),
            target_statuses: state.targets.clone(),
            dsc: replicate_decision_for_admitted_targets(std::slice::from_ref(&target.arn)),
            replication_generation: resynced_source.replication_generation_snapshot(),
            baseline_target_version_ledger,
            baseline_expired_retention_rejections,
            carried_target_statuses: HashMap::from([(sync_arn.clone(), ReplicationStatusType::Failed)]),
            carried_target_version_ledger: vec![(sync_arn.clone(), "stale-version".to_string())],
            carried_resync_stamps: vec![(sync_arn.clone(), "stale-stamp".to_string())],
            carried_expired_retention_rejections: vec![(sync_arn.clone(), "stale-deadline".to_string())],
            carried_expected_target_statuses: HashMap::from([(sync_arn.clone(), ReplicationStatusType::Pending)]),
            carried_expected_resync_stamps: HashMap::from([(sync_arn.clone(), None)]),
            carried_expected_target_version_ledger: HashMap::from([(sync_arn.clone(), None)]),
            carried_expected_expired_retention_rejections: HashMap::from([(sync_arn.clone(), None)]),
            ..Default::default()
        };
        let storage = stateful_replay_storage(resynced_source.clone());
        let (_, disposition, pending) =
            replicate_object_with_outcome(&roi, storage.clone(), ReplicationAttemptOrigin::Live).await;
        assert_eq!(disposition, ReplicationAttemptDisposition::PersistedTargetNeedsRetry);
        assert!(pending.is_none());
        let eval = storage
            .last_put_eval
            .lock()
            .expect("eval lock")
            .clone()
            .expect("writeback eval metadata");
        let statuses = replication_statuses_map(
            &rustfs_utils::http::metadata_compat::get_str(&eval, rustfs_utils::http::SUFFIX_REPLICATION_STATUS)
                .expect("writeback status"),
        );
        assert_eq!(statuses.get(&sync_arn), Some(&ReplicationStatusType::Completed));
        assert_eq!(statuses.get(&target.arn), Some(&ReplicationStatusType::Failed));
        assert_eq!(rustfs_utils::http::metadata_compat::get_str(&eval, &ledger_key), None);
        assert_eq!(rustfs_utils::http::metadata_compat::get_str(&eval, &stamp_key), None);
        assert_eq!(rustfs_utils::http::metadata_compat::get_str(&eval, &deadline_key), None);
        let current = storage.current_info.lock().expect("info lock").clone();
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&current.user_defined, &ledger_key).as_deref(),
            Some("fresh-version")
        );
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&current.user_defined, &stamp_key).as_deref(),
            Some("fresh-stamp")
        );
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&current.user_defined, &deadline_key).as_deref(),
            Some("fresh-deadline")
        );
    }

    #[tokio::test]
    async fn replay_mrf_retry_preserves_carried_writeback() {
        use super::super::replication_filemeta_boundary::MrfOpKind;

        let version = Uuid::new_v4();
        let target = test_target_client("http://127.0.0.1:1".to_string());
        register_test_target(&target).await;
        ReplicationTargetStore::mark_target_offline_for_test(&target).await;
        let sync_arn = "arn:rustfs:replication:us-east-1:target:replay-retry-carried".to_string();
        let source = mixed_source(version, &sync_arn, &target.arn);
        let entry = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "object".to_string(),
            version_id: Some(version),
            op: MrfOpKind::Object,
            target_arns: vec![target.arn.clone()],
            carried_target_statuses: HashMap::from([(sync_arn.clone(), ReplicationStatusType::Failed)]),
            carried_target_version_ledger: vec![(sync_arn.clone(), "stale-version".to_string())],
            carried_resync_stamps: vec![(sync_arn.clone(), "stale-stamp".to_string())],
            carried_expired_retention_rejections: vec![(sync_arn.clone(), "stale-deadline".to_string())],
            carried_expected_target_statuses: HashMap::from([(sync_arn.clone(), ReplicationStatusType::Pending)]),
            carried_expected_resync_stamps: HashMap::from([(sync_arn.clone(), None)]),
            carried_expected_target_version_ledger: HashMap::from([(sync_arn.clone(), None)]),
            carried_expected_expired_retention_rejections: HashMap::from([(sync_arn.clone(), None)]),
            carried_replication_generation: Some(source.replication_generation_snapshot()),
            ..Default::default()
        };
        let storage = stateful_replay_storage(source.clone());
        *storage.put_metadata_result.lock().expect("result lock") = Some(Error::ErasureReadQuorum);
        let mut retained = Vec::new();
        let admission = super::super::replication_pool::replay_mrf_object_entry(&entry, &storage, &mut retained).await;
        assert_eq!(admission, None);
        assert_eq!(retained.len(), 1, "failed replay with target retry must retain the entry");
        assert_eq!(retained[0].carried_target_statuses, entry.carried_target_statuses);
        assert_eq!(retained[0].carried_target_version_ledger, entry.carried_target_version_ledger);
        assert_eq!(retained[0].carried_resync_stamps, entry.carried_resync_stamps);
        assert_eq!(
            retained[0].carried_expired_retention_rejections,
            entry.carried_expired_retention_rejections
        );
        assert_eq!(retained[0].carried_expected_target_statuses, entry.carried_expected_target_statuses);
        assert_eq!(retained[0].carried_expected_resync_stamps, entry.carried_expected_resync_stamps);
        assert_eq!(
            retained[0].carried_expected_target_version_ledger,
            entry.carried_expected_target_version_ledger
        );
        assert_eq!(
            retained[0].carried_expected_expired_retention_rejections,
            entry.carried_expected_expired_retention_rejections
        );
    }

    #[tokio::test]
    async fn replicate_object_with_outcome_maps_prepare_precondition_failed_to_superseded_and_passes_sibling_ledger_on_pending_live_replay()
     {
        // Part 1: prepare_replica_origins PreconditionFailed maps to Superseded (while other errors map to Retry).
        let (endpoint1, server1) = spawn_scripted_target_server(0, |_| empty_response("500 Unexpected"));
        let target1 = test_target_client(endpoint1);
        register_test_target(&target1).await;

        let version = Uuid::new_v4();
        let pending_status = format!("{}=PENDING;", target1.arn);
        let completed_status = format!("{}=COMPLETED;", target1.arn);
        let mut roi = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version),
            op_type: ReplicationType::Object,
            replication_status: ReplicationStatusType::Pending,
            replication_status_internal: Some(pending_status.clone()),
            target_statuses: HashMap::from([(target1.arn.clone(), ReplicationStatusType::Pending)]),
            dsc: replicate_decision_for_admitted_targets(std::slice::from_ref(&target1.arn)),
            etag: Some(DRIFTED_ETAG.to_string()),
            size: 4,
            actual_size: 4,
            ..Default::default()
        };
        let pending_info = ObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version),
            replication_status_internal: Some(pending_status),
            etag: Some(DRIFTED_ETAG.to_string()),
            size: 4,
            actual_size: 4,
            ..Default::default()
        };
        let completed_info = ObjectInfo {
            replication_status_internal: Some(completed_status),
            ..pending_info.clone()
        };
        let storage1 = Arc::new(ReplayTestStorage {
            lock_manager: Arc::new(rustfs_lock::GlobalLockManager::new()),
            current_info: StdMutex::new(pending_info.clone()),
            info_queue: StdMutex::new(std::collections::VecDeque::from([pending_info, completed_info])),
            siblings: StdMutex::new(Vec::new()),
            put_metadata_result: StdMutex::new(Some(Error::PreconditionFailed)),
            put_metadata_queue: StdMutex::new(std::collections::VecDeque::new()),
            last_put_eval: StdMutex::new(None),
            last_put_generation: StdMutex::new(None),
            stateful_writeback: false,
            faults: Default::default(),
        });

        let (state, disposition, _) = replicate_object_with_outcome(&roi, storage1.clone(), ReplicationAttemptOrigin::Live).await;
        assert_eq!(disposition, ReplicationAttemptDisposition::Superseded);
        assert_eq!(state.composite_replication_status(), ReplicationStatusType::Completed);

        *storage1.put_metadata_result.lock().expect("result lock") = Some(Error::ErasureReadQuorum);
        let (_, retry_disposition, _) = replicate_object_with_outcome(&roi, storage1, ReplicationAttemptOrigin::Live).await;
        assert_eq!(retry_disposition, ReplicationAttemptDisposition::Retry);
        server1.join().unwrap();

        // Part 2: fast-retry Live Replay while Pending disowns sibling ledger versions via content_identity.
        let (endpoint2, server2) = spawn_scripted_target_server(4, |line| {
            if line.starts_with("HEAD ") && !line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                empty_response("404 Not Found")
            } else if line.starts_with("HEAD ") {
                computed_etag_head_response(DRIFTED_ASSIGNED_VERSION_ID, 4).replace(COMPUTED_REPLICA_ETAG, DRIFTED_ETAG)
            } else if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
            } else if line.starts_with("PUT ") {
                format!(
                    "HTTP/1.1 200 OK\r\nETag: \"{DRIFTED_ETAG}\"\r\nx-amz-version-id: new-target-v2\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
            } else {
                panic!("unexpected target request: {line}");
            }
        });
        let target2 = test_target_client(endpoint2);
        target2.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        register_test_target(&target2).await;

        let v1 = Uuid::new_v4();
        let v2 = Uuid::new_v4();
        let mut sibling_meta = HashMap::new();
        insert_str(
            &mut sibling_meta,
            &format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{}", target2.arn),
            DRIFTED_ASSIGNED_VERSION_ID.to_string(),
        );
        let sibling_v1 = ObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(v1),
            user_defined: Arc::new(sibling_meta),
            ..Default::default()
        };

        let mut v2_meta = HashMap::new();
        insert_str(&mut v2_meta, &target2.replica_history_suffix(v2), format!("2:{}:unknown", Uuid::new_v4()));
        let v2_pending = format!("{}=PENDING;", target2.arn);
        roi.version_id = Some(v2);
        roi.replication_status_internal = Some(v2_pending.clone());
        roi.target_statuses = HashMap::from([(target2.arn.clone(), ReplicationStatusType::Pending)]);
        roi.dsc = replicate_decision_for_admitted_targets(std::slice::from_ref(&target2.arn));

        let storage2 = Arc::new(ReplayTestStorage {
            lock_manager: Arc::new(rustfs_lock::GlobalLockManager::new()),
            current_info: StdMutex::new(ObjectInfo {
                bucket: "source".to_string(),
                name: "object".to_string(),
                version_id: Some(v2),
                replication_status_internal: Some(v2_pending),
                etag: Some(DRIFTED_ETAG.to_string()),
                size: 4,
                actual_size: 4,
                user_defined: Arc::new(v2_meta),
                ..Default::default()
            }),
            info_queue: StdMutex::new(std::collections::VecDeque::new()),
            siblings: StdMutex::new(vec![sibling_v1]),
            put_metadata_result: StdMutex::new(None),
            put_metadata_queue: StdMutex::new(std::collections::VecDeque::new()),
            last_put_eval: StdMutex::new(None),
            last_put_generation: StdMutex::new(None),
            stateful_writeback: false,
            faults: Default::default(),
        });

        let (state2, disposition2, _) = replicate_object_with_outcome(&roi, storage2, ReplicationAttemptOrigin::Live).await;
        assert_eq!(disposition2, ReplicationAttemptDisposition::Persisted);
        assert_eq!(state2.composite_replication_status(), ReplicationStatusType::Completed);
        let seen = server2.join().unwrap();
        assert!(
            seen.iter().any(|line| line.starts_with("PUT ")),
            "v2 must proceed to PUT after disowning sibling v1: {seen:?}"
        );

        // Part 3: a completed target verdict stays pending with its generation
        // when the source status write fails, and replay persists it without
        // contacting the target again.
        let version3 = Uuid::new_v4();
        let requests3 = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter3 = requests3.clone();
        let (endpoint3, server3) = spawn_scripted_target_server(usize::MAX, move |line| {
            counter3.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if line.starts_with("HEAD ") {
                empty_response("404 Not Found")
            } else if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[])
            } else if line.starts_with("GET ") && line.contains("versioning") {
                xml_response(
                    "200 OK",
                    "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_string(),
                )
            } else if line.starts_with("PUT ") {
                "HTTP/1.1 200 OK\r\nETag: \"9a0364b9e99bb480dd25e1f0284c8555\"\r\nx-amz-version-id: target-assigned-v3\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
            } else {
                panic!("unexpected target request: {line}");
            }
        });
        let target3 = test_target_client(endpoint3.clone());
        register_test_target(&target3).await;
        let pending_status3 = format!("{}=PENDING;", target3.arn);
        let source_info3 = ObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version3),
            replication_status_internal: Some(pending_status3.clone()),
            etag: Some(DRIFTED_ETAG.to_string()),
            size: 4,
            actual_size: 4,
            ..Default::default()
        };
        let generation3 = source_info3.replication_generation_snapshot();
        let carried_arn = "arn:rustfs:replication:us-east-1:target:carried-sync";
        let carried_stamp = "2026-12-18T00:00:00Z;sync-run";
        let carried_deadline = "2026-12-19T00:00:00Z";

        let roi3 = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version3),
            op_type: ReplicationType::Object,
            replication_status: ReplicationStatusType::Pending,
            replication_status_internal: Some(pending_status3),
            replication_state: Some(source_info3.replication_state()),
            target_statuses: HashMap::from([(target3.arn.clone(), ReplicationStatusType::Pending)]),
            dsc: replicate_decision_for_admitted_targets(std::slice::from_ref(&target3.arn)),
            etag: Some(DRIFTED_ETAG.to_string()),
            size: 4,
            actual_size: 4,
            replication_generation: generation3.clone(),
            carried_target_version_ledger: vec![(carried_arn.to_string(), "carried-target-version".to_string())],
            carried_resync_stamps: vec![(carried_arn.to_string(), carried_stamp.to_string())],
            carried_expired_retention_rejections: vec![(carried_arn.to_string(), carried_deadline.to_string())],
            carried_expected_resync_stamps: HashMap::from([(carried_arn.to_string(), None)]),
            carried_expected_target_version_ledger: HashMap::from([(carried_arn.to_string(), None)]),
            carried_expected_expired_retention_rejections: HashMap::from([(carried_arn.to_string(), None)]),
            ..Default::default()
        };
        let storage3 = Arc::new(ReplayTestStorage {
            lock_manager: Arc::new(rustfs_lock::GlobalLockManager::new()),
            current_info: StdMutex::new(source_info3.clone()),
            info_queue: StdMutex::new(std::collections::VecDeque::new()),
            siblings: StdMutex::new(Vec::new()),
            put_metadata_result: StdMutex::new(None),
            put_metadata_queue: StdMutex::new(std::collections::VecDeque::from([None, Some(Error::ErasureReadQuorum)])),
            last_put_eval: StdMutex::new(None),
            last_put_generation: StdMutex::new(None),
            stateful_writeback: false,
            faults: Default::default(),
        });

        let (state3, disposition3, pending_writeback) =
            replicate_object_with_outcome(&roi3, storage3.clone(), ReplicationAttemptOrigin::Live).await;
        assert_eq!(disposition3, ReplicationAttemptDisposition::Retry);
        assert_eq!(state3.composite_replication_status(), ReplicationStatusType::Completed);
        let pending_writeback = pending_writeback.expect("a completed target verdict with a failed write must be kept");
        assert_eq!(pending_writeback.replication_generation, generation3);
        assert_eq!(pending_writeback.replication_status, ReplicationStatusType::Completed);
        assert_eq!(
            pending_writeback.target_statuses.get(&target3.arn),
            Some(&ReplicationStatusType::Completed)
        );
        assert_eq!(
            pending_writeback.expected_target_statuses,
            HashMap::from([(target3.arn.clone(), ReplicationStatusType::Pending)])
        );
        assert_eq!(pending_writeback.expected_resync_stamps, HashMap::from([(carried_arn.to_string(), None)]));
        assert_eq!(
            pending_writeback.target_version_ledger,
            vec![
                (target3.arn.clone(), "target-assigned-v3".to_string()),
                (carried_arn.to_string(), "carried-target-version".to_string()),
            ]
        );
        assert_eq!(
            pending_writeback.resync_stamps,
            vec![(carried_arn.to_string(), carried_stamp.to_string())]
        );
        assert_eq!(
            pending_writeback.expired_retention_rejections,
            vec![(carried_arn.to_string(), carried_deadline.to_string())]
        );
        let expected_internal = format!("{}=COMPLETED;", target3.arn);
        assert_eq!(pending_writeback.replication_status_internal.as_deref(), Some(expected_internal.as_str()));
        let requests_after_attempt = requests3.load(std::sync::atomic::Ordering::SeqCst);
        assert!(requests_after_attempt > 0, "the attempt must have reached the target");

        *storage3.last_put_eval.lock().expect("eval lock") = None;
        *storage3.last_put_generation.lock().expect("generation lock") = None;
        *storage3.put_metadata_result.lock().expect("result lock") = None;
        let replay_disposition = persist_pending_replication_status_writeback(
            "source",
            "object",
            Some(version3),
            ReplicationType::Object,
            &pending_writeback,
            storage3.clone(),
            &source_info3,
        )
        .await;
        assert_eq!(replay_disposition, ReplicationAttemptDisposition::Persisted);
        assert_eq!(
            requests3.load(std::sync::atomic::Ordering::SeqCst),
            requests_after_attempt,
            "persisting the kept verdict must not ask the target again"
        );
        let eval = storage3
            .last_put_eval
            .lock()
            .expect("eval lock")
            .clone()
            .expect("metadata write");
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&eval, SUFFIX_REPLICATION_STATUS).as_deref(),
            Some(expected_internal.as_str())
        );
        let ledger_key = format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{}", target3.arn);
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&eval, &ledger_key).as_deref(),
            Some("target-assigned-v3")
        );
        let carried_ledger_key = format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{carried_arn}");
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&eval, &carried_ledger_key).as_deref(),
            Some("carried-target-version")
        );
        let carried_stamp_key = format!("{SUFFIX_REPLICATION_RESET_ARN_PREFIX}{carried_arn}");
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&eval, &carried_stamp_key).as_deref(),
            Some(carried_stamp)
        );
        let carried_deadline_key = format!("{SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX}{carried_arn}");
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_str(&eval, &carried_deadline_key).as_deref(),
            Some(carried_deadline)
        );
        assert_eq!(*storage3.last_put_generation.lock().expect("generation lock"), Some(generation3));

        stop_scripted_target_server(&endpoint3);
        server3.join().unwrap();
    }

    #[tokio::test]
    async fn purge_respects_adopted_version_evidence_and_rejects_invalid_history() {
        let target = test_target_client("http://127.0.0.1:1".to_string());
        let version = Uuid::new_v4();
        for value in [
            REPLICA_WRITE_DEFERRED.to_owned(),
            "broken".to_owned(),
            format!("2:{version}:broken"),
        ] {
            let mut source = purge_source(&[]);
            let info = &mut Arc::get_mut(&mut source).unwrap().info;
            info.version_id = Some(version);
            let mut metadata = HashMap::new();
            insert_str(&mut metadata, &target.replica_history_suffix(version), value.clone());
            info.user_defined = Arc::new(metadata);
            assert!(matches!(
                resolve_purge_replica(&target, "object", &source, VersionIdentityCapability::Adopts).await,
                PurgeReplicaResolution::SourceVersion
            ));
            let result = resolve_purge_replica(&target, "object", &source, VersionIdentityCapability::MintsOwn).await;
            if value == REPLICA_WRITE_DEFERRED {
                assert!(matches!(result, PurgeReplicaResolution::Absent));
            } else {
                assert!(matches!(result, PurgeReplicaResolution::LookupFailed(reason) if reason == REPLICA_ORIGIN_INDETERMINATE));
            }
        }
    }

    #[tokio::test]
    async fn version_purge_without_ledger_locates_the_unique_replica_by_etag() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
            } else if line.starts_with("DELETE ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                empty_response("204 No Content")
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let dobj = version_purge_dobj(&target.arn);

        let mut source = purge_source(&[]);
        let info = &mut Arc::get_mut(&mut source).unwrap().info;
        info.version_id = dobj.delete_object.version_id;
        info.replication_status_internal = Some(format!("{}=COMPLETED;", target.arn));
        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(source)).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", rinfo.error);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 2, "ListObjectVersions, then DELETE by the located id: {seen:?}");
        assert!(seen[0].starts_with("GET ") && seen[0].contains("prefix=object"), "{}", seen[0]);
        assert!(
            seen[1].starts_with("DELETE ") && seen[1].contains(DRIFTED_ASSIGNED_VERSION_ID),
            "{}",
            seen[1]
        );
    }

    #[tokio::test]
    async fn version_purge_refuses_an_ambiguous_replica_identity_and_backs_off() {
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID, "001788697733811332140-older-generation"])
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let dobj = version_purge_dobj(&target.arn);
        assert!(!purge_backoff_active(&dobj));

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(purge_source(&[]))).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Failed);
        assert!(
            rinfo.error.as_deref().is_some_and(|error| error.contains("ambiguous")),
            "the refusal must name the deciding evidence: {:?}",
            rinfo.error
        );
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "no DELETE may be sent when the replica cannot be told apart: {seen:?}");
        assert!(purge_backoff_active(&dobj), "an unresolvable purge must not be requeued every heal cycle");
    }

    #[tokio::test]
    async fn version_purge_treats_a_missing_replica_as_already_purged() {
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[])
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let dobj = version_purge_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(purge_source(&[]))).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", rinfo.error);
        assert_eq!(server.join().expect("test HTTP server should finish").len(), 1);
    }

    #[tokio::test]
    async fn version_purge_treats_no_such_version_as_purged() {
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            if line.starts_with("DELETE ") {
                xml_response(
                    "404 Not Found",
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>NoSuchVersion</Code><Message>The specified version does not exist.</Message></Error>".to_string(),
                )
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = version_purge_dobj(&target.arn);

        let rinfo =
            replicate_delete_to_target(&dobj, target.clone(), Some(purge_source(&[(&target.arn, DRIFTED_ASSIGNED_VERSION_ID)])))
                .await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", rinfo.error);
        assert!(!purge_backoff_active(&dobj));
        server.join().expect("test HTTP server should finish");
    }

    #[tokio::test]
    async fn version_purge_re_resolves_by_etag_when_the_source_id_answers_no_such_version() {
        // Identity contract unknown (fresh process), no ledger: the first
        // DELETE goes out by the source uuid. NoSuchVersion there must not
        // be read as "already gone" while a replica with the source content
        // still exists under a minted id.
        let no_such_version = xml_response(
            "404 Not Found",
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>NoSuchVersion</Code><Message>The specified version does not exist.</Message></Error>".to_string(),
        );
        let (endpoint, server) = spawn_scripted_target_server(3, move |line| {
            if line.starts_with("DELETE ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                empty_response("204 No Content")
            } else if line.starts_with("DELETE ") {
                no_such_version.clone()
            } else if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = version_purge_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(purge_source(&[]))).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", rinfo.error);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(
            seen.len(),
            3,
            "DELETE by source id, ListObjectVersions, DELETE by the located id: {seen:?}"
        );
        assert!(seen[0].contains(&dobj.delete_object.version_id.unwrap().to_string()), "{}", seen[0]);
        assert!(seen[1].starts_with("GET "), "{}", seen[1]);
        assert!(seen[2].contains(DRIFTED_ASSIGNED_VERSION_ID), "{}", seen[2]);
        assert!(
            target.version_identity_capability().version_addressing_unreliable(),
            "the located replica proves the target mints its own ids"
        );
    }

    fn invalid_version_id_response() -> String {
        xml_response(
            "400 Bad Request",
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>InvalidArgument</Code><Message>Invalid version id specified</Message></Error>".to_string(),
        )
    }

    /// Identity contract unknown (fresh process, re-added target), no
    /// ledger: AWS S3 and B2 refuse the source id with 400 InvalidArgument.
    /// The purge must look the replica up instead of retrying the source id.
    #[tokio::test]
    async fn version_purge_re_resolves_when_the_target_rejects_the_source_id() {
        let (endpoint, server) = spawn_scripted_target_server(3, |line| {
            if line.starts_with("DELETE ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                empty_response("204 No Content")
            } else if line.starts_with("DELETE ") {
                invalid_version_id_response()
            } else if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = version_purge_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(purge_source(&[]))).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", rinfo.error);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(
            seen.len(),
            3,
            "DELETE by source id, ListObjectVersions, DELETE by the located id: {seen:?}"
        );
        assert!(seen[2].contains(DRIFTED_ASSIGNED_VERSION_ID), "{}", seen[2]);
        assert_eq!(target.version_identity_capability(), VersionIdentityCapability::MintsOwn);
    }

    /// The same refusal with two same-bytes replicas and no ledger: the purge
    /// must refuse (and back off) rather than retry the source id forever.
    #[tokio::test]
    async fn version_purge_refuses_an_ambiguous_replica_after_the_target_rejects_the_source_id() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("DELETE ") {
                invalid_version_id_response()
            } else if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID, "001788697733811332140-older-generation"])
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = version_purge_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(purge_source(&[]))).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Failed);
        assert!(
            rinfo.error.as_deref().is_some_and(|error| error.contains("ambiguous")),
            "{:?}",
            rinfo.error
        );
        assert!(purge_backoff_active(&dobj), "an unresolvable purge must not be requeued every heal cycle");
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 2, "one DELETE by source id, then the lookup, and no guess: {seen:?}");
    }

    /// The refusal with no replica holding the source content: the purge goal
    /// is already met on the target.
    #[tokio::test]
    async fn version_purge_completes_when_the_target_rejects_the_source_id_and_holds_no_replica() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("DELETE ") {
                invalid_version_id_response()
            } else if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[])
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        let dobj = version_purge_dobj(&target.arn);

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(purge_source(&[]))).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", rinfo.error);
        assert_eq!(server.join().expect("test HTTP server should finish").len(), 2);
    }

    /// Two same-bytes generations, the older one's replica already claimed
    /// by its ledger: a purge of the newer (pre-ledger) version must not
    /// touch it — with the sibling's claim removed the target holds no
    /// candidate, so the purge is already satisfied there.
    #[tokio::test]
    async fn version_purge_disowns_replicas_claimed_by_sibling_ledgers() {
        let (endpoint, server) = spawn_scripted_target_server(1, |line| {
            if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        register_test_target(&target).await;
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let dobj = version_purge_dobj(&target.arn);
        let source = Arc::new(VersionPurgeSource {
            info: ObjectInfo {
                etag: Some(DRIFTED_ETAG.to_string()),
                ..Default::default()
            },
            ledger: HashMap::new(),
            ledger_corrupt: false,
            claimed_by_siblings: HashMap::from([(target.arn.clone(), HashSet::from([DRIFTED_ASSIGNED_VERSION_ID.to_string()]))]),
        });

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(source)).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete, "{:?}", rinfo.error);
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 1, "a sibling's replica must never be deleted: {seen:?}");
    }

    struct ClaimedBySibling(&'static str);

    #[async_trait::async_trait]
    impl SiblingLedger for ClaimedBySibling {
        async fn claimed_target_versions(&self, _: &str, _: &str, _: Option<Uuid>, _: &str) -> HashSet<String> {
            HashSet::from([self.0.to_string()])
        }
    }

    /// Heal of a same-bytes newer generation whose PUT never landed: the
    /// only content match is the older generation's replica (claimed by its
    /// ledger), so the object must be replicated, not declared converged.
    #[tokio::test]
    async fn heal_replicates_a_generation_whose_only_content_match_belongs_to_a_sibling() {
        let (endpoint, server) = spawn_scripted_target_server(2, |line| {
            if line.starts_with("HEAD ") {
                empty_response("404 Not Found")
            } else if line.starts_with("GET ") && line.contains("versions") {
                list_versions_response(&[DRIFTED_ASSIGNED_VERSION_ID])
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        target.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        let (roi, object_info) = drifted_roi_and_object();
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_replicate_all_action(
            ReplicateAllActionContext {
                write: ReplicaWrite::Replay,
                siblings: &ClaimedBySibling(DRIFTED_ASSIGNED_VERSION_ID),
                roi: &roi,
                tgt_client: &target,
                bucket: &roi.bucket,
                object: &roi.name,
                start_time: OffsetDateTime::now_utc(),
                ssec_audit_required: false,
            },
            object_info,
            &mut rinfo,
        )
        .await;

        assert!(matches!(action, Some((ReplicationAction::All, _))), "{action:?}");
        assert_eq!(server.join().expect("test HTTP server should finish").len(), 2);
    }

    #[test]
    fn abandoned_purge_completes_locally_and_keeps_a_finished_target_untouched() {
        let arn = "arn:rustfs:replication::removed-target";
        let dobj = version_purge_dobj(arn);
        let rinfo = abandoned_purge_target_info("source", &dobj, arn);
        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete);
        assert_eq!(rinfo.arn, arn);
        assert!(rinfo.error.is_none());

        let mut finished = version_purge_dobj(arn);
        finished
            .delete_object
            .replication_state
            .as_mut()
            .expect("purge state")
            .purge_targets
            .insert(arn.to_string(), VersionPurgeStatusType::Complete);
        let rinfo = abandoned_purge_target_info("source", &finished, arn);
        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Complete);
    }

    #[tokio::test]
    async fn version_purge_refuses_a_corrupt_ledger() {
        let target = test_target_client("http://127.0.0.1:1".to_string());
        register_test_target(&target).await;
        let dobj = version_purge_dobj(&target.arn);
        let source = Arc::new(VersionPurgeSource {
            info: ObjectInfo {
                etag: Some(DRIFTED_ETAG.to_string()),
                ..Default::default()
            },
            ledger: HashMap::new(),
            ledger_corrupt: true,
            claimed_by_siblings: HashMap::new(),
        });

        let rinfo = replicate_delete_to_target(&dobj, target.clone(), Some(source)).await;

        assert_eq!(rinfo.version_purge_status, VersionPurgeStatusType::Failed);
        assert!(
            rinfo.error.as_deref().is_some_and(|error| error.contains("inconsistent")),
            "{:?}",
            rinfo.error
        );
        assert!(purge_backoff_active(&dobj));
    }

    #[tokio::test]
    async fn metadata_update_on_a_drifted_target_uses_the_tagging_api_instead_of_a_put() {
        let (endpoint, server) = spawn_scripted_target_server(3, |line| {
            if line.starts_with("HEAD ") && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}")) {
                format!(
                    "HTTP/1.1 200 OK\r\nETag: \"{DRIFTED_ETAG}\"\r\nContent-Length: 4\r\nx-amz-version-id: {DRIFTED_ASSIGNED_VERSION_ID}\r\nx-amz-tagging-count: 1\r\nLast-Modified: Sun, 06 Sep 2026 10:00:00 GMT\r\nConnection: close\r\n\r\n"
                )
            } else if line.starts_with("HEAD ") {
                empty_response("404 Not Found")
            } else if line.starts_with("PUT ")
                && line.contains("tagging")
                && line.contains(&format!("versionId={DRIFTED_ASSIGNED_VERSION_ID}"))
            {
                empty_response("200 OK")
            } else {
                empty_response("500 Unexpected")
            }
        });
        let target = test_target_client(endpoint);
        let (mut roi, mut object_info) = drifted_roi_and_object();
        roi.op_type = ReplicationType::Metadata;
        roi.user_tags = "phase=after".to_string();
        object_info.user_tags = Arc::new("phase=after".to_string());
        let mut user_defined = HashMap::new();
        insert_str(
            &mut user_defined,
            &format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{}", target.arn),
            DRIFTED_ASSIGNED_VERSION_ID.to_string(),
        );
        object_info.user_defined = Arc::new(user_defined);
        let mut rinfo = replicate_all_target_info(&roi, &target);

        let action = resolve_replicate_all_action(
            ReplicateAllActionContext {
                write: ReplicaWrite::Replay,
                siblings: &NoSiblingLedger,
                roi: &roi,
                tgt_client: &target,
                bucket: &roi.bucket,
                object: &roi.name,
                start_time: OffsetDateTime::now_utc(),
                ssec_audit_required: false,
            },
            object_info,
            &mut rinfo,
        )
        .await;

        assert!(
            matches!(action, Some((ReplicationAction::None, _))),
            "metadata is applied in place; the PUT transport must not run: {action:?}"
        );
        assert!(rinfo.error.is_none(), "{:?}", rinfo.error);
        assert!(
            rinfo.target_version_id.is_none(),
            "an id the ledger already records must not trigger another metadata writeback"
        );
        let seen = server.join().expect("test HTTP server should finish");
        assert_eq!(seen.len(), 3, "HEAD by source id, HEAD by ledger id, PutObjectTagging: {seen:?}");
        assert!(
            seen[1].starts_with("HEAD ") && seen[1].contains(DRIFTED_ASSIGNED_VERSION_ID),
            "{}",
            seen[1]
        );
        assert!(seen[2].starts_with("PUT ") && seen[2].contains("tagging"), "{}", seen[2]);
    }

    #[test]
    fn ledger_records_only_ids_the_target_minted() {
        let source = Uuid::new_v4();
        assert_eq!(assigned_target_version_id(Some(source.to_string()), Some(source)), None);
        assert_eq!(assigned_target_version_id(Some(String::new()), Some(source)), None);
        assert_eq!(assigned_target_version_id(None, Some(source)), None);
        assert_eq!(
            assigned_target_version_id(Some(DRIFTED_ASSIGNED_VERSION_ID.to_string()), Some(source)).as_deref(),
            Some(DRIFTED_ASSIGNED_VERSION_ID)
        );
    }

    #[test]
    fn put_response_audit_records_identity_verdict() {
        let target = test_target_client("http://127.0.0.1:1".to_string());
        let source = Uuid::new_v4().to_string();
        audit_target_version_identity(&target, &source, Some(DRIFTED_ASSIGNED_VERSION_ID));
        assert_eq!(target.version_identity_capability(), VersionIdentityCapability::MintsOwn);
        audit_target_version_identity(&target, &source, Some(&source));
        assert_eq!(target.version_identity_capability(), VersionIdentityCapability::Adopts);
        // An unversioned write carries no contract and must not overwrite it.
        audit_target_version_identity(&target, "null", None);
        assert_eq!(target.version_identity_capability(), VersionIdentityCapability::Adopts);
    }

    #[test]
    fn resync_admission_configuration_is_bounded() {
        assert_eq!(ENV_REPL_RESYNC_MAX_JOBS, "RUSTFS_REPL_RESYNC_MAX_JOBS");
        assert_eq!(bounded_resync_max_jobs(0), 1);
        assert_eq!(bounded_resync_max_jobs(DEFAULT_REPL_RESYNC_MAX_JOBS), 2);
        assert_eq!(bounded_resync_max_jobs(1000), MAX_REPL_RESYNC_MAX_JOBS);
    }

    #[tokio::test]
    async fn resync_admission_limits_jobs_and_wait_is_cancelable() {
        let resyncer = ReplicationResyncer {
            resync_admission: Arc::new(Semaphore::new(2)),
            ..ReplicationResyncer::new().await
        };
        let first = resyncer
            .acquire_resync_admission(&CancellationToken::new())
            .await
            .expect("first resync should acquire admission");
        let second = resyncer
            .acquire_resync_admission(&CancellationToken::new())
            .await
            .expect("second resync should acquire admission");
        let cancellation = CancellationToken::new();
        let blocked = resyncer.acquire_resync_admission(&cancellation);
        tokio::pin!(blocked);

        assert!(
            tokio::time::timeout(TokioDuration::from_millis(25), &mut blocked)
                .await
                .is_err()
        );
        cancellation.cancel();
        assert!(
            tokio::time::timeout(TokioDuration::from_secs(1), &mut blocked)
                .await
                .expect("canceled admission wait should finish")
                .is_none()
        );

        drop((first, second));
    }

    #[tokio::test]
    async fn replication_target_network_failure_marks_target_offline() {
        // A port nothing listens on: the confirming health probe is refused too.
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("test listener should bind");
        let endpoint = format!("http://{}", listener.local_addr().expect("test listener should have an address"));
        drop(listener);
        let target_client = test_target_client(endpoint);
        register_test_target(&target_client).await;

        assert!(!ReplicationTargetStore::target_is_offline(&target_client).await);

        let err = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "connection refused");
        mark_replication_target_offline_if_needed(&target_client, &err).await;

        assert!(ReplicationTargetStore::target_is_offline(&target_client).await);
    }

    /// rustfs#10478: over a saturated link an upload times out (or the SDK
    /// abandons a starved body) while the target still answers. One such failure
    /// used to mark the target offline and skip every queued version.
    #[tokio::test]
    async fn replication_upload_timeout_keeps_reachable_target_online() {
        let (endpoint, server) = spawn_head_status_server(200);
        let target_client = test_target_client(endpoint);
        register_test_target(&target_client).await;

        assert!(!ReplicationTargetStore::target_is_offline(&target_client).await);

        let err = "put_object dispatch failure for bucket:target-bucket object:big: DispatchFailure { source: \
                   ConnectorError { kind: Timeout, source: ThroughputBelowMinimum { expected: 1 B/s, actual: 0 B/s } } }";
        assert!(is_replication_target_offline_error(err), "the error is network-class");
        mark_replication_target_offline_if_needed(&target_client, &err).await;

        assert!(
            !ReplicationTargetStore::target_is_offline(&target_client).await,
            "a target that answers the health probe must stay online"
        );
        server.join().expect("health probe should reach the target");
    }

    #[tokio::test]
    async fn replication_target_service_failure_keeps_target_online() {
        let endpoint = format!("http://service-failure-{}.example:9000", Uuid::new_v4());
        let target_client = test_target_client(endpoint);
        register_test_target(&target_client).await;

        assert!(!ReplicationTargetStore::target_is_offline(&target_client).await);

        mark_replication_target_offline_if_needed(&target_client, &"put_object failed: AccessDenied: denied").await;

        assert!(!ReplicationTargetStore::target_is_offline(&target_client).await);
    }

    #[test]
    fn test_unmarshal_resync_payload() {
        let start = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid ts");
        let last = OffsetDateTime::from_unix_timestamp(1_700_000_123).expect("valid ts");
        let before = OffsetDateTime::from_unix_timestamp(1_699_000_000).expect("valid ts");
        let bucket_last = OffsetDateTime::from_unix_timestamp(1_700_111_111).expect("valid ts");

        let mut payload = Vec::new();
        rmp::encode::write_map_len(&mut payload, 4).expect("write map");
        rmp::encode::write_str(&mut payload, "v").expect("write key");
        rmp::encode::write_i32(&mut payload, 1).expect("write version");
        rmp::encode::write_str(&mut payload, "brs").expect("write key");
        rmp::encode::write_map_len(&mut payload, 1).expect("write target map");
        rmp::encode::write_str(&mut payload, "arn:replication::1:dest").expect("write arn");
        rmp::encode::write_map_len(&mut payload, 11).expect("write target");
        rmp::encode::write_str(&mut payload, "st").expect("write key");
        ReplicationMsgpCodec::write_time(&mut payload, start).expect("write time");
        rmp::encode::write_str(&mut payload, "lst").expect("write key");
        ReplicationMsgpCodec::write_time(&mut payload, last).expect("write time");
        rmp::encode::write_str(&mut payload, "id").expect("write key");
        rmp::encode::write_str(&mut payload, "resync-1").expect("write id");
        rmp::encode::write_str(&mut payload, "rdt").expect("write key");
        ReplicationMsgpCodec::write_time(&mut payload, before).expect("write time");
        rmp::encode::write_str(&mut payload, "rst").expect("write key");
        rmp::encode::write_i32(&mut payload, 3).expect("write status");
        rmp::encode::write_str(&mut payload, "fs").expect("write key");
        rmp::encode::write_i64(&mut payload, 11).expect("write fs");
        rmp::encode::write_str(&mut payload, "frc").expect("write key");
        rmp::encode::write_i64(&mut payload, 2).expect("write frc");
        rmp::encode::write_str(&mut payload, "rs").expect("write key");
        rmp::encode::write_i64(&mut payload, 101).expect("write rs");
        rmp::encode::write_str(&mut payload, "rrc").expect("write key");
        rmp::encode::write_i64(&mut payload, 9).expect("write rrc");
        rmp::encode::write_str(&mut payload, "bkt").expect("write key");
        rmp::encode::write_str(&mut payload, "bucket-a").expect("write bucket");
        rmp::encode::write_str(&mut payload, "obj").expect("write key");
        rmp::encode::write_str(&mut payload, "object-a").expect("write obj");
        rmp::encode::write_str(&mut payload, "id").expect("write key");
        rmp::encode::write_i32(&mut payload, 42).expect("write id");
        rmp::encode::write_str(&mut payload, "lu").expect("write key");
        ReplicationMsgpCodec::write_time(&mut payload, bucket_last).expect("write lu");

        let got = BucketReplicationResyncStatus::unmarshal_msg(&payload).expect("decode");
        assert_eq!(got.version, 1);
        assert_eq!(got.id, 42);
        assert_eq!(got.last_update, Some(bucket_last));
        let tgt = got.targets_map.get("arn:replication::1:dest").expect("target exists");
        assert_eq!(tgt.resync_id, "resync-1");
        assert_eq!(tgt.resync_status, ResyncStatusType::ResyncStarted);
        assert_eq!(tgt.bucket, "bucket-a");
        assert_eq!(tgt.object, "object-a");
        assert_eq!(tgt.start_time, Some(start));
        assert_eq!(tgt.last_update, Some(last));
        assert_eq!(tgt.resync_before_date, Some(before));
        assert_eq!(tgt.error, None);
    }

    #[test]
    fn test_unmarshal_legacy_resync_payload() {
        let mut status = BucketReplicationResyncStatus::new();
        status.id = 7;
        status.version = 1;
        status.last_update = Some(OffsetDateTime::from_unix_timestamp(1_700_222_222).expect("valid ts"));
        status.targets_map = HashMap::from([(
            "legacy-arn".to_string(),
            TargetReplicationResyncStatus {
                resync_id: "legacy-1".to_string(),
                resync_status: ResyncStatusType::ResyncCompleted,
                ..Default::default()
            },
        )]);

        let old_payload = rmp_serde::to_vec(&status).expect("legacy encode");
        let got = BucketReplicationResyncStatus::unmarshal_legacy_msg(&old_payload).expect("legacy decode");
        assert_eq!(got.id, 7);
        assert_eq!(got.version, 1);
        assert_eq!(got.targets_map["legacy-arn"].resync_id, "legacy-1");
        assert_eq!(got.targets_map["legacy-arn"].resync_status, ResyncStatusType::ResyncCompleted);
    }

    #[test]
    fn test_resync_file_roundtrip_wire_format() {
        let mut status = BucketReplicationResyncStatus::new();
        status.id = 19;
        status.last_update = Some(OffsetDateTime::from_unix_timestamp(1_700_333_333).expect("valid ts"));
        status.targets_map = HashMap::from([(
            "arn:replication::1:dest".to_string(),
            TargetReplicationResyncStatus {
                resync_id: "wire-1".to_string(),
                resync_status: ResyncStatusType::ResyncStarted,
                replicated_count: 5,
                ..Default::default()
            },
        )]);

        let bytes = encode_resync_file(&status).expect("encode file");
        assert_eq!(&bytes[0..2], &RESYNC_META_FORMAT.to_le_bytes());
        assert_eq!(&bytes[2..4], &RESYNC_META_VERSION.to_le_bytes());

        let got = decode_resync_file(&bytes).expect("decode file");
        assert_eq!(got.version, RESYNC_META_VERSION);
        assert_eq!(got.id, 19);
        assert_eq!(got.targets_map["arn:replication::1:dest"].resync_id, "wire-1");
        assert_eq!(got.targets_map["arn:replication::1:dest"].replicated_count, 5);
    }

    #[test]
    fn test_resync_file_decodes_legacy_payload() {
        let mut status = BucketReplicationResyncStatus::new();
        status.id = 7;
        status.version = RESYNC_META_VERSION;
        status.targets_map = HashMap::from([(
            "legacy-arn".to_string(),
            TargetReplicationResyncStatus {
                resync_id: "legacy-v1".to_string(),
                resync_status: ResyncStatusType::ResyncCompleted,
                ..Default::default()
            },
        )]);

        let legacy_payload = rmp_serde::to_vec(&status).expect("legacy encode");
        let mut file_bytes = Vec::new();
        file_bytes.extend_from_slice(&RESYNC_META_FORMAT.to_le_bytes());
        file_bytes.extend_from_slice(&RESYNC_META_VERSION.to_le_bytes());
        file_bytes.extend_from_slice(&legacy_payload);

        let got = decode_resync_file(&file_bytes).expect("decode legacy");
        assert_eq!(got.id, 7);
        assert_eq!(got.targets_map["legacy-arn"].resync_id, "legacy-v1");
        assert_eq!(got.targets_map["legacy-arn"].resync_status, ResyncStatusType::ResyncCompleted);
    }

    #[test]
    fn test_resync_none_time_encodes_as_wire_zero_and_decodes_to_none() {
        let wire_zero = OffsetDateTime::from_unix_timestamp(WIRE_ZERO_TIME_UNIX).expect("valid wire zero timestamp");

        let mut with_none = BucketReplicationResyncStatus::new();
        with_none.id = 77;
        with_none.targets_map = HashMap::from([(
            "arn:replication::1:dest".to_string(),
            TargetReplicationResyncStatus {
                resync_id: "wire-none".to_string(),
                resync_status: ResyncStatusType::ResyncStarted,
                replicated_count: 1,
                ..Default::default()
            },
        )]);

        let mut with_zero = with_none.clone();
        with_zero.last_update = Some(wire_zero);
        if let Some(target) = with_zero.targets_map.get_mut("arn:replication::1:dest") {
            target.start_time = Some(wire_zero);
            target.last_update = Some(wire_zero);
            target.resync_before_date = Some(wire_zero);
        }

        let encoded_none = encode_resync_file(&with_none).expect("encode with none");
        let encoded_zero = encode_resync_file(&with_zero).expect("encode with zero");
        assert_eq!(encoded_none, encoded_zero);

        let decoded = decode_resync_file(&encoded_none).expect("decode");
        let target = decoded
            .targets_map
            .get("arn:replication::1:dest")
            .expect("target should exist");
        assert_eq!(decoded.last_update, None);
        assert_eq!(target.start_time, None);
        assert_eq!(target.last_update, None);
        assert_eq!(target.resync_before_date, None);
    }

    #[test]
    fn test_replicate_object_info_to_object_info_preserves_delete_marker_flag() {
        let live = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            delete_marker: false,
            ..Default::default()
        };
        let delete_marker = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            delete_marker: true,
            ..Default::default()
        };

        assert!(!live.to_object_info().delete_marker);
        assert!(delete_marker.to_object_info().delete_marker);
    }

    #[test]
    fn test_is_version_delete_replication_for_delete_marker_version_purge() {
        let dobj = ReplicationDeletedObject {
            delete_marker: false,
            delete_marker_version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        assert!(
            is_version_delete_replication(&dobj),
            "delete-marker version purges must be tracked as version purge replication, not delete-marker creation replication"
        );
    }

    #[test]
    fn test_is_version_delete_replication_for_delete_marker_creation() {
        let dobj = ReplicationDeletedObject {
            delete_marker: true,
            delete_marker_version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        assert!(
            !is_version_delete_replication(&dobj),
            "delete-marker creation should remain on the delete-marker replication path"
        );
    }

    #[test]
    fn test_should_retry_delete_marker_purge_for_version_purge() {
        let dobj = ReplicationDeletedObject {
            delete_marker: false,
            delete_marker_version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        assert!(
            should_retry_delete_marker_purge(&dobj),
            "delete-marker version purge should schedule delayed target cleanup in case the target marker arrives late"
        );
    }

    #[test]
    fn test_should_retry_delete_marker_purge_for_delete_marker_creation() {
        let dobj = ReplicationDeletedObject {
            delete_marker: true,
            delete_marker_version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        assert!(
            should_retry_delete_marker_purge(&dobj),
            "delete-marker creation should keep the late-arrival cleanup path so downstream purges can catch up"
        );
    }

    /// P1-21 review follow-up: a target whose recorded marker version is
    /// inconsistent must be reported as a per-target FAILURE. Treating the
    /// refusal as success let the watcher and the MRF replay drop the purge
    /// intent while the marker was still on the target.
    #[tokio::test]
    async fn test_delete_marker_purge_reports_corrupt_recorded_version_as_failure() {
        let arn = format!("arn:rustfs:replication:us-east-1:corrupt:{}", Uuid::new_v4());
        let mut dsc = ReplicateDecision::new();
        dsc.set(ReplicateTargetDecision::new(arn.clone(), true, false));

        let mut state = ReplicationState {
            target_delete_marker_version_ids_corrupt: true,
            ..Default::default()
        };
        state.targets.insert(arn.clone(), ReplicationStatusType::Completed);

        let dobj = DeletedObjectReplicationInfo {
            delete_object: ReplicationDeletedObject {
                object_name: "doc.txt".to_string(),
                delete_marker: true,
                delete_marker_version_id: Some(Uuid::new_v4()),
                replication_state: Some(state),
                ..Default::default()
            },
            bucket: "bucket-a".to_string(),
            ..Default::default()
        };

        // No target client is registered: the refusal must be decided from
        // the recorded metadata alone, before any remote call is attempted.
        let failed = replicate_delete_marker_purge_to_targets("bucket-a", &dobj, &dsc, None).await;

        assert_eq!(
            failed,
            vec![arn],
            "a refused purge must stay in the failed set so the intent is never acknowledged"
        );
    }

    #[test]
    fn test_is_retryable_delete_replication_head_error_allows_delete_marker_head_responses() {
        assert!(
            !is_retryable_delete_replication_head_error(false, Some("405")),
            "numeric 405 responses should not block delete-marker purge replication"
        );
        assert!(
            !is_retryable_delete_replication_head_error(false, Some("MethodNotAllowed")),
            "MethodNotAllowed responses should not block delete-marker purge replication"
        );
        assert!(
            !is_retryable_delete_replication_head_error(true, Some("NoSuchKey")),
            "not-found responses should not block delete-marker purge replication"
        );
        assert!(
            is_retryable_delete_replication_head_error(false, Some("AccessDenied")),
            "unexpected head errors should still fail fast"
        );
    }

    #[test]
    fn test_should_count_head_proxy_failure_ignores_not_found_and_405() {
        assert!(
            !should_count_head_proxy_failure(true, Some("NoSuchKey"), Some(404)),
            "not-found heads are expected when the object has not reached the target yet"
        );
        assert!(
            !should_count_head_proxy_failure(false, Some("MethodNotAllowed"), Some(405)),
            "405 delete-marker probing responses should not be counted as proxy failures"
        );
        assert!(
            !should_count_head_proxy_failure(false, Some("405"), Some(405)),
            "numeric 405 codes must align with MethodNotAllowed semantics"
        );
    }

    #[test]
    fn test_should_count_head_proxy_failure_ignores_version_id_format_rejections() {
        assert!(
            !should_count_head_proxy_failure(false, Some("InvalidArgument"), Some(400)),
            "InvalidArgument/400 is a version-ID format rejection and must not be counted as a proxy failure"
        );
        assert!(
            !should_count_head_proxy_failure(false, None, Some(400)),
            "raw HTTP 400 without error code must not be counted as a proxy failure"
        );
        assert!(
            !should_count_head_proxy_failure(false, None, Some(403)),
            "raw HTTP 403 without error code must not be counted as a proxy failure (IAM user + invalid versionId)"
        );
    }

    #[test]
    fn test_is_version_id_mismatch_detects_invalid_argument() {
        assert!(
            is_version_id_mismatch(Some("InvalidArgument"), Some(400)),
            "AWS S3 returns InvalidArgument/400 when a UUID versionId is passed to HeadObject"
        );
        assert!(
            !is_version_id_mismatch(Some("AccessDenied"), Some(403)),
            "AccessDenied must not trigger the version-ID fallback path"
        );
        assert!(
            !is_version_id_mismatch(Some("NoSuchKey"), Some(404)),
            "NoSuchKey is an object-not-found response, not a version-ID mismatch"
        );
    }

    #[test]
    fn test_is_version_id_mismatch_raw_status_without_service_code() {
        assert!(
            is_version_id_mismatch(None, Some(400)),
            "no error code + HTTP 400 is treated as version-ID mismatch (HEAD response)"
        );
        assert!(
            is_version_id_mismatch(Some(""), Some(400)),
            "empty error code + HTTP 400 is treated as version-ID mismatch"
        );
        assert!(
            is_version_id_mismatch(None, Some(403)),
            "no error code + HTTP 403 is treated as version-ID mismatch (IAM user + invalid versionId)"
        );
        assert!(
            is_version_id_mismatch(Some(""), Some(403)),
            "empty error code + HTTP 403 is treated as version-ID mismatch"
        );
        assert!(
            !is_version_id_mismatch(None, Some(500)),
            "raw 5xx must not trigger the version-ID fallback path"
        );
        assert!(
            !is_version_id_mismatch(None, Some(404)),
            "raw 404 must not trigger the version-ID fallback path"
        );
    }

    #[test]
    fn test_is_version_id_mismatch_400_with_other_service_code() {
        assert!(
            !is_version_id_mismatch(Some("MalformedXML"), Some(400)),
            "MalformedXML/400 is a real request error and must not trigger version-ID fallback"
        );
        assert!(
            !is_version_id_mismatch(Some("EntityTooLarge"), Some(400)),
            "EntityTooLarge/400 is a real request error and must not trigger version-ID fallback"
        );
    }

    #[test]
    fn test_should_count_head_proxy_failure_counts_unexpected_errors() {
        assert!(
            should_count_head_proxy_failure(false, Some("AccessDenied"), Some(403)),
            "non-NotFound and non-405 service errors should be counted as failures"
        );
        assert!(
            should_count_head_proxy_failure(false, None, Some(500)),
            "raw 5xx head responses should be counted as proxy failures"
        );
    }

    #[tokio::test]
    async fn test_get_heal_replicate_object_info_failed_object_returns_heal_roi() {
        let oi = ObjectInfo {
            bucket: "test-bucket".to_string(),
            name: "key".to_string(),
            delete_marker: false,
            replication_status: ReplicationStatusType::Failed,
            version_id: Some(Uuid::nil()),
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        let rcfg = ReplicationConfig::new(None, None);
        let roi = get_heal_replicate_object_info(&oi, &rcfg)
            .await
            .expect("non-delete heal classification should succeed");

        assert_eq!(roi.replication_status, ReplicationStatusType::Failed);
        assert_eq!(roi.op_type, ReplicationType::Heal);
        assert!(
            roi.dsc.replicate_any() || roi.dsc.targets_map.is_empty(),
            "With no replication config, dsc may be empty; with config, replicate_any() would be true and queueing would occur"
        );
    }

    #[tokio::test]
    async fn test_get_heal_replicate_object_info_preserves_ssec_checksum() {
        let checksum = bytes::Bytes::from_static(b"ssec-checksum");
        let oi = ObjectInfo {
            bucket: "test-bucket".to_string(),
            name: "key".to_string(),
            user_defined: Arc::new(HashMap::from([(
                rustfs_utils::http::SSEC_ALGORITHM_HEADER.to_string(),
                "AES256".to_string(),
            )])),
            checksum: Some(checksum.clone()),
            ..Default::default()
        };
        let rcfg = ReplicationConfig::new(None, None);

        let roi = get_heal_replicate_object_info(&oi, &rcfg)
            .await
            .expect("non-delete heal classification should succeed");

        assert!(roi.ssec);
        assert_eq!(roi.checksum, Some(checksum));
    }

    #[tokio::test]
    async fn test_get_heal_replicate_object_info_maps_version_purge_status_for_role() {
        let role = "arn:rustfs:replication::target:bucket";
        let bucket = format!("heal-role-purge-{}", Uuid::new_v4());
        ReplicationVersioningStore::install_prefix_state_test_config(
            &bucket,
            VersioningConfiguration {
                status: Some("Enabled".to_owned()),
                ..Default::default()
            },
        );
        let oi = ObjectInfo {
            bucket,
            name: "key".to_string(),
            delete_marker: false,
            version_purge_status: VersionPurgeStatusType::Pending,
            version_id: Some(Uuid::nil()),
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        let rcfg = ReplicationConfig::new(
            Some(PersistedReplicationConfiguration {
                role: role.to_string(),
                rules: vec![],
            }),
            None,
        );
        let roi = get_heal_replicate_object_info(&oi, &rcfg)
            .await
            .expect("a legacy purge status should classify against the role target");

        assert_eq!(roi.replication_status_internal, None);
        assert_eq!(roi.version_purge_status_internal.as_deref(), Some(format!("{role}=PENDING;").as_str()));
        assert_eq!(roi.target_purge_statuses.get(role), Some(&VersionPurgeStatusType::Pending));
        assert_eq!(roi.dsc.replicate_target_arns(), vec![role.to_string()]);
    }

    /// The decision string is not persisted: after a restart, or once the
    /// configuration is gone, a heal of a failed purge must still name the
    /// targets the purge state records — that is what lets the delete worker
    /// settle a removed target as abandoned instead of skipping forever.
    #[tokio::test]
    async fn heal_owes_a_failed_purge_to_the_targets_its_purge_state_names_without_a_configuration() {
        let bucket = format!("heal-orphaned-purge-{}", Uuid::new_v4());
        let arn = "arn:rustfs:replication:us-east-1:removed:bucket";
        ReplicationVersioningStore::install_prefix_state_test_config(
            &bucket,
            VersioningConfiguration {
                status: Some("Enabled".to_owned()),
                ..Default::default()
            },
        );
        let oi = ObjectInfo {
            bucket,
            name: "purge/orphaned.bin".to_string(),
            version_id: Some(Uuid::new_v4()),
            mod_time: Some(OffsetDateTime::now_utc()),
            version_purge_status: VersionPurgeStatusType::Failed,
            version_purge_status_internal: Some(format!("{arn}=FAILED;")),
            ..Default::default()
        };

        let mut roi = get_heal_replicate_object_info(&oi, &ReplicationConfig::new(None, None))
            .await
            .expect("a purge without a configuration must still classify");

        assert!(roi.dsc.targets_map.get(arn).is_some_and(|target| target.replicate), "{:?}", roi.dsc);
        assert!(matches!(
            super::super::replication_queue_boundary::replication_heal_queue_action(&mut roi),
            super::super::replication_queue_boundary::ReplicationHealQueueAction::QueueDelete(_)
        ));
    }

    #[tokio::test]
    async fn heal_pending_purge_reads_one_versioning_generation() {
        let bucket = format!("heal-versioning-snapshot-{}", Uuid::new_v4());
        let object = "archive/object";
        let arn = "arn:rustfs:replication:us-east-1:target:bucket";
        ReplicationVersioningStore::install_prefix_state_test_config(
            &bucket,
            VersioningConfiguration {
                status: Some("Enabled".to_owned()),
                excluded_prefixes: Some(vec![Some("archive/".to_string())]),
                ..Default::default()
            },
        );
        let rcfg = ReplicationConfig::new(
            Some(PersistedReplicationConfiguration {
                role: String::new(),
                rules: vec![PersistedReplicationRule {
                    delete_marker_replication: None,
                    delete_replication: Some(PersistedReplicationStatus {
                        status: Status::ENABLED.to_string(),
                    }),
                    destination: PersistedReplicationDestination {
                        bucket: arn.to_string(),
                        ..Default::default()
                    },
                    existing_object_replication: None,
                    filter: None,
                    id: Some("delete".to_string()),
                    prefix: Some(String::new()),
                    priority: Some(1),
                    source_selection_criteria: None,
                    status: Status::ENABLED.to_string(),
                }],
            }),
            Some(BucketTargets {
                targets: vec![BucketTarget {
                    arn: arn.to_string(),
                    ..Default::default()
                }],
            }),
        );
        let oi = ObjectInfo {
            bucket,
            name: object.to_string(),
            version_id: Some(Uuid::nil()),
            version_purge_status: VersionPurgeStatusType::Pending,
            ..Default::default()
        };

        let roi = get_heal_replicate_object_info(&oi, &rcfg)
            .await
            .expect("pending null purge classification should succeed");

        assert!(roi.dsc.targets_map.get(arn).is_some_and(|target| target.replicate));
        assert!(
            roi.existing_obj_resync
                .targets
                .get(arn)
                .is_some_and(|target| target.replicate)
        );
    }

    /// A purge admitted to a target stays owed to it after the rule stops
    /// replicating version deletes: the persisted purge status is the
    /// admission, and the rule as it is now does not withdraw it.
    #[tokio::test]
    async fn heal_pending_purge_preserves_the_persisted_admission() {
        let admitted_arn = "arn:rustfs:replication:us-east-1:target:admitted";
        let current_role = "arn:rustfs:replication:us-east-1:target:current";
        let bucket = format!("heal-persisted-delete-admission-{}", Uuid::new_v4());
        ReplicationVersioningStore::install_prefix_state_test_config(
            &bucket,
            VersioningConfiguration {
                status: Some("Enabled".to_owned()),
                ..Default::default()
            },
        );
        let rcfg = ReplicationConfig::new(
            Some(PersistedReplicationConfiguration {
                role: current_role.to_string(),
                rules: vec![PersistedReplicationRule {
                    delete_marker_replication: None,
                    delete_replication: Some(PersistedReplicationStatus {
                        status: Status::DISABLED.to_string(),
                    }),
                    destination: PersistedReplicationDestination {
                        bucket: current_role.to_string(),
                        ..Default::default()
                    },
                    existing_object_replication: None,
                    filter: None,
                    id: Some("delete".to_string()),
                    prefix: Some(String::new()),
                    priority: Some(1),
                    source_selection_criteria: None,
                    status: Status::ENABLED.to_string(),
                }],
            }),
            Some(BucketTargets {
                targets: vec![
                    BucketTarget {
                        arn: admitted_arn.to_string(),
                        ..Default::default()
                    },
                    BucketTarget {
                        arn: current_role.to_string(),
                        ..Default::default()
                    },
                ],
            }),
        );
        let oi = ObjectInfo {
            bucket,
            name: "object".to_string(),
            version_id: Some(Uuid::new_v4()),
            version_purge_status: VersionPurgeStatusType::Pending,
            version_purge_status_internal: Some(format!("{admitted_arn}=PENDING;")),
            ..Default::default()
        };

        let roi = get_heal_replicate_object_info(&oi, &rcfg)
            .await
            .expect("persisted delete admission should survive live rule disablement");

        assert_eq!(
            roi.version_purge_status_internal.as_deref(),
            Some(format!("{admitted_arn}=PENDING;").as_str())
        );
        assert_eq!(roi.dsc.replicate_target_arns(), vec![admitted_arn.to_string()]);
        assert!(
            roi.existing_obj_resync
                .targets
                .get(admitted_arn)
                .is_some_and(|target| target.replicate)
        );
        assert!(!roi.existing_obj_resync.targets.contains_key(current_role));
    }

    #[derive(Clone, Copy)]
    enum HealDeleteKind {
        Marker,
        Purge,
        MarkerPurge,
    }

    struct HealDeleteCase {
        name: &'static str,
        kind: HealDeleteKind,
        /// `(target, status)` as persisted per target in xl.meta.
        statuses: &'static [(&'static str, &'static str)],
        /// `(target, replicates deletes)` per rule; `None` is no configuration.
        rules: Option<&'static [(&'static str, bool)]>,
        /// A decision string on the in-memory object info. It never reaches
        /// xl.meta, so it must not decide anything.
        stale_decision: Option<&'static str>,
        driven: &'static [&'static str],
        queued: bool,
    }

    fn heal_delete_config(rules: Option<&[(&str, bool)]>) -> ReplicationConfig {
        let Some(rules) = rules else {
            return ReplicationConfig::new(None, None);
        };
        let status = |enabled: bool| if enabled { Status::ENABLED } else { Status::DISABLED }.to_string();
        ReplicationConfig::new(
            Some(PersistedReplicationConfiguration {
                role: String::new(),
                rules: rules
                    .iter()
                    .zip(1..)
                    .map(|((arn, deletes), priority)| PersistedReplicationRule {
                        delete_marker_replication: Some(PersistedOptionalReplicationStatus {
                            status: Some(status(*deletes)),
                        }),
                        delete_replication: Some(PersistedReplicationStatus {
                            status: status(*deletes),
                        }),
                        destination: PersistedReplicationDestination {
                            bucket: (*arn).to_string(),
                            ..Default::default()
                        },
                        existing_object_replication: None,
                        filter: None,
                        id: Some(format!("rule-{priority}")),
                        prefix: Some(String::new()),
                        priority: Some(priority),
                        source_selection_criteria: None,
                        status: Status::ENABLED.to_string(),
                    })
                    .collect(),
            }),
            Some(BucketTargets {
                targets: rules
                    .iter()
                    .map(|(arn, _)| BucketTarget {
                        arn: (*arn).to_string(),
                        ..Default::default()
                    })
                    .collect(),
            }),
        )
    }

    /// The whole rule for healing a delete, per kind and per way the
    /// configuration can drift away from the persisted per-target status.
    #[tokio::test]
    async fn heal_drives_a_marker_to_configured_targets_and_a_purge_to_owed_ones() {
        use super::super::replication_queue_boundary::{ReplicationHealQueueAction, replication_heal_queue_action};
        use HealDeleteKind::{Marker, MarkerPurge, Purge};

        const OLD: &str = "arn:rustfs:replication:us-east-1:old:bucket";
        const NEW: &str = "arn:rustfs:replication:us-east-1:new:bucket";
        const KEPT: &str = "arn:rustfs:replication:us-east-1:kept:bucket";
        let cases = [
            HealDeleteCase {
                name: "marker: its target is still configured",
                kind: Marker,
                statuses: &[(OLD, "FAILED")],
                rules: Some(&[(OLD, true)]),
                stale_decision: None,
                driven: &[OLD],
                queued: true,
            },
            HealDeleteCase {
                name: "marker: its target was removed and nothing replicates deletes",
                kind: Marker,
                statuses: &[(OLD, "FAILED")],
                rules: Some(&[(NEW, false)]),
                stale_decision: None,
                driven: &[],
                queued: false,
            },
            HealDeleteCase {
                name: "marker: its target was replaced",
                kind: Marker,
                statuses: &[(OLD, "FAILED")],
                rules: Some(&[(NEW, true)]),
                stale_decision: None,
                driven: &[NEW],
                queued: true,
            },
            HealDeleteCase {
                name: "marker: one of its two targets was removed",
                kind: Marker,
                statuses: &[(OLD, "FAILED"), (KEPT, "COMPLETED")],
                rules: Some(&[(KEPT, true)]),
                stale_decision: None,
                driven: &[KEPT],
                queued: true,
            },
            HealDeleteCase {
                name: "marker: the configuration was removed",
                kind: Marker,
                statuses: &[(OLD, "FAILED")],
                rules: None,
                stale_decision: None,
                driven: &[],
                queued: false,
            },
            HealDeleteCase {
                name: "marker: no target recorded",
                kind: Marker,
                statuses: &[],
                rules: Some(&[(NEW, true)]),
                stale_decision: None,
                driven: &[NEW],
                queued: true,
            },
            HealDeleteCase {
                name: "marker: a stale in-memory decision names only the removed target",
                kind: Marker,
                statuses: &[(OLD, "FAILED")],
                rules: Some(&[(NEW, true)]),
                stale_decision: Some(OLD),
                driven: &[NEW],
                queued: true,
            },
            HealDeleteCase {
                name: "purge: its target is still configured",
                kind: Purge,
                statuses: &[(OLD, "FAILED")],
                rules: Some(&[(OLD, true)]),
                stale_decision: None,
                driven: &[OLD],
                queued: true,
            },
            HealDeleteCase {
                name: "purge: its target was removed and nothing replicates deletes",
                kind: Purge,
                statuses: &[(OLD, "FAILED")],
                rules: Some(&[(NEW, false)]),
                stale_decision: None,
                driven: &[OLD],
                queued: true,
            },
            HealDeleteCase {
                name: "purge: its target was replaced",
                kind: Purge,
                statuses: &[(OLD, "FAILED")],
                rules: Some(&[(NEW, true)]),
                stale_decision: None,
                driven: &[OLD],
                queued: true,
            },
            HealDeleteCase {
                name: "purge: a target was added beside its recorded one",
                kind: Purge,
                statuses: &[(OLD, "FAILED")],
                rules: Some(&[(OLD, true), (NEW, true)]),
                stale_decision: None,
                driven: &[OLD],
                queued: true,
            },
            HealDeleteCase {
                name: "purge: one of its two targets was removed",
                kind: Purge,
                statuses: &[(OLD, "PENDING"), (KEPT, "COMPLETE")],
                rules: Some(&[(KEPT, true)]),
                stale_decision: None,
                driven: &[OLD],
                queued: true,
            },
            HealDeleteCase {
                name: "purge: the configuration was removed",
                kind: Purge,
                statuses: &[(OLD, "PENDING")],
                rules: None,
                stale_decision: None,
                driven: &[OLD],
                queued: true,
            },
            HealDeleteCase {
                name: "purge: no target recorded",
                kind: Purge,
                statuses: &[],
                rules: Some(&[(NEW, true)]),
                stale_decision: None,
                driven: &[NEW],
                queued: true,
            },
            HealDeleteCase {
                name: "purge: a settled target is not owed again",
                kind: Purge,
                statuses: &[(OLD, "COMPLETE"), (KEPT, "FAILED")],
                rules: Some(&[(NEW, false)]),
                stale_decision: None,
                driven: &[KEPT],
                queued: true,
            },
            HealDeleteCase {
                name: "purge: a stale in-memory decision names only the replacement",
                kind: Purge,
                statuses: &[(OLD, "FAILED")],
                rules: None,
                stale_decision: Some(NEW),
                driven: &[OLD],
                queued: true,
            },
            HealDeleteCase {
                name: "purge of a delete marker: its target was replaced",
                kind: MarkerPurge,
                statuses: &[(OLD, "FAILED")],
                rules: Some(&[(NEW, true)]),
                stale_decision: None,
                driven: &[OLD],
                queued: true,
            },
        ];

        let mut failures = Vec::new();
        for case in cases {
            let bucket = format!("heal-delete-rule-{}", Uuid::new_v4());
            ReplicationVersioningStore::install_prefix_state_test_config(
                &bucket,
                VersioningConfiguration {
                    status: Some("Enabled".to_owned()),
                    ..Default::default()
                },
            );
            let statuses = (!case.statuses.is_empty()).then(|| {
                case.statuses
                    .iter()
                    .map(|(arn, status)| format!("{arn}={status};"))
                    .collect::<String>()
            });
            let mut oi = ObjectInfo {
                bucket,
                name: "deleted/object".to_string(),
                version_id: Some(Uuid::new_v4()),
                mod_time: Some(OffsetDateTime::now_utc()),
                replication_decision: case
                    .stale_decision
                    .map(|arn| format!("{arn}=true;false;{arn};"))
                    .unwrap_or_default(),
                ..Default::default()
            };
            match case.kind {
                Marker => {
                    oi.delete_marker = true;
                    oi.replication_status = ReplicationStatusType::Failed;
                    oi.replication_status_internal = statuses;
                }
                Purge | MarkerPurge => {
                    oi.delete_marker = matches!(case.kind, MarkerPurge);
                    oi.version_purge_status = VersionPurgeStatusType::Failed;
                    oi.version_purge_status_internal = statuses;
                }
            }

            let mut roi = get_heal_replicate_object_info(&oi, &heal_delete_config(case.rules))
                .await
                .unwrap_or_else(|err| panic!("{}: classification failed: {err}", case.name));

            let mut driven: Vec<String> = case.driven.iter().map(|arn| (*arn).to_string()).collect();
            driven.sort();
            let decided = roi.dsc.replicate_target_arns();
            if decided != driven {
                failures.push(format!("{}: drives {decided:?}, expected {driven:?}", case.name));
            }
            // The delete worker reads the decision from the state.
            let handed_over = roi
                .replication_state
                .as_ref()
                .map(|state| state.replicate_decision_str.clone());
            if handed_over != Some(roi.dsc.to_string()) {
                failures.push(format!("{}: the state carries {handed_over:?}, not the decision", case.name));
            }
            let queued = match replication_heal_queue_action(&mut roi) {
                ReplicationHealQueueAction::QueueDelete(delete) => {
                    // The worker limits an attempt to the work item's targets.
                    let worked = delete.admitted_target_arns();
                    if worked != driven {
                        failures.push(format!("{}: the worker is handed {worked:?}, expected {driven:?}", case.name));
                    }
                    true
                }
                _ => false,
            };
            if queued != case.queued {
                failures.push(format!("{}: queued={queued}, expected {}", case.name, case.queued));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[tokio::test]
    async fn heal_rejects_semantically_invalid_replication_config() {
        let rcfg = ReplicationConfig::new(
            Some(PersistedReplicationConfiguration {
                role: String::new(),
                rules: vec![PersistedReplicationRule {
                    delete_marker_replication: None,
                    delete_replication: None,
                    destination: PersistedReplicationDestination {
                        bucket: "arn:rustfs:replication:us-east-1:target:bucket".to_string(),
                        ..Default::default()
                    },
                    existing_object_replication: None,
                    filter: None,
                    id: Some("invalid".to_string()),
                    prefix: Some(String::new()),
                    priority: Some(1),
                    source_selection_criteria: None,
                    status: "Enabld".to_owned(),
                }],
            }),
            Some(BucketTargets::default()),
        );
        let err = rcfg
            .validate()
            .expect_err("invalid string-backed statuses must fail before heal classification loop");

        assert!(err.to_string().contains("Rule.Status"));
    }

    #[tokio::test]
    async fn test_cancel_marks_only_matching_bucket_target_token() {
        let resyncer = ReplicationResyncer::new().await;
        let opts_a = ResyncOpts {
            bucket: "bucket-a".to_string(),
            arn: "arn:replication::a".to_string(),
            resync_id: "rid-a".to_string(),
            resync_before: None,
        };
        let opts_b = ResyncOpts {
            bucket: "bucket-b".to_string(),
            arn: "arn:replication::b".to_string(),
            resync_id: "rid-b".to_string(),
            resync_before: None,
        };
        let token_a = CancellationToken::new();
        let token_b = CancellationToken::new();
        resyncer.register_cancel_token(&opts_a, token_a.clone()).await;
        resyncer.register_cancel_token(&opts_b, token_b.clone()).await;

        resyncer.cancel(&opts_a).await;

        assert!(token_a.is_cancelled());
        assert!(!token_b.is_cancelled());
    }

    #[tokio::test]
    async fn test_finish_resync_workers_closes_result_collector() {
        let (worker_tx, mut worker_rx) = tokio::sync::mpsc::channel::<ReplicateObjectInfo>(1);
        let (results_tx, mut results_rx) = tokio::sync::mpsc::channel::<TargetReplicationResyncStatus>(1);
        let mut workers = JoinSet::new();
        workers.spawn(async move { while worker_rx.recv().await.is_some() {} });
        let collector = tokio::spawn(async move { while results_rx.recv().await.is_some() {} });

        let failed = tokio::time::timeout(
            TokioDuration::from_secs(1),
            finish_resync_workers(vec![worker_tx], results_tx, workers, collector, &CancellationToken::new()),
        )
        .await
        .expect("resync worker cleanup should not hang after closing senders");

        assert!(!failed);
    }

    #[tokio::test]
    async fn test_finish_resync_workers_reports_join_failure() {
        let (results_tx, _results_rx) = tokio::sync::mpsc::channel::<TargetReplicationResyncStatus>(1);
        let mut workers = JoinSet::new();
        workers.spawn(async {
            panic!("intentional resync worker failure");
        });

        let failed =
            finish_resync_workers(Vec::new(), results_tx, workers, tokio::spawn(async {}), &CancellationToken::new()).await;

        assert!(failed);
    }

    #[tokio::test]
    async fn resync_recount_replaces_cached_progress_without_resetting_another_run() {
        let resyncer = ReplicationResyncer::new().await;
        let mut opts = ResyncOpts {
            bucket: "bucket".to_string(),
            arn: "arn:replication::dest".to_string(),
            resync_id: "current".to_string(),
            ..Default::default()
        };
        let existing = TargetReplicationResyncStatus {
            resync_id: opts.resync_id.clone(),
            resync_status: ResyncStatusType::ResyncStarted,
            replicated_count: 2,
            replicated_size: 8,
            failed_count: 1,
            failed_size: 4,
            ..Default::default()
        };
        resyncer
            .status_map
            .write()
            .await
            .entry(opts.bucket.clone())
            .or_default()
            .targets_map
            .insert(opts.arn.clone(), existing.clone());

        opts.resync_id = "previous".to_string();
        resyncer.record_progress(&opts, [existing.clone(), existing.clone()]).await;
        assert!(!resyncer.reset_recovered_scan_progress(&opts).await);
        assert_eq!(resyncer.status_map.read().await[&opts.bucket].targets_map[&opts.arn], existing);

        opts.resync_id = existing.resync_id.clone();
        assert!(resyncer.reset_recovered_scan_progress(&opts).await);
        let result = TargetReplicationResyncStatus {
            replicated_count: 3,
            replicated_size: 12,
            ..Default::default()
        };
        resyncer.record_progress(&opts, [result]).await;
        let status_map = resyncer.status_map.read().await;
        let target = &status_map[&opts.bucket].targets_map[&opts.arn];
        assert_eq!(target.resync_status, ResyncStatusType::ResyncStarted);
        assert_eq!((target.replicated_count, target.replicated_size), (3, 12));
        assert_eq!((target.failed_count, target.failed_size), (0, 0));
    }

    #[tokio::test]
    async fn resync_dispatch_persists_scan_outcome() {
        use super::super::replication_metadata_boundary::test_support::isolated_store_over_temp_disks;

        #[derive(Clone, Copy)]
        enum Scan {
            Complete,
            WalkFailed,
            EntryFailed,
            WorkerAborted,
            Canceled,
        }
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let resyncer = ReplicationResyncer::new().await;
        let client = test_target_client("http://127.0.0.1:1".to_owned());
        let cases = [
            ("success", Scan::Complete, None, ResyncStatusType::ResyncCompleted, None),
            (
                "target",
                Scan::Complete,
                Some("AccessDenied"),
                ResyncStatusType::ResyncFailed,
                Some("AccessDenied"),
            ),
            (
                "walk",
                Scan::WalkFailed,
                Some("AccessDenied"),
                ResyncStatusType::ResyncFailed,
                Some(RESYNC_SCAN_INCOMPLETE_ERROR),
            ),
            (
                "entry",
                Scan::EntryFailed,
                None,
                ResyncStatusType::ResyncFailed,
                Some(RESYNC_SCAN_INCOMPLETE_ERROR),
            ),
            (
                "worker",
                Scan::WorkerAborted,
                None,
                ResyncStatusType::ResyncFailed,
                Some(RESYNC_SCAN_INCOMPLETE_ERROR),
            ),
            ("cancel", Scan::Canceled, None, ResyncStatusType::ResyncCanceled, None),
            (
                "reserved",
                Scan::Complete,
                Some(RESYNC_SCAN_INCOMPLETE_ERROR),
                ResyncStatusType::ResyncFailed,
                Some("target request failed"),
            ),
        ];

        for (run, scan, object_error, status, error) in cases {
            let opts = ResyncOpts {
                bucket: format!("resync-scan-{run}"),
                arn: "arn:replication::dest".to_owned(),
                resync_id: run.to_owned(),
                resync_before: None,
            };
            if let Some(detail) = object_error {
                resyncer
                    .record_progress(
                        &opts,
                        [TargetReplicationResyncStatus {
                            failed_count: 1,
                            failed_size: 17,
                            error: Some(detail.to_owned()),
                            ..Default::default()
                        }],
                    )
                    .await;
            }
            let token = CancellationToken::new();
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let walk = tokio::spawn(async move {
                if matches!(scan, Scan::EntryFailed) {
                    tx.send(StorageObjectInfoOrErr {
                        item: None,
                        err: Some(Error::other("fixture walk entry error")),
                    })
                    .await
                    .expect("dispatch receives walk error");
                }
                if matches!(scan, Scan::Canceled | Scan::EntryFailed) {
                    // Keep the result stream open without producing more entries.
                    std::future::pending::<()>().await;
                    drop(tx);
                }
                matches!(scan, Scan::WalkFailed)
            });
            let mut workers = JoinSet::new();
            let worker_handle = if matches!(scan, Scan::WorkerAborted | Scan::Canceled) {
                let worker = workers.spawn(std::future::pending());
                if matches!(scan, Scan::WorkerAborted) {
                    worker.abort();
                }
                Some(worker)
            } else {
                None
            };
            let (results_tx, _) = tokio::sync::mpsc::channel(1);
            let (_, deferred_rx) = tokio::sync::mpsc::channel(1);
            let walk_handle = walk.abort_handle();
            let config = ReplicationConfig::new(None, None);
            let mut dispatch = resyncer.drive_resync_dispatch(
                &token,
                rx,
                &config,
                ResyncRunState {
                    worker_txs: Vec::new(),
                    results_tx,
                    workers,
                    collector: tokio::spawn(async {}),
                    work_cancellation: token.child_token(),
                    walk_task: walk,
                    target_client: client.clone(),
                    deferred_rx,
                },
                &opts,
                &store,
            );
            if matches!(scan, Scan::Canceled) {
                assert!(futures::poll!(dispatch.as_mut()).is_pending(), "dispatch waits for the first walk entry");
                token.cancel();
            }
            tokio::time::timeout(TokioDuration::from_secs(10), dispatch)
                .await
                .expect("dispatch and terminal status write finish even if the walk does not return");
            assert!(walk_handle.is_finished(), "the walk must be joined before publishing the outcome");
            if let Some(worker_handle) = worker_handle {
                assert!(worker_handle.is_finished(), "workers must be joined before publishing the outcome");
            }

            let path = ReplicationMetadataStore::bucket_resync_file_path(&opts.bucket);
            let (bytes, _) = ReplicationConfigStore::read_no_lock_with_metadata(store.clone(), &path)
                .await
                .expect("read durable resync status");
            let persisted = decode_resync_file(&bytes).expect("decode durable resync status");
            let target = &persisted.targets_map[&opts.arn];
            assert_eq!(target.resync_id, run);
            assert_eq!(target.resync_status, status, "{run}");
            assert_eq!(target.error.as_deref(), error, "{run}");
            assert_eq!(target.failed_count, i64::from(object_error.is_some()), "{run}");
            assert_eq!(target.failed_size, 17 * i64::from(object_error.is_some()), "{run}");
        }
    }

    #[tokio::test]
    async fn resync_dispatch_stops_stalled_workers_and_persists_collected_progress() {
        use super::super::replication_metadata_boundary::test_support::isolated_store_over_temp_disks;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let resyncer = Arc::new(ReplicationResyncer::new().await);
        let config = ReplicationConfig::new(None, None);
        let target_client = test_target_client("http://127.0.0.1:1".into());
        for (run, fatal_dispatch, expected_status, expected_error) in [
            ("cancel", false, ResyncStatusType::ResyncCanceled, None),
            ("fatal", true, ResyncStatusType::ResyncFailed, Some(RESYNC_SCAN_INCOMPLETE_ERROR)),
        ] {
            let token = CancellationToken::new();
            let opts = ResyncOpts {
                bucket: format!("resync-stalled-worker-{run}"),
                arn: "arn:replication::dest".into(),
                resync_id: run.into(),
                ..Default::default()
            };
            let (walk_tx, rx) = tokio::sync::mpsc::channel(1);
            let walk_tx = fatal_dispatch.then_some(walk_tx);
            let (results_tx, collector) = ReplicationResyncer::spawn_resync_results_collector(resyncer.clone(), &opts);
            let progress_lock = resyncer.status_map.write().await;
            results_tx
                .try_send(TargetReplicationResyncStatus {
                    object: "completed-before-stop".into(),
                    replicated_count: 1,
                    replicated_size: 17,
                    ..Default::default()
                })
                .expect("queue completed progress before stopping");
            let (_, deferred_rx) = tokio::sync::mpsc::channel(1);
            let (worker_tx, mut worker_rx) = tokio::sync::mpsc::channel::<ReplicateObjectInfo>(1);
            let (worker_started, worker_pending) = tokio::sync::oneshot::channel();
            let mut workers = JoinSet::new();
            let worker = workers.spawn(async move {
                if !fatal_dispatch {
                    // The operator cancels after the drain has already closed the work queue.
                    assert!(worker_rx.recv().await.is_none());
                }
                worker_started.send(()).expect("signal that the worker has entered its stall");
                std::future::pending::<()>().await;
            });

            let dispatch = resyncer.drive_resync_dispatch(
                &token,
                rx,
                &config,
                ResyncRunState {
                    worker_txs: vec![worker_tx],
                    results_tx,
                    workers,
                    collector,
                    work_cancellation: token.child_token(),
                    walk_task: tokio::spawn(async { false }),
                    target_client: target_client.clone(),
                    deferred_rx,
                },
                &opts,
                &store,
            );
            let stop_while_worker_is_pending = async {
                worker_pending.await.expect("the worker is stalled before the stop signal");
                if let Some(walk_tx) = walk_tx {
                    walk_tx
                        .send(StorageObjectInfoOrErr {
                            item: None,
                            err: Some(Error::other("fatal dispatch fixture")),
                        })
                        .await
                        .expect("dispatch receives the entry failure");
                } else {
                    token.cancel();
                }
                drop(progress_lock);
            };
            tokio::time::timeout(TokioDuration::from_secs(10), async {
                tokio::join!(dispatch, stop_while_worker_is_pending);
            })
            .await
            .expect("the terminal write must not wait for the stalled worker operation");
            assert!(worker.is_finished(), "{run}");
            assert_eq!(token.is_cancelled(), !fatal_dispatch, "{run}");

            let path = ReplicationMetadataStore::bucket_resync_file_path(&opts.bucket);
            let (bytes, _) = ReplicationConfigStore::read_no_lock_with_metadata(store.clone(), &path)
                .await
                .expect("read durable resync status");
            let persisted = decode_resync_file(&bytes).expect("decode durable resync status");
            let target = &persisted.targets_map[&opts.arn];
            assert_eq!(target.resync_status, expected_status, "{run}");
            assert_eq!(target.error.as_deref(), expected_error, "{run}");
            assert_eq!((target.replicated_count, target.replicated_size), (1, 17), "{run}");
            assert_eq!(target.object, "completed-before-stop", "{run}");
        }
    }

    #[tokio::test]
    async fn resync_dispatch_cancels_stalled_deferred_head() {
        use super::super::replication_metadata_boundary::test_support::isolated_store_over_temp_disks;
        use tokio::io::AsyncReadExt;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let resyncer = ReplicationResyncer::new().await;
        let token = CancellationToken::new();
        let opts = ResyncOpts {
            bucket: "resync-deferred-cancel".into(),
            arn: "arn:replication::dest".into(),
            resync_id: "run".into(),
            ..Default::default()
        };
        let config = ReplicationConfig::new(None, None);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind target fixture");
        let target_client = test_target_client(format!("http://{}", listener.local_addr().expect("get target address")));
        let (walk_tx, rx) = tokio::sync::mpsc::channel(1);
        drop(walk_tx);
        let (results_tx, _) = tokio::sync::mpsc::channel(1);
        let (deferred_tx, deferred_rx) = tokio::sync::mpsc::channel(1);
        deferred_tx.try_send(delete_marker_roi()).expect("queue deferred HEAD");
        drop(deferred_tx);

        let dispatch = resyncer.drive_resync_dispatch(
            &token,
            rx,
            &config,
            ResyncRunState {
                worker_txs: Vec::new(),
                results_tx,
                workers: JoinSet::new(),
                collector: tokio::spawn(async {}),
                work_cancellation: token.child_token(),
                walk_task: tokio::spawn(async { false }),
                target_client,
                deferred_rx,
            },
            &opts,
            &store,
        );
        let stall_head = async {
            let (mut stream, _) = listener.accept().await.expect("the verification client connects");
            let mut method = [0; 5];
            stream.read_exact(&mut method).await.expect("read target request method");
            assert_eq!(&method, b"HEAD ");
            token.cancel();
            stream
        };
        // Hold the open TCP connection until dispatch finishes without a response.
        let ((), _stalled_stream) =
            tokio::time::timeout(TokioDuration::from_secs(10), async { tokio::join!(dispatch, stall_head) })
                .await
                .expect("cancel must wake deferred verification");

        let path = ReplicationMetadataStore::bucket_resync_file_path(&opts.bucket);
        let (bytes, _) = ReplicationConfigStore::read_no_lock_with_metadata(store.clone(), &path)
            .await
            .expect("read durable resync status");
        let persisted = decode_resync_file(&bytes).expect("decode durable resync status");
        assert_eq!(persisted.targets_map[&opts.arn].resync_status, ResyncStatusType::ResyncCanceled);
    }

    #[test]
    fn resync_walk_options_keep_only_the_stall_budget() {
        let opts = resync_walk_options();

        assert_eq!(opts.walkdir_timeout, None, "a total budget would cap the whole resync");
        assert_eq!(opts.walkdir_stall_timeout, Some(BACKGROUND_WALKDIR_STALL_TIMEOUT));
    }

    /// The resync walk is throttled by its consumer, so it lasts as long as
    /// the resync. It must not be failed for outliving a drive walk budget.
    #[tokio::test]
    async fn resync_walk_outlives_the_drive_walk_budget_while_its_consumer_is_slow() {
        use super::super::replication_metadata_boundary::test_support::isolated_store_over_temp_disks;
        use super::super::replication_storage_boundary::FileInfo;
        use crate::disk::{Disk, DiskAPI};

        // More entries than the channels between the drives and the consumer
        // hold, each large enough to fill the per-drive pipe, so every drive
        // walk blocks on the consumer.
        const OBJECT_COUNT: usize = 320;
        const OBJECT_METADATA_BYTES: usize = 16 * 1024;
        // Stands in for the production total budget so the test does not wait
        // for it; it only shortens a budget the walk actually arms.
        const DRIVE_WALK_BUDGET: TokioDuration = TokioDuration::from_millis(250);
        let bucket = "resync-walk-budget";

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let disks = store.pools[0].disk_set[0].disks.read().await.clone();
        let mod_time = OffsetDateTime::now_utc();
        futures::future::join_all(disks.iter().enumerate().map(|(slot, disk)| async move {
            let disk = disk.as_ref().expect("fixture drive is online");
            disk.make_volume(bucket).await.expect("create bucket volume");
            for index in 0..OBJECT_COUNT {
                let object = format!("object-{index:04}");
                let mut file_info = FileInfo::new(&format!("{bucket}/{object}"), 2, 2);
                file_info.volume = bucket.to_string();
                file_info.name = object.clone();
                file_info.mod_time = Some(mod_time);
                file_info.erasure.index = slot + 1;
                file_info
                    .metadata
                    .insert("etag".to_string(), "e".repeat(OBJECT_METADATA_BYTES));
                disk.write_metadata("", bucket, &object, file_info)
                    .await
                    .expect("persist fixture metadata");
            }
        }))
        .await;
        let _budgets: Vec<_> = disks
            .iter()
            .map(|disk| {
                let Disk::Local(local) = disk.as_ref().expect("fixture drive is online").as_ref() else {
                    panic!("fixture drives are local")
                };
                local.override_operation_timeout_for_test(DRIVE_WALK_BUDGET)
            })
            .collect();

        let opts = ResyncOpts {
            bucket: bucket.to_string(),
            arn: "arn:replication::dest".to_string(),
            resync_id: "run".to_string(),
            resync_before: None,
        };
        let (mut rx, walk_task) = spawn_resync_walk_task(&store, &CancellationToken::new(), &opts);

        // A replication worker that is busy for several walk budgets.
        tokio::time::sleep(DRIVE_WALK_BUDGET * 4).await;
        let drain = async {
            let mut listed = 0;
            while let Some(entry) = rx.recv().await {
                assert!(entry.err.is_none(), "walk entry failed: {:?}", entry.err);
                listed += 1;
            }
            listed
        };
        let (listed, joined) = tokio::time::timeout(TokioDuration::from_secs(30), async { tokio::join!(drain, walk_task) })
            .await
            .expect("resync walk must terminate");
        assert!(
            !joined.expect("resync walk task must not panic"),
            "a slow consumer must not fail the resync walk"
        );
        assert_eq!(listed, OBJECT_COUNT, "the walk must list the whole bucket");
    }

    #[tokio::test]
    async fn resync_progress_folds_results_before_locking_shared_status() {
        let resyncer = ReplicationResyncer::new().await;
        let opts = ResyncOpts {
            bucket: "bucket".into(),
            arn: "arn:replication::dest".into(),
            resync_id: "run".into(),
            ..Default::default()
        };
        let results = [" \t ", "AccessDenied", "OtherError"].into_iter().map(|detail| {
            assert!(resyncer.status_map.try_read().is_ok(), "batch iteration must run without the status lock");
            TargetReplicationResyncStatus {
                failed_count: 1,
                failed_size: 5,
                error: Some(detail.to_owned()),
                object: detail.to_owned(),
                ..Default::default()
            }
        });

        resyncer.record_progress(&opts, results).await;

        let statuses = resyncer.status_map.read().await;
        let target = &statuses[&opts.bucket].targets_map[&opts.arn];
        assert_eq!((target.failed_count, target.failed_size), (3, 15));
        assert_eq!(target.error.as_deref(), Some("AccessDenied"));
        assert_eq!(target.object, "OtherError");
    }

    #[tokio::test]
    async fn resync_collector_drains_ready_batches_in_order() {
        let resyncer = Arc::new(ReplicationResyncer::new().await);
        let opts = ResyncOpts {
            bucket: "bucket".to_string(),
            arn: "arn:replication::dest".to_string(),
            resync_id: "run-new".to_string(),
            resync_before: None,
        };
        let failed = TargetReplicationResyncStatus {
            failed_count: 1,
            failed_size: 3,
            object: "failed-object".to_string(),
            error: Some("Authorization: Bearer status-secret".to_string()),
            ..Default::default()
        };
        let later_failure = TargetReplicationResyncStatus {
            failed_count: 1,
            object: "later-failed-object".to_string(),
            error: Some("AccessDenied".to_string()),
            ..Default::default()
        };
        let succeeded = TargetReplicationResyncStatus {
            replicated_count: 1,
            replicated_size: 17,
            object: "successful-object".to_string(),
            ..Default::default()
        };

        let (results_tx, collector) = ReplicationResyncer::spawn_resync_results_collector(resyncer.clone(), &opts);
        results_tx.try_send(failed).expect("queue the first failure");
        for _ in 1..RESYNC_RESULTS_CAPACITY {
            results_tx
                .try_send(later_failure.clone())
                .expect("fill the rest of the result queue before the collector runs");
        }
        tokio::time::timeout(TokioDuration::from_secs(2), results_tx.send(succeeded))
            .await
            .expect("the collector must free space for the trailing success")
            .expect("queue the trailing success");
        let workers_failed = tokio::time::timeout(
            TokioDuration::from_secs(2),
            finish_resync_workers(Vec::new(), results_tx, JoinSet::new(), collector, &CancellationToken::new()),
        )
        .await
        .expect("closing the sender drains all queued progress");
        assert!(!workers_failed);

        let status_map = resyncer.status_map.read().await;
        let target = &status_map["bucket"].targets_map["arn:replication::dest"];
        assert_eq!(
            target.failed_count,
            i64::try_from(RESYNC_RESULTS_CAPACITY).expect("queue capacity fits in i64")
        );
        assert_eq!(target.failed_size, 3);
        assert_eq!((target.replicated_count, target.replicated_size), (1, 17));
        assert_eq!(target.object, "successful-object");
        assert_eq!(target.error.as_deref(), Some("[redacted sensitive resync error detail]"));
    }

    #[test]
    fn test_resync_target_error_detail_uses_safe_service_code_and_fallback() {
        let metadata = aws_smithy_types::error::ErrorMetadata::builder()
            .code("AccessDenied")
            .message("Authorization: Bearer status-secret")
            .build();
        let service_error = SdkError::service_error(HeadObjectError::generic(metadata), ());
        let timeout_error =
            SdkError::<HeadObjectError, ()>::timeout_error(std::io::Error::new(std::io::ErrorKind::TimedOut, "status-secret"));

        assert_eq!(resync_target_error_detail(&service_error).as_deref(), Some("AccessDenied"));
        assert_eq!(resync_target_error_detail(&timeout_error).as_deref(), Some("target request timed out"));
    }

    #[test]
    fn test_resync_state_accepts_update_only_for_matching_run() {
        let current = TargetReplicationResyncStatus {
            resync_id: "run-new".to_string(),
            ..Default::default()
        };
        let matching = ResyncOpts {
            bucket: "bucket".to_string(),
            arn: "arn:replication::dest".to_string(),
            resync_id: "run-new".to_string(),
            resync_before: None,
        };
        let stale = ResyncOpts {
            bucket: "bucket".to_string(),
            arn: "arn:replication::dest".to_string(),
            resync_id: "run-old".to_string(),
            resync_before: None,
        };

        assert!(resync_state_accepts_update(&TargetReplicationResyncStatus::default(), &matching));
        assert!(resync_state_accepts_update(&current, &matching));
        assert!(!resync_state_accepts_update(&current, &stale));
    }

    #[test]
    fn purge_backoff_tracks_version_and_target() {
        let denied = DeletedObjectReplicationInfo {
            bucket: "worm-backoff-test-bucket".to_string(),
            target_arn: "arn:rustfs:replication::worm-test:t1".to_string(),
            delete_object: ReplicationDeletedObject {
                object_name: "locked-object".to_string(),
                version_id: Some(uuid::Uuid::new_v4()),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(!purge_backoff_active(&denied));

        record_purge_backoff(&denied, "arn:rustfs:replication::worm-test:t1");
        assert!(purge_backoff_active(&denied));

        // A requeue that can also reach a target this denial does not cover
        // must keep flowing: the purge may succeed there.
        let mut other_target = denied.clone();
        other_target.target_arn = "arn:rustfs:replication::worm-test:t2".to_string();
        assert!(!purge_backoff_active(&other_target));

        // A different version of the same object must not be suppressed.
        let mut other_version = denied;
        other_version.delete_object.version_id = Some(uuid::Uuid::new_v4());
        assert!(!purge_backoff_active(&other_version));
    }

    #[tokio::test]
    async fn abort_multipart_on_failure_skips_abort_when_transfer_succeeded() {
        let aborted = Arc::new(AtomicBool::new(false));
        let flag = aborted.clone();
        let retry_scheduled = Arc::new(AtomicBool::new(false));
        let retry_flag = retry_scheduled.clone();

        let result = abort_multipart_on_failure(
            Ok(()),
            "dst-bucket",
            "obj",
            "upload-1",
            "arn:dest",
            move || async move {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            },
            move || retry_flag.store(true, Ordering::SeqCst),
        )
        .await;

        assert!(result.is_ok());
        assert!(!aborted.load(Ordering::SeqCst));
        assert!(!retry_scheduled.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn abort_multipart_on_failure_aborts_and_keeps_transfer_error() {
        let aborted = Arc::new(AtomicBool::new(false));
        let flag = aborted.clone();
        let retry_scheduled = Arc::new(AtomicBool::new(false));
        let retry_flag = retry_scheduled.clone();

        // The abort itself failing must not mask the transfer error, and a
        // failed abort must hand the upload id to the retry schedule (#6854):
        // the object itself is re-replicated under a fresh upload id, so
        // nothing else will ever abort this one.
        let result = abort_multipart_on_failure::<_, _, _, ()>(
            Err(std::io::Error::other("transfer failed")),
            "dst-bucket",
            "obj",
            "upload-1",
            "arn:dest",
            move || async move {
                flag.store(true, Ordering::SeqCst);
                Err(S3ClientError::new("abort failed"))
            },
            move || retry_flag.store(true, Ordering::SeqCst),
        )
        .await;

        assert!(aborted.load(Ordering::SeqCst));
        assert!(retry_scheduled.load(Ordering::SeqCst));
        assert_eq!(result.unwrap_err().to_string(), "transfer failed");
    }

    #[tokio::test]
    async fn abort_multipart_on_failure_does_not_retry_a_gone_upload() {
        let retry_scheduled = Arc::new(AtomicBool::new(false));
        let retry_flag = retry_scheduled.clone();

        let result = abort_multipart_on_failure::<_, _, _, ()>(
            Err(std::io::Error::other("transfer failed")),
            "dst-bucket",
            "obj",
            "upload-1",
            "arn:dest",
            || async { Err(S3ClientError::with_metadata("gone", None, Some("NoSuchUpload".to_string()), None)) },
            move || retry_flag.store(true, Ordering::SeqCst),
        )
        .await;

        // NoSuchUpload means the orphan no longer exists; retrying would only
        // produce noise.
        assert!(!retry_scheduled.load(Ordering::SeqCst));
        assert_eq!(result.unwrap_err().to_string(), "transfer failed");
    }

    /// A replication target's terminal outcome, as the operator sees it.
    fn failed_target(arn: &str, error: &str) -> ReplicatedTargetInfo {
        ReplicatedTargetInfo {
            arn: arn.to_string(),
            size: 6 * 1024 * 1024 * 1024,
            op_type: ReplicationType::Object,
            replication_status: ReplicationStatusType::Failed,
            endpoint: "s3.wasabisys.com".to_string(),
            error: Some(error.to_string()),
            ..Default::default()
        }
    }

    /// Capture the log this module writes, filtered exactly the way a stock
    /// deployment filters it.
    fn logs_at_default_level(emit: impl FnOnce()) -> String {
        use std::sync::{Arc, Mutex};
        use tracing_subscriber::EnvFilter;
        use tracing_subscriber::fmt::MakeWriter;
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Clone, Default)]
        struct CapturedLogs {
            buffer: Arc<Mutex<Vec<u8>>>,
        }
        struct CapturedLogWriter {
            buffer: Arc<Mutex<Vec<u8>>>,
        }
        impl std::io::Write for CapturedLogWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.buffer
                    .lock()
                    .expect("captured logs mutex should not be poisoned")
                    .extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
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

        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::registry()
            // Not a hand-picked level: this is the filter an operator who has
            // changed nothing is actually running.
            .with(EnvFilter::new(rustfs_config::DEFAULT_LOG_LEVEL))
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(logs.clone())
                    .with_ansi(false)
                    .without_time(),
            );
        let _guard = tracing::subscriber::set_default(subscriber);
        let _callsite_pin = crate::test_tracing::pin_callsite_interest_for_test();

        emit();

        let buffer = logs
            .buffer
            .lock()
            .expect("captured logs mutex should not be poisoned")
            .clone();
        String::from_utf8(buffer).expect("captured logs should be valid UTF-8")
    }

    /// rustfs#6825: a 6 GiB object never reached the target and the server said
    /// nothing an operator could act on, because every failure line in this
    /// module sat below `DEFAULT_LOG_LEVEL`. The object key, the target, and
    /// the target's own error have to survive the default filter.
    #[test]
    fn failed_replication_names_the_object_at_the_default_log_level() {
        let rinfos = ReplicatedInfos {
            replication_timestamp: Some(OffsetDateTime::now_utc()),
            targets: vec![failed_target("arn:replication::wasabi", "put_object failed: EntityTooLarge")],
        };

        let logs = logs_at_default_level(|| {
            note_replication_terminal_failure("photos", "backups/vm-image.qcow2", Some("v-9"), &rinfos);
        });

        assert!(logs.contains("backups/vm-image.qcow2"), "the failed object must be named: {logs}");
        assert!(logs.contains("arn:replication::wasabi"), "the target must be named: {logs}");
        assert!(logs.contains("EntityTooLarge"), "the target's own error must survive: {logs}");
        assert!(logs.contains("v-9"), "the version must be named: {logs}");
        assert!(logs.contains(EVENT_REPLICATION_OBJECT_FAILED), "the event must be structured: {logs}");
    }

    #[test]
    fn successful_replication_stays_quiet_at_the_default_log_level() {
        let rinfos = ReplicatedInfos {
            replication_timestamp: Some(OffsetDateTime::now_utc()),
            targets: vec![ReplicatedTargetInfo {
                arn: "arn:replication::wasabi".to_string(),
                replication_status: ReplicationStatusType::Completed,
                ..Default::default()
            }],
        };

        let logs = logs_at_default_level(|| {
            note_replication_terminal_failure("photos", "backups/ok.bin", None, &rinfos);
        });

        assert!(logs.is_empty(), "a completed replication must not log an error: {logs}");
    }

    /// A failed version purge is the 6822 symptom (the version stays on the
    /// target); it must be as visible as a failed transfer even though the
    /// replication status itself is not FAILED.
    #[test]
    fn failed_version_purge_is_reported_at_the_default_log_level() {
        let rinfos = ReplicatedInfos {
            replication_timestamp: Some(OffsetDateTime::now_utc()),
            targets: vec![ReplicatedTargetInfo {
                arn: "arn:replication::wasabi".to_string(),
                op_type: ReplicationType::Delete,
                replication_status: ReplicationStatusType::Empty,
                version_purge_status: VersionPurgeStatusType::Failed,
                error: Some("remove_object failed: NoSuchVersion".to_string()),
                ..Default::default()
            }],
        };

        let logs = logs_at_default_level(|| {
            note_replication_terminal_failure("photos", "backups/purged.bin", Some("v-1"), &rinfos);
        });

        assert!(logs.contains("backups/purged.bin"), "the purged object must be named: {logs}");
        assert!(logs.contains("NoSuchVersion"), "the target's own error must survive: {logs}");
    }

    /// The target's error is echoed remote text and can carry a signed URL or
    /// an auth header, so it goes through the persisted-detail redaction rather
    /// than straight into the log.
    #[test]
    fn failed_replication_redacts_a_sensitive_target_error() {
        let rinfos = ReplicatedInfos {
            replication_timestamp: Some(OffsetDateTime::now_utc()),
            targets: vec![failed_target(
                "arn:replication::wasabi",
                "put_object failed: rejected Authorization: Bearer super-secret",
            )],
        };

        let logs = logs_at_default_level(|| {
            note_replication_terminal_failure("photos", "backups/vm-image.qcow2", None, &rinfos);
        });

        assert!(logs.contains("backups/vm-image.qcow2"), "the object must still be named: {logs}");
        assert!(!logs.contains("super-secret"), "the credential must not reach the log: {logs}");
    }

    /// An empty target slot carries no outcome; reporting it would invent a
    /// failure for a target that was never attempted.
    #[test]
    fn empty_target_slots_are_not_reported_as_failures() {
        let rinfos = ReplicatedInfos {
            replication_timestamp: Some(OffsetDateTime::now_utc()),
            targets: vec![ReplicatedTargetInfo::default()],
        };

        let logs = logs_at_default_level(|| {
            note_replication_terminal_failure("photos", "backups/unattempted.bin", None, &rinfos);
        });

        assert!(logs.is_empty(), "an empty target slot must not be reported: {logs}");
    }

    #[test]
    fn version_identity_drift_re_arms_after_the_throttle_interval() {
        let arn = "arn:replication::drift-throttle-test";
        let start = Instant::now();

        assert!(version_identity_drift_log_due("source", arn, start), "first drift must be reported");
        assert!(
            !version_identity_drift_log_due("source", arn, start + VERSION_IDENTITY_DRIFT_LOG_INTERVAL / 2),
            "a second drift inside the interval must stay throttled"
        );
        assert!(
            version_identity_drift_log_due("source", arn, start + VERSION_IDENTITY_DRIFT_LOG_INTERVAL),
            "drift must become visible again once the interval elapses, instead of \
             going silent for the rest of the process lifetime"
        );
    }

    #[test]
    fn version_identity_drift_throttles_each_target_independently() {
        let now = Instant::now();

        assert!(version_identity_drift_log_due("source", "arn:replication::drift-a", now));
        assert!(version_identity_drift_log_due("other-source", "arn:replication::drift-a", now));
        assert!(
            version_identity_drift_log_due("source", "arn:replication::drift-b", now),
            "one target's report must not silence another's"
        );
    }
    mod multipart_transport_tests {
        use super::super::super::replication_filemeta_boundary::ObjectPartInfo;
        use super::*;
        use bytes::Bytes;
        use http_body_util::{BodyExt, Full};
        use std::convert::Infallible;

        #[derive(Debug)]
        struct Source {
            body: Bytes,
            info: ObjectInfo,
            ranges: StdMutex<Vec<(i64, i64)>>,
            full_reads: std::sync::atomic::AtomicUsize,
        }

        #[async_trait::async_trait]
        impl super::super::super::replication_storage_boundary::ObjectIO for Source {
            type Error = Error;
            type RangeSpec = HTTPRangeSpec;
            type HeaderMap = HeaderMap;
            type ObjectOptions = ObjectOptions;
            type ObjectInfo = ObjectInfo;
            type GetObjectReader = GetObjectReader;
            type PutObjectReader = super::super::super::replication_storage_boundary::PutObjReader;

            async fn get_object_reader(
                &self,
                _bucket: &str,
                _object: &str,
                range: Option<HTTPRangeSpec>,
                _headers: HeaderMap,
                opts: &ObjectOptions,
            ) -> Result<GetObjectReader> {
                assert_eq!(
                    opts.version_id,
                    self.info.version_id.map(|id| id.to_string()),
                    "every read retains the selected source version"
                );
                if range.is_none() {
                    self.full_reads.fetch_add(1, Ordering::Relaxed);
                    return Ok(GetObjectReader {
                        stream: Box::new(std::io::Cursor::new(self.body.clone())),
                        object_info: self.info.clone(),
                        buffered_body: None,
                        body_source: Default::default(),
                    });
                }
                let range = range.expect("multipart transport must request an explicit nonempty range");
                assert!(!range.is_suffix_length);
                assert!(range.start <= range.end, "empty parts must not issue an inverted range");
                self.ranges.lock().expect("range journal lock").push((range.start, range.end));
                let start = usize::try_from(range.start).expect("nonnegative start");
                let end = usize::try_from(range.end).expect("nonnegative end");
                let body = self.body.slice(start..=end);
                Ok(GetObjectReader {
                    stream: Box::new(std::io::Cursor::new(body)),
                    object_info: self.info.clone(),
                    buffered_body: None,
                    body_source: Default::default(),
                })
            }

            async fn put_object(
                &self,
                _bucket: &str,
                _object: &str,
                _data: &mut Self::PutObjectReader,
                _opts: &ObjectOptions,
            ) -> Result<ObjectInfo> {
                panic!("replication must not overwrite its source")
            }
        }

        /// The source reader holds the object's read lock, so an upload queued
        /// behind a saturated endpoint must not have opened it yet.
        #[tokio::test(start_paused = true)]
        async fn upload_source_is_opened_only_after_an_upload_slot_is_free() {
            let source = Source {
                body: Bytes::from_static(b"body"),
                info: ObjectInfo::default(),
                ranges: StdMutex::new(Vec::new()),
                full_reads: std::sync::atomic::AtomicUsize::new(0),
            };
            let slots = Arc::new(Semaphore::new(1));
            let mut target = test_target_client("http://127.0.0.1:1".to_string());
            Arc::get_mut(&mut target).expect("test target is uniquely owned").upload_slots = Some(Arc::clone(&slots));
            let held = Arc::clone(&slots).acquire_owned().await.expect("test takes the only slot");

            let opts = ObjectOptions::default();
            let open = open_upload_source(&source, &target, "source", "object", &opts);
            tokio::pin!(open);
            assert!(
                tokio::time::timeout(TokioDuration::from_secs(60), &mut open).await.is_err(),
                "the upload waits while the endpoint's slot is taken"
            );
            assert_eq!(
                source.full_reads.load(Ordering::Relaxed),
                0,
                "no source reader, and so no read lock, while queued"
            );

            drop(held);
            let (slot, reader) = open.await;
            reader.expect("source opens once a slot is free");
            assert!(slot.is_some(), "the upload holds its slot");
            assert_eq!(source.full_reads.load(Ordering::Relaxed), 1);
            assert_eq!(slots.available_permits(), 0, "the slot stays taken while the upload runs");
        }

        #[derive(Debug)]
        struct RequestRecord {
            method: http::Method,
            query: HashMap<String, String>,
            headers: HeaderMap,
            /// The payload, with any aws-chunked framing removed.
            body: Bytes,
            /// Trailing headers of an aws-chunked body.
            trailers: HashMap<String, String>,
        }

        /// Split an aws-chunked body into its payload and trailing headers.
        fn decode_aws_chunked(framed: &[u8]) -> (Bytes, HashMap<String, String>) {
            let mut payload = Vec::new();
            let mut rest = framed;
            loop {
                let line_end = rest.windows(2).position(|w| w == b"\r\n").expect("chunk size line");
                let size_field = std::str::from_utf8(&rest[..line_end]).expect("chunk size text");
                let size_hex = size_field.split(';').next().expect("chunk size");
                let size = usize::from_str_radix(size_hex.trim(), 16).expect("hex chunk size");
                rest = &rest[line_end + 2..];
                if size == 0 {
                    break;
                }
                payload.extend_from_slice(&rest[..size]);
                rest = &rest[size + 2..];
            }
            let trailers = std::str::from_utf8(rest)
                .expect("trailer text")
                .split("\r\n")
                .filter_map(|line| line.split_once(':'))
                .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
                .collect();
            (Bytes::from(payload), trailers)
        }

        #[tokio::test]
        async fn multipart_transport_preserves_legacy_zero_actual_sizes() {
            run_transport(4096, None, false).await;
        }

        #[tokio::test]
        async fn multipart_transport_uploads_an_empty_last_part_without_reading_a_range() {
            run_transport(0, None, false).await;
        }

        #[tokio::test]
        async fn multipart_transport_preserves_transformed_unknown_nonempty_parts() {
            for unknown_part in [(0, 0), (1, 0), (0, -1), (1, -1)] {
                run_transport(4096, Some(unknown_part), false).await;
            }
        }

        #[tokio::test]
        async fn multipart_transport_preserves_transformed_empty_tail() {
            run_transport(0, Some((1, 0)), false).await;
        }

        /// SSE-C passthrough of a compressed object: the stored bytes go out
        /// as-is and every UploadPart declares the part's plaintext length
        /// (backlog#2363).
        #[tokio::test]
        async fn multipart_transport_declares_passthrough_part_lengths() {
            run_transport(4096, None, true).await;
        }

        #[tokio::test]
        async fn multipart_transport_checks_positive_compressed_part_totals() {
            const MIB: i64 = 1024 * 1024;
            for etag_present in [true, false] {
                run_compressed_transport([5 * MIB, MIB], etag_present, true, None).await;
                run_compressed_transport([5 * MIB, MIB / 2], etag_present, false, None).await;
            }
        }

        #[tokio::test]
        async fn multipart_transport_checks_positive_compressed_part_boundaries() {
            const MIB: i64 = 1024 * 1024;
            for etag_present in [true, false] {
                run_compressed_transport([5 * MIB + MIB / 2, MIB / 2], etag_present, false, None).await;
            }
        }

        /// The replica of a checksummed multipart object is rebuilt part by
        /// part: CreateMultipartUpload announces the algorithm, every
        /// UploadPart carries the checksum of its part and
        /// CompleteMultipartUpload lists them. A target that is told none of
        /// this stores a replica without a checksum.
        #[tokio::test]
        async fn multipart_transport_forwards_part_checksums() {
            let part_bodies = [vec![0x35_u8; 3072], vec![0xa7_u8; 1024]];
            let body = Bytes::from(part_bodies.concat());
            let mut record_type = rustfs_rio::ChecksumType::SHA256;
            record_type
                .merge(rustfs_rio::ChecksumType::MULTIPART)
                .merge(rustfs_rio::ChecksumType::INCLUDES_MULTIPART);
            let mut combined = Vec::new();
            let mut part_checksums = Vec::new();
            for part in &part_bodies {
                let checksum =
                    rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, part).expect("part checksum");
                combined.extend_from_slice(checksum.raw.as_slice());
                part_checksums.push(checksum.encoded);
            }
            let record = rustfs_rio::Checksum::new_from_data(record_type, &combined).expect("composite checksum");
            let source = Arc::new(Source {
                info: ObjectInfo {
                    size: i64::try_from(body.len()).expect("stored size"),
                    actual_size: i64::try_from(body.len()).expect("plaintext size"),
                    etag: Some("0123456789abcdef0123456789abcdef-2".to_string()),
                    version_id: Some(Uuid::new_v4()),
                    checksum: Some(record.to_bytes(&combined)),
                    parts: Arc::new(
                        part_bodies
                            .iter()
                            .enumerate()
                            .map(|(index, part)| ObjectPartInfo {
                                number: index + 1,
                                size: part.len(),
                                actual_size: i64::try_from(part.len()).expect("part size"),
                                ..Default::default()
                            })
                            .collect(),
                    ),
                    ..Default::default()
                },
                body: body.clone(),
                ranges: StdMutex::new(Vec::new()),
                full_reads: std::sync::atomic::AtomicUsize::new(0),
            });
            let (target, journal, server) = start_transport_target().await;
            let (put_opts, is_multipart) = replication_put_object_options("STANDARD", &source.info).expect("replication options");
            assert!(is_multipart, "the fixture replicates over multipart");
            let opts = ObjectOptions {
                version_id: source.info.version_id.map(|id| id.to_string()),
                ..Default::default()
            };
            let reader = source
                .get_object_reader("source", "object", None, HeaderMap::new(), &opts)
                .await
                .expect("open replication source");
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                replicate_payload_to_target(
                    ReplicationPayloadContext {
                        storage: &source,
                        tgt_client: &target,
                        bucket: "source",
                        object: "object",
                        object_info: &source.info,
                        obj_opts: &opts,
                        arn: &target.arn,
                        transfer_size: i64::try_from(body.len()).expect("plaintext size"),
                        is_multipart,
                        put_opts,
                    },
                    reader.stream,
                ),
            )
            .await;
            server.abort();
            assert!(server.await.expect_err("fixture server is stopped").is_cancelled());
            result
                .expect("replication must finish")
                .expect("a checksummed multipart object must replicate");

            let requests = journal.lock().expect("request journal lock");
            assert_eq!(requests.len(), 4, "initiate, two parts and complete without retries");
            let header = |request: &RequestRecord, name: &str| {
                request
                    .headers
                    .get(name)
                    .map(|value| value.to_str().expect("header text").to_string())
            };
            let create = requests
                .iter()
                .find(|request| request.method == http::Method::POST && request.query.contains_key("uploads"))
                .expect("CreateMultipartUpload");
            assert_eq!(header(create, "x-amz-checksum-algorithm").as_deref(), Some("SHA256"));
            assert_eq!(header(create, "x-amz-checksum-type").as_deref(), Some("COMPOSITE"));
            assert_eq!(
                header(create, "x-amz-checksum-sha256"),
                None,
                "the object value is the target's to compute from the parts"
            );
            let complete = requests
                .iter()
                .find(|request| request.method == http::Method::POST && request.query.contains_key("uploadId"))
                .expect("CompleteMultipartUpload");
            let complete_xml = std::str::from_utf8(&complete.body).expect("complete XML");
            for (index, checksum) in part_checksums.iter().enumerate() {
                let number = index + 1;
                let part = requests
                    .iter()
                    .find(|request| request.query.get("partNumber") == Some(&number.to_string()))
                    .expect("uploaded source part");
                assert_eq!(part.body, part_bodies[index], "part {number} keeps its source boundary");
                assert_eq!(header(part, "x-amz-checksum-sha256").as_ref(), Some(checksum), "part {number}");
                assert_eq!(header(part, "x-amz-trailer"), None, "part {number} carries one checksum only");
                assert!(
                    complete_xml.contains(&format!("<ChecksumSHA256>{checksum}</ChecksumSHA256>")),
                    "part {number} checksum missing from {complete_xml}"
                );
            }
        }

        /// Replicate a two-part SSE-S3 source (read decrypted, so its stored
        /// part ETags are not the MD5 of the parts sent) into a target whose
        /// default-retention probe answered `default_retention`.
        async fn run_encrypted_multipart_transport(
            default_retention: bool,
            echo_part_checksums: bool,
        ) -> (std::io::Result<Option<String>>, Vec<RequestRecord>, [Vec<u8>; 2]) {
            run_multipart_transport(false, default_retention, echo_part_checksums).await
        }

        /// Replicate a two-part object over the transport. The source is
        /// SSE-S3 encrypted (no part ETag is the wire MD5), or with
        /// `mixed_plaintext_etags` plaintext whose first part ETag is that
        /// part's MD5 and whose second is not MD5-shaped.
        async fn run_multipart_transport(
            mixed_plaintext_etags: bool,
            default_retention: bool,
            echo_part_checksums: bool,
        ) -> (std::io::Result<Option<String>>, Vec<RequestRecord>, [Vec<u8>; 2]) {
            let part_bodies = [vec![0x35_u8; 3072], vec![0xa7_u8; 1024]];
            let body = Bytes::from(part_bodies.concat());
            let stored_overhead = if mixed_plaintext_etags { 0 } else { 16 };
            let part_etag = |index: usize, part: &[u8]| {
                if !mixed_plaintext_etags {
                    // An MD5-shaped ETag that is not the MD5 of the plaintext.
                    "fedcba9876543210fedcba9876543210".to_string()
                } else if index == 0 {
                    faster_hex::hex_string(rustfs_utils::hash::HashAlgorithm::Md5.hash_encode(part).as_ref())
                } else {
                    "not-an-md5-etag".to_string()
                }
            };
            let user_defined = if mixed_plaintext_etags {
                HashMap::new()
            } else {
                HashMap::from([("x-amz-server-side-encryption".to_string(), "AES256".to_string())])
            };
            let source = Arc::new(Source {
                info: ObjectInfo {
                    size: i64::try_from(body.len() + 2 * stored_overhead).expect("stored size"),
                    actual_size: i64::try_from(body.len()).expect("plaintext size"),
                    etag: Some("0123456789abcdef0123456789abcdef-2".to_string()),
                    version_id: Some(Uuid::new_v4()),
                    user_defined: Arc::new(user_defined),
                    parts: Arc::new(
                        part_bodies
                            .iter()
                            .enumerate()
                            .map(|(index, part)| ObjectPartInfo {
                                number: index + 1,
                                size: part.len() + stored_overhead,
                                actual_size: i64::try_from(part.len()).expect("part size"),
                                etag: part_etag(index, part),
                                ..Default::default()
                            })
                            .collect(),
                    ),
                    ..Default::default()
                },
                body: body.clone(),
                ranges: StdMutex::new(Vec::new()),
                full_reads: std::sync::atomic::AtomicUsize::new(0),
            });
            assert_eq!(source.info.is_encrypted(), !mixed_plaintext_etags);
            let (target, journal, server) = start_transport_target_with(echo_part_checksums).await;
            target.record_target_default_retention(Some(default_retention));
            let (put_opts, is_multipart) = replication_put_object_options("STANDARD", &source.info).expect("replication options");
            assert!(is_multipart, "the fixture replicates over multipart");
            let opts = ObjectOptions {
                version_id: source.info.version_id.map(|id| id.to_string()),
                ..Default::default()
            };
            let reader = source
                .get_object_reader("source", "object", None, HeaderMap::new(), &opts)
                .await
                .expect("open replication source");
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                replicate_payload_to_target(
                    ReplicationPayloadContext {
                        storage: &source,
                        tgt_client: &target,
                        bucket: "source",
                        object: "object",
                        object_info: &source.info,
                        obj_opts: &opts,
                        arn: &target.arn,
                        transfer_size: i64::try_from(body.len()).expect("plaintext size"),
                        is_multipart,
                        put_opts,
                    },
                    reader.stream,
                ),
            )
            .await
            .expect("replication must finish");
            server.abort();
            assert!(server.await.expect_err("fixture server is stopped").is_cancelled());
            let requests = std::mem::take(&mut *journal.lock().expect("request journal lock"));
            (result, requests, part_bodies)
        }

        fn recorded_header(request: &RequestRecord, name: &str) -> Option<String> {
            request
                .headers
                .get(name)
                .map(|value| value.to_str().expect("header text").to_string())
        }

        /// rustfs#10477: AWS S3 refuses an UploadPart of a locked upload
        /// without Content-MD5 or a checksum. A managed-SSE source has no MD5
        /// of the plaintext parts it sends, so into a bucket whose default
        /// retention locks every upload, CreateMultipartUpload announces CRC32,
        /// the SDK computes it per part and CompleteMultipartUpload lists the
        /// value the target answered each part with.
        #[tokio::test]
        async fn multipart_transport_announces_crc32_for_encrypted_parts_under_a_default_retention() {
            let (result, requests, part_bodies) = run_encrypted_multipart_transport(true, true).await;
            result.expect("an encrypted multipart object must replicate into a default-retention bucket");
            assert_eq!(requests.len(), 4, "initiate, two parts and complete without retries");
            let create = requests
                .iter()
                .find(|request| request.method == http::Method::POST && request.query.contains_key("uploads"))
                .expect("CreateMultipartUpload");
            assert_eq!(recorded_header(create, "x-amz-checksum-algorithm").as_deref(), Some("CRC32"));
            assert_eq!(recorded_header(create, "x-amz-checksum-type").as_deref(), Some("COMPOSITE"));
            let complete = requests
                .iter()
                .find(|request| request.method == http::Method::POST && request.query.contains_key("uploadId"))
                .expect("CompleteMultipartUpload");
            let complete_xml = std::str::from_utf8(&complete.body).expect("complete XML");
            for (index, part_body) in part_bodies.iter().enumerate() {
                let number = index + 1;
                let part = requests
                    .iter()
                    .find(|request| request.query.get("partNumber") == Some(&number.to_string()))
                    .expect("uploaded source part");
                assert_eq!(&part.body[..], &part_body[..], "part {number} carries the decrypted plaintext");
                let expected = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, part_body)
                    .expect("part checksum")
                    .encoded;
                assert_eq!(
                    part.trailers.get("x-amz-checksum-crc32"),
                    Some(&expected),
                    "part {number} carries the CRC32 of its plaintext"
                );
                assert_eq!(recorded_header(part, "content-md5"), None, "the stored part ETag is not the wire MD5");
                assert!(
                    complete_xml.contains(&format!("<ChecksumCRC32>{expected}</ChecksumCRC32>")),
                    "part {number} checksum missing from {complete_xml}"
                );
            }
        }

        /// A plaintext upload whose part ETags are not all MD5s announces
        /// CRC32 into a default-retention bucket; every part then carries the
        /// SDK's CRC32 alone, including the part whose ETag is its MD5.
        #[tokio::test]
        async fn multipart_transport_sends_crc32_alone_when_only_some_part_etags_are_md5() {
            let (result, requests, part_bodies) = run_multipart_transport(true, true, true).await;
            result.expect("a mixed-ETag multipart object must replicate into a default-retention bucket");
            assert_eq!(requests.len(), 4, "initiate, two parts and complete without retries");
            let create = requests
                .iter()
                .find(|request| request.method == http::Method::POST && request.query.contains_key("uploads"))
                .expect("CreateMultipartUpload");
            assert_eq!(recorded_header(create, "x-amz-checksum-algorithm").as_deref(), Some("CRC32"));
            for (index, part_body) in part_bodies.iter().enumerate() {
                let number = index + 1;
                let part = requests
                    .iter()
                    .find(|request| request.query.get("partNumber") == Some(&number.to_string()))
                    .expect("uploaded source part");
                let expected = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, part_body)
                    .expect("part checksum")
                    .encoded;
                assert_eq!(part.trailers.get("x-amz-checksum-crc32"), Some(&expected), "part {number} CRC32");
                assert_eq!(recorded_header(part, "content-md5"), None, "part {number} carries one integrity header");
            }
        }

        /// Without a default retention the parts keep the plain payload: no
        /// checksum is announced and nothing is reframed as aws-chunked.
        #[tokio::test]
        async fn multipart_transport_keeps_plain_encrypted_parts_without_a_default_retention() {
            let (result, requests, _) = run_encrypted_multipart_transport(false, true).await;
            result.expect("an encrypted multipart object must replicate");
            assert_eq!(requests.len(), 4, "initiate, two parts and complete without retries");
            for request in &requests {
                assert_eq!(recorded_header(request, "x-amz-checksum-algorithm"), None);
                assert_eq!(recorded_header(request, "x-amz-trailer"), None);
                assert!(request.trailers.is_empty());
            }
            let complete = requests
                .iter()
                .find(|request| request.method == http::Method::POST && request.query.contains_key("uploadId"))
                .expect("CompleteMultipartUpload");
            assert!(
                !std::str::from_utf8(&complete.body)
                    .expect("complete XML")
                    .contains("ChecksumCRC32")
            );
        }

        /// The CRC32 a part was stored with is known only from the target's
        /// answer; a target that withholds it cannot be completed, so the
        /// upload is aborted rather than completed without its checksums.
        #[tokio::test]
        async fn multipart_transport_aborts_when_the_target_withholds_a_part_checksum() {
            let (result, requests, _) = run_encrypted_multipart_transport(true, false).await;
            let err = result.expect_err("a part without its CRC32 cannot be listed in CompleteMultipartUpload");
            assert!(err.to_string().contains("no CRC32 for part 1"), "{err}");
            assert!(
                !requests
                    .iter()
                    .any(|request| request.method == http::Method::POST && request.query.contains_key("uploadId")),
                "no CompleteMultipartUpload without the part checksums"
            );
            assert!(
                requests
                    .iter()
                    .any(|request| request.method == http::Method::DELETE && request.query.contains_key("uploadId")),
                "the upload is aborted"
            );
        }

        #[derive(Clone, Copy)]
        enum SourceReadFault {
            Short,
            Extra,
        }

        #[tokio::test]
        async fn multipart_transport_requires_complete_compressed_stream() {
            const MIB: i64 = 1024 * 1024;
            for fault in [SourceReadFault::Short, SourceReadFault::Extra] {
                run_compressed_transport([5 * MIB, MIB], true, false, Some(fault)).await;
            }
        }

        async fn run_compressed_transport(
            actual_sizes: [i64; 2],
            etag_present: bool,
            valid_layout: bool,
            fault: Option<SourceReadFault>,
        ) {
            use crate::io_support::rio::TryGetIndex as _;
            use rustfs_utils::CompressionAlgorithm;
            use tokio::io::AsyncReadExt as _;

            const MIB: usize = 1024 * 1024;
            let body = Bytes::from([vec![0x11; 5 * MIB], vec![0x22; MIB / 2], vec![0x33; MIB / 2]].concat());
            let mut stored = Vec::new();
            let mut parts = Vec::new();
            for (index, plaintext) in [body.slice(..5 * MIB), body.slice(5 * MIB..)].into_iter().enumerate() {
                let mut compressor = crate::io_support::rio::compression_reader(
                    std::io::Cursor::new(plaintext),
                    CompressionAlgorithm::default(),
                    false,
                );
                let mut compressed = Vec::new();
                compressor.read_to_end(&mut compressed).await.expect("compress source part");
                parts.push(ObjectPartInfo {
                    number: index + 1,
                    size: compressed.len(),
                    actual_size: actual_sizes[index],
                    index: compressor
                        .try_get_index()
                        .map(crate::io_support::rio::compression_index_storage_bytes),
                    ..Default::default()
                });
                stored.extend_from_slice(&compressed);
            }
            let mut metadata = HashMap::new();
            rustfs_utils::http::insert_str(
                &mut metadata,
                rustfs_utils::http::SUFFIX_COMPRESSION,
                crate::io_support::rio::compression_metadata_value(CompressionAlgorithm::default()),
            );
            rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, body.len().to_string());
            let source = Arc::new(Source {
                info: ObjectInfo {
                    bucket: "source".to_string(),
                    name: "object".to_string(),
                    size: i64::try_from(stored.len()).expect("stored size"),
                    actual_size: i64::try_from(body.len()).expect("plaintext size"),
                    etag: etag_present
                        .then(|| faster_hex::hex_string(rustfs_utils::hash::HashAlgorithm::Md5.hash_encode(&body).as_ref())),
                    version_id: Some(Uuid::new_v4()),
                    user_defined: Arc::new(metadata),
                    parts: Arc::new(parts),
                    ..Default::default()
                },
                body: body.clone(),
                ranges: StdMutex::new(Vec::new()),
                full_reads: std::sync::atomic::AtomicUsize::new(0),
            });
            let opts = ObjectOptions {
                version_id: source.info.version_id.map(|id| id.to_string()),
                ..Default::default()
            };
            let mut full = source
                .get_object_reader("source", "object", None, HeaderMap::new(), &opts)
                .await
                .expect("open complete compressed source");
            let decoded = full.read_all().await.expect("decode complete source");
            assert!(
                decoded.as_slice() == body.as_ref(),
                "the independent full GET must match every source byte"
            );

            let (target, journal, server) = start_transport_target().await;
            let (put_opts, is_multipart) = replication_put_object_options("STANDARD", &source.info).expect("replication options");
            let mut reader = source
                .get_object_reader("source", "object", None, HeaderMap::new(), &opts)
                .await
                .expect("open replication source");
            match fault {
                Some(SourceReadFault::Short) => {
                    reader.stream = Box::new(
                        reader
                            .stream
                            .take(u64::try_from(body.len() - 1).expect("short stream length")),
                    );
                }
                Some(SourceReadFault::Extra) => {
                    reader.stream = Box::new(reader.stream.chain(std::io::Cursor::new(vec![0x44])));
                }
                None => {}
            }
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                replicate_payload_to_target(
                    ReplicationPayloadContext {
                        storage: &source,
                        tgt_client: &target,
                        bucket: "source",
                        object: "object",
                        object_info: &source.info,
                        obj_opts: &opts,
                        arn: &target.arn,
                        transfer_size: i64::try_from(body.len()).expect("plaintext size"),
                        is_multipart,
                        put_opts,
                    },
                    reader.stream,
                ),
            )
            .await;
            server.abort();
            assert!(server.await.expect_err("fixture server is stopped").is_cancelled());
            let result = result.expect("replication must finish");
            let requests = journal.lock().expect("request journal lock");
            let completes: Vec<_> = requests
                .iter()
                .filter(|request| request.method == http::Method::POST && request.query.contains_key("uploadId"))
                .collect();
            if result.is_err() {
                assert!(!valid_layout, "valid compressed layout must replicate: {result:?}");
                assert!(completes.is_empty(), "failed replication must not publish a partial object");
                assert!(
                    requests
                        .iter()
                        .any(|request| request.method == http::Method::DELETE && request.query.contains_key("uploadId")),
                    "failed multipart upload must be aborted"
                );
                return;
            }
            assert!(fault.is_none(), "a short or oversized source must fail before Complete");
            assert_eq!(requests.len(), 4, "initiate, two parts and complete without retries");
            assert_eq!(completes.len(), 1, "publish the replica once");
            let mut replica = Vec::new();
            for number in [1, 2] {
                let part = requests
                    .iter()
                    .find(|request| request.query.get("partNumber") == Some(&number.to_string()))
                    .expect("completed source part");
                assert_eq!(part.method, http::Method::PUT);
                replica.extend_from_slice(&part.body);
                let complete_xml = std::str::from_utf8(&completes[0].body).expect("complete XML");
                assert!(complete_xml.contains(&format!("<PartNumber>{number}</PartNumber>")));
            }
            assert!(
                replica.as_slice() == body.as_ref(),
                "replica differs from complete GET: sizes={actual_sizes:?}, source={}, replica={}",
                body.len(),
                replica.len()
            );
            if let Some(etag) = &source.info.etag {
                assert_eq!(
                    rustfs_utils::http::get_header(&completes[0].headers, rustfs_utils::http::SUFFIX_SOURCE_ETAG).as_deref(),
                    Some(etag.as_str())
                );
            }
        }

        async fn start_transport_target() -> (Arc<TargetClient>, Arc<StdMutex<Vec<RequestRecord>>>, tokio::task::JoinHandle<()>) {
            start_transport_target_with(true).await
        }

        /// `echo_part_checksums`: answer an UploadPart that sent a trailer
        /// checksum with that checksum, as S3 does.
        async fn start_transport_target_with(
            echo_part_checksums: bool,
        ) -> (Arc<TargetClient>, Arc<StdMutex<Vec<RequestRecord>>>, tokio::task::JoinHandle<()>) {
            let journal = Arc::new(StdMutex::new(Vec::<RequestRecord>::new()));
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .expect("bind multipart target");
            let endpoint = format!("http://{}", listener.local_addr().expect("multipart target address"));
            let server_journal = journal.clone();
            let server = tokio::spawn(async move {
                let mut connections = JoinSet::new();
                loop {
                    let (stream, _) = listener.accept().await.expect("accept multipart request");
                    let journal = server_journal.clone();
                    connections.spawn(async move {
                            let service = hyper::service::service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                                let journal = journal.clone();
                                async move {
                                    let (request, body) = request.into_parts();
                                    let query: HashMap<String, String> = url::form_urlencoded::parse(
                                        request.uri.query().unwrap_or_default().as_bytes(),
                                    ).into_owned().collect();
                                    let body = match body.collect().await {
                                        Ok(body) => body.to_bytes(),
                                        Err(_) => return Ok::<_, Infallible>(hyper::Response::builder()
                                            .status(http::StatusCode::BAD_REQUEST)
                                            .body(Full::new(Bytes::new()))
                                            .expect("incomplete upload response")),
                                    };
                                    let response = if request.method == http::Method::POST && query.contains_key("uploads") {
                                        "<InitiateMultipartUploadResult><Bucket>target-bucket</Bucket><Key>object</Key><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>"
                                    } else if request.method == http::Method::PUT {
                                        ""
                                    } else if request.method == http::Method::POST && query.contains_key("uploadId") {
                                        "<CompleteMultipartUploadResult><Location>http://localhost/object</Location><Bucket>target-bucket</Bucket><Key>object</Key><ETag>&quot;target-2&quot;</ETag></CompleteMultipartUploadResult>"
                                    } else if request.method == http::Method::DELETE && query.contains_key("uploadId") {
 ""
 } else {
                                        panic!("unexpected multipart request: {} {}", request.method, request.uri)
                                    };
                                    let (body, trailers) = if request.headers.contains_key("x-amz-trailer") {
                                        decode_aws_chunked(&body)
                                    } else {
                                        (body, HashMap::new())
                                    };
                                    let echoed_checksums: Vec<(String, String)> = if echo_part_checksums {
                                        trailers
                                            .iter()
                                            .filter(|(name, _)| name.starts_with("x-amz-checksum-"))
                                            .map(|(name, value)| (name.clone(), value.clone()))
                                            .collect()
                                    } else {
                                        Vec::new()
                                    };
                                    let response_etag = if request.method == http::Method::PUT && !query.contains_key("partNumber") {
                                        format!("\"{}\"", faster_hex::hex_string(rustfs_utils::hash::HashAlgorithm::Md5.hash_encode(&body).as_ref()))
                                    } else {
                                        "\"uploaded-part\"".to_string()
                                    };
                                    journal.lock().expect("request journal lock").push(RequestRecord {
                                        method: request.method, query, headers: request.headers, body, trailers,
                                    });
                                    let mut response_builder = hyper::Response::builder()
                                        .header("content-type", "application/xml")
                                        .header("etag", response_etag);
                                    for (name, value) in echoed_checksums {
                                        response_builder = response_builder.header(name, value);
                                    }
                                    Ok::<_, Infallible>(response_builder
                                        .body(Full::new(Bytes::from_static(response.as_bytes())))
                                        .expect("multipart response"))
                                }
                            });
                            hyper::server::conn::http1::Builder::new()
                                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                                .await.expect("serve multipart connection");
                        });
                }
            });
            let mut target = test_target_client(endpoint);
            let config = target
                .client
                .config()
                .to_builder()
                .request_checksum_calculation(aws_sdk_s3::config::RequestChecksumCalculation::WhenRequired)
                .force_path_style(true)
                .build();
            Arc::get_mut(&mut target).expect("unshared test target").client = Arc::new(aws_sdk_s3::Client::from_conf(config));
            (target, journal, server)
        }

        async fn run_transport(tail_size: usize, unknown_part: Option<(usize, i64)>, passthrough: bool) {
            const FIRST_SIZE: usize = 5 * 1024 * 1024;
            // The stored (compressed ciphertext) bytes of a passthrough part
            // are shorter than the plaintext they represent.
            const PASSTHROUGH_PLAINTEXT_FACTOR: usize = 4;
            let body = Bytes::from([vec![0x35; FIRST_SIZE], vec![0xa7; tail_size]].concat());
            let etag = faster_hex::hex_string(rustfs_utils::hash::HashAlgorithm::Md5.hash_encode(&body).as_ref());
            let mut user_defined = if unknown_part.is_some() {
                HashMap::from([("x-amz-server-side-encryption".to_string(), "AES256".to_string())])
            } else {
                HashMap::new()
            };
            if passthrough {
                user_defined.insert(rustfs_utils::http::SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string());
                rustfs_utils::http::insert_str(
                    &mut user_defined,
                    rustfs_utils::http::SUFFIX_COMPRESSION,
                    "klauspost/compress/s2".to_string(),
                );
            }
            let plaintext_len = |stored: usize| {
                i64::try_from(if passthrough {
                    stored * PASSTHROUGH_PLAINTEXT_FACTOR
                } else {
                    stored
                })
                .expect("plaintext size")
            };
            let source = Arc::new(Source {
                info: ObjectInfo {
                    size: i64::try_from(body.len() + if unknown_part.is_some() { 16 } else { 0 }).expect("stored size"),
                    actual_size: plaintext_len(body.len()),
                    etag: Some(etag.clone()),
                    version_id: Some(Uuid::new_v4()),
                    user_defined: Arc::new(user_defined),
                    parts: Arc::new(vec![
                        ObjectPartInfo {
                            number: 1,
                            size: FIRST_SIZE + if unknown_part.is_some() { 8 } else { 0 },
                            actual_size: if let Some((0, size)) = unknown_part {
                                size
                            } else if passthrough {
                                plaintext_len(FIRST_SIZE)
                            } else if unknown_part.is_some() || tail_size == 0 {
                                i64::try_from(FIRST_SIZE).expect("first part size")
                            } else {
                                0
                            },
                            ..Default::default()
                        },
                        ObjectPartInfo {
                            number: 2,
                            size: tail_size + if unknown_part.is_some() { 8 } else { 0 },
                            actual_size: if let Some((1, size)) = unknown_part {
                                size
                            } else if passthrough {
                                plaintext_len(tail_size)
                            } else if unknown_part.is_some() {
                                i64::try_from(tail_size).expect("tail logical size")
                            } else {
                                0
                            },
                            ..Default::default()
                        },
                    ]),
                    ..Default::default()
                },
                body: body.clone(),
                ranges: StdMutex::new(Vec::new()),
                full_reads: std::sync::atomic::AtomicUsize::new(0),
            });
            let (target, journal, server) = start_transport_target().await;
            let (put_opts, is_multipart) = replication_put_object_options("STANDARD", &source.info).expect("replication options");
            let opts = ObjectOptions {
                version_id: source.info.version_id.map(|id| id.to_string()),
                raw_data_movement_read: passthrough,
                ..Default::default()
            };
            let reader = source
                .get_object_reader("source", "object", None, HeaderMap::new(), &opts)
                .await
                .expect("open the existing full-object stream");
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                replicate_payload_to_target(
                    ReplicationPayloadContext {
                        storage: &source,
                        tgt_client: &target,
                        bucket: "source",
                        object: "object",
                        object_info: &source.info,
                        obj_opts: &opts,
                        arn: &target.arn,
                        transfer_size: i64::try_from(body.len()).expect("plaintext size"),
                        is_multipart,
                        put_opts,
                    },
                    reader.stream,
                ),
            )
            .await;
            server.abort();
            assert!(server.await.expect_err("fixture server is stopped").is_cancelled());
            if let Err(error) = result.expect("replication must finish") {
                panic!("legacy parts must replicate successfully: {error}");
            }
            assert_eq!(
                source.full_reads.load(Ordering::Relaxed),
                1,
                "reuse the initial full stream without an extra read"
            );
            if unknown_part.is_some() {
                let requests = journal.lock().expect("request journal lock");
                assert_eq!(requests.len(), 1, "unknown transformed boundaries retain one streaming PUT");
                let request = &requests[0];
                assert_eq!(request.method, http::Method::PUT);
                let source_version = source.info.version_id.map(|id| id.to_string()).expect("versioned fixture");
                assert_eq!(
                    request.query,
                    HashMap::from([
                        ("x-id".to_string(), "PutObject".to_string()),
                        ("versionId".to_string(), source_version.clone()),
                    ]),
                    "single PUT carries only the SDK operation query and the source versionId the target must reuse"
                );
                assert_eq!(request.body, body, "single PUT includes every byte of both source parts");
                assert_eq!(
                    request.headers.get("content-length").expect("body length"),
                    body.len().to_string().as_str()
                );
                assert_eq!(
                    rustfs_utils::http::get_header(&request.headers, rustfs_utils::http::SUFFIX_SOURCE_ETAG).as_deref(),
                    Some(etag.as_str())
                );
                assert_eq!(
                    rustfs_utils::http::get_header(&request.headers, rustfs_utils::http::SUFFIX_SOURCE_VERSION_ID)
                        .map(|value| value.into_owned()),
                    Some(source_version),
                    "single PUT preserves the selected source version"
                );
                assert!(
                    source.ranges.lock().expect("range journal lock").is_empty(),
                    "unknown logical boundaries must not issue guessed ranges"
                );
                return;
            }

            let requests = journal.lock().expect("request journal lock");
            assert_eq!(requests.len(), 4, "initiate, two upload parts, and complete without retries");
            assert!(requests[0].query.contains_key("uploads"));
            for (index, expected) in [(1, body.slice(..FIRST_SIZE)), (2, body.slice(FIRST_SIZE..))] {
                assert_eq!(requests[index].method, http::Method::PUT);
                assert_eq!(requests[index].query.get("partNumber"), Some(&index.to_string()));
                assert_eq!(requests[index].body, expected, "upload part contains the exact source range");
                assert_eq!(
                    requests[index].headers.get("content-length").expect("part content length"),
                    expected.len().to_string().as_str()
                );
                let declared = rustfs_utils::http::get_header(
                    &requests[index].headers,
                    rustfs_utils::http::SUFFIX_REPLICATION_PART_ACTUAL_SIZE,
                );
                if passthrough {
                    assert_eq!(
                        declared.as_deref(),
                        Some(plaintext_len(expected.len()).to_string().as_str()),
                        "passthrough parts declare their plaintext length"
                    );
                } else {
                    assert!(declared.is_none(), "decrypted transport carries no passthrough part length");
                }
            }
            if passthrough {
                let create = &requests[0];
                assert_eq!(
                    rustfs_utils::http::get_header(&create.headers, rustfs_utils::http::SUFFIX_REPLICATION_COMPRESSION)
                        .as_deref(),
                    Some("klauspost/compress/s2"),
                    "the session carries the source's compression scheme"
                );
                assert_eq!(
                    rustfs_utils::http::get_header(
                        &create.headers,
                        rustfs_utils::http::SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE
                    )
                    .as_deref(),
                    Some(plaintext_len(body.len()).to_string().as_str())
                );
            }
            let complete = &requests[3];
            assert_eq!(complete.method, http::Method::POST);
            assert_eq!(
                rustfs_utils::http::get_header(&complete.headers, rustfs_utils::http::SUFFIX_SOURCE_ETAG).as_deref(),
                Some(etag.as_str())
            );
            let complete_xml = std::str::from_utf8(&complete.body).expect("complete XML");
            assert_eq!(
                complete_xml.matches("<Part>").count(),
                2,
                "the empty final part must remain in the completion list"
            );
            assert!(complete_xml.contains("<PartNumber>1</PartNumber>"));
            assert!(complete_xml.contains("<PartNumber>2</PartNumber>"));
            let mut expected_ranges = vec![(0, i64::try_from(FIRST_SIZE - 1).expect("first end"))];
            if tail_size > 0 {
                expected_ranges.push((
                    i64::try_from(FIRST_SIZE).expect("tail start"),
                    i64::try_from(body.len() - 1).expect("tail end"),
                ));
            }
            assert_eq!(*source.ranges.lock().expect("range journal lock"), expected_ranges);
        }
    }

    #[tokio::test]
    async fn scanner_work_outcome_does_not_count_transient_replication_failures_as_failed() {
        let metrics = rustfs_scanner_metrics::metrics::Metrics::new();
        let _start = metrics.start_scan_cycle_work();

        record_replication_scanner_work_outcome_to(&metrics, false, &ReplicationStatusType::Failed);
        record_replication_scanner_work_outcome_to(&metrics, true, &ReplicationStatusType::Failed);
        record_replication_scanner_work_outcome_to(&metrics, false, &ReplicationStatusType::Pending);
        record_replication_scanner_work_outcome_to(&metrics, false, &ReplicationStatusType::Completed);
        record_replication_scanner_work_outcome_to(&metrics, false, &ReplicationStatusType::CompletedLegacy);
        record_replication_scanner_work_outcome_to(&metrics, true, &ReplicationStatusType::Completed);

        let report = metrics.report().await;
        let bucket_repl = report
            .current_cycle_source_work
            .iter()
            .find(|work| work.source == rustfs_scanner_metrics::metrics::ScannerWorkSource::BucketReplication.as_str())
            .expect("bucket replication source work should be present");
        assert_eq!(bucket_repl.executed, 2);
        assert_eq!(bucket_repl.failed, 0);

        let site_repl = report
            .current_cycle_source_work
            .iter()
            .find(|work| work.source == rustfs_scanner_metrics::metrics::ScannerWorkSource::SiteReplication.as_str())
            .expect("site replication source work should be present");
        assert_eq!(site_repl.executed, 1);
        assert_eq!(site_repl.failed, 0);
    }

    #[test]
    fn head_405_detection_matches_raw_405_and_method_not_allowed() {
        let raw_405 = SdkError::service_error(
            HeadObjectError::generic(aws_smithy_types::error::ErrorMetadata::builder().build()),
            aws_smithy_runtime_api::http::Response::new(
                aws_smithy_runtime_api::http::StatusCode::try_from(405_u16).expect("405 status"),
                SdkBody::empty(),
            ),
        );
        let raw_503 = SdkError::service_error(
            HeadObjectError::generic(aws_smithy_types::error::ErrorMetadata::builder().build()),
            aws_smithy_runtime_api::http::Response::new(
                aws_smithy_runtime_api::http::StatusCode::try_from(503_u16).expect("503 status"),
                SdkBody::empty(),
            ),
        );
        let code_405 = SdkError::service_error(
            HeadObjectError::generic(
                aws_smithy_types::error::ErrorMetadata::builder()
                    .code("MethodNotAllowed")
                    .build(),
            ),
            aws_smithy_runtime_api::http::Response::new(
                aws_smithy_runtime_api::http::StatusCode::try_from(400_u16).expect("400 status"),
                SdkBody::empty(),
            ),
        );

        assert!(is_head_405_error(&raw_405));
        assert_eq!(classify_delete_marker_head_error(&raw_405), DeleteMarkerHeadOutcome::Exists);
        assert!(is_head_405_error(&code_405));
        assert!(!is_head_405_error(&raw_503));
    }

    #[test]
    fn part_etag_content_md5_accepts_only_a_plain_hex_md5() {
        assert_eq!(
            part_etag_content_md5("\"8d777f385d3dfec8815d20f7496026dc\"").as_deref(),
            Some("jXd/OF09/siBXSD3SWAm3A==")
        );
        assert_eq!(part_etag_content_md5("8d777f385d3dfec8815d20f7496026dc-2"), None);
        assert_eq!(part_etag_content_md5(""), None);
        assert_eq!(part_etag_content_md5("zz777f385d3dfec8815d20f7496026dc"), None);
    }

    /// An SDK part checksum stands in only for parts with no integrity
    /// header of their own, and never covers stored (raw) bytes.
    #[test]
    fn sdk_part_checksums_cover_only_parts_without_their_own_integrity() {
        use super::super::replication_filemeta_boundary::ObjectPartInfo;
        let md5_part = |number| ObjectPartInfo {
            number,
            etag: "8d777f385d3dfec8815d20f7496026dc".to_string(),
            ..Default::default()
        };
        let plaintext = ObjectInfo {
            parts: Arc::new(vec![md5_part(1), md5_part(2)]),
            ..Default::default()
        };
        let encrypted = ObjectInfo {
            user_defined: Arc::new(HashMap::from([("x-amz-server-side-encryption".to_string(), "AES256".to_string())])),
            ..plaintext.clone()
        };
        let foreign_etag = ObjectInfo {
            parts: Arc::new(vec![
                md5_part(1),
                ObjectPartInfo {
                    number: 2,
                    etag: "8d777f385d3dfec8815d20f7496026dc-3".to_string(),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        };
        let plain_read = ObjectOptions::default();
        let raw_read = ObjectOptions {
            raw_data_movement_read: true,
            ..Default::default()
        };
        let no_checksum = PutObjectOptions::default();
        let forwarded = PutObjectOptions {
            user_metadata: HashMap::from([(AMZ_CHECKSUM_ALGO.to_string(), "SHA256".to_string())]),
            ..Default::default()
        };

        assert!(
            !sdk_part_checksums_available(&plaintext, &plain_read, &no_checksum),
            "every part sends Content-MD5"
        );
        assert!(sdk_part_checksums_available(&encrypted, &plain_read, &no_checksum));
        assert!(sdk_part_checksums_available(&foreign_etag, &plain_read, &no_checksum));
        assert!(
            !sdk_part_checksums_available(&encrypted, &plain_read, &forwarded),
            "the source's own checksums are forwarded"
        );
        assert!(
            !sdk_part_checksums_available(&encrypted, &raw_read, &no_checksum),
            "raw bytes are not the plaintext"
        );
    }
}
