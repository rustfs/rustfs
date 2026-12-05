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

//! DeleteObject / DeleteObjects path.

use super::shared::{LOG_COMPONENT_APP, LOG_SUBSYSTEM_OBJECT};
use super::*;
use crate::app::RequestEnvelope;
use crate::app::storage_api::object_usecase::DeleteObjectCondition;
use crate::app::storage_api::object_usecase::access::AuthorizationRequest as _;
use rustfs_gateway_types::dto as gateway_dto;
use rustfs_s3_types::{S3ErrorCode, S3Result};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};

const EVENT_DELETE_OBJECTS_STORAGE_RESULT: &str = "delete_objects_storage_result";

// Keep the all-or-nothing authorization pass bounded even for deep version histories.
const MAX_RECURSIVE_DELETE_VERSIONS: usize = 16_384;

async fn authorize_recursive_delete(
    envelope: &mut RequestEnvelope,
    store: &Arc<ECStore>,
    bucket: &str,
    prefix: &str,
    versioned_bucket: bool,
    replica: bool,
) -> S3Result<Vec<(String, Uuid)>> {
    let original_info = req_info_ref(envelope)?.clone();
    let descendant_prefix = if prefix.ends_with('/') {
        prefix.to_owned()
    } else {
        format!("{prefix}/")
    };
    let result = async {
        let mut targets = Vec::new();
        let mut marker = None;
        let mut version_marker = None;
        loop {
            let page = store
                .clone()
                .list_object_versions(bucket, prefix, marker.clone(), version_marker.clone(), None, 1000)
                .await
                .map_err(ApiError::from)?;
            for object in page.objects {
                // Disk prefix deletion follows path boundaries, while S3's
                // string-prefix listing can also return unrelated siblings.
                if object.name != prefix && !object.name.starts_with(&descendant_prefix) {
                    continue;
                }
                validate_object_key(&object.name, "DeleteObject")?;
                let object_version = object.version_id.filter(|version| !version.is_nil());
                let version_id = (versioned_bucket || object_version.is_some())
                    .then(|| object_version.map_or_else(|| "null".to_owned(), |id| id.to_string()));
                let info = req_info_mut(envelope)?;
                info.object = Some(object.name.clone());
                info.version_id = version_id.clone();
                authorize_request(envelope, delete_object_authorize_action(version_id.as_deref())).await?;
                if replica {
                    authorize_request(envelope, Action::S3Action(S3Action::ReplicateDeleteAction)).await?;
                }
                if has_bypass_governance_header(envelope.headers()) {
                    authorize_request(envelope, Action::S3Action(S3Action::BypassGovernanceRetentionAction)).await?;
                }
                validate_table_catalog_object_mutation(bucket, &object.name).await?;
                // Bound the complete preflight before handing any work to storage.
                if targets.len() == MAX_RECURSIVE_DELETE_VERSIONS {
                    return Err(rustfs_s3_types::s3_error!(
                        InvalidRequest,
                        "Recursive delete plan is too large; use version-specific DeleteObjects batches"
                    ));
                }
                targets.push((object.name, object_version.unwrap_or_else(Uuid::nil)));
            }
            if !page.is_truncated {
                return Ok(targets);
            }
            if page.next_marker.is_none() || (marker == page.next_marker && version_marker == page.next_version_idmarker) {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Recursive delete listing did not advance"));
            }
            marker = page.next_marker;
            version_marker = page.next_version_idmarker;
        }
    }
    .await;
    envelope.install_req_info(original_info);
    result
}

// XML body keys bypass s3s's URL-path normalization. Match its private slash
// normalizer without URL-decoding or resolving dot segments in client keys.
fn normalize_delete_object_key(key: &str) -> Cow<'_, str> {
    if !key.starts_with('/') {
        return Cow::Borrowed(key);
    }
    let mut normalized = String::with_capacity(key.len());
    for part in key.split('/').filter(|part| !part.is_empty()) {
        if !normalized.is_empty() {
            normalized.push('/');
        }
        normalized.push_str(part);
    }
    if key.ends_with('/') {
        normalized.push('/');
    }
    Cow::Owned(normalized)
}

fn successful_delete_audit_objects(
    objects: &[DeleteBatchEntry],
    successful_results: impl IntoIterator<Item = bool>,
) -> Vec<AuditObjectVersion> {
    objects
        .iter()
        .zip(successful_results)
        .filter(|(_, successful)| *successful)
        .map(|(requested, _)| {
            AuditObjectVersion::new(normalize_delete_object_key(&requested.key).into_owned(), requested.version_id.clone())
        })
        .collect()
}

fn normalize_delete_objects_version_id(
    version_id: Option<String>,
) -> std::result::Result<(Option<String>, Option<Uuid>), String> {
    let Some(raw) = version_id else {
        return Ok((None, None));
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok((None, None));
    }
    if trimmed.eq_ignore_ascii_case("null") {
        Ok((Some("null".to_string()), Some(Uuid::nil())))
    } else {
        let uuid = Uuid::parse_str(trimmed).map_err(|e| e.to_string())?;
        let normalized = if trimmed.len() == raw.len() {
            raw
        } else {
            trimmed.to_string()
        };
        Ok((Some(normalized), Some(uuid)))
    }
}

fn parse_delete_objects_condition(object: &DeleteBatchEntry) -> Result<Option<DeleteObjectCondition>, DeleteBatchError> {
    let Some(etag) = object.e_tag.as_ref() else {
        return Ok(None);
    };
    let (code, message) = if object.version_id.is_some() {
        (
            S3ErrorCode::InvalidRequest,
            "An ETag condition cannot be combined with an explicit VersionId".to_string(),
        )
    } else if !etag.weak {
        match DeleteObjectCondition::parse(&etag.value) {
            Ok(condition) => return Ok(Some(condition)),
            Err(error) => (S3ErrorCode::InvalidArgument, error.to_string()),
        }
    } else {
        (S3ErrorCode::InvalidArgument, "A delete ETag condition must use a strong ETag".to_string())
    };
    Err(DeleteBatchError {
        code: Some(code.as_str().to_string()),
        key: Some(object.key.clone()),
        message: Some(message),
        version_id: object.version_id.clone(),
    })
}

fn delete_objects_action_identity(
    deleted: &StorageDeletedObject,
    requested_version_id: Option<Uuid>,
) -> (String, Option<Uuid>, bool) {
    let creates_delete_marker = deleted.delete_marker && requested_version_id.is_none();
    // Only aliases known to share the committed marker also share side effects.
    let (action_key, target_version) = if creates_delete_marker {
        (
            deleted.coalesced_delete_marker_key.as_ref().unwrap_or(&deleted.object_name),
            deleted.delete_marker_version_id,
        )
    } else {
        (&deleted.object_name, deleted.version_id.or(requested_version_id))
    };
    (
        action_key.clone(),
        target_version.filter(|version| !version.is_nil()),
        creates_delete_marker,
    )
}

#[cfg(test)]
type DeleteSnapshotTestHook = (String, Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>);

#[cfg(test)]
static DELETE_SNAPSHOT_TEST_HOOK: OnceLock<Mutex<Option<DeleteSnapshotTestHook>>> = OnceLock::new();

#[cfg(test)]
static DELETE_SOURCE_TEST_HOOK: OnceLock<Mutex<Option<DeleteSnapshotTestHook>>> = OnceLock::new();

#[cfg(test)]
static DELETE_OBJECTS_GENERATION_TEST_HOOK: OnceLock<Mutex<Option<DeleteSnapshotTestHook>>> = OnceLock::new();

#[cfg(test)]
pub(crate) fn install_delete_snapshot_test_hook(
    bucket: String,
    loaded: Arc<tokio::sync::Barrier>,
    resume: Arc<tokio::sync::Barrier>,
) {
    *DELETE_SNAPSHOT_TEST_HOOK
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("delete snapshot test hook lock should not be poisoned") = Some((bucket, loaded, resume));
}

#[cfg(test)]
async fn wait_for_delete_snapshot_test_hook(bucket: &str) {
    let hook = {
        let mut slot = DELETE_SNAPSHOT_TEST_HOOK
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("delete snapshot test hook lock should not be poisoned");
        if slot.as_ref().is_some_and(|(expected_bucket, _, _)| expected_bucket == bucket) {
            slot.take()
        } else {
            None
        }
    };
    if let Some((_bucket, loaded, resume)) = hook {
        loaded.wait().await;
        resume.wait().await;
    }
}

#[cfg(test)]
pub(crate) fn install_delete_source_test_hook(
    bucket: String,
    loaded: Arc<tokio::sync::Barrier>,
    resume: Arc<tokio::sync::Barrier>,
) {
    *DELETE_SOURCE_TEST_HOOK
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("delete source test hook lock should not be poisoned") = Some((bucket, loaded, resume));
}

#[cfg(test)]
async fn wait_for_delete_source_test_hook(bucket: &str) {
    let hook = {
        let mut slot = DELETE_SOURCE_TEST_HOOK
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("delete source test hook lock should not be poisoned");
        if slot.as_ref().is_some_and(|(expected_bucket, _, _)| expected_bucket == bucket) {
            slot.take()
        } else {
            None
        }
    };
    if let Some((_bucket, loaded, resume)) = hook {
        loaded.wait().await;
        resume.wait().await;
    }
}

#[cfg(test)]
pub(crate) fn install_delete_objects_generation_test_hook(
    bucket: String,
    loaded: Arc<tokio::sync::Barrier>,
    resume: Arc<tokio::sync::Barrier>,
) {
    *DELETE_OBJECTS_GENERATION_TEST_HOOK
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("delete objects generation test hook lock should not be poisoned") = Some((bucket, loaded, resume));
}

#[cfg(test)]
async fn wait_for_delete_objects_generation_test_hook(bucket: &str) {
    let hook = {
        let mut slot = DELETE_OBJECTS_GENERATION_TEST_HOOK
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("delete objects generation test hook lock should not be poisoned");
        if slot.as_ref().is_some_and(|(expected_bucket, _, _)| expected_bucket == bucket) {
            slot.take()
        } else {
            None
        }
    };
    if let Some((_bucket, loaded, resume)) = hook {
        loaded.wait().await;
        resume.wait().await;
    }
}

fn enrich_delete_replication_state_if_needed(
    snapshot: &DeleteReplicationConfigSnapshot,
    delete_object: &mut StorageDeletedObject,
    obj_info: &ObjectInfo,
) {
    let Some(replication_state) = delete_object.replication_state.as_ref() else {
        return;
    };
    if obj_info.replication_status != ReplicationStatusType::Replica
        && !replication_state.replicate_decision_str.is_empty()
        && (!replication_state.targets.is_empty() || !replication_state.purge_targets.is_empty())
    {
        return;
    }

    let Some(config) = snapshot.replication_config() else {
        return;
    };
    let version_id = if delete_object.delete_marker {
        None
    } else if delete_object.delete_marker_version_id.is_some() {
        delete_object.delete_marker_version_id
    } else {
        delete_object.version_id
    };
    if let Some(local_state) = delete_replication_state_from_config(
        config,
        obj_info,
        version_id,
        obj_info.replication_status == ReplicationStatusType::Replica,
    ) {
        set_deleted_object_replication_state(delete_object, &local_state);
    }
}

/// The current peer set is read only when a rule has the derived shape. If it
/// cannot be read, no rule is skipped: a redundant echo is safer than a chained
/// target missing the delete.
async fn replica_delete_fanout_state(
    snapshot: &DeleteReplicationConfigSnapshot,
    bucket: &str,
    replication_source: &ObjectInfo,
    version_id: Option<Uuid>,
) -> Option<ReplicationState> {
    let config = snapshot.replication_config()?;
    let site_peer_deployment_ids = if has_site_replication_shaped_rule(config) {
        match crate::site_replication::site_replication_remote_peer_deployment_ids().await {
            Ok(peers) => peers,
            Err(error) => {
                warn!(
                    bucket = %bucket,
                    error = %error,
                    "failed to load site replication peers; forwarding replica delete along every rule"
                );
                HashSet::new()
            }
        }
    } else {
        HashSet::new()
    };
    replica_delete_fanout_state_from_config(config, replication_source, version_id, &site_peer_deployment_ids)
}

/// Whether this delete may clear GOVERNANCE retention on the addressed version.
///
/// An explicit bypass header was already authorized for `s3:BypassGovernanceRetention`
/// by the access layer. A replicated version purge carries no bypass header (#6850),
/// so we quietly probe `s3:BypassGovernanceRetention` for the caller: `s3:ReplicateDelete`
/// is part of `s3:*` and must not stand in for the bypass permission or override an
/// explicit Deny on it. Without the permission, the delete proceeds as a plain version
/// delete and the WORM gate decides.
async fn delete_may_bypass_governance(envelope: &mut RequestEnvelope, opts: &ObjectOptions) -> S3Result<bool> {
    if has_bypass_governance_header(envelope.headers()) {
        return Ok(true);
    }
    if !(opts.replication_request && opts.version_id.is_some()) {
        return Ok(false);
    }
    let suppress_denial_log = std::mem::replace(&mut req_info_mut(envelope)?.suppress_denial_log, true);
    let auth_res = authorize_request(envelope, Action::S3Action(S3Action::BypassGovernanceRetentionAction)).await;
    req_info_mut(envelope)?.suppress_denial_log = suppress_denial_log;
    match auth_res {
        Ok(()) => Ok(true),
        Err(err) if err.code() == &S3ErrorCode::AccessDenied => Ok(false),
        Err(err) => Err(err),
    }
}

fn validate_undo_delete_version(expected: Option<&str>, requested: Option<&str>) -> S3Result<()> {
    if expected.is_some() && expected != requested {
        return Err(rustfs_s3_types::S3Error::with_default_message(S3ErrorCode::PreconditionFailed));
    }
    Ok(())
}

fn delete_creates_delete_marker(opts: &ObjectOptions) -> bool {
    opts.version_id.is_none() && opts.versioned && !opts.version_suspended
}

fn delete_removes_current_object(opts: &ObjectOptions) -> bool {
    delete_request_targets_current(
        opts.version_id
            .as_deref()
            .and_then(|version_id| Uuid::parse_str(version_id).ok()),
    )
}

fn delete_request_targets_current(version_id: Option<Uuid>) -> bool {
    version_id.is_none() || version_id.is_some_and(|version_id| version_id.is_nil())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeleteMemoryUpdate {
    DeleteMarker,
    Object { size: u64, removed_current_object: bool },
}

fn delete_memory_update(
    creates_delete_marker: bool,
    committed_delete_marker: bool,
    requested_current: bool,
    accounting_size: Option<u64>,
    removed_current_object: bool,
) -> Option<DeleteMemoryUpdate> {
    if creates_delete_marker || (committed_delete_marker && requested_current) {
        return Some(DeleteMemoryUpdate::DeleteMarker);
    }

    (!committed_delete_marker)
        .then_some(accounting_size)
        .flatten()
        .map(|size| DeleteMemoryUpdate::Object {
            size,
            removed_current_object,
        })
}

async fn apply_delete_memory_update(bucket: &str, update: Option<DeleteMemoryUpdate>) {
    match update {
        Some(DeleteMemoryUpdate::DeleteMarker) => record_bucket_delete_marker_memory(bucket).await,
        Some(DeleteMemoryUpdate::Object {
            size,
            removed_current_object,
        }) => record_bucket_object_delete_memory(bucket, size, removed_current_object).await,
        None => {}
    }
}

pub(super) async fn apply_managed_delete_accounting(
    bucket: &str,
    accounting: &crate::app::storage_api::managed::DeleteAccounting,
) {
    apply_delete_memory_update(
        bucket,
        delete_memory_update(false, false, true, accounting.size, accounting.removed_current_object),
    )
    .await;
}

/// `DeleteObjects` is idempotent. A raw filesystem `NotFound` can cross the
/// distributed delete path instead of its usual typed missing-object error.
fn is_delete_objects_not_found(error: &EcstoreError) -> bool {
    is_err_object_not_found(error)
        || is_err_version_not_found(error)
        || matches!(error, StorageError::Io(source) if source.kind() == std::io::ErrorKind::NotFound)
}

/// Bounded concurrency for the per-object pre-delete stat fanout in
/// `execute_delete_objects` (backlog#929 / HP-8). Keeps the metadata reads for
/// a 1000-key batch from serializing while capping the disk fanout pressure.
const DELETE_OBJECTS_PRE_STAT_CONCURRENCY: usize = 16;

/// Plain deletes get authoritative metadata for accounting, retention and tier
/// cleanup under the storage write lock. An advisory read would take a second
/// namespace lock per request entry, including duplicates of a busy key.
fn can_skip_delete_objects_pre_stat(
    bucket_lock_enabled: bool,
    opts: &ObjectOptions,
    accounting_creates_delete_marker: bool,
    has_entry_condition: bool,
) -> bool {
    !bucket_lock_enabled
        && ((delete_creates_delete_marker(opts) && accounting_creates_delete_marker)
            || (!opts.versioned && opts.version_id.is_none() && opts.http_preconditions.is_none() && !has_entry_condition))
}

fn complete_delete_noop(
    helper: OperationHelper,
    bucket: String,
    key: String,
    version_id: Option<String>,
) -> (rustfs_s3_types::S3Result<gateway_dto::DeleteObjectOutput>, OperationHelper) {
    let helper = helper
        .event_name(EventName::ObjectRemovedNoOP)
        .object(ObjectInfo {
            name: key,
            bucket,
            ..Default::default()
        })
        .version_id(version_id.unwrap_or_default());
    let result = Ok(gateway_dto::DeleteObjectOutput::default());
    let helper = helper.complete_owned(&result, StatusCode::NO_CONTENT, &HeaderMap::new());
    (result, helper)
}

fn delete_response_version_id(version_id: Option<Uuid>, synthetic_version_id: bool) -> Option<String> {
    if synthetic_version_id {
        None
    } else if version_id == Some(Uuid::nil()) {
        Some(NULL_VERSION_ID.to_string())
    } else {
        version_id.map(|version_id| version_id.to_string())
    }
}

fn delete_marker_response_version_id(
    committed_version_id: Option<Uuid>,
    creates_null_delete_marker: bool,
    synthetic_version_id: bool,
) -> Option<String> {
    // The suspended-marker write shape uses None on disk. Only its response
    // identity is null; changing the write shape would change delete semantics.
    let version_id = committed_version_id.or_else(|| creates_null_delete_marker.then(Uuid::nil));
    delete_response_version_id(version_id, synthetic_version_id)
}

type Embedded503Metric = (&'static str, &'static str);

fn emit_delete_objects_embedded_503_metrics(entries: impl IntoIterator<Item = Option<Embedded503Metric>>) {
    for (code_label, subcause) in entries.into_iter().flatten() {
        rustfs_io_metrics::s3_http_metrics::record_s3_http_embedded_503(code_label, subcause);
    }
}

#[cfg(test)]
fn project_delete_objects_pre_stat_error(
    object: ObjectToDelete,
    synthetic_version_id: bool,
    error: ApiError,
) -> S3Result<DeleteBatchError> {
    project_delete_objects_pre_stat_error_with_503(object, synthetic_version_id, error).map(|(err, _)| err)
}

fn project_delete_objects_pre_stat_error_with_503(
    object: ObjectToDelete,
    synthetic_version_id: bool,
    error: ApiError,
) -> S3Result<(DeleteBatchError, Option<Embedded503Metric>)> {
    // Bucket loss invalidates the shared request, not just one object.
    if error.code == rustfs_s3_types::S3ErrorCode::NoSuchBucket {
        return Err(error.into());
    }
    let embedded_503 = crate::error::classify_api_error_503(&error);
    Ok((
        DeleteBatchError {
            code: Some(error.code.as_str().to_string()),
            key: Some(object.object_name),
            message: Some(error.message),
            version_id: delete_response_version_id(object.version_id, synthetic_version_id),
        },
        embedded_503,
    ))
}

/// Version identity for a `DeleteObjects` `<Deleted>` entry (and its
/// notification). A delete marker removed by version id carries no storage
/// `version_id` on the committed result, so fall back to the identity the
/// request addressed — clients correlate response entries against what they
/// sent (issue #6745). Marker creation keeps `None`: its request carried no
/// version id.
fn delete_entry_response_version_id(
    committed_version_id: Option<Uuid>,
    committed_delete_marker: bool,
    requested_version_id: Option<Uuid>,
    synthetic_version_id: bool,
) -> Option<String> {
    delete_response_version_id(committed_version_id, synthetic_version_id).or_else(|| {
        if committed_delete_marker {
            delete_response_version_id(requested_version_id, synthetic_version_id)
        } else {
            None
        }
    })
}

enum ReducedDeleteObject {
    Deleted,
    Failed {
        error: DeleteBatchError,
        embedded_503: Option<Embedded503Metric>,
    },
}

#[cfg(test)]
fn reduce_delete_objects_result<'a>(
    object: &ObjectToDelete,
    deleted: &'a StorageDeletedObject,
    error: Option<&EcstoreError>,
    synthetic_version_id: bool,
) -> Result<&'a StorageDeletedObject, DeleteBatchError> {
    match reduce_delete_objects_result_with_503(object, error, synthetic_version_id) {
        ReducedDeleteObject::Deleted => Ok(deleted),
        ReducedDeleteObject::Failed { error, .. } => Err(error),
    }
}

fn reduce_delete_objects_result_with_503(
    object: &ObjectToDelete,
    error: Option<&EcstoreError>,
    synthetic_version_id: bool,
) -> ReducedDeleteObject {
    match delete_objects_reported_storage_error(object, error) {
        None => ReducedDeleteObject::Deleted,
        Some(error) => {
            let api_error = ApiError::from(error.clone());
            let embedded_503 = crate::error::classify_api_error_503(&api_error);
            ReducedDeleteObject::Failed {
                error: DeleteBatchError {
                    code: Some(api_error.code.as_str().to_string()),
                    key: Some(object.object_name.clone()),
                    message: Some(api_error.message),
                    version_id: delete_response_version_id(object.version_id, synthetic_version_id),
                },
                embedded_503,
            }
        }
    }
}

fn delete_objects_reported_storage_error<'a>(
    object: &ObjectToDelete,
    error: Option<&'a EcstoreError>,
) -> Option<&'a EcstoreError> {
    error.filter(|error| object.delete_condition.is_some() || !is_delete_objects_not_found(error))
}

fn delete_objects_storage_error_counts(
    objects: &[ObjectToDelete],
    errors: &[Option<EcstoreError>],
) -> BTreeMap<&'static str, usize> {
    let mut counts = BTreeMap::new();
    for (object, error) in objects.iter().zip(errors) {
        let Some(error) = delete_objects_reported_storage_error(object, error.as_ref()) else {
            continue;
        };
        // Classify the typed cause before S3 mapping collapses distinct failures.
        // Stages are recorded at their source, never inferred from this variant.
        let kind = match error {
            StorageError::NamespaceLockQuorumUnavailable { .. } => "namespace_lock_quorum",
            StorageError::Lock(_) => "lock",
            StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(_, _) => "read_quorum",
            StorageError::ErasureWriteQuorum | StorageError::InsufficientWriteQuorum(_, _) => "write_quorum",
            StorageError::PreconditionFailed | StorageError::ConditionalDeleteConflict => "condition",
            StorageError::DeleteRecoveryWorkLimit => "recovery_work_limit",
            StorageError::DeleteRecoveryLegacyAmbiguous => "recovery_legacy_ambiguous",
            StorageError::Timeout => "timeout",
            StorageError::RemoteClientUnavailable(_) => "remote_client_unavailable",
            StorageError::DiskNotFound | StorageError::FaultyDisk | StorageError::FaultyRemoteDisk => "disk_unavailable",
            StorageError::DiskOngoingReq => "disk_ongoing_request",
            StorageError::SlowDown => "slow_down",
            StorageError::Io(source) if source.kind() == std::io::ErrorKind::TimedOut => "io_timeout",
            error if is_err_bucket_not_found(error) => "bucket_not_found",
            error if is_delete_objects_not_found(error) => "not_found",
            StorageError::Io(_) => "io",
            _ => "other",
        };
        *counts.entry(kind).or_default() += 1;
    }
    counts
}

impl DefaultObjectUsecase {
    #[instrument(level = "debug", skip(self, envelope, input))]
    pub(crate) async fn execute_delete_objects(
        &self,
        envelope: RequestEnvelope,
        input: DeleteBatchInput,
    ) -> S3Result<DeleteBatchOutput> {
        let owner = self.clone();
        run_owned_mutation(async move { Box::pin(owner.execute_delete_objects_owned(envelope, input)).await }).await
    }

    async fn execute_delete_objects_owned(
        &self,
        mut envelope: RequestEnvelope,
        input: DeleteBatchInput,
    ) -> S3Result<DeleteBatchOutput> {
        if let Some(context) = &self.context {
            let _ = context.object_store();
        }

        let view = envelope.audit_view();
        let helper =
            OperationHelper::from_view(&view, EventName::ObjectRemovedDelete, S3Operation::DeleteObjects).suppress_event();
        let request_context = helper.request_context_or_from_view(&view);
        // Both edges carry LastModifiedTime and Size. The batch engine only evaluates ETag.
        let DeleteBatchInput { bucket, objects, quiet } = input;

        if objects.is_empty() || objects.len() > 1000 {
            return Err(rustfs_s3_types::s3_error!(
                InvalidArgument,
                "No objects to delete or too many objects to delete"
            ));
        }

        let Some(store) = self.object_store() else {
            return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
        };
        // Capture the bucket generation before per-object authorization, but
        // do not expose a bucket-state error unless at least one object is authorized.
        let bucket_generation = load_bucket_generation_from_store(store.as_ref(), &envelope, &bucket).await;
        #[cfg(test)]
        wait_for_delete_objects_generation_test_hook(&bucket).await;

        let bypass_governance = has_bypass_governance_header(envelope.headers());

        #[derive(Default, Clone)]
        struct DeleteResult {
            delete_object: Option<StorageDeletedObject>,
            error: Option<DeleteBatchError>,
            embedded_503: Option<Embedded503Metric>,
            emit_side_effects: bool,
            synthetic_version_id: bool,
            version_suspended: bool,
            // The version identity the request addressed, before any
            // synthetic-directory synthesis. `None` means the request carried
            // no version id, i.e. a committed delete marker was created, not
            // removed (issue #6745).
            requested_version_id: Option<Uuid>,
        }

        let mut delete_results = vec![DeleteResult::default(); objects.len()];

        struct AuthorizedDelete {
            idx: usize,
            object: ObjectToDelete,
        }

        let mut authorized_deletes = Vec::with_capacity(objects.len());
        // Issue #5740: keep the first per-key denial of this bulk request at
        // warn and demote the rest to debug, so a denied 1000-key DeleteObjects
        // cannot flood the log.
        let mut bulk_denial_logged = false;
        // Per-key denials are audited once per denied action, in aggregate, after the loop.
        let mut bulk_denials = crate::storage::denial_audit::BulkDenialAudit::start_owned(&mut envelope)?;
        for (idx, obj_id) in objects.iter().enumerate() {
            // Authorization and every storage side effect must address the same
            // normalized object; retain the request key only for response entries.
            let key = normalize_delete_object_key(&obj_id.key);
            // A rejected wire key has no authorization resource. Its normalized text cannot become a target.
            let key_error = if obj_id.key_too_long {
                let code = rustfs_s3_types::S3ErrorCode::InvalidArgument;
                let message = ApiError::error_code_to_message(&code);
                Some((code, message))
            } else {
                validate_object_key(&key, "DeleteObjects")
                    .err()
                    .map(|error| (error.code().clone(), error.to_string()))
            };
            if let Some((code, message)) = key_error {
                delete_results[idx].error = Some(DeleteBatchError {
                    code: Some(code.as_str().to_string()),
                    key: Some(obj_id.key.clone()),
                    message: Some(message),
                    version_id: obj_id.version_id.clone(),
                });
                continue;
            }
            let delete_condition = match parse_delete_objects_condition(obj_id) {
                Ok(condition) => condition,
                Err(error) => {
                    delete_results[idx].error = Some(error);
                    continue;
                }
            };
            let raw_version_id = obj_id.version_id.clone();
            let (version_id, version_uuid) = match normalize_delete_objects_version_id(raw_version_id.clone()) {
                Ok(parsed) => parsed,
                Err(err) => {
                    delete_results[idx].error = Some(DeleteBatchError {
                        code: Some("NoSuchVersion".to_string()),
                        key: Some(obj_id.key.clone()),
                        message: Some(err),
                        version_id: raw_version_id,
                    });
                    continue;
                }
            };

            {
                let req_info = req_info_mut(&mut envelope)?;
                req_info.bucket = Some(bucket.clone());
                req_info.object = Some(key.to_string());
                req_info.version_id = version_id.clone();
            }

            let mut denied_action = delete_object_authorize_action(version_id.as_deref());
            let mut auth_res = authorize_request(&mut envelope, denied_action).await;
            if auth_res.is_ok()
                && delete_condition
                    .as_ref()
                    .is_some_and(DeleteObjectCondition::requires_read_permission)
            {
                denied_action = Action::S3Action(S3Action::GetObjectAction);
                auth_res = authorize_request(&mut envelope, denied_action).await;
            }
            if auth_res.is_err() {
                bulk_denials.denied(denied_action);
                if !bulk_denial_logged {
                    bulk_denial_logged = true;
                    req_info_mut(&mut envelope)?.suppress_denial_log = true;
                }
                delete_results[idx].error = Some(DeleteBatchError {
                    code: Some("AccessDenied".to_string()),
                    key: Some(obj_id.key.clone()),
                    message: Some("Access Denied".to_string()),
                    version_id: version_id.clone(),
                });
                continue;
            }

            if bypass_governance {
                let auth_res =
                    authorize_request(&mut envelope, Action::S3Action(S3Action::BypassGovernanceRetentionAction)).await;
                if auth_res.is_err() {
                    bulk_denials.denied(Action::S3Action(S3Action::BypassGovernanceRetentionAction));
                    if !bulk_denial_logged {
                        bulk_denial_logged = true;
                        req_info_mut(&mut envelope)?.suppress_denial_log = true;
                    }
                    delete_results[idx].error = Some(DeleteBatchError {
                        code: Some("AccessDenied".to_string()),
                        key: Some(obj_id.key.clone()),
                        message: Some("Access Denied".to_string()),
                        version_id: version_id.clone(),
                    });
                    continue;
                }
            }

            if let Err(err) = validate_table_catalog_object_mutation(&bucket, &key).await {
                delete_results[idx].error = Some(DeleteBatchError {
                    code: Some("InvalidRequest".to_string()),
                    key: Some(obj_id.key.clone()),
                    message: Some(err.to_string()),
                    version_id: version_id.clone(),
                });
                continue;
            }

            let synthetic_version_id = delete_condition.is_none() && version_id.is_none() && is_dir_object(&key);
            let object = ObjectToDelete {
                object_name: key.into_owned(),
                version_id: version_uuid,
                delete_condition,
                synthetic_version_id,
                ..Default::default()
            };
            delete_results[idx].synthetic_version_id = synthetic_version_id;
            delete_results[idx].requested_version_id = version_uuid;

            authorized_deletes.push(AuthorizedDelete { idx, object });
        }

        bulk_denials.finish_owned(&mut envelope, RequestEnvelope::audit_view)?;

        if authorized_deletes.is_empty() {
            let output = DeleteBatchOutput {
                deleted: (!quiet.unwrap_or_default()).then(Vec::new),
                errors: Some(delete_results.into_iter().filter_map(|result| result.error).collect()),
            };
            let result = Ok(output);
            let _ = helper.complete_owned(&result, StatusCode::OK, &HeaderMap::new());
            return result;
        }
        envelope.install_bucket_generation(bucket_generation?);
        let bucket_lock_enabled = object_lock_checks_required(&bucket).await;

        let delete_config_snapshot = Arc::new(
            load_delete_config_snapshot(store.as_ref(), &bucket)
                .await
                .map_err(ApiError::from)?,
        );
        let version_cfg = delete_config_snapshot.versioning_config();
        let replicate_deletes = authorized_deletes
            .iter()
            .any(|authorized| has_active_delete_rule(&delete_config_snapshot, &authorized.object.object_name));

        struct PreparedDelete {
            idx: usize,
            object: ObjectToDelete,
            opts: ObjectOptions,
            skip_stat: bool,
        }

        // Phase 1 (serial): derive storage options from the request-scoped
        // configuration after every candidate has passed authorization.
        // DeleteObjects names each key explicitly. The force-delete header is a
        // DeleteObject/DeleteBucket extension and must not change this batch,
        // including by rejecting a non-boolean value.
        let mut batch_headers = envelope.headers().clone();
        batch_headers.remove("x-rustfs-force-delete");
        batch_headers.remove("x-minio-force-delete");
        let mut prepared_deletes: Vec<PreparedDelete> = Vec::with_capacity(authorized_deletes.len());
        for authorized in authorized_deletes {
            let AuthorizedDelete { idx, object } = authorized;

            let metadata = extract_metadata(&batch_headers);
            let opts: ObjectOptions = del_opts_with_versioning(
                &bucket,
                &object.object_name,
                object.version_id.map(|f| f.to_string()),
                &batch_headers,
                metadata,
                version_cfg,
                false,
            )
            .map_err(ApiError::from)?;

            // backlog#929 (HP-8): the accounting branch after the store delete
            // decides delete-marker vs object-delete from this exact snapshot,
            // so evaluate it here with the same inputs to keep the stat-skip
            // decision and the accounting path provably consistent.
            let accounting_creates_delete_marker = object.version_id.is_none() && opts.versioned && !opts.version_suspended;
            let skip_stat = can_skip_delete_objects_pre_stat(
                bucket_lock_enabled,
                &opts,
                accounting_creates_delete_marker,
                object.delete_condition.is_some(),
            );

            prepared_deletes.push(PreparedDelete {
                idx,
                object,
                opts,
                skip_stat,
            });
        }

        struct PreStatDelete {
            idx: usize,
            object: ObjectToDelete,
            versioned: bool,
            version_suspended: bool,
            error: Option<ApiError>,
        }

        // Phase 2 (bounded concurrency, backlog#929 / HP-8): collect the
        // metadata needed for accounting and tier cleanup. Entries are
        // independent per key, and `buffered` preserves input order. Object
        // Lock admission is enforced later in set_disk under the write lock.
        let store_ref = &store;
        let bucket_ref = bucket.as_str();
        let pre_stat_deletes: Vec<PreStatDelete> =
            futures::stream::iter(prepared_deletes.into_iter().map(|prepared| async move {
                let PreparedDelete {
                    idx,
                    mut object,
                    opts,
                    skip_stat,
                } = prepared;
                let synthetic_version_id = object.synthetic_version_id;
                let error = if skip_stat {
                    None
                } else {
                    match store_ref
                        .get_object_info_for_delete(bucket_ref, &object.object_name, &opts)
                        .await
                    {
                        Ok(_) => None,
                        Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => None,
                        Err(err) => Some(ApiError::from(err)),
                    }
                };

                if synthetic_version_id {
                    object.version_id = Some(Uuid::nil());
                }

                PreStatDelete {
                    idx,
                    object,
                    versioned: opts.versioned,
                    version_suspended: opts.version_suspended,
                    error,
                }
            }))
            .buffered(DELETE_OBJECTS_PRE_STAT_CONCURRENCY)
            .collect()
            .await;

        // Phase 3 (serial): apply outcomes in the original request order so
        // per-key success/failure reporting is unchanged.
        let mut object_to_delete = Vec::with_capacity(pre_stat_deletes.len());
        let mut object_to_delete_idx = Vec::with_capacity(pre_stat_deletes.len());
        let mut object_versioning = Vec::with_capacity(pre_stat_deletes.len());
        for admitted in pre_stat_deletes {
            if let Some(error) = admitted.error {
                let (batch_error, embedded_503) = project_delete_objects_pre_stat_error_with_503(
                    admitted.object,
                    delete_results[admitted.idx].synthetic_version_id,
                    error,
                )?;
                delete_results[admitted.idx].error = Some(batch_error);
                delete_results[admitted.idx].embedded_503 = embedded_503;
                continue;
            }
            object_to_delete_idx.push(admitted.idx);
            object_versioning.push((admitted.versioned, admitted.version_suspended));
            object_to_delete.push(admitted.object);
        }
        let cache_adapter = self.object_data_cache();
        let unique_before_mutation_names = {
            let mut invalidated_names = HashSet::with_capacity(object_to_delete.len());
            object_to_delete
                .iter()
                .filter_map(|object| {
                    invalidated_names
                        .insert(object.object_name.as_str())
                        .then_some(&object.object_name)
                })
                .collect::<Vec<_>>()
        };
        invalidate_object_data_cache_objects_before_mutation(&cache_adapter, &bucket, unique_before_mutation_names).await;

        let mut storage_delete_opts = ObjectOptions {
            versioned: version_cfg.enabled(),
            version_suspended: version_cfg.suspended(),
            delete_replication_config_snapshot: Some(Arc::clone(&delete_config_snapshot)),
            object_lock_delete: Some(StorageObjectLockDeleteOptions { bypass_governance }),
            ..Default::default()
        };
        apply_bucket_generation_guard(&envelope, &bucket, &mut storage_delete_opts)?;
        let incarnation_id = storage_delete_opts.expected_bucket_incarnation_id;
        let storage_started = std::time::Instant::now();
        let (dobjs, errs, accounting) = store
            .delete_objects_with_tier_delete_journal_and_accounting(&bucket, object_to_delete.clone(), storage_delete_opts)
            .await;
        let storage_elapsed_ms = storage_started.elapsed().as_millis();
        let storage_error_counts = delete_objects_storage_error_counts(&object_to_delete, &errs);
        let failed_object_count = storage_error_counts.values().sum::<usize>();
        if failed_object_count > 0 {
            warn!(
                event = EVENT_DELETE_OBJECTS_STORAGE_RESULT,
                component = LOG_COMPONENT_APP,
                subsystem = LOG_SUBSYSTEM_OBJECT,
                result = "failed",
                request_id = %request_context.request_id,
                attempted_object_count = object_to_delete.len(),
                failed_object_count,
                error_counts = ?storage_error_counts,
                elapsed_ms = storage_elapsed_ms,
                "Batch delete storage returned object failures"
            );
        } else {
            debug!(
                event = EVENT_DELETE_OBJECTS_STORAGE_RESULT,
                component = LOG_COMPONENT_APP,
                subsystem = LOG_SUBSYSTEM_OBJECT,
                result = "ok",
                request_id = %request_context.request_id,
                attempted_object_count = object_to_delete.len(),
                failed_object_count,
                elapsed_ms = storage_elapsed_ms,
                "Batch delete storage completed"
            );
        }

        #[cfg(test)]
        super::super::storage_api::object_usecase::helper::pause_committed_mutation_for_test(&bucket).await;
        let _manager = get_concurrency_manager();
        if !errs.is_empty() && errs.iter().all(|err| err.as_ref().is_some_and(is_err_bucket_not_found)) {
            let result = Err(rustfs_s3_types::s3_error!(NoSuchBucket, "Bucket not found"));
            let _ = helper.complete_owned(&result, StatusCode::OK, &HeaderMap::new());
            return result;
        }

        debug_assert_eq!(dobjs.len(), errs.len());
        let mut committed_actions = HashSet::with_capacity(errs.len());
        for (i, (dobj, err)) in dobjs.into_iter().zip(errs.iter()).enumerate() {
            let didx = object_to_delete_idx[i];

            match reduce_delete_objects_result_with_503(
                &object_to_delete[i],
                err.as_ref(),
                delete_results[didx].synthetic_version_id,
            ) {
                ReducedDeleteObject::Deleted => {
                    let (versioned, version_suspended) = object_versioning[i];
                    let committed_delete_marker = dobj.delete_marker;
                    let action_identity = delete_objects_action_identity(&dobj, delete_results[didx].requested_version_id);
                    delete_results[didx].delete_object = Some(dobj);
                    delete_results[didx].version_suspended = version_suspended;
                    if !committed_actions.insert(action_identity) {
                        continue;
                    }
                    delete_results[didx].emit_side_effects = true;
                    let creates_delete_marker = object_to_delete[i].version_id.is_none() && versioned && !version_suspended;
                    let delete_accounting = accounting.get(i).and_then(Option::as_ref);
                    // `requested_version_id` distinguishes marker creation
                    // (no version in the request) from marker removal by
                    // version id; an explicit null-version request maps to
                    // `Some(Uuid::nil())`, which `delete_request_targets_current`
                    // would treat as versionless and mis-record a marker
                    // removal as a marker creation (issue #6745).
                    let update = delete_memory_update(
                        creates_delete_marker,
                        committed_delete_marker,
                        delete_results[didx].requested_version_id.is_none(),
                        delete_accounting.and_then(|value| value.size),
                        delete_accounting.is_some_and(|value| value.removed_current_object),
                    );
                    apply_delete_memory_update(&bucket, update).await;
                }
                ReducedDeleteObject::Failed { error, embedded_503 } => {
                    delete_results[didx].error = Some(error);
                    delete_results[didx].embedded_503 = embedded_503;
                }
            }
        }

        let deleted = (!quiet.unwrap_or_default()).then(|| {
            delete_results
                .iter()
                .enumerate()
                .filter_map(|(idx, result)| result.delete_object.as_ref().map(|object| (idx, result, object)))
                .map(|(idx, result, object)| DeleteBatchSuccess {
                    delete_marker: { if object.delete_marker { Some(true) } else { None } },
                    delete_marker_version_id: delete_marker_response_version_id(
                        object.delete_marker_version_id,
                        object.delete_marker && result.version_suspended && result.requested_version_id.is_none(),
                        result.synthetic_version_id,
                    ),
                    key: Some(objects[idx].key.clone()),
                    version_id: delete_entry_response_version_id(
                        object.version_id,
                        object.delete_marker,
                        result.requested_version_id,
                        result.synthetic_version_id,
                    ),
                })
                .collect()
        });
        let mut invalidated_names = HashSet::new();
        for result in &delete_results {
            if let Some(deleted) = &result.delete_object
                && invalidated_names.insert(deleted.object_name.as_str())
            {
                let _ = invalidate_object_data_cache_after_delete_success(&cache_adapter, &bucket, &deleted.object_name).await;
            }
        }

        let embedded_503_metrics = delete_results.iter().map(|result| result.embedded_503).collect::<Vec<_>>();
        let errors = delete_results
            .iter()
            .enumerate()
            .filter_map(|(idx, result)| {
                let mut error = result.error.clone()?;
                error.key = Some(objects[idx].key.clone());
                Some(error)
            })
            .collect::<Vec<_>>();
        let output = DeleteBatchOutput {
            deleted,
            errors: Some(errors),
        };
        let helper = if helper.wants_audit_object_info() {
            let audit_objects =
                successful_delete_audit_objects(&objects, delete_results.iter().map(|result| result.delete_object.is_some()));
            helper.audit_objects(audit_objects)
        } else {
            helper
        };

        let replication_deletes = if replicate_deletes {
            delete_results
                .iter()
                .filter(|result| result.emit_side_effects)
                .filter_map(|result| result.delete_object.as_ref())
                .filter(|dobj| deleted_object_has_pending_replication_delete(dobj))
                .cloned()
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        if !replication_deletes.is_empty() {
            let bucket_for_replication = bucket.clone();
            let replication_task = tokio::spawn(async move {
                let _activity_guard = DeleteTailActivityGuard::new(DeleteTailStage::Replication);
                schedule_replication_deletes(
                    replication_deletes,
                    bucket_for_replication,
                    REPLICATE_INCOMING_DELETE.to_string(),
                    incarnation_id,
                )
                .await;
            });
            // The spawned task owns every locally committed delete. Dropping the
            // join handle on request cancellation therefore cannot lose the tail.
            let _ = replication_task.await;
        }

        let notify = current_notify_interface_for_context(self.context.as_deref());
        let req_params = rustfs_targets::extract_params_header(envelope.headers());
        let req_host = get_request_host(envelope.headers());
        let req_user_agent = get_request_user_agent(envelope.headers());
        let resp_elements = build_owned_event_resp_elements(&HeaderMap::new(), &request_context.request_id);
        let deleted_any = delete_results.iter().any(|result| result.delete_object.is_some());
        let delete_producers = delete_results
            .iter()
            .filter(|result| result.emit_side_effects)
            .filter_map(|result| {
                result.delete_object.as_ref().map(|deleted_object| {
                    if deleted_object.delete_marker && result.requested_version_id.is_none() {
                        rustfs_scanner::SegmentInvalidationProducerIdentity::DeleteMarker
                    } else {
                        rustfs_scanner::SegmentInvalidationProducerIdentity::DeleteObject
                    }
                })
            })
            .collect::<Vec<_>>();
        let notify_bucket = bucket.clone();
        spawn_background_with_context(Some(request_context), async move {
            let _activity_guard = DeleteTailActivityGuard::new(DeleteTailStage::Notify);
            for res in delete_results {
                if !res.emit_side_effects {
                    continue;
                }
                if let Some(dobj) = res.delete_object {
                    // `DeleteMarkerCreated` is a creation event; a delete
                    // marker removed by an explicit version id is a plain
                    // versioned delete (issue #6745).
                    let creates_delete_marker = dobj.delete_marker && res.requested_version_id.is_none();
                    let event_name = delete_event_name_for_marker(creates_delete_marker);
                    let version_id = if creates_delete_marker {
                        delete_marker_response_version_id(
                            dobj.delete_marker_version_id,
                            res.version_suspended,
                            res.synthetic_version_id,
                        )
                    } else {
                        delete_entry_response_version_id(
                            dobj.version_id,
                            dobj.delete_marker,
                            res.requested_version_id,
                            res.synthetic_version_id,
                        )
                    };
                    let event_args = EventArgsBuilder::new(
                        event_name,
                        notify_bucket.clone(),
                        rustfs_notify::NotifyObjectInfo {
                            name: dobj.object_name,
                            bucket: notify_bucket.clone(),
                            ..Default::default()
                        },
                    )
                    .bucket_incarnation_id(incarnation_id)
                    .version_id(version_id.unwrap_or_default())
                    .req_params(req_params.clone())
                    .resp_elements(resp_elements.clone())
                    .host(req_host.clone())
                    .user_agent(req_user_agent.clone())
                    .build();

                    #[cfg(test)]
                    super::super::storage_api::object_usecase::helper::capture_mutation_event_for_test(&event_args);
                    notify.notify(event_args).await;
                }
            }
        });

        emit_delete_objects_embedded_503_metrics(embedded_503_metrics);
        let result = Ok(output);
        let _ = helper.complete_owned(&result, StatusCode::OK, &HeaderMap::new());
        if deleted_any {
            rustfs_scanner::record_dirty_usage_bucket_from_producers(&bucket, delete_producers);
        }
        // Record write operation for capacity management (inline to avoid per-request tokio::spawn overhead)
        if deleted_any {
            let manager = get_capacity_manager();
            manager.record_write_operation().await;
        }
        result
    }

    /// The access phase has installed `ReqInfo` and the pending bucket-generation guard; this
    /// adds `ReplicateDelete` for a replica delete, repeats `ForceDeleteObject` for a non-owner,
    /// and authorizes every descendant of a recursive force delete.
    #[instrument(level = "info", skip(self, envelope, input))]
    pub async fn execute_delete_object(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::DeleteObjectInput,
    ) -> rustfs_s3_types::S3Result<gateway_dto::DeleteObjectOutput> {
        self.execute_delete_object_fields(
            envelope,
            input.bucket.as_str().to_owned(),
            input.key.as_str().to_owned(),
            input.version_id,
        )
        .await
    }

    pub(crate) async fn execute_delete_object_fields(
        &self,
        envelope: RequestEnvelope,
        bucket: String,
        key: String,
        version_id: Option<String>,
    ) -> rustfs_s3_types::S3Result<gateway_dto::DeleteObjectOutput> {
        let owner = self.clone();
        run_owned_mutation(async move { Box::pin(owner.execute_delete_object_owned(envelope, bucket, key, version_id)).await })
            .await
    }

    async fn execute_delete_object_owned(
        &self,
        mut envelope: RequestEnvelope,
        bucket: String,
        key: String,
        version_id: Option<String>,
    ) -> rustfs_s3_types::S3Result<gateway_dto::DeleteObjectOutput> {
        if let Some(context) = &self.context {
            let _ = context.object_store();
        }

        let mut helper =
            OperationHelper::from_view(&envelope.audit_view(), EventName::ObjectRemovedDelete, S3Operation::DeleteObject);
        // Validate object key
        validate_object_key(&key, "DELETE")?;
        reject_veeam_sosapi_mutation(|| self.object_store(), &bucket, &key).await?;

        let replica = envelope
            .headers()
            .get(AMZ_BUCKET_REPLICATION_STATUS)
            .map(|v| v.to_str().unwrap_or_default() == ReplicationStatusType::Replica.as_str())
            .unwrap_or_default();
        let force_header = match rustfs_utils::http::force_delete_header(envelope.headers()) {
            Ok(value) => value.unwrap_or(false),
            Err(_) => return Err(rustfs_s3_types::s3_error!(InvalidRequest, "Invalid force-delete header value")),
        };

        if replica {
            authorize_request(&mut envelope, Action::S3Action(S3Action::ReplicateDeleteAction)).await?;
        }

        let authenticated = envelope.req_info().is_some_and(|info| info.is_owner || info.cred.is_some());
        if !recursive_force_delete_has_authenticated_caller(envelope.headers(), authenticated, replica) {
            return Err(rustfs_s3_types::s3_error!(
                AccessDenied,
                "Recursive force-delete requires an authenticated caller"
            ));
        }
        // The access layer checks the same action. Repeat it here so a direct
        // usecase call cannot skip the dedicated permission. Root bypasses IAM.
        // A caller-supplied REPLICA header does not.
        if force_header && !envelope.req_info().is_some_and(|info| info.is_owner) {
            authorize_request(&mut envelope, Action::S3Action(S3Action::ForceDeleteObjectAction)).await?;
        }
        validate_table_catalog_object_mutation(&bucket, &key).await?;

        // Establish bucket existence before any bucket-metadata work (matches
        // PUT/GET): nonexistent buckets fail here instead of paying the
        // versioning lookups in del_opts/get_opts first. Resolve the store
        // through the request-bound server context (backlog#1052 S6), not the
        // process-global handle.
        let Some(store) = self.object_store() else {
            return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
        };
        validate_bucket_exists(&store, &bucket).await?;

        // Lock order is bucket lifecycle, then object/commit locks in storage.
        // Keep this guard alive through the physical delete: a preflight without
        // writer exclusion could authorize one subtree and delete a newer one.
        // The delete takes ownership of it and releases it only when it has
        // finished, even if this request is dropped first.
        let recursive_delete_guard = if force_header {
            Some(
                store
                    .lock_bucket_for_recursive_delete(&bucket)
                    .await
                    .map_err(ApiError::from)?,
            )
        } else {
            None
        };

        let metadata = extract_metadata(envelope.headers());
        // Clone version_id before it's moved
        let version_id_clone = version_id.clone();
        let synthetic_version_id = version_id_clone.is_none() && is_dir_object(&key);

        let delete_config_snapshot = Arc::new(
            load_delete_config_snapshot(store.as_ref(), &bucket)
                .await
                .map_err(ApiError::from)?,
        );
        #[cfg(test)]
        wait_for_delete_snapshot_test_hook(&bucket).await;
        let version_cfg = delete_config_snapshot.versioning_config();
        let mut opts: ObjectOptions =
            del_opts_with_versioning(&bucket, &key, version_id, envelope.headers(), metadata, version_cfg, replica)
                .map_err(ApiError::from)?;
        opts.delete_replication_config_snapshot = Some(Arc::clone(&delete_config_snapshot));
        let bypass_governance = delete_may_bypass_governance(&mut envelope, &opts).await?;
        opts.object_lock_delete = Some(StorageObjectLockDeleteOptions { bypass_governance });
        apply_bucket_generation_guard(&envelope, &bucket, &mut opts)?;
        let force_delete = opts.delete_prefix;

        if let Some(guard) = &recursive_delete_guard {
            opts.add_bucket_lifecycle_lock_guard(guard);
            // Exclusions on the parent directory must not hide descendant null
            // versions: this operation permanently removes each planned version.
            let targets = authorize_recursive_delete(
                &mut envelope,
                &store,
                &bucket,
                &key,
                version_cfg.enabled() || version_cfg.suspended(),
                replica,
            )
            .await?;
            opts.recursive_delete_targets = Some(targets.into());
        }

        // let mut vid = opts.version_id.clone();

        if replica {
            opts.set_replica_status(ReplicationStatusType::Replica);

            // if opts.version_purge_status().is_empty() {
            //     vid = None;
            // }
        }

        let expected_current_version_id = expected_current_version_id(envelope.headers())?;
        if expected_current_version_id.is_some() && (force_delete || !opts.versioned) {
            return Err(rustfs_s3_types::s3_error!(
                InvalidRequest,
                "Expected current version precondition requires a version-specific delete in a versioned bucket"
            ));
        }
        validate_undo_delete_version(expected_current_version_id.as_deref(), opts.version_id.as_deref())?;
        opts.expected_current_version_id = expected_current_version_id.clone();

        let replicate_force_delete = force_delete
            && opts
                .recursive_delete_targets
                .as_ref()
                .is_some_and(|targets| !targets.is_empty())
            && !replica
            && has_active_delete_rule(&delete_config_snapshot, &key);
        let mut force_delete_intent = None;

        // A version purge needs the original marker identity for replication.
        let need_eager_pre_stat = opts.http_preconditions.is_some() || opts.version_id.is_some();
        let existing_object_info = if need_eager_pre_stat {
            match Box::pin(store.get_object_info_for_delete(&bucket, &key, &opts)).await {
                Ok(obj_info) => Some(obj_info),
                Err(err) => {
                    // If object not found, allow deletion to proceed (will return 204 No Content)
                    if !is_err_object_not_found(&err) && !is_err_version_not_found(&err) {
                        return Err(ApiError::from(err).into());
                    }
                    None
                }
            }
        } else {
            None
        };
        #[cfg(test)]
        wait_for_delete_source_test_hook(&bucket).await;

        let cache_adapter = self.object_data_cache();
        // A force (delete_prefix) delete removes every object under `key` as a
        // prefix, so invalidating only the exact key would strand every cached
        // body beneath it. Use the prefix primitive in that branch (ODC-27).
        if force_delete {
            let _ = invalidate_object_data_cache_prefix_before_mutation(&cache_adapter, &bucket, &key).await;
        } else {
            let _ = invalidate_object_data_cache_before_mutation(&cache_adapter, &bucket, &key).await;
        }

        if replicate_force_delete
            && let Some((target_arns, generation)) = force_delete_target_set(&delete_config_snapshot, &key)
            && !target_arns.is_empty()
        {
            let operation_id =
                persist_force_delete_intent(store.clone(), bucket.clone(), key.clone(), target_arns.clone(), generation)
                    .await
                    .map_err(ApiError::from)?;
            force_delete_intent = Some((operation_id, target_arns, generation));
        }

        let obj_info = {
            match store
                .delete_object_with_tier_delete_journal_and_guards(&bucket, &key, opts.clone(), recursive_delete_guard)
                .await
            {
                Ok(obj) => obj,
                Err(err) => {
                    if let Some((operation_id, _, _)) = force_delete_intent.as_ref()
                        && let Err(cleanup_error) =
                            crate::storage::storage_api::complete_force_delete_intent(store.clone(), *operation_id).await
                    {
                        warn!(
                            bucket = %bucket,
                            object = %key,
                            operation_id = %operation_id,
                            error = %cleanup_error,
                            "failed to remove uncommitted force-delete intent after local delete failure"
                        );
                    }
                    if is_err_bucket_not_found(&err) {
                        return Err(rustfs_s3_types::s3_error!(NoSuchBucket, "Bucket not found"));
                    }

                    if is_err_object_not_found(&err) || is_err_version_not_found(&err) {
                        let (result, _helper) = complete_delete_noop(helper, bucket, key, version_id_clone);
                        return result;
                    }

                    if matches!(&err, StorageError::PrefixAccessDenied(_, _)) {
                        let existing_object_info = match existing_object_info {
                            Some(info) => Some(info),
                            None => Box::pin(store.get_object_info_for_delete(&bucket, &key, &opts)).await.ok(),
                        };
                        if let Some(existing_object_info) = existing_object_info.as_ref()
                            && let Some(reason) =
                                check_object_lock_for_deletion(&bucket, existing_object_info, bypass_governance).await
                        {
                            return Err(rustfs_s3_types::S3Error::with_message(
                                rustfs_s3_types::S3ErrorCode::AccessDenied,
                                reason.error_message(),
                            ));
                        }
                    }

                    return Err(ApiError::from(err).into());
                }
            }
        };

        #[cfg(test)]
        super::super::storage_api::object_usecase::helper::pause_committed_mutation_for_test(&bucket).await;
        if force_delete {
            let _ = invalidate_object_data_cache_prefix_after_delete(&cache_adapter, &bucket, &key).await;
        } else {
            let _ = invalidate_object_data_cache_after_delete_success(&cache_adapter, &bucket, &key).await;
        }

        // Fast in-memory update for immediate quota and admin usage consistency.
        // Prefix/force deletes and synthetic directory entries do not carry one
        // committed object identity; leave their cache delta to reconciliation.
        let update = if force_delete || obj_info.name.is_empty() || synthetic_version_id {
            None
        } else {
            // The storage commit returns this object's metadata while its
            // generation lock is held. Never fall back to a pre-delete stat:
            // an overwrite can commit between that stat and this delete.
            delete_memory_update(
                delete_creates_delete_marker(&opts),
                obj_info.delete_marker,
                opts.version_id.is_none(),
                quota_object_size(&obj_info).ok(),
                delete_removes_current_object(&opts),
            )
        };
        apply_delete_memory_update(&bucket, update).await;

        if obj_info.name.is_empty() {
            if let Some((operation_id, target_arns, generation)) = force_delete_intent {
                if let Err(error) = commit_force_delete_intent(store.clone(), operation_id).await {
                    warn!(
                        bucket = %bucket,
                        object = %key,
                        operation_id = %operation_id,
                        error = %error,
                        "failed to mark force-delete intent committed after local delete"
                    );
                }
                let generation = i64::try_from(generation.unix_timestamp_nanos()).unwrap_or(i64::MAX);
                schedule_replication_delete(
                    StorageDeletedObject {
                        object_name: key.clone(),
                        force_delete: true,
                        force_delete_id: Some(operation_id),
                        force_delete_target_arns: target_arns,
                        force_delete_generation: Some(generation),
                        ..Default::default()
                    },
                    bucket.clone(),
                    REPLICATE_INCOMING_DELETE.to_string(),
                    opts.expected_bucket_incarnation_id,
                )
                .await;
            } else if replicate_force_delete {
                let mut delete_object = StorageDeletedObject {
                    object_name: key.clone(),
                    force_delete: true,
                    ..Default::default()
                };
                if let Some(replication_state) = delete_replication_state_from_config(
                    delete_config_snapshot
                        .replication_config()
                        .unwrap_or_else(|| unreachable!("force-delete requires a replication config")),
                    &ObjectInfo {
                        bucket: bucket.clone(),
                        name: key.clone(),
                        ..Default::default()
                    },
                    None,
                    false,
                ) {
                    set_deleted_object_replication_state(&mut delete_object, &replication_state);
                }
                schedule_replication_delete(
                    delete_object,
                    bucket.clone(),
                    REPLICATE_INCOMING_DELETE.to_string(),
                    opts.expected_bucket_incarnation_id,
                )
                .await;
            }
            // Prefix/force-delete returns empty ObjectInfo; still emit bucket notification so webhooks match S3 DELETE.
            helper = helper
                .event_name(delete_event_name_for_marker(false))
                .object(ObjectInfo {
                    name: key.clone(),
                    bucket: bucket.clone(),
                    ..Default::default()
                })
                .version_id(String::new());
            let result = Ok(gateway_dto::DeleteObjectOutput::default());
            // Match non-empty delete path: capacity manager write-op telemetry.
            let manager = get_capacity_manager();
            manager.record_write_operation().await;
            let _ = helper.complete_owned(&result, StatusCode::NO_CONTENT, &HeaderMap::new());
            rustfs_scanner::record_dirty_usage_bucket_from_producer(
                &bucket,
                rustfs_scanner::SegmentInvalidationProducerIdentity::DeleteObject,
            );
            return result;
        }

        let deleted_replication_info = existing_object_info
            .as_ref()
            .filter(|_| should_use_existing_delete_replication_info(&opts, opts.version_id.is_some()));
        let _delete_tail_guard = DeleteTailActivityGuard::new(DeleteTailStage::Tail);
        let deleted_object_source = deleted_replication_info.unwrap_or(&obj_info);
        let replication_state_source = &obj_info;
        let deleted_delete_marker_version = deleted_replication_info.is_some_and(|info| info.delete_marker);

        let delete_replication_version_id = delete_replication_version_id(deleted_object_source, deleted_delete_marker_version);
        let replica_fanout_state = if opts.replication_request && replica {
            Some(
                replica_delete_fanout_state(
                    &delete_config_snapshot,
                    &bucket,
                    replication_state_source,
                    delete_replication_version_id,
                )
                .await,
            )
        } else {
            None
        };
        let schedule_delete_replication = if let Some(fanout_state) = &replica_fanout_state {
            fanout_state.is_some()
        } else {
            should_schedule_delete_replication(
                &opts,
                replication_state_source,
                deleted_delete_marker_version,
                opts.version_id.is_some(),
            )
        };

        if schedule_delete_replication {
            let _activity_guard = DeleteTailActivityGuard::new(DeleteTailStage::Replication);
            let mut deleted_object = StorageDeletedObject {
                delete_marker: deleted_object_source.delete_marker && !deleted_delete_marker_version,
                delete_marker_version_id: if deleted_object_source.delete_marker {
                    deleted_object_source.version_id
                } else {
                    None
                },
                object_name: key.clone(),
                version_id: if deleted_object_source.delete_marker {
                    None
                } else {
                    deleted_object_source.version_id
                },
                delete_marker_mtime: deleted_object_source.mod_time,
                replication_state: None,
                ..Default::default()
            };
            if let Some(Some(fanout_state)) = &replica_fanout_state {
                set_deleted_object_replication_state(&mut deleted_object, fanout_state);
            } else {
                set_deleted_object_replication_state(&mut deleted_object, &replication_state_source.replication_state());
                enrich_delete_replication_state_if_needed(&delete_config_snapshot, &mut deleted_object, replication_state_source);
            }
            schedule_replication_delete(
                deleted_object,
                bucket.clone(),
                REPLICATE_INCOMING_DELETE.to_string(),
                opts.expected_bucket_incarnation_id,
            )
            .await;
        }

        let delete_marker = obj_info.delete_marker;
        let version_id = obj_info.version_id;
        let response_version_id = delete_response_version_id(version_id, synthetic_version_id);

        // `DeleteMarkerCreated` is a creation event; a delete marker removed
        // by an explicit version id is a plain versioned delete (issue #6745).
        let event_name = delete_event_name_for_marker(delete_marker && version_id_clone.is_none());

        helper = helper.event_name(event_name);
        if helper.wants_object_info() {
            helper = helper
                .object(ObjectInfo {
                    version_id: version_id.filter(|_| !synthetic_version_id),
                    ..obj_info
                })
                .version_id(response_version_id.clone().unwrap_or_default());
        }

        let output = gateway_dto::DeleteObjectOutput {
            delete_marker: Some(delete_marker),
            version_id: response_version_id,
            ..Default::default()
        };

        let result = Ok(output);
        // Record write operation for capacity management (inline to avoid per-request tokio::spawn overhead)
        let manager = get_capacity_manager();
        manager.record_write_operation().await;
        // Preserve the existing audit status for this path.
        let _ = helper.complete_owned(&result, StatusCode::OK, &HeaderMap::new());
        let producer = if delete_marker && version_id_clone.is_none() {
            rustfs_scanner::SegmentInvalidationProducerIdentity::DeleteMarker
        } else {
            rustfs_scanner::SegmentInvalidationProducerIdentity::DeleteObject
        };
        rustfs_scanner::record_dirty_usage_object_from_producer(&bucket, &key, producer);
        result
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn recursive_delete_null_versions_require_version_permission_under_excluded_parents() {
        crate::app::gating_test_env::run_large_stack_test("recursive-delete-null-permissions", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use rustfs_gateway_types::persistence::PersistedVersioningConfiguration;
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let slot = crate::app::runtime_sources::ServerContextSlot::new();
            assert!(slot.install(Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()))));
            let bucket = format!("recursive-null-{}", Uuid::new_v4());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            store
                .put_object(
                    &bucket,
                    "team/null",
                    &mut PutObjReader::from_vec(b"null version".to_vec()),
                    &ObjectOptions::default(),
                )
                .await
                .expect("seed a stored null version");
            store
                .update_bucket_metadata_config(
                    &bucket,
                    crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG,
                    serde_json::to_vec(&serde_json::json!({"Version":"2012-10-17","Statement":[
                        {"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:DeleteObject","Resource":format!("arn:aws:s3:::{bucket}/*")},
                        {"Effect":"Deny","Principal":{"AWS":"*"},"Action":"s3:DeleteObjectVersion","Resource":format!("arn:aws:s3:::{bucket}/*")}
                    ]})).expect("encode policy"),
                )
                .await
                .expect("install null version deletion deny");
            for status in [None, Some("Enabled"), Some("Suspended")] {
                let version_cfg = PersistedVersioningConfiguration {
                    status: status.map(str::to_owned),
                    exclude_folders: Some(true),
                    excluded_prefixes: Some(vec![Some("team/".to_owned())]),
                    ..Default::default()
                };
                assert!(!crate::storage::storage_api::ecstore_bucket::versioning::VersioningApi::prefix_enabled(
                    &version_cfg,
                    "team/"
                ));
                let mut extensions = http::Extensions::new();
                extensions.insert(slot.clone());
                extensions.insert(crate::storage::req_info::ReqInfo {
                    bucket: Some(bucket.clone()),
                    object: Some("team/".to_owned()),
                    ..Default::default()
                });
                let mut envelope = delete_envelope(Method::DELETE, http::Uri::from_static("/"), extensions);
                let result = authorize_recursive_delete(
                    &mut envelope,
                    &store,
                    &bucket,
                    "team/",
                    version_cfg.enabled() || version_cfg.suspended(),
                    false,
                )
                .await;
                if status.is_some() {
                    assert_eq!(
                        result
                            .expect_err("stored null versions require version deletion authority")
                            .code(),
                        &rustfs_s3_types::S3ErrorCode::AccessDenied
                    );
                } else {
                    assert_eq!(
                        result.expect("unversioned DeleteObject remains allowed"),
                        vec![("team/null".to_owned(), Uuid::nil())]
                    );
                }
                assert_eq!(req_info_ref(&envelope).expect("request info restored").object.as_deref(), Some("team/"));
            }
        });
    }

    #[test]
    fn recursive_replica_delete_checks_each_descendant_delete_permission() {
        crate::app::gating_test_env::run_large_stack_test("recursive-replica-permissions", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let slot = crate::app::runtime_sources::ServerContextSlot::new();
            assert!(slot.install(Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()))));
            let mut unrestored = Vec::new();
            let mut unexpected = Vec::new();
            for versioned in [false, true] {
                let bucket = format!("recursive-replica-{}", Uuid::new_v4());
                store
                    .make_bucket(
                        &bucket,
                        &MakeBucketOptions {
                            versioning_enabled: versioned,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("create bucket");
                for key in ["team/public", "team/secret"] {
                    for _ in 0..2 {
                        store
                            .put_object(
                                &bucket,
                                key,
                                &mut PutObjReader::from_vec(b"protected payload".to_vec()),
                                &ObjectOptions {
                                    versioned,
                                    ..Default::default()
                                },
                            )
                            .await
                            .expect("seed descendant");
                    }
                }
                let before = store
                    .clone()
                    .list_object_versions(&bucket, "team/", None, None, None, 1000)
                    .await
                    .expect("list fixture")
                    .objects
                    .len();
                for (grant_delete, deny_delete, denied_action) in [
                    (false, false, None),
                    (true, true, None),
                    (true, false, None),
                    (true, false, Some("s3:ReplicateDelete")),
                    (true, false, Some("s3:BypassGovernanceRetention")),
                ] {
                    let mut statements = vec![
                        serde_json::json!({"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:ReplicateDelete","s3:BypassGovernanceRetention"],"Resource":format!("arn:aws:s3:::{bucket}/*")}),
                    ];
                    if let Some(action) = denied_action {
                        statements.push(serde_json::json!({"Effect":"Deny","Principal":{"AWS":"*"},"Action":action,"Resource":format!("arn:aws:s3:::{bucket}/team/secret")}));
                    }
                    if grant_delete {
                        statements.push(serde_json::json!({"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":format!("arn:aws:s3:::{bucket}/*")}));
                    }
                    if deny_delete {
                        statements.push(serde_json::json!({"Effect":"Deny","Principal":{"AWS":"*"},"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":format!("arn:aws:s3:::{bucket}/team/secret")}));
                    }
                    store
                        .update_bucket_metadata_config(
                            &bucket,
                            crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG,
                            serde_json::to_vec(&serde_json::json!({"Version":"2012-10-17","Statement":statements})).unwrap(),
                        )
                        .await
                        .expect("publish policy");
                    for (replica, bypass) in [(false, false), (true, false), (false, true), (true, true)] {
                        let mut extensions = http::Extensions::new();
                        extensions.insert(slot.clone());
                        extensions.insert(crate::storage::req_info::ReqInfo {
                            bucket: Some(bucket.clone()),
                            object: Some("team/".to_owned()),
                            ..Default::default()
                        });
                        let mut envelope = delete_envelope(Method::DELETE, http::Uri::from_static("/"), extensions);
                        if bypass {
                            envelope
                                .headers_mut()
                                .insert("x-amz-bypass-governance-retention", HeaderValue::from_static("true"));
                        }
                        let result =
                            authorize_recursive_delete(&mut envelope, &store, &bucket, "team/", versioned, replica).await;
                        let allowed = grant_delete
                            && !deny_delete
                            && !(replica && denied_action == Some("s3:ReplicateDelete"))
                            && !(bypass && denied_action == Some("s3:BypassGovernanceRetention"));
                        let observed = result.map_err(|error| error.code().clone());
                        let matched = match &observed {
                            Ok(_) => allowed,
                            Err(code) => !allowed && code == &rustfs_s3_types::S3ErrorCode::AccessDenied,
                        };
                        if !matched {
                            unexpected.push((versioned, grant_delete, deny_delete, denied_action, replica, bypass, observed));
                        }
                        let info = req_info_ref(&envelope).unwrap();
                        if (info.object.as_deref(), info.version_id.as_deref()) != (Some("team/"), None) {
                            unrestored.push((versioned, grant_delete, deny_delete, denied_action, replica, bypass));
                        }
                        assert_eq!(
                            store
                                .clone()
                                .list_object_versions(&bucket, "team/", None, None, None, 1000)
                                .await
                                .expect("versions survive preflight")
                                .objects
                                .len(),
                            before
                        );
                    }
                }
            }
            assert!(unrestored.is_empty(), "authorization context was not restored: {unrestored:?}");
            assert!(unexpected.is_empty(), "unexpected descendant authorization results: {unexpected:?}");
        });
    }

    use super::*;
    use crate::app::test_seams::{
        get_envelope, get_object_gateway, get_object_input, head_envelope, head_object_gateway, head_object_input, read_get_body,
    };
    use http::{HeaderMap, HeaderValue, Method};
    use rustfs_gateway_types::dto::Status;
    use rustfs_gateway_types::persistence::{
        PersistedOptionalReplicationStatus, PersistedReplicationConfiguration, PersistedReplicationDestination,
        PersistedReplicationRule, PersistedReplicationStatus, PersistedSourceSelectionCriteria,
    };
    use std::sync::Arc;

    #[test]
    #[serial_test::serial]
    fn delete_marker_notifications_preserve_committed_version_identity() {
        crate::app::gating_test_env::run_large_stack_test("delete-marker-notifications", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
            let usecase = DefaultObjectUsecase::with_context(Some(context));
            let system = rustfs_notify::ensure_live_events();
            let mut events = system.subscribe_live_events();

            for status in [Some("Enabled"), Some("Suspended"), None] {
                for (batch_quiet, directory) in [(None, false), (Some(false), false), (Some(true), false), (None, true)] {
                    if directory && status.is_some() {
                        continue;
                    }
                    let bucket = format!("delete-event-{}", Uuid::new_v4());
                    store
                        .make_bucket(
                            &bucket,
                            &MakeBucketOptions {
                                versioning_enabled: status.is_some(),
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("create notification fixture bucket");
                    let keys: &[&str] = if directory {
                        &["directory/"]
                    } else if batch_quiet.is_some() {
                        &["first", "second"]
                    } else {
                        &["single"]
                    };
                    for key in keys {
                        store
                            .put_object(
                                &bucket,
                                key,
                                &mut PutObjReader::from_vec(b"historical payload".to_vec()),
                                &ObjectOptions {
                                    versioned: status.is_some(),
                                    ..Default::default()
                                },
                            )
                            .await
                            .expect("write notification fixture object");
                    }
                    if status == Some("Suspended") {
                        store
                            .update_bucket_metadata_config(
                                &bucket,
                                crate::app::storage_api::test::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                                b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
                            )
                            .await
                            .expect("suspend fixture versioning");
                    }
                    let metadata = store.get_bucket_metadata(&bucket).await.expect("fixture metadata");
                    crate::app::storage_api::test::set_bucket_metadata(bucket.clone(), (*metadata).clone())
                        .await
                        .expect("publish fixture metadata");

                    let mut versions = vec![None; keys.len()];
                    // First create markers (or delete unversioned data), then remove
                    // the exact markers. Removing a marker is not marker creation.
                    for remove_marker in [false, true] {
                        if remove_marker && status.is_none() {
                            break;
                        }
                        let mut response_versions = vec![None; keys.len()];
                        if let Some(quiet) = batch_quiet {
                            let input = DeleteBatchInput {
                                bucket: bucket.clone(),
                                objects: keys
                                    .iter()
                                    .zip(&versions)
                                    .map(|(key, version_id)| DeleteBatchEntry {
                                        key: (*key).to_owned(),
                                        version_id: version_id.clone(),
                                        ..Default::default()
                                    })
                                    .collect(),
                                quiet: Some(quiet),
                            };
                            let mut envelope = method_only_delete_envelope(Method::POST);
                            envelope.install_req_info(crate::storage::req_info::ReqInfo {
                                bucket: Some(bucket.clone()),
                                cred: Some(rustfs_credentials::Credentials::default()),
                                is_owner: true,
                                ..Default::default()
                            });
                            let output = Box::pin(usecase.execute_delete_objects(envelope, input))
                                .await
                                .expect("batch delete");
                            assert!(output.errors.as_ref().is_none_or(Vec::is_empty), "{:?}", output.errors);
                            if quiet {
                                assert!(output.deleted.is_none(), "quiet mode must still emit notifications");
                            } else {
                                let deleted = output.deleted.expect("verbose deleted entries");
                                assert_eq!(deleted.len(), keys.len());
                                for (idx, entry) in deleted.into_iter().enumerate() {
                                    assert_eq!(entry.key.as_deref(), Some(keys[idx]));
                                    response_versions[idx] = if remove_marker {
                                        entry.version_id
                                    } else {
                                        assert!(entry.version_id.is_none(), "marker creation uses DeleteMarkerVersionId");
                                        entry.delete_marker_version_id
                                    };
                                }
                            }
                        } else {
                            let mut envelope = method_only_delete_envelope(Method::DELETE);
                            envelope.install_req_info(crate::storage::req_info::ReqInfo {
                                bucket: Some(bucket.clone()),
                                object: Some(keys[0].to_string()),
                                cred: Some(rustfs_credentials::Credentials::default()),
                                is_owner: true,
                                ..Default::default()
                            });
                            let output = Box::pin(usecase.execute_delete_object_fields(
                                envelope,
                                bucket.clone(),
                                keys[0].to_owned(),
                                versions[0].clone(),
                            ))
                            .await
                            .expect("single delete");
                            assert_eq!(output.delete_marker, Some(status.is_some()));
                            response_versions[0] = output.version_id;
                        }
                        if !remove_marker && status.is_some() {
                            let listed = store
                                .clone()
                                .list_object_versions(&bucket, "", None, None, None, 1000)
                                .await
                                .expect("list committed marker identities");
                            for (idx, key) in keys.iter().enumerate() {
                                let marker = listed
                                    .objects
                                    .iter()
                                    .find(|obj| obj.name == *key && obj.delete_marker)
                                    .expect("committed delete marker");
                                versions[idx] = delete_response_version_id(marker.version_id, false);
                                assert!(versions[idx].is_some());
                                assert_eq!(versions[idx].as_deref() == Some("null"), status == Some("Suspended"));
                            }
                        }
                        if batch_quiet != Some(true) {
                            assert_eq!(response_versions, versions, "S3 response must identify the committed version");
                        }
                        let expected_name = if status.is_some() && !remove_marker {
                            EventName::ObjectRemovedDeleteMarkerCreated
                        } else {
                            EventName::ObjectRemovedDelete
                        };
                        let encoded_keys = keys
                            .iter()
                            .map(|key| url::form_urlencoded::byte_serialize(key.as_bytes()).collect::<String>())
                            .collect::<Vec<_>>();
                        let mut remaining = keys.to_vec();
                        tokio::time::timeout(std::time::Duration::from_secs(10), async {
                            while !remaining.is_empty() {
                                let event = events.recv().await.expect("live notification stream");
                                if event.s3.bucket.name != bucket {
                                    continue;
                                }
                                let idx = encoded_keys
                                    .iter()
                                    .position(|key| *key == event.s3.object.key)
                                    .expect("deleted key");
                                assert_eq!(event.event_name, expected_name);
                                assert_eq!(event.s3.object.version_id, versions[idx], "status={status:?}, batch={batch_quiet:?}");
                                let json = serde_json::to_value(&*event).expect("serialize notification");
                                assert_eq!(
                                    json.pointer("/s3/object/versionId").and_then(serde_json::Value::as_str),
                                    versions[idx].as_deref()
                                );
                                assert!(json.pointer("/s3/object/size").is_none());
                                assert!(json.pointer("/s3/object/eTag").is_none());
                                assert!(json.pointer("/s3/object/userMetadata").is_none());
                                let pos = remaining.iter().position(|key| *key == keys[idx]).expect("one event per key");
                                remaining.swap_remove(pos);
                            }
                        })
                        .await
                        .expect("delete notifications must arrive");
                    }
                }
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn repeated_versioned_delete_returns_204_with_legacy_residue() {
        crate::app::gating_test_env::run_large_stack_test("repeated-versioned-delete-http", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use http_body_util::BodyExt;

            let (paths, store) = crate::app::gating_test_env::shared_gating_ecstore_and_disk_paths().await;
            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
            let slot = crate::app::runtime_sources::ServerContextSlot::new();
            assert!(slot.install(Arc::clone(&context)));
            let gateway = crate::server::TestGateway::over(&context, slot);
            let bucket = format!("repeated-delete-http-{}", Uuid::new_v4());
            let key = "history";
            let payload = b"historical version behind repeated delete markers";
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        versioning_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create versioned HTTP fixture");
            let original = store
                .put_object(
                    &bucket,
                    key,
                    &mut PutObjReader::from_vec(payload.to_vec()),
                    &ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("write historical version");
            // HTTP decoding and serialization through the gateway stack, signed by its root.
            let gateway = &gateway;
            let request =
                |method: Method, uri: String| async move { gateway.signed(method, &uri, Vec::new(), Bytes::new()).await };
            let mut marker_ids = Vec::new();
            let mut backup = None;
            for attempt in 0..2 {
                let response = request(Method::DELETE, format!("/{bucket}/{key}"))
                    .await
                    .expect("DELETE HTTP response");
                assert_eq!(response.status(), StatusCode::NO_CONTENT);
                assert_eq!(response.headers()["x-amz-delete-marker"], "true");
                marker_ids.push(
                    response.headers()["x-amz-version-id"]
                        .to_str()
                        .expect("marker version ID")
                        .to_owned(),
                );
                assert!(
                    BodyExt::collect(response.into_body())
                        .await
                        .expect("DELETE body")
                        .to_bytes()
                        .is_empty()
                );
                if attempt == 0 {
                    let root = paths[0].join(&bucket).join(key);
                    let dir = root.join(Uuid::new_v4().to_string());
                    tokio::fs::create_dir(&dir).await.expect("legacy backup directory");
                    let path = dir.join("xl.meta.bkp");
                    tokio::fs::copy(root.join("xl.meta"), &path)
                        .await
                        .expect("legacy metadata backup");
                    let bytes = tokio::fs::read(&path).await.expect("backup bytes");
                    backup = Some((path, bytes));
                }
            }
            assert_ne!(marker_ids[0], marker_ids[1]);
            for id in marker_ids {
                assert!(!Uuid::parse_str(&id).expect("UUID marker version").is_nil());
            }
            let (path, bytes) = backup.expect("legacy backup fixture");
            assert_eq!(tokio::fs::read(path).await.expect("legacy backup remains"), bytes);
            let response = request(
                Method::GET,
                format!("/{bucket}/{key}?versionId={}", original.version_id.expect("historical version ID")),
            )
            .await
            .expect("historical GET HTTP response");
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                BodyExt::collect(response.into_body())
                    .await
                    .expect("historical GET body")
                    .to_bytes()
                    .as_ref(),
                payload
            );
        });
    }

    #[test]
    #[serial_test::serial]
    fn execute_read_delete_marker_headers_in_single_and_multi_pool() {
        crate::app::gating_test_env::run_large_stack_test("read-marker-headers", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

            let single_pool = crate::app::gating_test_env::shared_gating_ecstore().await;
            if current_app_context().is_none() {
                crate::app::runtime_sources::install_test_app_context(Arc::clone(&single_pool)).await;
            }
            let ambient = current_app_context().expect("read API test context");
            let (_temp_dir, _disk_paths, multi_pool) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            for (pool_count, store) in [(1, single_pool), (2, multi_pool)] {
                let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
                let usecase = DefaultObjectUsecase::with_context(Some(context));
                for suspended in [false, true] {
                    let bucket = format!("read-marker-headers-{pool_count}-{}", Uuid::new_v4());
                    store
                        .make_bucket(
                            &bucket,
                            &MakeBucketOptions {
                                versioning_enabled: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("create versioned read fixture");
                    let key = "history";
                    let payload = b"historical payload behind the marker";
                    let original = store
                        .put_object(
                            &bucket,
                            key,
                            &mut PutObjReader::from_vec(payload.to_vec()),
                            &ObjectOptions {
                                versioned: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("write historical version");
                    if suspended {
                        store
                            .update_bucket_metadata_config(
                                &bucket,
                                crate::app::storage_api::test::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                                b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
                            )
                            .await
                            .expect("suspend versioning before creating the null marker");
                    }
                    // get_opts still reads versioning through the ambient metadata
                    // facade. Publish the fixture's actual config there while the
                    // request-bound context keeps object I/O on the selected store.
                    let metadata = store.get_bucket_metadata(&bucket).await.expect("fixture bucket metadata");
                    crate::app::storage_api::test::set_bucket_metadata(bucket.clone(), (*metadata).clone())
                        .await
                        .expect("publish fixture versioning config");
                    let read_opts = get_opts(&bucket, key, None, None, &HeaderMap::new())
                        .await
                        .expect("read fixture versioning config");
                    assert_eq!(read_opts.versioned, !suspended);
                    assert_eq!(read_opts.version_suspended, suspended);
                    let marker = store
                        .delete_object(
                            &bucket,
                            key,
                            ObjectOptions {
                                versioned: !suspended,
                                version_suspended: suspended,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("create latest delete marker");
                    let marker_id = delete_response_version_id(marker.version_id, false).expect("marker identity");
                    assert_eq!(marker_id == "null", suspended);

                    for explicit in [false, true] {
                        let requested_version = explicit.then(|| marker_id.clone());
                        let get = get_object_input(&bucket, key, requested_version.clone());
                        let head = head_object_input(&bucket, key, requested_version);
                        let get_error =
                            get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get)
                                .await
                                .expect_err("marker GET");
                        let head_error =
                            head_object_gateway(&usecase, head_envelope(HeaderMap::new(), http::Extensions::new()), head)
                                .await
                                .expect_err("marker HEAD");
                        for (method, code, headers) in [
                            ("GET", get_error.code().as_str(), get_error.headers()),
                            ("HEAD", head_error.code().as_str(), head_error.headers()),
                        ] {
                            assert_eq!(code, if explicit { "MethodNotAllowed" } else { "NoSuchKey" });
                            let headers = headers.unwrap_or_else(|| panic!("{method} marker response omitted headers"));
                            assert_eq!(headers.get("x-amz-delete-marker").expect("marker header"), "true");
                            assert_eq!(headers.get("x-amz-version-id").expect("version header"), marker_id.as_str());
                            if explicit {
                                let modified = marker
                                    .mod_time
                                    .expect("marker timestamp")
                                    .format(&RFC1123)
                                    .expect("HTTP date");
                                assert_eq!(headers.get("last-modified").expect("marker timestamp header"), modified.as_str());
                            }
                        }

                        // Retain the pinned XML error contract for both use-case results.
                        let get_wire = get_error
                            .to_http_response()
                            .expect("serialize GET marker error")
                            .into_parts()
                            .0;
                        let head_wire = head_error
                            .to_http_response()
                            .expect("serialize HEAD marker error")
                            .into_parts()
                            .0;
                        for wire in [get_wire, head_wire] {
                            assert_eq!(
                                wire.status,
                                if explicit {
                                    StatusCode::METHOD_NOT_ALLOWED
                                } else {
                                    StatusCode::NOT_FOUND
                                }
                            );
                            assert_eq!(wire.headers["x-amz-delete-marker"], "true");
                            assert_eq!(wire.headers["x-amz-version-id"], marker_id.as_str());
                            assert_eq!(wire.headers[http::header::CONTENT_TYPE], "application/xml");
                        }
                    }

                    let original_id = original.version_id.expect("historical version id").to_string();
                    let get = get_object_input(&bucket, key, Some(original_id.clone()));
                    let response = get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get)
                        .await
                        .expect("historical GET");
                    assert!(!response.headers.contains_key("x-amz-delete-marker"));
                    let body = response.output.body.expect("historical body");
                    assert_eq!(read_get_body(body).await.as_ref(), payload);
                    let head = head_object_input(&bucket, key, Some(original_id.clone()));
                    let response = head_object_gateway(&usecase, head_envelope(HeaderMap::new(), http::Extensions::new()), head)
                        .await
                        .expect("historical HEAD");
                    assert_eq!(response.output.dto.content_length, Some(i64::try_from(payload.len()).unwrap()));
                    assert_eq!(response.output.dto.version_id.as_deref(), Some(original_id.as_str()));
                    assert!(!response.headers.contains_key("x-amz-delete-marker"));

                    for (absent_key, version) in [("missing", None), (key, Some(Uuid::new_v4().to_string()))] {
                        let get = get_object_input(&bucket, absent_key, version.clone());
                        let head = head_object_input(&bucket, absent_key, version);
                        let get_error =
                            get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get)
                                .await
                                .expect_err("missing GET");
                        let head_error =
                            head_object_gateway(&usecase, head_envelope(HeaderMap::new(), http::Extensions::new()), head)
                                .await
                                .expect_err("missing HEAD");
                        for (status, headers) in [
                            (get_error.code().status_code(), get_error.headers()),
                            (head_error.code().status_code(), head_error.headers()),
                        ] {
                            assert_eq!(status, Some(StatusCode::NOT_FOUND));
                            assert!(headers.is_none_or(|headers| !headers.contains_key("x-amz-delete-marker")));
                            assert!(headers.is_none_or(|headers| !headers.contains_key("x-amz-version-id")));
                        }
                    }
                }
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn execute_delete_marker_versions_in_single_and_multi_pool() {
        crate::app::gating_test_env::run_large_stack_test("delete-marker-api", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

            let single_pool = crate::app::gating_test_env::shared_gating_ecstore().await;
            if current_app_context().is_none() {
                crate::app::runtime_sources::install_test_app_context(Arc::clone(&single_pool)).await;
            }
            let ambient = current_app_context().expect("delete API test context");
            let (_temp_dir, _disk_paths, multi_pool) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            for (pool_count, store) in [(2, multi_pool), (1, single_pool)] {
                let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
                let usecase = DefaultObjectUsecase::with_context(Some(context));
                for (suspended, batch) in [(false, false), (false, true), (true, false), (true, true)] {
                    let bucket = format!("delete-marker-api-{pool_count}-{}", Uuid::new_v4());
                    store
                        .make_bucket(
                            &bucket,
                            &MakeBucketOptions {
                                versioning_enabled: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("create versioned API fixture");
                    let key = if batch { "batch" } else { "single" };
                    let payload = b"historical payload must survive marker removal";
                    let mut reader = PutObjReader::from_vec(payload.to_vec());
                    let original = store
                        .put_object(
                            &bucket,
                            key,
                            &mut reader,
                            &ObjectOptions {
                                versioned: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("write historical version");
                    if suspended {
                        store
                            .update_bucket_metadata_config(
                                &bucket,
                                crate::app::storage_api::test::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                                b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
                            )
                            .await
                            .expect("suspend versioning after writing the historical UUID version");
                    }
                    let marker = store
                        .delete_object(
                            &bucket,
                            key,
                            ObjectOptions {
                                versioned: !suspended,
                                version_suspended: suspended,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("create marker");
                    assert!(marker.delete_marker);
                    let marker_id = delete_response_version_id(marker.version_id, false).expect("marker has a version identity");
                    assert_eq!(marker_id == "null", suspended);
                    let get = get_object_input(&bucket, key, Some(marker_id.clone()));
                    let get_err =
                        Box::pin(get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get))
                            .await
                            .expect_err("GET of a marker remains forbidden");
                    assert_eq!(get_err.code(), &rustfs_s3_types::S3ErrorCode::MethodNotAllowed);
                    let head = head_object_input(&bucket, key, Some(marker_id.clone()));
                    let head_err = Box::pin(head_object_gateway(
                        &usecase,
                        head_envelope(HeaderMap::new(), http::Extensions::new()),
                        head,
                    ))
                    .await
                    .expect_err("HEAD of a marker remains forbidden");
                    assert_eq!(head_err.code(), &rustfs_s3_types::S3ErrorCode::MethodNotAllowed);

                    if batch {
                        let input = DeleteBatchInput {
                            bucket: bucket.clone(),
                            objects: vec![DeleteBatchEntry {
                                key: key.to_string(),
                                version_id: Some(marker_id.clone()),
                                ..Default::default()
                            }],
                            quiet: None,
                        };
                        let mut req = method_only_delete_envelope(Method::POST);
                        req.install_req_info(crate::storage::req_info::ReqInfo {
                            cred: Some(rustfs_credentials::Credentials::default()),
                            is_owner: true,
                            ..Default::default()
                        });
                        let response = Box::pin(usecase.execute_delete_objects(req, input))
                            .await
                            .expect("batch marker delete must reach the authoritative mutation");
                        assert!(response.errors.as_ref().is_none_or(Vec::is_empty), "{:?}", response.errors);
                        let deleted = response.deleted.expect("batch deleted entries");
                        assert_eq!(deleted.len(), 1);
                        assert_eq!(deleted[0].version_id.as_deref(), Some(marker_id.as_str()));
                        assert_eq!(deleted[0].delete_marker, Some(true));
                    } else {
                        let mut req = method_only_delete_envelope(Method::DELETE);
                        req.install_req_info(crate::storage::req_info::ReqInfo {
                            cred: Some(rustfs_credentials::Credentials::default()),
                            is_owner: true,
                            ..Default::default()
                        });
                        let response = Box::pin(usecase.execute_delete_object_fields(
                            req,
                            bucket.clone(),
                            key.to_owned(),
                            Some(marker_id.clone()),
                        ))
                        .await
                        .expect("single marker delete must reach the authoritative mutation");
                        assert_eq!(response.version_id.as_deref(), Some(marker_id.as_str()));
                        assert_eq!(response.delete_marker, Some(true));
                    }
                    let remaining = store
                        .get_object_info(
                            &bucket,
                            key,
                            &ObjectOptions {
                                versioned: !suspended,
                                version_suspended: suspended,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("historical version is current after removing the marker");
                    assert_eq!(remaining.version_id, original.version_id);
                    assert!(!remaining.delete_marker);
                    assert_eq!(remaining.size, payload.len() as i64);
                    let removed = get_object_input(&bucket, key, Some(marker_id));
                    let missing = Box::pin(get_object_gateway(
                        &usecase,
                        get_envelope(HeaderMap::new(), http::Extensions::new()),
                        removed,
                    ))
                    .await
                    .expect_err("the marker version must actually be gone");
                    assert_eq!(
                        missing.code(),
                        &rustfs_s3_types::S3ErrorCode::NoSuchVersion,
                        "pool_count={pool_count} suspended={suspended} batch={batch}: removed marker lookup returned {missing:?}"
                    );
                    let get = get_object_input(&bucket, key, None);
                    let response =
                        Box::pin(get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get))
                            .await
                            .expect("GET restores the historical payload");
                    let body = response.output.body.expect("GET body");
                    assert_eq!(read_get_body(body).await.as_ref(), payload);
                }
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn execute_delete_marker_batch_isolates_pre_stat_errors_and_retention() {
        crate::app::gating_test_env::run_large_stack_test("delete-marker-batch-errors", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            let shared = crate::app::gating_test_env::shared_gating_ecstore().await;
            if current_app_context().is_none() {
                crate::app::runtime_sources::install_test_app_context(shared).await;
            }
            let ambient = current_app_context().expect("delete API test context");
            let (_temp_dir, disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
            let usecase = DefaultObjectUsecase::with_context(Some(context));
            let bucket = format!("delete-marker-batch-errors-{}", Uuid::new_v4());
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        lock_enabled: true,
                        versioning_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create locked versioned bucket");
            let mut objects = Vec::new();
            for key in ["damaged", "healthy", "retained"] {
                let mut user_defined = HashMap::new();
                if key == "retained" {
                    user_defined.insert("x-amz-object-lock-mode".to_string(), "COMPLIANCE".to_string());
                    user_defined.insert(
                        "x-amz-object-lock-retain-until-date".to_string(),
                        (time::OffsetDateTime::now_utc() + time::Duration::days(30))
                            .format(&time::format_description::well_known::Rfc3339)
                            .unwrap(),
                    );
                }
                let mut reader = PutObjReader::from_vec(b"must not silently disappear".to_vec());
                let original = store
                    .put_object(
                        &bucket,
                        key,
                        &mut reader,
                        &ObjectOptions {
                            versioned: true,
                            user_defined,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("write batch fixture");
                objects.push(DeleteBatchEntry {
                    key: key.to_string(),
                    version_id: original.version_id.map(|id| id.to_string()),
                    ..Default::default()
                });
            }
            let marker = store
                .delete_object(
                    &bucket,
                    "marker",
                    ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create explicit marker fixture");
            objects.push(DeleteBatchEntry {
                key: "marker".to_string(),
                version_id: marker.version_id.map(|id| id.to_string()),
                ..Default::default()
            });
            objects.push(DeleteBatchEntry {
                key: "invalid-version".to_string(),
                version_id: Some("not-a-uuid".to_string()),
                ..Default::default()
            });
            let retained_id = objects[2].version_id.clone();
            let all_pre_stat_failures = vec![objects[0].clone(), objects[4].clone()];
            let mut corrupted = 0;
            for path in disk_paths.iter().flatten() {
                let metadata = path.join(&bucket).join("damaged").join("xl.meta");
                if metadata.is_file() {
                    tokio::fs::write(metadata, b"invalid xl metadata")
                        .await
                        .expect("corrupt only this test object's metadata");
                    corrupted += 1;
                }
            }
            assert!(corrupted >= 3, "the corrupt-metadata failure must cover read quorum");
            let input = DeleteBatchInput {
                bucket: bucket.clone(),
                objects,
                quiet: None,
            };
            let mut req = method_only_delete_envelope(Method::POST);
            req.install_req_info(crate::storage::req_info::ReqInfo {
                cred: Some(rustfs_credentials::Credentials::default()),
                is_owner: true,
                ..Default::default()
            });
            let response = Box::pin(usecase.execute_delete_objects(req, input))
                .await
                .expect("a pre-stat failure must not abort independent batch entries");
            let deleted = response.deleted.expect("per-key successes");
            assert_eq!(
                deleted.iter().map(|item| item.key.as_deref().unwrap()).collect::<Vec<_>>(),
                vec!["healthy", "marker"]
            );
            let errors = response.errors.expect("per-key errors");
            assert_eq!(
                errors.iter().map(|item| item.key.as_deref().unwrap()).collect::<Vec<_>>(),
                vec!["damaged", "retained", "invalid-version"]
            );
            assert_eq!(errors[0].code.as_deref(), Some("InternalError"));
            assert_eq!(errors[0].message.as_deref(), Some("File is corrupted"));
            assert_eq!(errors[1].code.as_deref(), Some("AccessDenied"));
            assert_eq!(errors[2].code.as_deref(), Some("NoSuchVersion"));
            for quiet in [false, true] {
                let input = DeleteBatchInput {
                    bucket: bucket.clone(),
                    objects: all_pre_stat_failures.clone(),
                    quiet: Some(quiet),
                };
                let mut req = method_only_delete_envelope(Method::POST);
                req.install_req_info(crate::storage::req_info::ReqInfo {
                    cred: Some(rustfs_credentials::Credentials::default()),
                    is_owner: true,
                    ..Default::default()
                });
                let response = Box::pin(usecase.execute_delete_objects(req, input))
                    .await
                    .expect("all pre-stat failures still produce per-key results");
                assert!(response.deleted.as_ref().is_none_or(Vec::is_empty));
                let errors = response.errors.expect("quiet mode must not suppress errors");
                assert_eq!(
                    errors.iter().map(|item| item.key.as_deref().unwrap()).collect::<Vec<_>>(),
                    vec!["damaged", "invalid-version"]
                );
                assert_eq!(errors[0].code.as_deref(), Some("InternalError"));
                assert_eq!(errors[0].version_id, all_pre_stat_failures[0].version_id);
                assert_eq!(errors[1].code.as_deref(), Some("NoSuchVersion"));
            }
            let mut req = method_only_delete_envelope(Method::DELETE);
            req.install_req_info(crate::storage::req_info::ReqInfo {
                cred: Some(rustfs_credentials::Credentials::default()),
                is_owner: true,
                ..Default::default()
            });
            let error =
                Box::pin(usecase.execute_delete_object_fields(req, bucket.clone(), "retained".to_owned(), retained_id.clone()))
                    .await
                    .expect_err("single delete must also retain Object Lock protection");
            assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);
            store
                .get_object_info(
                    &bucket,
                    "retained",
                    &ObjectOptions {
                        versioned: true,
                        version_id: retained_id,
                        ..Default::default()
                    },
                )
                .await
                .expect("both rejected deletes preserve the retained version");
            for key in ["healthy", "marker"] {
                let error = store
                    .get_object_info(
                        &bucket,
                        key,
                        &ObjectOptions {
                            versioned: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect_err("successful entries must actually be removed");
                assert!(is_err_object_not_found(&error) || is_err_version_not_found(&error));
            }
        });
    }

    #[test]
    fn delete_objects_pre_stat_error_preserves_request_scope_and_version_identity() {
        let error = project_delete_objects_pre_stat_error(
            ObjectToDelete::default(),
            false,
            ApiError::from(StorageError::BucketNotFound("missing".to_string())),
        )
        .expect_err("shared bucket loss remains a request failure");
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::NoSuchBucket);

        let version = Uuid::new_v4();
        for (version_id, synthetic, expected) in [
            (Some(version), false, Some(version.to_string())),
            (Some(Uuid::nil()), false, Some("null".to_string())),
            (Some(Uuid::nil()), true, None),
            (None, false, None),
        ] {
            let error = project_delete_objects_pre_stat_error(
                ObjectToDelete {
                    object_name: "damaged".to_string(),
                    version_id,
                    ..Default::default()
                },
                synthetic,
                ApiError::from(StorageError::FileCorrupt),
            )
            .expect("metadata corruption belongs to the addressed entry");
            assert_eq!(error.code.as_deref(), Some("InternalError"));
            assert_eq!(error.message.as_deref(), Some("File is corrupted"));
            assert_eq!(error.key.as_deref(), Some("damaged"));
            assert_eq!(error.version_id, expected);
        }
    }

    #[test]
    fn delete_response_version_id_preserves_null_and_synthetic_semantics() {
        let version_id = Uuid::new_v4();

        assert_eq!(delete_response_version_id(Some(version_id), false), Some(version_id.to_string()));
        assert_eq!(delete_response_version_id(Some(Uuid::nil()), false), Some("null".to_string()));
        assert_eq!(delete_response_version_id(Some(Uuid::nil()), true), None);
        assert_eq!(delete_response_version_id(None, false), None);
    }

    #[test]
    fn delete_objects_created_null_marker_response_uses_the_committed_marker_identity() {
        let uuid = Uuid::new_v4();
        assert_eq!(delete_marker_response_version_id(None, true, false), Some("null".to_string()));
        assert_eq!(delete_marker_response_version_id(None, false, false), None);
        assert_eq!(delete_marker_response_version_id(None, true, true), None);
        assert_eq!(delete_marker_response_version_id(Some(uuid), false, false), Some(uuid.to_string()));
        assert_eq!(
            delete_marker_response_version_id(Some(uuid), true, false),
            Some(uuid.to_string()),
            "the committed identity takes precedence over any null fallback"
        );
        assert_eq!(
            delete_marker_response_version_id(Some(Uuid::nil()), false, false),
            Some("null".to_string()),
            "explicit null-marker removal keeps its existing response identity"
        );
        assert_eq!(delete_marker_response_version_id(Some(Uuid::nil()), true, true), None);
    }

    #[test]
    fn delete_entry_response_version_id_echoes_requested_identity_for_marker_removal() {
        let version_id = Uuid::new_v4();

        // Marker removed by explicit null version id: echo `null`.
        assert_eq!(
            delete_entry_response_version_id(None, true, Some(Uuid::nil()), false),
            Some("null".to_string())
        );
        // Marker removed by a real version id: echo that id.
        assert_eq!(
            delete_entry_response_version_id(None, true, Some(version_id), false),
            Some(version_id.to_string())
        );
        // Marker creation (no version in the request): no version identity.
        assert_eq!(delete_entry_response_version_id(None, true, None, false), None);
        // Non-marker deletes keep the committed identity and never fall back.
        assert_eq!(
            delete_entry_response_version_id(Some(version_id), false, Some(Uuid::nil()), false),
            Some(version_id.to_string())
        );
        assert_eq!(delete_entry_response_version_id(None, false, Some(version_id), false), None);
        // Synthetic directory deletes stay without a version identity.
        assert_eq!(delete_entry_response_version_id(None, true, Some(Uuid::nil()), true), None);
    }

    fn method_only_delete_envelope(method: Method) -> RequestEnvelope {
        delete_envelope(method, http::Uri::from_static("/"), http::Extensions::new())
    }

    fn delete_envelope(method: Method, uri: http::Uri, extensions: http::Extensions) -> RequestEnvelope {
        RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method,
                uri,
                headers: HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        )
    }

    #[tokio::test]
    async fn execute_delete_object_rejects_invalid_object_key() {
        let usecase = DefaultObjectUsecase::without_context();
        let err = Box::pin(usecase.execute_delete_object_fields(
            method_only_delete_envelope(Method::DELETE),
            "test-bucket".to_owned(),
            "bad\0key".to_owned(),
            None,
        ))
        .await
        .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
    }

    #[test]
    fn delete_not_found_completes_noop_event_with_version_context() {
        temp_env::with_var(rustfs_config::ENV_NOTIFY_ENABLE, Some("true"), || {
            crate::server::refresh_notify_module_enabled();
            for (version_id, expected_version) in [(None, ""), (Some("requested-version".to_string()), "requested-version")] {
                let mut envelope = method_only_delete_envelope(Method::DELETE);
                envelope.install_req_info(crate::storage::req_info::ReqInfo {
                    bucket: Some("test-bucket".to_string()),
                    object: Some("missing-key".to_string()),
                    version_id: version_id.clone(),
                    ..Default::default()
                });
                let helper =
                    OperationHelper::from_view(&envelope.audit_view(), EventName::ObjectRemovedDelete, S3Operation::DeleteObject);

                let (result, helper) =
                    complete_delete_noop(helper, "test-bucket".to_string(), "missing-key".to_string(), version_id);
                let event = helper.event_args().expect("successful no-op delete should retain an event");

                // The answer carries no member; its 204 is the operation's declared status on both edges.
                let output = result.expect("no-op delete should succeed");
                assert_eq!((output.delete_marker, output.version_id), (None, None));
                assert_eq!(event.event_name, EventName::ObjectRemovedNoOP);
                assert_eq!(event.bucket_name, "test-bucket");
                assert_eq!(event.object.name, "missing-key");
                assert_eq!(event.version_id, expected_version);
            }
        });
        crate::server::refresh_notify_module_enabled();
    }

    #[test]
    fn undo_delete_requires_version_id_to_match_expected_current() {
        let expected = Uuid::new_v4().to_string();
        assert!(validate_undo_delete_version(Some(&expected), Some(&expected)).is_ok());
        let different = Uuid::new_v4().to_string();
        for requested in [Some(different.as_str()), None] {
            let error = validate_undo_delete_version(Some(&expected), requested).unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
            assert_eq!(error.message(), Some("At least one of the preconditions you specified did not hold."));
            assert_eq!(error.status_code(), Some(http::StatusCode::PRECONDITION_FAILED));
        }
        assert!(validate_undo_delete_version(None, None).is_ok());
        assert!(validate_undo_delete_version(None, Some(&expected)).is_ok());
    }

    #[tokio::test]
    async fn execute_delete_objects_rejects_empty_object_list() {
        let input = DeleteBatchInput {
            bucket: "test-bucket".to_owned(),
            objects: Vec::new(),
            quiet: None,
        };
        let usecase = DefaultObjectUsecase::without_context();
        let err = usecase
            .execute_delete_objects(method_only_delete_envelope(Method::POST), input)
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    async fn execute_delete_objects_rejects_more_than_one_thousand_objects_before_store_lookup() {
        let input = DeleteBatchInput {
            bucket: "test-bucket".to_owned(),
            objects: (0..1001)
                .map(|idx| DeleteBatchEntry {
                    key: format!("test-key-{idx}"),
                    ..Default::default()
                })
                .collect(),
            quiet: None,
        };
        let usecase = DefaultObjectUsecase::without_context();
        let err = usecase
            .execute_delete_objects(method_only_delete_envelope(Method::POST), input)
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    async fn execute_delete_objects_returns_internal_error_when_store_uninitialized() {
        let input = DeleteBatchInput {
            bucket: "test-bucket".to_owned(),
            objects: vec![DeleteBatchEntry {
                key: "test-key".to_owned(),
                ..Default::default()
            }],
            quiet: None,
        };
        let usecase = DefaultObjectUsecase::without_context();
        let err = usecase
            .execute_delete_objects(method_only_delete_envelope(Method::POST), input)
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(err.message(), Some("Not init"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_plain_unversioned_bulk_delete_reaches_storage_for_disabled_and_suspended_buckets() {
        use crate::app::storage_api::test::DeleteAfterObjectLockSnapshotBarrier;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        for suspended in [false, true] {
            let bucket = format!("delete-objects-contended-{}", Uuid::new_v4());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create authorized bucket");
            let mut reader = PutObjReader::from_vec(b"contended object".to_vec());
            store
                .put_object(&bucket, "object", &mut reader, &ObjectOptions::default())
                .await
                .expect("put contended object");
            if suspended {
                store
                    .update_bucket_metadata_config(
                        &bucket,
                        crate::app::storage_api::test::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                        b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
                    )
                    .await
                    .expect("suspend fixture versioning");
            }

            let policy_json = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
            );
            let mut metadata = (*store
                .get_bucket_metadata(&bucket)
                .await
                .expect("authorized bucket metadata should be cached"))
            .clone();
            metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("test policy should parse"));
            metadata.policy_config_json = policy_json.clone().into_bytes();
            crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
                .await
                .expect("publish test bucket policy");

            let writer = store
                .new_ns_lock(&bucket, "object")
                .await
                .expect("open object namespace lock")
                .get_write_lock(tokio::time::Duration::from_secs(5))
                .await
                .expect("hold a concurrent writer's lock");
            let admission = DeleteAfterObjectLockSnapshotBarrier::install(&bucket);
            let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
            let input = DeleteBatchInput {
                bucket: bucket.clone(),
                objects: (0..16)
                    .map(|_| DeleteBatchEntry {
                        key: "object".to_owned(),
                        ..Default::default()
                    })
                    .collect(),
                quiet: None,
            };
            let mut req = method_only_delete_envelope(Method::POST);
            req.install_req_info(crate::storage::req_info::ReqInfo::default());
            let delete = tokio::spawn(async move { usecase.execute_delete_objects(req, input).await });

            tokio::time::timeout(tokio::time::Duration::from_secs(5), admission.wait_until_paused())
                .await
                .expect("a plain batch must reach storage admission without acquiring an advisory read lock");
            drop(writer);
            admission.release();
            let response = tokio::time::timeout(tokio::time::Duration::from_secs(10), delete)
                .await
                .expect("delete finishes once the writer releases the key")
                .expect("delete task joins")
                .expect("delete returns per-entry results");
            let deleted = response.deleted.expect("non-quiet delete");
            assert_eq!(deleted.len(), 16);
            assert!(
                deleted
                    .iter()
                    .all(|entry| entry.delete_marker.unwrap_or_default() == suspended)
            );
            assert!(response.errors.is_none_or(|errors| errors.is_empty()));
            let read = store
                .get_object_reader(&bucket, "object", None, HeaderMap::new(), &ObjectOptions::default())
                .await;
            assert!(matches!(read, Err(ref error) if is_err_object_not_found(error) || is_err_version_not_found(error)));
            store
                .delete_bucket(
                    &bucket,
                    &DeleteBucketOptions {
                        force: suspended,
                        ..Default::default()
                    },
                )
                .await
                .expect("remove verification bucket");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_delete_objects_rejects_bucket_recreated_before_publication_admission() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let context = current_app_context().expect("delete objects generation test requires an AppContext");
        let bucket = format!("delete-objects-generation-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create authorized bucket generation");
        let mut reader = PutObjReader::from_vec(b"old generation".to_vec());
        store
            .put_object(&bucket, "object", &mut reader, &ObjectOptions::default())
            .await
            .expect("put old-generation object");

        let policy_json = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
        );
        let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
            .await
            .expect("authorized bucket metadata should be cached"))
        .clone();
        metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("test policy should parse"));
        metadata.policy_config_json = policy_json.clone().into_bytes();
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
            .await
            .expect("publish test bucket policy");

        let input = DeleteBatchInput {
            bucket: bucket.clone(),
            objects: vec![DeleteBatchEntry {
                key: "object".to_string(),
                version_id: None,
                ..Default::default()
            }],
            quiet: None,
        };
        let mut req = method_only_delete_envelope(Method::POST);
        req.install_req_info(crate::storage::req_info::ReqInfo::default());
        let loaded = Arc::new(tokio::sync::Barrier::new(2));
        let resume = Arc::new(tokio::sync::Barrier::new(2));
        install_delete_objects_generation_test_hook(bucket.clone(), Arc::clone(&loaded), Arc::clone(&resume));

        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let delete = tokio::spawn(async move { usecase.execute_delete_objects(req, input).await });
        loaded.wait().await;

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("delete authorized bucket generation");
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("recreate same bucket name");
        let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
            .await
            .expect("recreated bucket metadata should be cached"))
        .clone();
        metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("test policy should parse"));
        metadata.policy_config_json = policy_json.into_bytes();
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
            .await
            .expect("republish the same policy for admission");
        let mut reader = PutObjReader::from_vec(b"new generation".to_vec());
        store
            .put_object(&bucket, "object", &mut reader, &ObjectOptions::default())
            .await
            .expect("put new-generation object");
        resume.wait().await;

        let err = delete
            .await
            .expect("delete objects task should join")
            .expect_err("the captured generation must not delete from the recreated bucket");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::NoSuchBucket);
        store
            .get_object_info(&bucket, "object", &ObjectOptions::default())
            .await
            .expect("new-generation object must survive the stale batch request");
    }

    #[tokio::test]
    async fn execute_delete_object_allows_non_force_request_without_req_info_until_store_lookup() {
        let err = DefaultObjectUsecase::without_context()
            .execute_delete_object_fields(
                method_only_delete_envelope(Method::DELETE),
                "test-bucket".to_owned(),
                "test-key".to_owned(),
                None,
            )
            .await
            .expect_err("an uninitialized store should be reported after non-force admission");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(err.message(), Some("Not init"));
    }

    #[test]
    fn delete_objects_key_normalization_matches_addressed_path_keys() {
        use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
        use rustfs_gateway::{Limits, MetaView, TargetKind, WireRequest};
        use rustfs_gateway_types::{BucketName, NamePolicy, NameRejection, SlashPolicy};

        const PATH_ESCAPE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'/');
        let names = NamePolicy::default()
            .with_legacy_rustfs_key_floor()
            .with_legacy_rustfs_path_split()
            .with_slash_policy(SlashPolicy::RustfsLegacy);
        let bucket = BucketName::materialize("test-bucket", &names).unwrap();
        // Both addressing styles in s3s 5761ddf returned these keys after the URL had been decoded.
        for (key, expected) in [
            ("plain", "plain"),
            ("/a/b", "a/b"),
            ("//a/b", "a/b"),
            ("/dir///sub//file", "dir/sub/file"),
            ("/dir///", "dir/"),
            ("/", "/"),
            ("///", "/"),
            ("dir//file", "dir//file"),
            ("/literal%2F+名", "literal%2F+名"),
            ("/dir/../file", "dir/../file"),
            ("/dir/./file", "dir/./file"),
            ("/dir\\file", "dir\\file"),
            ("/a\0b", "a\0b"),
        ] {
            assert_eq!(normalize_delete_object_key(key), expected, "XML key {key:?}");
            // XML keys are decoded data. Supply the same bytes, encoded once, to the HTTP reader.
            let encoded = utf8_percent_encode(key, PATH_ESCAPE).to_string();
            for (path, host, host_bucket) in [
                (format!("/test-bucket/{encoded}"), "localhost", None),
                (format!("/{encoded}"), "test-bucket.localhost", Some(bucket.clone())),
            ] {
                let request = http::Request::builder()
                    .method(Method::DELETE)
                    .uri(path)
                    .header("host", host)
                    .body(())
                    .unwrap();
                let wire = WireRequest::accept(request, &Limits::default()).expect("valid wire request");
                let view = MetaView::addressed_with(&wire, TargetKind::Object, host_bucket, &names);
                if key.contains('\0') {
                    // The native key floor rejects NUL before storage receives it.
                    assert_eq!(view.unwrap_err().key_rejection(), Some(&NameRejection::Nul), "{host} {key:?}");
                } else {
                    let view = view.expect("valid object path");
                    assert_eq!(view.bucket(), Some(&bucket), "{host} {key:?}");
                    assert_eq!(view.key().unwrap().as_str(), expected, "{host} {key:?}");
                }
            }
        }
        assert_eq!(normalize_delete_object_key(""), "");
    }

    #[test]
    fn delete_objects_audit_details_include_only_successful_request_entries() {
        let requested = vec![
            DeleteBatchEntry {
                key: "/first-key".to_string(),
                version_id: None,
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "denied-key".to_string(),
                version_id: Some(Uuid::new_v4().to_string()),
                ..Default::default()
            },
            DeleteBatchEntry {
                key: "//versioned-key".to_string(),
                version_id: Some("requested-version".to_string()),
                ..Default::default()
            },
        ];

        let objects = successful_delete_audit_objects(&requested, [true, false, true]);

        assert_eq!(
            objects,
            vec![
                AuditObjectVersion::new("first-key".to_string(), None),
                AuditObjectVersion::new("versioned-key".to_string(), Some("requested-version".to_string())),
            ]
        );
    }

    #[test]
    fn delete_objects_audit_details_are_empty_when_every_entry_fails() {
        let requested = vec![DeleteBatchEntry {
            key: "failed-key".to_string(),
            version_id: None,
            ..Default::default()
        }];

        assert!(successful_delete_audit_objects(&requested, [false]).is_empty());
    }

    #[test]
    fn normalize_delete_objects_version_id_preserves_explicit_null_marker() {
        let (wire_version_id, internal_version_id) =
            normalize_delete_objects_version_id(Some("null".to_string())).expect("null version marker should parse");

        assert_eq!(wire_version_id.as_deref(), Some("null"));
        assert_eq!(internal_version_id, Some(Uuid::nil()));

        let (wire_version_id, internal_version_id) =
            normalize_delete_objects_version_id(Some(" \t ".to_string())).expect("empty version marker should normalize");
        assert_eq!(wire_version_id, None);
        assert_eq!(internal_version_id, None);
    }

    #[test]
    fn delete_objects_condition_parser_preserves_presence_and_rejects_version_combinations() {
        let object = DeleteBatchEntry {
            key: "key".to_string(),
            ..Default::default()
        };
        assert_eq!(parse_delete_objects_condition(&object).expect("missing ETag is unconditional"), None);
        for etag in ["", "\"\"", " \t "] {
            let error = parse_delete_objects_condition(&DeleteBatchEntry {
                e_tag: Some(DeleteBatchETag {
                    value: etag.to_string(),
                    weak: false,
                }),
                ..object.clone()
            })
            .expect_err("an explicit empty ETag must never become an unconditional delete");
            assert_eq!(error.code.as_deref(), Some("InvalidArgument"));
            assert_eq!(error.key.as_deref(), Some("key"));
        }
        for version in ["null", "", "bad-version"] {
            let error = parse_delete_objects_condition(&DeleteBatchEntry {
                e_tag: Some(DeleteBatchETag {
                    value: "*".to_string(),
                    weak: false,
                }),
                version_id: Some(version.to_string()),
                ..object.clone()
            })
            .expect_err("any explicit VersionId is unsupported with a condition");
            assert_eq!(error.code.as_deref(), Some("InvalidRequest"));
            assert_eq!(error.version_id.as_deref(), Some(version));
        }
    }

    #[test]
    fn delete_objects_action_identity_deduplicates_actions_without_losing_historical_targets() {
        let current = StorageDeletedObject {
            object_name: "key".to_string(),
            ..Default::default()
        };
        assert_eq!(
            delete_objects_action_identity(&current, None),
            delete_objects_action_identity(&current, Some(Uuid::nil()))
        );
        let historical = Uuid::new_v4();
        assert_ne!(
            delete_objects_action_identity(&current, None),
            delete_objects_action_identity(&current, Some(historical))
        );
        let marker = StorageDeletedObject {
            delete_marker: true,
            delete_marker_version_id: Some(historical),
            ..current
        };
        assert_ne!(
            delete_objects_action_identity(&marker, None),
            delete_objects_action_identity(&marker, Some(historical))
        );
    }

    #[test]
    fn delete_objects_action_identity_counts_a_shared_marker_once() {
        let marker = StorageDeletedObject {
            object_name: "nested/object".to_owned(),
            delete_marker: true,
            delete_marker_version_id: Some(Uuid::from_u128(1)),
            ..Default::default()
        };
        let alias = StorageDeletedObject {
            object_name: r"nested\object".to_owned(),
            coalesced_delete_marker_key: Some(marker.object_name.clone()),
            ..marker.clone()
        };
        let mut committed_actions = HashSet::new();
        assert!(committed_actions.insert(delete_objects_action_identity(&marker, None)));
        assert!(!committed_actions.insert(delete_objects_action_identity(&alias, None)));

        let another_marker = StorageDeletedObject {
            delete_marker_version_id: Some(Uuid::from_u128(2)),
            ..alias.clone()
        };
        assert!(committed_actions.insert(delete_objects_action_identity(&another_marker, None)));
        for id in [Uuid::from_u128(1), Uuid::from_u128(2)] {
            assert!(committed_actions.insert(delete_objects_action_identity(&marker, Some(id))));
        }

        let null_marker = StorageDeletedObject {
            delete_marker_version_id: None,
            ..marker
        };
        let null_alias = StorageDeletedObject {
            delete_marker_version_id: Some(Uuid::nil()),
            ..alias
        };
        assert!(committed_actions.insert(delete_objects_action_identity(&null_marker, None)));
        assert!(!committed_actions.insert(delete_objects_action_identity(&null_alias, None)));
        assert!(committed_actions.insert(delete_objects_action_identity(&null_marker, Some(Uuid::nil()))));
        let independent_null_marker = StorageDeletedObject {
            coalesced_delete_marker_key: None,
            ..null_alias
        };
        assert!(committed_actions.insert(delete_objects_action_identity(&independent_null_marker, None)));
    }

    #[test]
    fn delete_objects_condition_parser_rejects_weak_validators_without_dropping_the_condition() {
        for value in ["current-etag", "*", ""] {
            let object = DeleteBatchEntry {
                key: "key".to_string(),
                e_tag: Some(DeleteBatchETag {
                    value: value.to_string(),
                    weak: true,
                }),
                ..Default::default()
            };
            let error = parse_delete_objects_condition(&object)
                .expect_err("a weak validator must fail instead of falling back to an unconditional delete");
            assert_eq!(error.code.as_deref(), Some("InvalidArgument"));
            assert_eq!(error.key.as_deref(), Some("key"));
        }
        let object = DeleteBatchEntry {
            key: "key".to_string(),
            e_tag: Some(DeleteBatchETag {
                value: "current-etag".to_string(),
                weak: false,
            }),
            ..Default::default()
        };
        assert_eq!(
            parse_delete_objects_condition(&object).expect("strong validator retains its condition"),
            Some(DeleteObjectCondition::MatchEtag("current-etag".to_string()))
        );
    }

    #[test]
    fn delete_objects_treats_raw_io_not_found_as_idempotent() {
        assert!(is_delete_objects_not_found(&StorageError::FileNotFound));
        assert!(is_delete_objects_not_found(&StorageError::Io(std::io::Error::from(
            std::io::ErrorKind::NotFound,
        ))));
        assert!(!is_delete_objects_not_found(&StorageError::Io(std::io::Error::from(
            std::io::ErrorKind::PermissionDenied,
        ))));
        assert!(!is_delete_objects_not_found(&StorageError::DiskNotFound));
    }

    #[test]
    fn delete_objects_result_reducer_reports_raw_not_found_as_deleted() {
        let object = ObjectToDelete {
            object_name: "missing-key".to_string(),
            ..Default::default()
        };
        let deleted = StorageDeletedObject {
            object_name: object.object_name.clone(),
            ..Default::default()
        };
        let error = StorageError::Io(std::io::Error::from(std::io::ErrorKind::NotFound));

        let deleted = reduce_delete_objects_result(&object, &deleted, Some(&error), false)
            .expect("raw not-found must produce a deleted result");
        assert_eq!(deleted.object_name, "missing-key");
    }

    #[test]
    fn delete_objects_result_reducer_preserves_conditional_not_found_errors() {
        let object = ObjectToDelete {
            object_name: "missing-key".to_string(),
            delete_condition: Some(DeleteObjectCondition::Exists),
            ..Default::default()
        };
        let deleted = StorageDeletedObject {
            object_name: object.object_name.clone(),
            ..Default::default()
        };
        let error = reduce_delete_objects_result(&object, &deleted, Some(&StorageError::FileNotFound), false)
            .expect_err("a failed existence condition is not an idempotent successful delete");
        assert_eq!(error.key.as_deref(), Some("missing-key"));
        assert_eq!(error.code.as_deref(), Some("NoSuchKey"));
    }

    #[test]
    fn delete_objects_embedded_service_unavailable_records_s3_503_metrics() {
        use metrics::with_local_recorder;
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use rustfs_io_metrics::s3_http_metrics::{S3HttpRequestGuard, observe_s3_http_operation};
        use rustfs_lock::LockError;
        use rustfs_s3_ops::S3Operation;

        let collect_counts = |recorder: &DebuggingRecorder| {
            let mut counts = BTreeMap::new();
            for (key, _, _, value) in recorder.snapshotter().snapshot().into_vec() {
                if key.key().name() != "rustfs_s3_503_responses_total" {
                    continue;
                }
                let labels: BTreeMap<_, _> = key.key().labels().map(|label| (label.key(), label.value())).collect();
                let DebugValue::Counter(total) = value else {
                    panic!("rustfs_s3_503_responses_total must be a counter");
                };
                counts.insert((labels["op"].to_owned(), labels["code"].to_owned(), labels["subcause"].to_owned()), total);
            }
            counts
        };

        // 1. Committed multi-object HTTP 200 response emits exact typed subcauses,
        // including namespace_lock_unavailable and namespace_lock_timeout.
        let recorder = DebuggingRecorder::new();
        with_local_recorder(&recorder, || {
            let mut guard = S3HttpRequestGuard::new("POST");
            guard.in_scope(|| {
                observe_s3_http_operation(S3Operation::DeleteObjects);
                let object = ObjectToDelete {
                    object_name: "hot-key".to_string(),
                    ..Default::default()
                };
                let mut pending_metrics = Vec::new();

                let lock_quorum_err = StorageError::NamespaceLockQuorumUnavailable {
                    mode: "delete_objects_commit",
                    bucket: "bucket".to_owned(),
                    object: "hot-key".to_owned(),
                    required: 3,
                    achieved: 1,
                };
                let ReducedDeleteObject::Failed {
                    error: err,
                    embedded_503: metric,
                } = reduce_delete_objects_result_with_503(&object, Some(&lock_quorum_err), false)
                else {
                    panic!("lock quorum error should produce embedded error");
                };
                assert_eq!(err.code.as_deref(), Some("ServiceUnavailable"));
                pending_metrics.push(metric);

                let lock_timeout_err = StorageError::Lock(LockError::Timeout {
                    resource: "bucket/hot-key".to_owned(),
                    timeout: std::time::Duration::from_secs(5),
                });
                let ReducedDeleteObject::Failed {
                    error: err,
                    embedded_503: metric,
                } = reduce_delete_objects_result_with_503(&object, Some(&lock_timeout_err), false)
                else {
                    panic!("lock timeout error should produce embedded error");
                };
                assert_eq!(err.code.as_deref(), Some("ServiceUnavailable"));
                pending_metrics.push(metric);

                let ReducedDeleteObject::Failed {
                    error: err,
                    embedded_503: metric,
                } = reduce_delete_objects_result_with_503(&object, Some(&StorageError::ErasureWriteQuorum), false)
                else {
                    panic!("write quorum error should produce embedded error");
                };
                assert_eq!(err.code.as_deref(), Some("ServiceUnavailable"));
                pending_metrics.push(metric);

                // Non-503 embedded error must produce None and never increment the 503 counter.
                let ReducedDeleteObject::Failed {
                    embedded_503: metric, ..
                } = reduce_delete_objects_result_with_503(&object, Some(&StorageError::PreconditionFailed), false)
                else {
                    panic!("precondition error should produce embedded error");
                };
                assert!(metric.is_none());
                pending_metrics.push(metric);

                // Pre-stat 503 error must remain buffered until final emission.
                let pre_stat_err = ApiError::from(StorageError::ErasureReadQuorum);
                let (batch_err, metric) = project_delete_objects_pre_stat_error_with_503(object, false, pre_stat_err)
                    .expect("pre-stat 503 becomes embedded DeleteBatchError");
                assert_eq!(batch_err.code.as_deref(), Some("ServiceUnavailable"));
                pending_metrics.push(metric);

                // Nothing should be emitted before the HTTP 200 multi-object response is finalized.
                assert!(collect_counts(&recorder).is_empty());

                emit_delete_objects_embedded_503_metrics(pending_metrics);
            });
            guard.response(200);
        });

        let counts = collect_counts(&recorder);
        assert_eq!(
            counts.get(&(
                "s3:DeleteObjects".to_owned(),
                "ServiceUnavailable".to_owned(),
                "namespace_lock_unavailable".to_owned()
            )),
            Some(&1)
        );
        assert_eq!(
            counts.get(&(
                "s3:DeleteObjects".to_owned(),
                "ServiceUnavailable".to_owned(),
                "namespace_lock_timeout".to_owned()
            )),
            Some(&1)
        );
        assert_eq!(
            counts.get(&(
                "s3:DeleteObjects".to_owned(),
                "ServiceUnavailable".to_owned(),
                "storage_write_quorum".to_owned()
            )),
            Some(&1)
        );
        assert_eq!(
            counts.get(&(
                "s3:DeleteObjects".to_owned(),
                "ServiceUnavailable".to_owned(),
                "storage_read_quorum".to_owned()
            )),
            Some(&1)
        );
        assert_eq!(
            counts.values().sum::<u64>(),
            4,
            "expected exactly four embedded 503 attributions, got {counts:?}"
        );

        // 2. If a later NoSuchBucket aborts the pre-stat loop, earlier pre-stat 503 entries
        // are discarded and must not emit counters.
        let aborted_recorder = DebuggingRecorder::new();
        with_local_recorder(&aborted_recorder, || {
            let mut guard = S3HttpRequestGuard::new("POST");
            guard.in_scope(|| {
                observe_s3_http_operation(S3Operation::DeleteObjects);
                let first = ObjectToDelete {
                    object_name: "k1".to_string(),
                    ..Default::default()
                };
                let second = ObjectToDelete {
                    object_name: "k2".to_string(),
                    ..Default::default()
                };
                let pre_stat_results = [
                    (first, ApiError::from(StorageError::ErasureReadQuorum)),
                    (second, ApiError::from(StorageError::BucketNotFound("bucket".to_owned()))),
                ];
                let aborted: S3Result<Vec<Option<Embedded503Metric>>> = pre_stat_results
                    .into_iter()
                    .map(|(obj, err)| project_delete_objects_pre_stat_error_with_503(obj, false, err).map(|(_, metric)| metric))
                    .collect();
                assert!(aborted.is_err(), "NoSuchBucket must abort the shared DeleteObjects request");
            });
            guard.response(404);
        });
        assert!(
            collect_counts(&aborted_recorder).is_empty(),
            "discarded pre-stat 503 entries must not emit counters when NoSuchBucket aborts the batch"
        );
    }

    #[test]
    fn delete_objects_storage_diagnostics_preserve_mixed_result_semantics() {
        let mut objects = (0..7)
            .map(|index| ObjectToDelete {
                object_name: format!("key-{index}"),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        objects[2].delete_condition = Some(DeleteObjectCondition::Exists);
        let errors = vec![
            None,
            Some(StorageError::FileNotFound),
            Some(StorageError::FileNotFound),
            Some(StorageError::NamespaceLockQuorumUnavailable {
                mode: "delete_objects_commit",
                bucket: "bucket".to_owned(),
                object: "key-3".to_owned(),
                required: 1,
                achieved: 0,
            }),
            Some(StorageError::ErasureWriteQuorum),
            Some(StorageError::Timeout),
            Some(StorageError::PreconditionFailed),
        ];
        assert_eq!(
            delete_objects_storage_error_counts(&objects, &errors),
            BTreeMap::from([
                ("condition", 1),
                ("namespace_lock_quorum", 1),
                ("not_found", 1),
                ("timeout", 1),
                ("write_quorum", 1),
            ])
        );
        let deleted = StorageDeletedObject::default();
        let results = objects
            .iter()
            .zip(&errors)
            .map(|(object, error)| reduce_delete_objects_result(object, &deleted, error.as_ref(), false))
            .collect::<Vec<_>>();
        assert!(results[0].is_ok(), "a successful storage result remains successful");
        assert!(results[1].is_ok(), "ordinary missing objects remain idempotent success");
        assert_eq!(
            results[2]
                .as_ref()
                .expect_err("conditional missing object must fail")
                .code
                .as_deref(),
            Some("NoSuchKey")
        );
        assert_eq!(
            results[3]
                .as_ref()
                .expect_err("lost namespace fence must fail")
                .code
                .as_deref(),
            Some("ServiceUnavailable")
        );
        assert!(results[4..].iter().all(Result::is_err));
    }

    #[test]
    #[serial_test::serial]
    fn execute_delete_objects_conditions_authorize_per_entry_and_keep_quiet_errors() {
        crate::app::gating_test_env::run_large_stack_test("conditional-bulk-delete-api", || async {
            use crate::app::storage_api::test::contract::bucket::{
                BucketOperations as _, DeleteBucketOptions, MakeBucketOptions,
            };

            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            if current_app_context().is_none() {
                crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
            }
            let bucket = format!("conditional-bulk-api-{}", Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create conditional bulk-delete bucket");
            let mut readable_etag = String::new();
            let mut denied_etag = String::new();
            let mut total_size = 0;
            for key in [
                "readable",
                "denied",
                "wildcard",
                "unconditional",
                "invalid",
                "version-combination",
            ] {
                let object = store
                    .put_object(
                        &bucket,
                        key,
                        &mut PutObjReader::from_vec(format!("payload-{key}").into_bytes()),
                        &ObjectOptions::default(),
                    )
                    .await
                    .expect("seed object before request authorization");
                if key == "readable" {
                    readable_etag = object.etag.expect("readable fixture has an ETag");
                } else if key == "denied" {
                    denied_etag = object.etag.expect("denied fixture has an ETag");
                }
                total_size += u64::try_from(object.size).expect("fixture size is nonnegative");
            }
            crate::app::storage_api::test::data_usage::seed_bucket_usage_memory_for_test(&bucket, total_size).await;
            let policy_json = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::{bucket}/*"]}},{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{bucket}/readable"]}},{{"Effect":"Deny","Principal":{{"AWS":"*"}},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{bucket}/denied","arn:aws:s3:::{bucket}/wildcard"]}}]}}"#
            );
            let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
                .await
                .expect("test bucket metadata"))
            .clone();
            metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse conditional delete policy"));
            metadata.policy_config_json = policy_json.into_bytes();
            crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
                .await
                .expect("publish conditional delete authorization policy");
            let strong = |value| DeleteBatchETag { value, weak: false };
            let requests = vec![
                DeleteBatchEntry {
                    key: "readable".to_string(),
                    e_tag: Some(strong(readable_etag.clone())),
                    ..Default::default()
                },
                DeleteBatchEntry {
                    key: "readable".to_string(),
                    e_tag: Some(strong("stale-etag".to_string())),
                    ..Default::default()
                },
                DeleteBatchEntry {
                    key: "readable".to_string(),
                    e_tag: Some(strong(readable_etag)),
                    ..Default::default()
                },
                DeleteBatchEntry {
                    key: "denied".to_string(),
                    e_tag: Some(strong(denied_etag)),
                    ..Default::default()
                },
                DeleteBatchEntry {
                    key: "wildcard".to_string(),
                    e_tag: Some(strong("*".to_string())),
                    ..Default::default()
                },
                DeleteBatchEntry {
                    key: "missing".to_string(),
                    e_tag: Some(strong("*".to_string())),
                    ..Default::default()
                },
                DeleteBatchEntry {
                    key: "invalid".to_string(),
                    e_tag: Some(strong("".to_string())),
                    ..Default::default()
                },
                DeleteBatchEntry {
                    key: "version-combination".to_string(),
                    e_tag: Some(strong("*".to_string())),
                    version_id: Some("null".to_string()),
                    ..Default::default()
                },
                DeleteBatchEntry {
                    key: "unconditional".to_string(),
                    ..Default::default()
                },
            ];
            let input = DeleteBatchInput {
                bucket: bucket.clone(),
                objects: requests,
                quiet: Some(false),
            };
            let mut req = method_only_delete_envelope(Method::POST);
            req.install_req_info(crate::storage::req_info::ReqInfo::default());
            let usecase = DefaultObjectUsecase::from_global();
            let response = usecase
                .execute_delete_objects(req, input)
                .await
                .expect("mixed batch returns per-entry outcomes");
            let deleted = response
                .deleted
                .expect("non-quiet batch reports every successful input entry");
            assert_eq!(
                deleted.iter().map(|object| object.key.as_deref()).collect::<Vec<_>>(),
                vec![Some("readable"), Some("readable"), Some("wildcard"), Some("unconditional")],
                "duplicate actions preserve both original input results"
            );
            let errors = response.errors.expect("failed entries remain visible in Quiet mode");
            let actual = errors
                .iter()
                .map(|error| (error.key.as_deref(), error.code.as_deref()))
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                vec![
                    (Some("readable"), Some("PreconditionFailed")),
                    (Some("denied"), Some("AccessDenied")),
                    (Some("missing"), Some("NoSuchKey")),
                    (Some("invalid"), Some("InvalidArgument")),
                    (Some("version-combination"), Some("InvalidRequest")),
                ]
            );
            for key in ["denied", "invalid", "version-combination"] {
                store
                    .get_object_info(&bucket, key, &ObjectOptions::default())
                    .await
                    .expect("rejected entry preserves data");
            }
            for key in ["readable", "wildcard", "unconditional"] {
                let error = store
                    .get_object_info(&bucket, key, &ObjectOptions::default())
                    .await
                    .expect_err("successful entry deletes data");
                assert!(is_err_object_not_found(&error));
            }
            let mut usage = rustfs_data_usage::DataUsageInfo::default();
            crate::app::storage_api::test::data_usage::apply_bucket_usage_memory_overlay(&mut usage).await;
            let retained_size = ["denied", "invalid", "version-combination"]
                .into_iter()
                .map(|key| u64::try_from(format!("payload-{key}").len()).expect("fixture sizes fit u64"))
                .sum::<u64>();
            assert_eq!(
                usage.buckets_usage.get(&bucket).map(|value| value.size),
                Some(retained_size),
                "duplicate success and failed conditions must not subtract additional object bytes"
            );

            let quiet_input = DeleteBatchInput {
                bucket: bucket.clone(),
                objects: vec![
                    DeleteBatchEntry {
                        key: "unconditional".to_string(),
                        ..Default::default()
                    },
                    DeleteBatchEntry {
                        key: "missing".to_string(),
                        e_tag: Some(strong("*".to_string())),
                        ..Default::default()
                    },
                ],
                quiet: Some(true),
            };
            let mut quiet_req = method_only_delete_envelope(Method::POST);
            quiet_req.install_req_info(crate::storage::req_info::ReqInfo::default());
            let quiet_response = usecase
                .execute_delete_objects(quiet_req, quiet_input)
                .await
                .expect("quiet batch succeeds");
            assert!(quiet_response.deleted.is_none(), "Quiet hides only successful entries");
            let quiet_errors = quiet_response.errors.expect("Quiet preserves errors");
            assert_eq!(quiet_errors.len(), 1);
            assert_eq!(quiet_errors[0].key.as_deref(), Some("missing"));
            assert_eq!(quiet_errors[0].code.as_deref(), Some("NoSuchKey"));
            store
                .delete_bucket(
                    &bucket,
                    &DeleteBucketOptions {
                        force: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("remove fixture bucket");
        });
    }

    #[test]
    fn invalid_delete_key_still_records_an_audit() {
        crate::app::gating_test_env::run_large_stack_test("invalid-delete-audit", || async {
            let bucket = format!("invalid-delete-audit-{}", Uuid::new_v4());
            let probe = crate::app::storage_api::object_usecase::helper::MutationCompletionProbe::install(&bucket);
            let envelope =
                delete_envelope(Method::DELETE, format!("/{bucket}/key").parse().expect("URI"), http::Extensions::new());
            let error = Box::pin(DefaultObjectUsecase::from_global().execute_delete_object_fields(
                envelope,
                bucket,
                "bad\0key".to_owned(),
                None,
            ))
            .await
            .expect_err("invalid key");
            assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
            let audits = probe.audits.lock().expect("audits");
            assert_eq!(audits.len(), 1);
            assert_eq!(audits[0].api.status.as_deref(), Some("failure"));
            assert!(probe.events.lock().expect("events").is_empty());
        });
    }

    #[test]
    #[serial_test::serial]
    fn cancelled_delete_requests_complete_audit_and_notifications() {
        crate::app::gating_test_env::run_large_stack_test("owned-delete-events", || async {
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            let (store, context) = real_store_test_context().await;
            for batch in [false, true] {
                let bucket = format!("delete-owned-event-{}", Uuid::new_v4());
                store
                    .make_bucket(&bucket, &MakeBucketOptions::default())
                    .await
                    .expect("bucket");
                for key in ["first", "second"] {
                    let mut reader = PutObjReader::from_vec(b"object".to_vec());
                    store
                        .put_object(&bucket, key, &mut reader, &ObjectOptions::default())
                        .await
                        .expect("object");
                }
                let policy_json = format!(
                    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
                );
                let mut metadata = (*crate::storage::get_bucket_metadata(&bucket).await.expect("metadata")).clone();
                metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("policy"));
                metadata.policy_config_json = policy_json.into_bytes();
                crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
                    .await
                    .expect("policy metadata");
                let probe = crate::app::storage_api::object_usecase::helper::MutationCompletionProbe::install(&bucket);
                let (entered, resume) = probe.pause_after_commit();
                let usecase = DefaultObjectUsecase::with_context(Some(context.clone()));
                let request_bucket = bucket.clone();
                let deletion = tokio::spawn(async move {
                    if batch {
                        let input = DeleteBatchInput {
                            bucket: request_bucket.clone(),
                            objects: ["first", "second"]
                                .into_iter()
                                .map(|key| DeleteBatchEntry {
                                    key: key.to_owned(),
                                    ..Default::default()
                                })
                                .collect(),
                            quiet: Some(false),
                        };
                        let mut request = delete_envelope(
                            Method::POST,
                            format!("/{request_bucket}").parse().expect("URI"),
                            http::Extensions::new(),
                        );
                        request.install_req_info(crate::storage::req_info::ReqInfo::default());
                        usecase.execute_delete_objects(request, input).await.map(|_| ())
                    } else {
                        let envelope = delete_envelope(
                            Method::DELETE,
                            format!("/{request_bucket}/first").parse().expect("URI"),
                            http::Extensions::new(),
                        );
                        usecase
                            .execute_delete_object_fields(envelope, request_bucket, "first".to_owned(), None)
                            .await
                            .map(|_| ())
                    }
                });
                tokio::time::timeout(std::time::Duration::from_secs(10), entered.wait())
                    .await
                    .expect("committed delete");
                deletion.abort();
                assert!(deletion.await.expect_err("cancel waiter").is_cancelled());
                resume.wait().await;
                probe.wait_for(1, if batch { 2 } else { 1 }).await;
                assert!(
                    store
                        .get_object_info(&bucket, "first", &ObjectOptions::default())
                        .await
                        .is_err()
                );
                let audits = probe.audits.lock().expect("audits");
                assert_eq!(audits.len(), 1);
                assert_eq!(audits[0].api.status.as_deref(), Some("success"));
                let events = probe.events.lock().expect("events");
                assert_eq!(events.len(), if batch { 2 } else { 1 });
                assert!(events.iter().all(|event| event.event_name == EventName::ObjectRemovedDelete));
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn recursive_delete_holds_writer_exclusion_after_authorization() {
        crate::app::gating_test_env::run_large_stack_test("recursive-delete-writer-exclusion", || async {
            use crate::app::storage_api::test::contract::bucket::{
                BucketOperations as _, DeleteBucketOptions, MakeBucketOptions,
            };
            use std::time::Duration;

            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            if current_app_context().is_none() {
                crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
            }
            let context = current_app_context().expect("recursive delete test requires an AppContext");
            let bucket = format!("recursive-delete-writer-{}", Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create test bucket");
            let mut reader = PutObjReader::from_vec(b"old".to_vec());
            store
                .put_object(&bucket, "folder/old", &mut reader, &ObjectOptions::default())
                .await
                .expect("seed old object");

            let policy_json = format!(
                r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
            );
            let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
                .await
                .expect("load test metadata"))
            .clone();
            metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse test policy"));
            metadata.policy_config_json = policy_json.into_bytes();
            crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
                .await
                .expect("publish test policy");

            let mut req = method_only_delete_envelope(Method::DELETE);
            req.headers_mut()
                .insert("x-rustfs-force-delete", HeaderValue::from_static("true"));
            req.install_req_info(crate::storage::req_info::ReqInfo {
                is_owner: true,
                bucket: Some(bucket.clone()),
                object: Some("folder/".to_owned()),
                ..Default::default()
            });
            let loaded = Arc::new(tokio::sync::Barrier::new(2));
            let resume = Arc::new(tokio::sync::Barrier::new(2));
            install_delete_source_test_hook(bucket.clone(), Arc::clone(&loaded), Arc::clone(&resume));
            let usecase = DefaultObjectUsecase::with_context(Some(context));
            let delete_bucket = bucket.clone();
            let delete = tokio::spawn(async move {
                usecase
                    .execute_delete_object_fields(req, delete_bucket, "folder/".to_owned(), None)
                    .await
            });
            tokio::time::timeout(Duration::from_secs(30), loaded.wait())
                .await
                .expect("force delete reaches authorized pre-commit pause");

            let writer_store = Arc::clone(&store);
            let writer_bucket = bucket.clone();
            let mut writer = tokio::spawn(async move {
                let mut reader = PutObjReader::from_vec(b"new".to_vec());
                writer_store
                    .put_object(&writer_bucket, "folder/new", &mut reader, &ObjectOptions::default())
                    .await
            });
            let before_delete = tokio::time::timeout(Duration::from_secs(1), &mut writer).await;
            resume.wait().await;
            tokio::time::timeout(Duration::from_secs(30), delete)
                .await
                .expect("force delete completes without lock recursion")
                .expect("delete task joins")
                .expect("force delete succeeds");
            assert!(
                before_delete.is_err(),
                "a writer must not enter the authorized subtree before deletion commits"
            );
            tokio::time::timeout(Duration::from_secs(30), writer)
                .await
                .expect("writer resumes after deletion")
                .expect("writer task joins")
                .expect("writer succeeds");
            store
                .get_object_info(&bucket, "folder/new", &ObjectOptions::default())
                .await
                .expect("post-delete writer's object survives");
            assert!(
                store
                    .get_object_info(&bucket, "folder/old", &ObjectOptions::default())
                    .await
                    .is_err(),
                "authorized old object is removed"
            );
            store
                .delete_bucket(
                    &bucket,
                    &DeleteBucketOptions {
                        force: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("remove test bucket");
        });
    }

    #[test]
    fn recursive_force_delete_requires_authenticated_or_replica_context() {
        let mut headers = HeaderMap::new();
        headers.insert("x-rustfs-force-delete", HeaderValue::from_static("true"));

        assert!(!recursive_force_delete_has_authenticated_caller(&headers, false, false));
        assert!(recursive_force_delete_has_authenticated_caller(&headers, true, false));
        assert!(recursive_force_delete_has_authenticated_caller(&headers, false, true));
        assert!(recursive_force_delete_has_authenticated_caller(&HeaderMap::new(), false, false));
    }

    #[tokio::test]
    async fn execute_delete_object_rejects_untrusted_force_delete_before_store_access() {
        let mut req = method_only_delete_envelope(Method::DELETE);
        req.headers_mut()
            .insert("x-rustfs-force-delete", HeaderValue::from_static("true"));
        req.install_req_info(crate::storage::req_info::ReqInfo::default());

        let err = DefaultObjectUsecase::without_context()
            .execute_delete_object_fields(req, "test-bucket".to_owned(), "prefix/object".to_owned(), None)
            .await
            .expect_err("untrusted force-delete must be rejected before storage lookup");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);
    }

    #[test]
    #[serial_test::serial]
    fn replicated_version_purge_bypasses_governance_only_with_bypass_permission() {
        crate::app::gating_test_env::run_large_stack_test("replicated-purge-governance-bypass", || async {
            use crate::app::storage_api::test::contract::bucket::{
                BucketOperations as _, DeleteBucketOptions, MakeBucketOptions,
            };

            async fn may_bypass(bucket: &str, statements: &str, opts: &ObjectOptions) -> bool {
                let policy_json = format!(r#"{{"Version":"2012-10-17","Statement":[{statements}]}}"#).replace("BUCKET", bucket);
                let mut metadata = (*crate::storage::get_bucket_metadata(bucket).await.expect("load test metadata")).clone();
                metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse test policy"));
                metadata.policy_config_json = policy_json.into_bytes();
                crate::storage::storage_api::set_bucket_metadata(bucket.to_owned(), metadata)
                    .await
                    .expect("publish test policy");

                let mut envelope = method_only_delete_envelope(Method::DELETE);
                envelope.install_req_info(crate::storage::req_info::ReqInfo {
                    bucket: Some(bucket.to_owned()),
                    object: Some("object".to_owned()),
                    version_id: opts.version_id.clone(),
                    ..Default::default()
                });
                let allowed = delete_may_bypass_governance(&mut envelope, opts)
                    .await
                    .expect("a denied bypass probe is not a request error");
                assert!(
                    !req_info_ref(&envelope).expect("request info").suppress_denial_log,
                    "the quiet probe must restore suppress_denial_log"
                );
                allowed
            }

            const ALLOW_REPLICA_DELETE: &str = r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:DeleteObjectVersion","s3:ReplicateDelete"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
            const ALLOW_BYPASS: &str = r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:BypassGovernanceRetention"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
            const ALLOW_ALL: &str =
                r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:*"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
            const DENY_BYPASS: &str = r#"{"Effect":"Deny","Principal":{"AWS":"*"},"Action":["s3:BypassGovernanceRetention"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;

            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            if current_app_context().is_none() {
                crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
            }
            let bucket = format!("replicated-purge-bypass-{}", Uuid::new_v4().simple());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create test bucket");

            let replicated_purge = ObjectOptions {
                replication_request: true,
                version_id: Some(Uuid::new_v4().to_string()),
                ..Default::default()
            };
            assert!(
                !may_bypass(&bucket, ALLOW_REPLICA_DELETE, &replicated_purge).await,
                "s3:ReplicateDelete alone must not clear GOVERNANCE retention"
            );
            assert!(
                !may_bypass(&bucket, &format!("{ALLOW_ALL},{DENY_BYPASS}"), &replicated_purge).await,
                "an explicit Deny on s3:BypassGovernanceRetention must hold against replica headers"
            );
            assert!(
                may_bypass(&bucket, &format!("{ALLOW_REPLICA_DELETE},{ALLOW_BYPASS}"), &replicated_purge).await,
                "a replication identity holding s3:BypassGovernanceRetention still purges without the header"
            );

            let local_version_delete = ObjectOptions {
                replication_request: false,
                ..replicated_purge.clone()
            };
            assert!(
                !may_bypass(&bucket, ALLOW_ALL, &local_version_delete).await,
                "a local version delete without the bypass header never gets bypass"
            );
            let replicated_marker_creation = ObjectOptions {
                version_id: None,
                ..replicated_purge
            };
            assert!(
                !may_bypass(&bucket, ALLOW_ALL, &replicated_marker_creation).await,
                "a replicated delete without a version id creates a delete marker and gets no bypass"
            );

            store
                .delete_bucket(
                    &bucket,
                    &DeleteBucketOptions {
                        force: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("remove test bucket");
        });
    }

    fn delete_marker_creating_opts() -> ObjectOptions {
        ObjectOptions {
            version_id: None,
            versioned: true,
            version_suspended: false,
            ..Default::default()
        }
    }

    #[test]
    fn delete_objects_pre_stat_skippable_for_delete_marker_on_plain_bucket() {
        assert!(can_skip_delete_objects_pre_stat(false, &delete_marker_creating_opts(), true, false));
    }

    #[test]
    fn delete_objects_pre_stat_kept_for_object_lock_buckets() {
        assert!(!can_skip_delete_objects_pre_stat(true, &delete_marker_creating_opts(), true, false));
    }

    #[test]
    fn delete_objects_pre_stat_kept_for_explicit_version_deletes() {
        let opts = ObjectOptions {
            version_id: Some(Uuid::new_v4().to_string()),
            versioned: true,
            version_suspended: false,
            ..Default::default()
        };
        assert!(!can_skip_delete_objects_pre_stat(false, &opts, true, false));
    }

    #[test]
    fn delete_objects_pre_stat_skips_plain_unversioned_entries() {
        let opts = ObjectOptions::default();
        assert!(can_skip_delete_objects_pre_stat(false, &opts, false, false));
        assert!(!can_skip_delete_objects_pre_stat(true, &opts, false, false));
        assert!(!can_skip_delete_objects_pre_stat(false, &opts, false, true));
    }

    #[test]
    fn delete_objects_pre_stat_keeps_unversioned_http_conditions_and_version_ids() {
        let header_condition = ObjectOptions {
            http_preconditions: Some(Default::default()),
            ..Default::default()
        };
        assert!(!can_skip_delete_objects_pre_stat(false, &header_condition, false, false));

        for synthetic_version_id in [false, true] {
            let version_address = ObjectOptions {
                version_id: Some(Uuid::nil().to_string()),
                synthetic_version_id,
                ..Default::default()
            };
            assert!(!can_skip_delete_objects_pre_stat(false, &version_address, false, false));
        }
    }

    #[test]
    fn delete_objects_pre_stat_skips_plain_suspended_entries() {
        let opts = ObjectOptions {
            version_suspended: true,
            ..Default::default()
        };
        assert!(can_skip_delete_objects_pre_stat(false, &opts, false, false));
        assert!(!can_skip_delete_objects_pre_stat(true, &opts, false, false));
        assert!(!can_skip_delete_objects_pre_stat(false, &opts, false, true));
    }

    #[test]
    fn delete_objects_pre_stat_kept_when_accounting_snapshot_disagrees() {
        // Keep the existing marker-specific skip tied to the accounting decision.
        assert!(!can_skip_delete_objects_pre_stat(false, &delete_marker_creating_opts(), false, false));
    }

    #[test]
    fn delete_accounting_recognizes_explicit_null_as_current_object() {
        let opts = ObjectOptions {
            version_id: Some(Uuid::nil().to_string()),
            version_suspended: true,
            ..Default::default()
        };
        assert!(delete_removes_current_object(&opts));
        assert!(delete_request_targets_current(Some(Uuid::nil())));
        assert!(!delete_request_targets_current(Some(Uuid::new_v4())));
        assert!(!delete_removes_current_object(&ObjectOptions {
            version_id: Some(Uuid::new_v4().to_string()),
            ..Default::default()
        }));
    }

    #[test]
    fn compressed_object_delete_restores_usage_baseline() {
        let mut metadata = HashMap::new();
        insert_str(&mut metadata, SUFFIX_COMPRESSION, "klauspost/compress/s2".to_string());
        let object = ObjectInfo {
            size: 400,
            actual_size: 1000,
            user_defined: Arc::new(metadata),
            ..Default::default()
        };
        let accounting_size = quota_object_size(&object).expect("logical compressed size should be canonical");

        assert_eq!(
            delete_memory_update(false, false, true, Some(accounting_size), true),
            Some(DeleteMemoryUpdate::Object {
                size: 1000,
                removed_current_object: true,
            })
        );
    }

    #[test]
    fn invalid_accounting_metadata_is_reconciled_without_overflow() {
        assert_eq!(delete_memory_update(false, false, true, None, true), None);
        assert_eq!(
            delete_memory_update(false, true, true, None, true),
            Some(DeleteMemoryUpdate::DeleteMarker)
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn compressed_delete_requests_update_observed_usage_without_releasing_quota_floor() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
        use crate::app::storage_api::test::data_usage::apply_bucket_usage_memory_overlay;

        async fn observed_bucket_usage(bucket: &str) -> Option<u64> {
            let mut usage = rustfs_data_usage::DataUsageInfo::default();
            apply_bucket_usage_memory_overlay(&mut usage).await;
            usage.buckets_usage.get(bucket).map(|value| value.size)
        }

        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if current_app_context().is_none() {
            crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let bucket = format!("compressed-delete-request-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create compressed delete request bucket");

        // Seed the process-local usage with the canonical logical bytes. The
        // direct storage PUT below intentionally does not apply an app-layer
        // usage delta; the two real DELETE requests must remove exactly this
        // amount through their request-layer wiring.
        crate::app::storage_api::test::data_usage::seed_bucket_usage_memory_for_test(&bucket, 2_000).await;

        for object in ["single", "batch"] {
            let mut metadata = HashMap::new();
            insert_str(&mut metadata, SUFFIX_COMPRESSION, "klauspost/compress/s2".to_string());
            insert_str(&mut metadata, SUFFIX_ACTUAL_SIZE, "1000".to_string());
            let reader = HashReader::from_stream(std::io::Cursor::new(vec![0x5a; 400]), 400, 1000, None, None, false)
                .expect("compressed fixture reader should be valid");
            let mut reader = PutObjReader::new(reader);
            store
                .put_object(
                    &bucket,
                    object,
                    &mut reader,
                    &ObjectOptions {
                        user_defined: metadata,
                        ..Default::default()
                    },
                )
                .await
                .expect("compressed fixture object should be written");
        }

        let mut single_req = method_only_delete_envelope(Method::DELETE);
        single_req.install_req_info(crate::storage::req_info::ReqInfo {
            cred: Some(rustfs_credentials::Credentials::default()),
            is_owner: true,
            ..Default::default()
        });
        DefaultObjectUsecase::from_global()
            .execute_delete_object_fields(single_req, bucket.clone(), "single".to_owned(), None)
            .await
            .expect("single compressed delete should succeed");
        assert_eq!(
            observed_bucket_usage(&bucket).await,
            Some(1_000),
            "single delete must subtract the logical accounting size"
        );
        assert_eq!(
            crate::app::storage_api::test::data_usage::get_bucket_usage_memory(&bucket).await,
            Some(2_000),
            "quota must retain the pre-delete floor until scanner reconciliation"
        );

        let input = DeleteBatchInput {
            bucket: bucket.clone(),
            objects: vec![DeleteBatchEntry {
                key: "batch".to_string(),
                ..Default::default()
            }],
            quiet: None,
        };
        let mut batch_req = method_only_delete_envelope(Method::POST);
        batch_req.install_req_info(crate::storage::req_info::ReqInfo {
            cred: Some(rustfs_credentials::Credentials::default()),
            is_owner: true,
            ..Default::default()
        });
        DefaultObjectUsecase::from_global()
            .execute_delete_objects(batch_req, input)
            .await
            .expect("batch compressed delete should succeed");
        assert_eq!(
            observed_bucket_usage(&bucket).await,
            Some(0),
            "batch delete must subtract the committed logical accounting size"
        );
        assert_eq!(
            crate::app::storage_api::test::data_usage::get_bucket_usage_memory(&bucket).await,
            Some(2_000),
            "quota must retain both pending deletes until scanner reconciliation"
        );

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("clean up compressed delete request bucket");
    }

    #[test]
    fn delete_replication_state_from_config_tracks_downstream_delete_marker_targets() {
        let arn = "arn:aws:s3:::target-bucket".to_string();
        let config = PersistedReplicationConfiguration {
            role: arn.clone(),
            rules: vec![PersistedReplicationRule {
                delete_marker_replication: Some(PersistedOptionalReplicationStatus {
                    status: Some(Status::ENABLED.to_string()),
                }),
                delete_replication: None,
                destination: PersistedReplicationDestination {
                    bucket: arn.clone(),
                    ..Default::default()
                },
                existing_object_replication: Some(PersistedReplicationStatus {
                    status: Status::ENABLED.to_string(),
                }),
                filter: None,
                id: Some("rule-1".to_string()),
                prefix: Some("test/".to_string()),
                priority: Some(1),
                source_selection_criteria: Some(PersistedSourceSelectionCriteria {
                    replica_modifications: Some(PersistedReplicationStatus {
                        status: Status::ENABLED.to_string(),
                    }),
                    sse_kms_encrypted_objects: None,
                }),
                status: Status::ENABLED.to_string(),
            }],
        };
        let obj_info = ObjectInfo {
            bucket: "bucket".to_string(),
            name: "test/object.txt".to_string(),
            delete_marker: true,
            replication_status: ReplicationStatusType::Replica,
            ..Default::default()
        };

        let state = delete_replication_state_from_config(&config, &obj_info, None, true)
            .expect("replica delete marker should be forwarded to downstream targets");
        let pending = format!("{arn}=PENDING;");

        assert_eq!(state.replication_status_internal.as_deref(), Some(pending.as_str()));
        assert_eq!(state.replicate_decision_str, format!("{arn}=true;false;{arn};"));
        assert!(state.targets.contains_key(&arn));
    }

    #[test]
    fn delete_replication_state_from_config_skips_replica_delete_without_replica_modifications() {
        let arn = "arn:aws:s3:::target-bucket".to_string();
        let config = PersistedReplicationConfiguration {
            role: arn.clone(),
            rules: vec![PersistedReplicationRule {
                delete_marker_replication: Some(PersistedOptionalReplicationStatus {
                    status: Some(Status::ENABLED.to_string()),
                }),
                delete_replication: None,
                destination: PersistedReplicationDestination {
                    bucket: arn,
                    ..Default::default()
                },
                existing_object_replication: Some(PersistedReplicationStatus {
                    status: Status::ENABLED.to_string(),
                }),
                filter: None,
                id: Some("rule-1".to_string()),
                prefix: Some("test/".to_string()),
                priority: Some(1),
                source_selection_criteria: None,
                status: Status::ENABLED.to_string(),
            }],
        };
        let obj_info = ObjectInfo {
            bucket: "bucket".to_string(),
            name: "test/object.txt".to_string(),
            delete_marker: true,
            replication_status: ReplicationStatusType::Replica,
            ..Default::default()
        };

        assert!(
            delete_replication_state_from_config(&config, &obj_info, None, true).is_none(),
            "replica deletes must only fan out when ReplicaModifications are enabled"
        );
    }

    #[test]
    fn delete_replication_state_from_config_requires_delete_switch_for_marker_version_purges() {
        let arn = "arn:aws:s3:::target-bucket".to_string();
        let mut config = PersistedReplicationConfiguration {
            role: arn.clone(),
            rules: vec![PersistedReplicationRule {
                delete_marker_replication: Some(PersistedOptionalReplicationStatus {
                    status: Some(Status::ENABLED.to_string()),
                }),
                delete_replication: None,
                destination: PersistedReplicationDestination {
                    bucket: arn.clone(),
                    ..Default::default()
                },
                existing_object_replication: Some(PersistedReplicationStatus {
                    status: Status::ENABLED.to_string(),
                }),
                filter: None,
                id: Some("rule-1".to_string()),
                prefix: Some("test/".to_string()),
                priority: Some(1),
                source_selection_criteria: None,
                status: Status::ENABLED.to_string(),
            }],
        };
        let obj_info = ObjectInfo {
            bucket: "bucket".to_string(),
            name: "test/object.txt".to_string(),
            delete_marker: true,
            replication_status: ReplicationStatusType::Completed,
            ..Default::default()
        };

        let version_id = Some(Uuid::new_v4());
        assert!(
            delete_replication_state_from_config(&config, &obj_info, version_id, false).is_none(),
            "delete-marker version purge must not use DeleteMarkerReplication"
        );

        config.rules[0].delete_replication = Some(PersistedReplicationStatus {
            status: Status::ENABLED.to_string(),
        });
        let state = delete_replication_state_from_config(&config, &obj_info, version_id, false)
            .expect("delete-marker version purge should honor DeleteReplication");
        let pending = format!("{arn}=PENDING;");

        assert_eq!(state.version_purge_status_internal.as_deref(), Some(pending.as_str()));
        assert_eq!(state.replicate_decision_str, format!("{arn}=true;false;{arn};"));
        assert!(state.purge_targets.contains_key(&arn));
    }

    #[test]
    fn replica_delete_fanout_skips_site_replication_peers_but_keeps_chain_targets() {
        let peer_arn = "arn:rustfs:replication::peer-dep:bucket";
        let chain_arn = "arn:aws:s3:::downstream-bucket".to_string();
        let site_rule = crate::site_replication::build_site_replication_rule(peer_arn, 10, "site-repl-peer-dep");
        let mut chain_rule = site_rule.clone();
        chain_rule.id = Some("chain".to_string());
        chain_rule.priority = Some(1);
        chain_rule.destination.bucket = chain_arn.clone();
        let site_only = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![site_rule.clone()],
        };
        let site_and_chain = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![site_rule, chain_rule],
        };
        let marker = ObjectInfo {
            bucket: "bucket".to_string(),
            name: "object".to_string(),
            delete_marker: true,
            replication_status: ReplicationStatusType::Replica,
            ..Default::default()
        };
        let version = ObjectInfo {
            delete_marker: false,
            ..marker.clone()
        };
        // An ordinary bucket target ARN carries its target id, so an operator
        // rule named `site-repl-<target id>` has the derived shape.
        let shaped_operator_arn = "arn:minio:replication:us-east-1:target-1:downstream".to_string();
        let mut shaped_operator_rule =
            crate::site_replication::build_site_replication_rule(&shaped_operator_arn, 1, "site-repl-target-1");
        shaped_operator_rule.priority = Some(1);
        let shaped_operator_only = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![shaped_operator_rule],
        };
        assert!(has_site_replication_shaped_rule(&shaped_operator_only));
        let site_peers = HashSet::from(["peer-dep".to_string()]);
        let no_site_peers = HashSet::new();
        let removed_peer_only = HashSet::from(["other-dep".to_string()]);
        let purged_version = Some(Uuid::new_v4());
        let fanout_targets = |state: ReplicationState, version_id: Option<Uuid>| {
            if version_id.is_some() {
                state.purge_targets.keys().cloned().collect::<Vec<_>>()
            } else {
                state.targets.keys().cloned().collect::<Vec<_>>()
            }
        };

        for (source, version_id) in [(&marker, None), (&marker, purged_version), (&version, purged_version)] {
            assert!(
                delete_replication_state_from_config(&site_only, source, version_id, true).is_some(),
                "the site-replication rule alone would forward the replica delete"
            );
            assert!(
                replica_delete_fanout_state_from_config(&site_only, source, version_id, &site_peers).is_none(),
                "a replica delete must not echo back across the site-replication mesh"
            );

            let state = replica_delete_fanout_state_from_config(&site_and_chain, source, version_id, &site_peers)
                .expect("a replica delete must still follow a chained operator rule");
            assert!(!state.replicate_decision_str.contains(peer_arn));
            assert_eq!(fanout_targets(state, version_id), vec![chain_arn.clone()]);

            for peers in [&no_site_peers, &removed_peer_only, &site_peers] {
                let state = replica_delete_fanout_state_from_config(&shaped_operator_only, source, version_id, peers)
                    .expect("an operator rule naming no current site peer must keep forwarding replica deletes");
                assert_eq!(fanout_targets(state, version_id), vec![shaped_operator_arn.clone()]);
            }
            let state = replica_delete_fanout_state_from_config(&site_only, source, version_id, &no_site_peers)
                .expect("with site replication disabled a site-repl rule is an operator rule");
            assert_eq!(fanout_targets(state, version_id), vec![peer_arn.to_string()]);
        }
    }

    #[test]
    fn replica_delete_enrichment_must_not_reuse_upstream_targets() {
        let upstream_state = ReplicationState {
            replicate_decision_str: "arn:aws:s3:::upstream=true;false;arn:aws:s3:::upstream;".to_string(),
            replication_status_internal: Some("arn:aws:s3:::upstream=COMPLETED;".to_string()),
            targets: replication_statuses_map("arn:aws:s3:::upstream=COMPLETED;"),
            ..Default::default()
        };
        let mut delete_object = StorageDeletedObject::default();
        set_deleted_object_replication_state(&mut delete_object, &upstream_state);
        let obj_info = ObjectInfo {
            replication_status: ReplicationStatusType::Replica,
            ..Default::default()
        };

        let should_keep_existing = delete_object.replication_state.as_ref().is_some_and(|state| {
            obj_info.replication_status != ReplicationStatusType::Replica
                && !state.replicate_decision_str.is_empty()
                && (!state.targets.is_empty() || !state.purge_targets.is_empty())
        });

        assert!(
            !should_keep_existing,
            "replica fanout deletes must recompute targets from the local bucket config instead of reusing upstream replication state"
        );
    }

    #[test]
    fn delete_replication_version_id_uses_none_for_delete_marker_creation() {
        let source = ObjectInfo {
            delete_marker: true,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        assert_eq!(
            delete_replication_version_id(&source, false),
            None,
            "delete-marker creation must stay on the delete-marker replication path"
        );
    }

    #[test]
    fn delete_replication_version_id_keeps_version_for_marker_purge() {
        let version_id = Uuid::new_v4();
        let source = ObjectInfo {
            delete_marker: true,
            version_id: Some(version_id),
            ..Default::default()
        };

        assert_eq!(
            delete_replication_version_id(&source, true),
            Some(version_id),
            "delete-marker version purge must preserve the concrete version id for downstream purge replication"
        );
    }

    #[test]
    fn should_use_existing_delete_replication_info_ignores_replication_delete_marker_creation() {
        let opts = ObjectOptions {
            version_id: Some(Uuid::new_v4().to_string()),
            delete_marker: true,
            ..Default::default()
        };

        assert!(
            !should_use_existing_delete_replication_info(&opts, true),
            "replicated delete-marker creation carries a source version id header but must not be treated as a version purge"
        );
    }

    #[test]
    fn should_use_existing_delete_replication_info_keeps_version_delete_requests() {
        let opts = ObjectOptions {
            version_id: Some(Uuid::new_v4().to_string()),
            ..Default::default()
        };

        assert!(
            should_use_existing_delete_replication_info(&opts, true),
            "true version-delete requests should keep using the pre-delete object info"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn durable_quota_reclaims_overwrites_and_deleted_bytes() {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("quota-delta-reconcile", 4096).await;

        for byte in [0x41, 0x42] {
            let mut reader = PutObjReader::from_vec(vec![byte; 4096]);
            store
                .put_object(&bucket, "object", &mut reader, &ObjectOptions::default())
                .await
                .expect("same-size overwrite must consume no additional quota");
        }

        store
            .delete_object(&bucket, "object", ObjectOptions::default())
            .await
            .expect("delete quota-tracked object");
        // Deleted bytes are reclaimed by the owned reconciliation job; requests
        // no longer scan the bucket synchronously under the ledger lock.
        crate::app::storage_api::test::set_disk::retry_quota_reconciliation_for_test(Arc::clone(&store), &bucket)
            .await
            .expect("reconcile the deleted object's usage through the production worker");
        let mut replacement = PutObjReader::from_vec(vec![0x43; 4096]);
        store
            .put_object(&bucket, "replacement", &mut replacement, &ObjectOptions::default())
            .await
            .expect("reconciled deleted bytes must admit a full-size replacement");

        let mut excess = PutObjReader::from_vec(vec![0x44]);
        let err = store
            .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
            .await
            .expect_err("one byte beyond the reclaimed exact quota must be denied");
        assert!(matches!(
            err,
            StorageError::QuotaExceeded {
                current: 4096,
                limit: 4096
            }
        ));
    }
}

/// DeleteObjects refusals are audited once per denied action by `BulkDenialAudit`. The handler needs a
/// live store to run, so this source-level guard fails if the wiring is removed; it does not execute it.
#[cfg(test)]
mod bulk_denial_audit_wiring_tests {
    #[test]
    fn delete_objects_audits_refused_keys_in_aggregate() {
        // Only the code above this module counts; the guard's own text must not satisfy it.
        let source = include_str!("delete.rs")
            .split("\n#[cfg(test)]\nmod bulk_denial_audit_wiring_tests")
            .next()
            .unwrap();
        let started = source
            .find("BulkDenialAudit::start_owned(&mut envelope)")
            .expect("per-key denial audit is not suppressed");
        let finished = source
            .find("bulk_denials.finish_owned(&mut envelope, RequestEnvelope::audit_view)")
            .expect("the aggregate entry is not emitted");
        assert!(started < finished, "the aggregate must be emitted after the per-key checks");
        assert_eq!(
            source.matches("bulk_denials.denied(").count(),
            2,
            "both authorization checks must count their denials"
        );
    }
}
