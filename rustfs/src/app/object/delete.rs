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

pub(super) struct DeleteSelection {
    version_id: Option<String>,
    expected: Option<(Uuid, [u8; 32])>,
}

impl From<Option<String>> for DeleteSelection {
    fn from(version_id: Option<String>) -> Self {
        Self {
            version_id,
            expected: None,
        }
    }
}

const EVENT_DELETE_OBJECTS_STORAGE_RESULT: &str = "delete_objects_storage_result";

// Keep the all-or-nothing authorization pass bounded even for deep version histories.
const MAX_RECURSIVE_DELETE_VERSIONS: usize = 16_384;

/// The versions a recursive delete removes, and the time of the newest one.
#[derive(Debug)]
struct RecursiveDeletePlan {
    targets: Vec<(String, Uuid)>,
    newest: Option<OffsetDateTime>,
}

fn authorize_recursive_delete<'a>(
    envelope: &'a mut RequestEnvelope,
    store: &'a Arc<ECStore>,
    bucket: &'a str,
    prefix: &'a str,
    versioned_bucket: bool,
    replica: bool,
    deleted_at: Option<OffsetDateTime>,
) -> futures::future::BoxFuture<'a, S3Result<RecursiveDeletePlan>> {
    async move {
        let original_info = req_info_ref(envelope)?.clone();
        let descendant_prefix = if prefix.ends_with('/') {
            prefix.to_owned()
        } else {
            format!("{prefix}/")
        };
        let result = async {
            let mut targets = Vec::new();
            let mut newest = None;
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
                    // Written after the source deleted the prefix, which a peer that was away learns
                    // late: this version was never part of the deletion.
                    if deleted_at.is_some_and(|deleted_at| object.mod_time.is_some_and(|written| written > deleted_at)) {
                        continue;
                    }
                    newest = newest.max(object.mod_time);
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
                    return Ok(RecursiveDeletePlan { targets, newest });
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
    .boxed()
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
    if object.e_tag.is_none() && object.last_modified_time.is_none() && object.size.is_none() {
        return Ok(None);
    }
    let (code, message) = if object.version_id.is_some() {
        (
            S3ErrorCode::InvalidRequest,
            "Conditional delete parameters cannot be combined with an explicit VersionId".to_string(),
        )
    } else if object.e_tag.as_ref().is_some_and(|etag| etag.weak) {
        (S3ErrorCode::InvalidArgument, "A delete ETag condition must use a strong ETag".to_string())
    } else {
        match DeleteObjectCondition::from_parts(
            object.e_tag.as_ref().map(|etag| etag.value.as_str()),
            object.last_modified_time.map(|(secs, _nanos)| secs),
            object.size,
        ) {
            Ok(condition) => return Ok(condition),
            Err(error) => (S3ErrorCode::InvalidArgument, error.to_string()),
        }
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
fn replica_delete_fanout_state<'a>(
    snapshot: &'a DeleteReplicationConfigSnapshot,
    bucket: &'a str,
    replication_source: &'a ObjectInfo,
    version_id: Option<Uuid>,
) -> futures::future::BoxFuture<'a, Option<ReplicationState>> {
    async move {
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
    .boxed()
}

const BYPASS_GOVERNANCE_WITHOUT_OBJECT_LOCK: &str =
    "x-amz-bypass-governance-retention is only applicable to Object Lock enabled buckets.";

pub(crate) fn bypass_governance_header_present(headers: &http::HeaderMap) -> bool {
    // Match the gateway profile's header decoding: a lone empty header value is
    // absent. Any non-empty value (including `false`) still requests the header.
    let all = headers.get_all(rustfs_utils::http::AMZ_OBJECT_LOCK_BYPASS_GOVERNANCE);
    let mut values = all.iter();
    let Some(value) = values.next() else {
        return false;
    };
    if values.next().is_some() {
        return true;
    }
    !value.as_bytes().is_empty()
}

pub(crate) fn reject_bypass_governance_on_engine_bucket(headers: &http::HeaderMap) -> S3Result<()> {
    // Engine-bound buckets have no Object Lock state, so the header is never
    // applicable there. Keep the same empty-header-as-absent contract.
    if bypass_governance_header_present(headers) {
        return Err(rustfs_s3_types::S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            BYPASS_GOVERNANCE_WITHOUT_OBJECT_LOCK,
        ));
    }
    Ok(())
}

pub(crate) async fn require_object_lock_for_bypass_governance(bucket: &str, headers: &http::HeaderMap) -> S3Result<()> {
    if !bypass_governance_header_present(headers) {
        return Ok(());
    }
    match load_bucket_object_lock_config_state(bucket).await? {
        metadata_sys::ObjectLockConfigState::Configured { .. } => Ok(()),
        metadata_sys::ObjectLockConfigState::ConfirmedAbsent => Err(rustfs_s3_types::S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            BYPASS_GOVERNANCE_WITHOUT_OBJECT_LOCK,
        )),
        metadata_sys::ObjectLockConfigState::Fabricated => Err(rustfs_s3_types::S3Error::with_message(
            S3ErrorCode::InternalError,
            "Failed to load Object Lock configuration",
        )),
    }
}

/// Whether this delete may clear GOVERNANCE retention on the addressed version.
///
/// An explicit bypass header was already authorized for `s3:BypassGovernanceRetention`
/// by the access layer. A replicated version purge carries no bypass header (#6850),
/// so we quietly probe `s3:BypassGovernanceRetention` for the caller: `s3:ReplicateDelete`
/// is part of `s3:*` and must not stand in for the bypass permission or override an
/// explicit Deny on it. Without the permission, the delete proceeds as a plain version
/// delete and the WORM gate decides.
fn delete_may_bypass_governance<'a>(
    envelope: &'a mut RequestEnvelope,
    opts: &'a ObjectOptions,
) -> futures::future::BoxFuture<'a, S3Result<bool>> {
    async move {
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
    .boxed()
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

fn apply_delete_memory_update<'a>(bucket: &'a str, update: Option<DeleteMemoryUpdate>) -> futures::future::BoxFuture<'a, ()> {
    async move {
        match update {
            Some(DeleteMemoryUpdate::DeleteMarker) => record_bucket_delete_marker_memory(bucket).await,
            Some(DeleteMemoryUpdate::Object {
                size,
                removed_current_object,
            }) => record_bucket_object_delete_memory(bucket, size, removed_current_object).await,
            None => {}
        }
    }
    .boxed()
}

pub(super) fn apply_managed_delete_accounting<'a>(
    bucket: &'a str,
    accounting: &'a crate::app::storage_api::managed::DeleteAccounting,
) -> futures::future::BoxFuture<'a, ()> {
    apply_delete_memory_update(
        bucket,
        delete_memory_update(false, false, true, accounting.size, accounting.removed_current_object),
    )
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

/// Plain and explicit-version deletes get authoritative metadata for accounting, retention and tier
/// cleanup under the storage write lock. An advisory read would take a second
/// namespace lock per request entry, including duplicates of a busy key.
fn can_skip_delete_objects_pre_stat(
    bucket_lock_enabled: bool,
    opts: &ObjectOptions,
    accounting_creates_delete_marker: bool,
    has_entry_condition: bool,
) -> bool {
    if bucket_lock_enabled || opts.http_preconditions.is_some() || has_entry_condition {
        return false;
    }
    if opts.version_id.is_some() {
        // The set reads the requested version under the write lock, including
        // its retention and tier metadata. Avoid a second distributed lookup.
        return opts.versioned && !opts.version_suspended && !opts.synthetic_version_id && !accounting_creates_delete_marker;
    }
    !opts.versioned || (delete_creates_delete_marker(opts) && accounting_creates_delete_marker)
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
    pub(crate) fn execute_delete_objects(
        &self,
        envelope: RequestEnvelope,
        input: DeleteBatchInput,
    ) -> futures::future::BoxFuture<'_, S3Result<DeleteBatchOutput>> {
        let owner = self.clone();
        tracing::Instrument::instrument(
            run_owned_mutation(async move { owner.execute_delete_objects_owned(envelope, input).await }),
            tracing::debug_span!("execute_delete_objects"),
        )
        .boxed()
    }

    fn execute_delete_objects_owned(
        &self,
        mut envelope: RequestEnvelope,
        input: DeleteBatchInput,
    ) -> futures::future::BoxFuture<'_, S3Result<DeleteBatchOutput>> {
        async move {
            let view = envelope.audit_view();
            let helper =
                OperationHelper::from_view(&view, EventName::ObjectRemovedDelete, S3Operation::DeleteObjects).suppress_event();
            let request_context = helper.request_context_or_from_view(&view);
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
            require_object_lock_for_bypass_governance(&bucket, envelope.headers()).await?;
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
            let (dobjs, errs, accounting) = tracing::Instrument::instrument(
                store.delete_objects_with_tier_delete_journal_and_accounting(&bucket, object_to_delete.clone(), storage_delete_opts),
                tracing::trace_span!(target: crate::app::storage_api::diagnostic::DELETE_TIMING_TARGET, "delete_request", request_id = %request_context.request_id),
            ).await;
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
                    let _ =
                        invalidate_object_data_cache_after_delete_success(&cache_adapter, &bucket, &deleted.object_name).await;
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
            spawn_delivery_with_context(Some(request_context), async move {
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
        .boxed()
    }

    /// The access phase has installed `ReqInfo` and the pending bucket-generation guard; this
    /// adds `ReplicateDelete` for a replica delete, repeats `ForceDeleteObject` for a non-owner,
    /// and authorizes every descendant of a recursive force delete.
    pub fn execute_delete_object(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::DeleteObjectInput,
    ) -> futures::future::BoxFuture<'_, rustfs_s3_types::S3Result<gateway_dto::DeleteObjectOutput>> {
        let fut = self.execute_delete_object_fields(
            envelope,
            input.bucket.as_str().to_owned(),
            input.key.as_str().to_owned(),
            input.version_id,
        );
        tracing::Instrument::instrument(fut, tracing::info_span!("execute_delete_object")).boxed()
    }

    pub(crate) fn execute_delete_object_fields(
        &self,
        envelope: RequestEnvelope,
        bucket: String,
        key: String,
        version_id: Option<String>,
    ) -> futures::future::BoxFuture<'_, rustfs_s3_types::S3Result<gateway_dto::DeleteObjectOutput>> {
        let owner = self.clone();
        run_owned_mutation(async move {
            owner
                .execute_delete_object_owned(envelope, bucket, key, version_id, None)
                .await
        })
        .boxed()
    }

    /// Reuse the native delete pipeline for an already authorized, generation-bound operation.
    pub(crate) fn execute_guarded_delete_object_fields(
        &self,
        envelope: RequestEnvelope,
        bucket: String,
        key: String,
        version_id: Option<String>,
        bucket_incarnation: Uuid,
        revision: [u8; 32],
    ) -> futures::future::BoxFuture<'_, rustfs_s3_types::S3Result<gateway_dto::DeleteObjectOutput>> {
        let owner = self.clone();
        let selection = DeleteSelection {
            version_id,
            expected: Some((bucket_incarnation, revision)),
        };
        run_owned_mutation(async move {
            owner
                .execute_delete_object_owned(envelope, bucket, key, selection, None)
                .await
        })
        .boxed()
    }

    pub(super) async fn execute_delete_object_owned(
        &self,
        mut envelope: RequestEnvelope,
        bucket: String,
        key: String,
        selection: impl Into<DeleteSelection>,
        rename_source: Option<RenameSource>,
    ) -> rustfs_s3_types::S3Result<gateway_dto::DeleteObjectOutput> {
        let DeleteSelection { version_id, expected } = selection.into();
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
        // Verify the captured generation guard and the bypass-governance applicability
        // before taking the recursive-delete lock or loading bucket configuration.
        let mut generation_guard_probe = ObjectOptions::default();
        apply_bucket_generation_guard(&envelope, &bucket, &mut generation_guard_probe)?;
        require_object_lock_for_bypass_governance(&bucket, envelope.headers()).await?;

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
        if let Some((incarnation, revision)) = expected {
            if opts.delete_prefix || replica || opts.expected_bucket_incarnation_id != Some(incarnation) {
                return Err(rustfs_s3_types::s3_error!(PreconditionFailed));
            }
            opts.expected_delete_revision = Some(revision);
        }
        if let Some(source) = rename_source {
            if opts
                .expected_bucket_incarnation_id
                .is_some_and(|id| id != source.bucket_incarnation)
            {
                return Err(rustfs_s3_types::s3_error!(PreconditionFailed));
            }
            opts.expected_bucket_incarnation_id = Some(source.bucket_incarnation);
            opts.rename_source = Some(source.snapshot);
        }
        let force_delete = opts.delete_prefix;

        let mut prefix_deleted_at = OffsetDateTime::now_utc();
        if let Some(guard) = &recursive_delete_guard {
            opts.add_bucket_lifecycle_lock_guard(guard);
            // Exclusions on the parent directory must not hide descendant null
            // versions: this operation permanently removes each planned version.
            let plan = authorize_recursive_delete(
                &mut envelope,
                &store,
                &bucket,
                &key,
                version_cfg.enabled() || version_cfg.suspended(),
                replica,
                opts.mod_time.filter(|_| replica),
            )
            .await?;
            // A version from a site whose clock runs ahead belongs to the deletion as well. The time is compared in whole
            // milliseconds later, and then it has to be the later one. A target that gets the deletion late removes what is
            // older than this time, so it must not lie so far ahead that it covers objects written after the deletion.
            let ahead = prefix_deleted_at + time::Duration::seconds(1);
            let after_newest = plan
                .newest
                .map(|newest| (newest + time::Duration::milliseconds(1)).min(ahead));
            prefix_deleted_at = after_newest.map_or(prefix_deleted_at, |after| after.max(prefix_deleted_at));
            opts.recursive_delete_targets = Some(plan.targets.into());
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
            match store.get_object_info_for_delete(&bucket, &key, &opts).boxed().await {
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
            let operation_id = persist_force_delete_intent(
                store.clone(),
                bucket.clone(),
                key.clone(),
                target_arns.clone(),
                generation,
                prefix_deleted_at,
            )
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
                            None => store.get_object_info_for_delete(&bucket, &key, &opts).boxed().await.ok(),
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
                        delete_marker_mtime: Some(prefix_deleted_at),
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
                    delete_marker_mtime: Some(prefix_deleted_at),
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
#[path = "delete_tests.rs"]
mod tests;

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
