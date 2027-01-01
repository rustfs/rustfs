// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Durable admission records for Admin v5 operations.

use crate::admin::operation::AdminRequest;
use crate::storage::storage_api::contract::list::ListOperations as _;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
    BucketSettingsSnapshot, ReplicationRuleCommit, ReplicationRuleRequest,
};
use crate::storage::storage_api::{ECStore, StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};
use crate::storage::storage_api::{RUSTFS_META_BUCKET, ecstore_error::Error as StorageError, ecstore_object::WriteCompletion};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

const RECORD_VERSION: u8 = 1;
pub(super) const MAX_RECORD_BYTES: usize = 4096;
pub(super) const TERMINAL_RETENTION: Duration = Duration::days(30);

pub(super) fn caller_digest(req: &AdminRequest) -> S3Result<[u8; 32]> {
    let cred = req
        .req_info()
        .and_then(|info| info.cred.as_ref())
        .ok_or_else(|| s3_error!(AccessDenied))?;
    Ok(credential_digest(cred))
}

pub(super) fn credential_digest(cred: &rustfs_credentials::Credentials) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rustfs.admin.v5.operation.caller.v1\0");
    for value in [&cred.access_key, &cred.parent_user, &cred.session_token] {
        digest.update((value.len() as u64).to_be_bytes());
        digest.update(value.as_bytes());
    }
    digest.finalize().into()
}

/// Bind replays to the original resource and request without retaining request data.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OperationBinding {
    pub bucket: String,
    pub bucket_incarnation: Uuid,
    pub request_digest: [u8; 32],
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OperationReceipt {
    pub admitted_at: OffsetDateTime,
    pub commit: Option<ReplicationRuleCommit>,
    pub conflict_at: Option<OffsetDateTime>,
    pub propagation: SitePropagation,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) enum SitePropagation {
    NotRequired,
    Pending,
    Confirmed {
        outcome: SitePropagationOutcome,
        completed_at: OffsetDateTime,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub(super) enum SitePropagationOutcome {
    Succeeded,
    Failed,
    Unconfirmed,
}

impl OperationReceipt {
    fn expired(&self, now: OffsetDateTime) -> bool {
        if let Some(conflict_at) = self.conflict_at {
            return now - conflict_at >= TERMINAL_RETENTION;
        }
        let Some(commit) = &self.commit else {
            return false;
        };
        let completed_at = match self.propagation {
            SitePropagation::NotRequired => commit.revision,
            SitePropagation::Pending => return false,
            SitePropagation::Confirmed { completed_at, .. } => completed_at,
        };
        now - completed_at >= TERMINAL_RETENTION
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ClaimRecord {
    version: u8,
    request: ReplicationRuleRequest,
    binding: OperationBinding,
    receipt: OperationReceipt,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Admission {
    Created(OperationReceipt),
    Replayed(OperationReceipt),
}

fn owner_prefix(caller_digest: &[u8; 32]) -> String {
    let caller = faster_hex::hex_string(caller_digest);
    format!("admin-v5/operations/save-replication-rule/{caller}/")
}

fn claim_path(request: ReplicationRuleRequest) -> String {
    format!("{}{}.json", owner_prefix(&request.caller_digest), request.id)
}

pub(super) fn claim_attempt_path(request: ReplicationRuleRequest) -> String {
    format!("{}:attempt", claim_path(request))
}

async fn read_claim(store: Arc<ECStore>, request: ReplicationRuleRequest) -> Result<Option<(ClaimRecord, String)>, StorageError> {
    if request.id.is_nil() {
        return Err(StorageError::PreconditionFailed);
    }
    let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
        store,
        &claim_path(request),
        &StorageObjectOptions::default(),
        MAX_RECORD_BYTES,
    )
    .await
    {
        Ok(result) => result,
        Err(StorageError::ConfigNotFound) => return Ok(None),
        Err(err) => return Err(err),
    };
    let record: ClaimRecord = serde_json::from_slice(&data).map_err(StorageError::other)?;
    if record.version != RECORD_VERSION
        || record.request != request
        || record.binding.bucket.is_empty()
        || record.binding.bucket_incarnation.is_nil()
        || (record.receipt.conflict_at.is_some() && record.receipt.commit.is_some())
        || record.receipt.commit.as_ref().is_some_and(|commit| commit.request != request)
        || (record.receipt.commit.is_none() && matches!(record.receipt.propagation, SitePropagation::Confirmed { .. }))
    {
        return Err(StorageError::other("invalid Admin operation admission record"));
    }
    let etag = info
        .etag
        .filter(|etag| !etag.is_empty())
        .ok_or_else(|| StorageError::other("missing Admin operation revision"))?;
    Ok(Some((record, etag)))
}

async fn write_claim(store: Arc<ECStore>, record: &ClaimRecord, preconditions: HTTPPreconditions) -> Result<(), StorageError> {
    write_operation_record(store, &claim_path(record.request), record, preconditions).await
}

/// Only an absent record permits a new admission. Check the method's
/// binding and retention rules before requiring a revision for replay.
pub(super) async fn read_bounded_operation_record<T: DeserializeOwned>(
    store: &Arc<ECStore>,
    path: &str,
    limit: usize,
    unavailable: fn() -> S3Error,
    validate: impl FnOnce(&T) -> S3Result<()>,
) -> S3Result<Option<(T, String)>> {
    let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
        store.clone(),
        path,
        &StorageObjectOptions::default(),
        limit,
    )
    .await
    {
        Ok(found) => found,
        Err(StorageError::ConfigNotFound) => return Ok(None),
        Err(_) => return Err(unavailable()),
    };
    let record = serde_json::from_slice(&data).map_err(|_| unavailable())?;
    validate(&record)?;
    let revision = info.etag.filter(|etag| !etag.is_empty()).ok_or_else(unavailable)?;
    Ok(Some((record, revision)))
}

pub(super) fn record_write_preconditions(revision: Option<String>) -> HTTPPreconditions {
    HTTPPreconditions {
        if_none_match: revision.is_none().then(|| "*".to_owned()),
        if_match: revision,
        ..Default::default()
    }
}

pub(super) async fn write_operation_record(
    store: Arc<ECStore>,
    path: &str,
    record: &impl Serialize,
    preconditions: HTTPPreconditions,
) -> Result<(), StorageError> {
    write_bounded_operation_record(store, path, record, preconditions, MAX_RECORD_BYTES).await
}

/// Batch receipts may need a larger, method-specific bound. The reader
/// must use the same limit and the write must retain the caller's CAS.
pub(super) async fn write_bounded_operation_record(
    store: Arc<ECStore>,
    path: &str,
    record: &impl Serialize,
    preconditions: HTTPPreconditions,
    limit: usize,
) -> Result<(), StorageError> {
    let data = serde_json::to_vec(record).map_err(StorageError::other)?;
    if data.len() > limit {
        return Err(StorageError::other("Admin operation admission record exceeds its size limit"));
    }
    let options = StorageObjectOptions {
        max_parity: true,
        write_completion: WriteCompletion::TailDrained,
        http_preconditions: Some(preconditions),
        ..Default::default()
    };
    com::save_config_with_opts_quiet(store, path, data, &options).await
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CancelRequestKey {
    pub caller_digest: [u8; 32],
    pub request_id: Uuid,
}

impl CancelRequestKey {
    fn path(self) -> String {
        format!(
            "admin-v5/operations/cancel/{}/{}.json",
            faster_hex::hex_string(&self.caller_digest),
            self.request_id
        )
    }

    pub(super) fn attempt_path(self) -> String {
        format!("{}:attempt", self.path())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CancelTarget {
    Rebalance(Uuid),
    KmsRekey(Uuid),
    GroupBatch(Uuid),
    PrincipalBatch(super::groups_v5::batch::Kind, Uuid),
    ObjectDeletion(Uuid),
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CancelRecord {
    version: u8,
    request: CancelRequestKey,
    target: CancelTarget,
    accepted: bool,
}

pub(super) enum CancelAdmission {
    Pending { revision: String },
    Accepted,
}

/// Read the recorded disposition before checking current task state. The
/// caller must already have authorized this target, including on a replay.
pub(super) async fn lookup_cancel_claim(
    store: Arc<ECStore>,
    request: CancelRequestKey,
    target: CancelTarget,
) -> Result<Option<CancelAdmission>, StorageError> {
    let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
        store,
        &request.path(),
        &StorageObjectOptions::default(),
        MAX_RECORD_BYTES,
    )
    .await
    {
        Ok(result) => result,
        Err(StorageError::ConfigNotFound) => return Ok(None),
        Err(error) => return Err(error),
    };
    let record: CancelRecord = serde_json::from_slice(&bytes).map_err(StorageError::other)?;
    if record.request != request || record.version != RECORD_VERSION {
        return Err(StorageError::other("invalid Admin operation cancellation record"));
    }
    if record.target != target {
        return Err(StorageError::PreconditionFailed);
    }
    let admission = if record.accepted {
        CancelAdmission::Accepted
    } else {
        let revision = info
            .etag
            .filter(|etag| !etag.is_empty())
            .ok_or_else(|| StorageError::other("missing Admin operation cancellation revision"))?;
        CancelAdmission::Pending { revision }
    };
    Ok(Some(admission))
}

/// Bind a previously unused request ID to the authorized task generation.
/// Hold the attempt lock while admitting, dispatching and confirming.
pub(super) async fn start_cancel_claim(
    store: Arc<ECStore>,
    request: CancelRequestKey,
    target: CancelTarget,
) -> Result<CancelAdmission, StorageError> {
    let preconditions = HTTPPreconditions {
        if_none_match: Some("*".to_owned()),
        ..Default::default()
    };
    let record = CancelRecord {
        version: RECORD_VERSION,
        request,
        target,
        accepted: false,
    };
    match write_operation_record(store.clone(), &request.path(), &record, preconditions).await {
        Ok(()) | Err(StorageError::PreconditionFailed) => lookup_cancel_claim(store, request, target)
            .await?
            .ok_or(StorageError::PreconditionFailed),
        Err(error) => Err(error),
    }
}

/// Confirm the bound cancellation only after the domain has accepted it.
pub(super) async fn finish_cancel_claim(
    store: Arc<ECStore>,
    request: CancelRequestKey,
    target: CancelTarget,
    revision: String,
) -> Result<(), StorageError> {
    let preconditions = HTTPPreconditions {
        if_match: Some(revision),
        ..Default::default()
    };
    let record = CancelRecord {
        version: RECORD_VERSION,
        request,
        target,
        accepted: true,
    };
    match write_operation_record(store.clone(), &request.path(), &record, preconditions).await {
        Ok(()) => Ok(()),
        Err(StorageError::PreconditionFailed) => match lookup_cancel_claim(store, request, target).await? {
            Some(CancelAdmission::Accepted) => Ok(()),
            _ => Err(StorageError::PreconditionFailed),
        },
        Err(error) => Err(error),
    }
}

/// Resolve a replay before applying preconditions that may have changed since admission.
pub(super) async fn lookup_operation_claim(
    store: Arc<ECStore>,
    request: ReplicationRuleRequest,
    binding: &OperationBinding,
) -> Result<Option<OperationReceipt>, StorageError> {
    let Some((record, _)) = read_claim(store, request).await? else {
        return Ok(None);
    };
    if record.binding != *binding {
        return Err(StorageError::PreconditionFailed);
    }
    Ok(Some(record.receipt))
}

/// Claim this request before performing side effects. A matching retry returns the
/// original admission and any confirmed commit. Reusing the ID for another request conflicts.
pub(super) async fn claim_operation(
    store: Arc<ECStore>,
    request: ReplicationRuleRequest,
    binding: &OperationBinding,
    needs_site_propagation: bool,
) -> Result<Admission, StorageError> {
    if request.id.is_nil() || binding.bucket.is_empty() || binding.bucket_incarnation.is_nil() {
        return Err(StorageError::PreconditionFailed);
    }
    let record = ClaimRecord {
        version: RECORD_VERSION,
        request,
        binding: binding.clone(),
        receipt: OperationReceipt {
            admitted_at: OffsetDateTime::now_utc(),
            commit: None,
            conflict_at: None,
            propagation: if needs_site_propagation {
                SitePropagation::Pending
            } else {
                SitePropagation::NotRequired
            },
        },
    };
    let preconditions = HTTPPreconditions {
        if_none_match: Some("*".to_owned()),
        ..Default::default()
    };
    match write_claim(Arc::clone(&store), &record, preconditions).await {
        Ok(()) => Ok(Admission::Created(record.receipt)),
        Err(StorageError::PreconditionFailed) => lookup_operation_claim(store, request, binding)
            .await?
            .map(Admission::Replayed)
            .ok_or(StorageError::PreconditionFailed),
        Err(error) => Err(error),
    }
}

/// Publish a receipt for a verified metadata commit. Concurrent confirmation of the
/// same commit is idempotent, but a different result cannot replace an existing receipt.
pub(super) async fn record_replication_commit(
    store: Arc<ECStore>,
    bucket: &str,
    bucket_incarnation: Uuid,
    commit: ReplicationRuleCommit,
) -> Result<OperationReceipt, StorageError> {
    let (mut record, etag) = read_claim(Arc::clone(&store), commit.request)
        .await?
        .ok_or(StorageError::PreconditionFailed)?;
    if record.binding.bucket != bucket
        || record.binding.bucket_incarnation != bucket_incarnation
        || record.receipt.conflict_at.is_some()
    {
        return Err(StorageError::PreconditionFailed);
    }
    if let Some(confirmed) = &record.receipt.commit {
        return if *confirmed == commit {
            Ok(record.receipt)
        } else {
            Err(StorageError::PreconditionFailed)
        };
    }
    record.receipt.commit = Some(commit);
    let preconditions = HTTPPreconditions {
        if_match: Some(etag),
        ..Default::default()
    };
    match write_claim(Arc::clone(&store), &record, preconditions).await {
        Ok(()) => Ok(record.receipt),
        Err(StorageError::PreconditionFailed) => lookup_operation_claim(store, record.request, &record.binding)
            .await?
            .filter(|observed| observed.commit == record.receipt.commit)
            .ok_or(StorageError::PreconditionFailed),
        Err(error) => Err(error),
    }
}

/// Finish an admitted edit that definitively lost the local compare-and-swap.
pub(super) async fn record_replication_conflict(
    store: Arc<ECStore>,
    request: ReplicationRuleRequest,
    binding: &OperationBinding,
) -> Result<OperationReceipt, StorageError> {
    let (mut record, etag) = read_claim(Arc::clone(&store), request)
        .await?
        .ok_or(StorageError::PreconditionFailed)?;
    if record.binding != *binding || record.receipt.commit.is_some() {
        return Err(StorageError::PreconditionFailed);
    }
    if record.receipt.conflict_at.is_some() {
        return Ok(record.receipt);
    }
    record.receipt.conflict_at = Some(OffsetDateTime::now_utc());
    let preconditions = HTTPPreconditions {
        if_match: Some(etag),
        ..Default::default()
    };
    match write_claim(Arc::clone(&store), &record, preconditions).await {
        Ok(()) => Ok(record.receipt),
        Err(StorageError::PreconditionFailed) => lookup_operation_claim(store, request, binding)
            .await?
            .filter(|receipt| receipt.conflict_at.is_some())
            .ok_or(StorageError::PreconditionFailed),
        Err(error) => Err(error),
    }
}

/// Confirm the outcome of propagating a committed edit to the other sites.
pub(super) async fn record_site_propagation(
    store: Arc<ECStore>,
    commit: &ReplicationRuleCommit,
    outcome: SitePropagationOutcome,
) -> Result<OperationReceipt, StorageError> {
    let (mut record, etag) = read_claim(Arc::clone(&store), commit.request)
        .await?
        .ok_or(StorageError::PreconditionFailed)?;
    let confirms_result = |receipt: &OperationReceipt| {
        receipt.commit.as_ref() == Some(commit)
            && matches!(receipt.propagation, SitePropagation::Confirmed { outcome: confirmed, .. } if confirmed == outcome)
    };
    if confirms_result(&record.receipt) {
        return Ok(record.receipt);
    }
    if record.receipt.commit.as_ref() != Some(commit) || record.receipt.propagation != SitePropagation::Pending {
        return Err(StorageError::PreconditionFailed);
    }
    record.receipt.propagation = SitePropagation::Confirmed {
        outcome,
        completed_at: OffsetDateTime::now_utc(),
    };
    let preconditions = HTTPPreconditions {
        if_match: Some(etag),
        ..Default::default()
    };
    match write_claim(Arc::clone(&store), &record, preconditions).await {
        Ok(()) => Ok(record.receipt),
        Err(StorageError::PreconditionFailed) => lookup_operation_claim(store, record.request, &record.binding)
            .await?
            .filter(confirms_result)
            .ok_or(StorageError::PreconditionFailed),
        Err(error) => Err(error),
    }
}

/// Repair a receipt from the authorized bucket snapshot before using or replacing its commit record.
pub(super) async fn recover_replication_commit(
    store: Arc<ECStore>,
    snapshot: &BucketSettingsSnapshot,
) -> Result<(), StorageError> {
    if let Some(commit) = snapshot.replication_rule_commit()? {
        let row = snapshot.metadata().ok_or(StorageError::PreconditionFailed)?;
        record_replication_commit(store, &row.name, row.bucket_incarnation_id, commit).await?;
    }
    Ok(())
}

/// Resolve the original resource so the caller can authorize an operation read.
pub(super) async fn replication_operation_resource(
    store: Arc<ECStore>,
    request: ReplicationRuleRequest,
) -> Result<Option<(String, Uuid)>, StorageError> {
    Ok(read_claim(store, request)
        .await?
        .filter(|(record, _)| !record.receipt.expired(OffsetDateTime::now_utc()))
        .map(|(record, _)| (record.binding.bucket, record.binding.bucket_incarnation)))
}

// A deployment-scoped receipt and its listing must use the same owner directory.
// Each handler keeps its own key type, encoding, authorization and retention rules.
pub(super) fn receipt_owner_prefix(method: &str, deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/{method}/{deployment}/{}/", faster_hex::hex_string(owner))
}

macro_rules! operation_receipt_paths {
    ($key:ident, $list:ident, $method:expr) => {
        impl $key {
            fn path(self) -> String {
                let prefix =
                    $crate::admin::handlers::operation_claims_v5::receipt_owner_prefix($method, self.deployment, &self.owner);
                format!("{prefix}{}.json", self.id)
            }
        }

        pub(in crate::admin::handlers) async fn $list(
            store: Arc<ECStore>,
            owner: &[u8; 32],
            after: Option<Uuid>,
            continuation: Option<String>,
        ) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
            let prefix = $crate::admin::handlers::operation_claims_v5::receipt_owner_prefix($method, store.id, owner);
            $crate::admin::handlers::operation_claims_v5::list_operation_ids(store, prefix, after, continuation).await
        }
    };
}

pub(super) use operation_receipt_paths;

/// Enumerate only this owner's receipt keys. Request-attempt objects are not receipts.
pub(super) async fn list_replication_operation_ids(
    store: Arc<ECStore>,
    caller_digest: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    list_operation_ids(store, owner_prefix(caller_digest), after, continuation).await
}

pub(super) async fn list_operation_ids(
    store: Arc<ECStore>,
    prefix: String,
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let start_after = after.map(|id| format!("{prefix}{id}.json"));
    let page = store
        .list_objects_v2(RUSTFS_META_BUCKET, &prefix, continuation.clone(), None, 64, false, start_after, false)
        .await?;
    let ids = page
        .objects
        .iter()
        .filter_map(|object| {
            let name = object.name.strip_prefix(&prefix)?.strip_suffix(".json")?;
            let id = Uuid::try_parse(name).ok()?;
            (id.get_version_num() == 4 && id.hyphenated().to_string() == name).then_some(id)
        })
        .collect();
    let next = if page.is_truncated {
        Some(
            page.next_continuation_token
                .filter(|next| !next.is_empty() && continuation.as_ref() != Some(next))
                .ok_or_else(|| StorageError::other("invalid Admin operation listing progress"))?,
        )
    } else {
        None
    };
    Ok((ids, next))
}

/// Read or recover the receipt after authorizing the original bucket snapshot.
pub(super) async fn read_replication_operation(
    store: Arc<ECStore>,
    request: ReplicationRuleRequest,
    snapshot: &BucketSettingsSnapshot,
) -> Result<Option<OperationReceipt>, StorageError> {
    let Some(row) = snapshot.metadata() else {
        return Ok(None);
    };
    let Some((record, _)) = read_claim(Arc::clone(&store), request).await? else {
        return Ok(None);
    };
    if record.binding.bucket != row.name || record.binding.bucket_incarnation != row.bucket_incarnation_id {
        return Ok(None);
    }
    let receipt = if record.receipt.commit.is_none()
        && let Some(commit) = snapshot.replication_rule_commit()?
        && commit.request == request
    {
        record_replication_commit(store, &row.name, row.bucket_incarnation_id, commit).await?
    } else {
        record.receipt
    };
    Ok((!receipt.expired(OffsetDateTime::now_utc())).then_some(receipt))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::{
        isolated_store_over_temp_disks, open_store_over_temp_disks,
    };
    use crate::storage::storage_api::{
        contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions},
        ecstore_bucket::{
            metadata::{BUCKET_REPLICATION_CONFIG, BUCKET_VERSIONING_CONFIG},
            metadata_sys::init_bucket_metadata_sys,
        },
    };

    #[tokio::test]
    async fn cancellation_claim_replays_after_store_reopen_and_rejects_rebinding() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let request = CancelRequestKey {
            request_id: Uuid::new_v4(),
            caller_digest: [42; 32],
        };
        let target = CancelTarget::Rebalance(Uuid::new_v4());
        let first = start_cancel_claim(store.clone(), request, target).await.unwrap();
        let CancelAdmission::Pending { revision } = first else {
            panic!("a new cancellation must be pending");
        };
        assert!(matches!(
            start_cancel_claim(store.clone(), request, CancelTarget::KmsRekey(Uuid::new_v4())).await,
            Err(StorageError::PreconditionFailed)
        ));

        let reopened = open_store_over_temp_disks(&dirs).await;
        assert!(matches!(
            lookup_cancel_claim(reopened.clone(), request, target).await.unwrap(),
            Some(CancelAdmission::Pending { revision: observed }) if observed == revision
        ));
        finish_cancel_claim(reopened.clone(), request, target, revision.clone())
            .await
            .unwrap();
        finish_cancel_claim(reopened.clone(), request, target, revision)
            .await
            .unwrap();
        assert!(matches!(
            start_cancel_claim(reopened.clone(), request, target).await.unwrap(),
            CancelAdmission::Accepted
        ));
        let other_caller = CancelRequestKey {
            caller_digest: [17; 32],
            ..request
        };
        assert_ne!(request.attempt_path(), other_caller.attempt_path());
        assert!(lookup_cancel_claim(reopened, other_caller, target).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn operation_claim_is_unique_and_replay_is_bound() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let request = ReplicationRuleRequest {
            id: Uuid::new_v4(),
            caller_digest: [1; 32],
        };
        let binding = OperationBinding {
            bucket: "source-bucket".to_owned(),
            bucket_incarnation: Uuid::new_v4(),
            request_digest: [2; 32],
        };
        assert!(
            lookup_operation_claim(Arc::clone(&store), request, &binding)
                .await
                .expect("look for a claim")
                .is_none()
        );
        let (first, second) = tokio::join!(
            claim_operation(Arc::clone(&store), request, &binding, false),
            claim_operation(Arc::clone(&store), request, &binding, false),
        );
        let first = first.expect("first admission resolves");
        let second = second.expect("second admission resolves");
        let receipt = match (first, second) {
            (Admission::Created(receipt), Admission::Replayed(replay))
            | (Admission::Replayed(replay), Admission::Created(receipt)) => {
                assert_eq!(receipt, replay);
                assert!(receipt.commit.is_none());
                receipt
            }
            results => panic!("expected one admission and one replay, got {results:?}"),
        };

        for different in [
            OperationBinding {
                request_digest: [3; 32],
                ..binding.clone()
            },
            OperationBinding {
                bucket: "different-bucket".to_owned(),
                ..binding.clone()
            },
            OperationBinding {
                bucket_incarnation: Uuid::new_v4(),
                ..binding.clone()
            },
        ] {
            assert!(matches!(
                claim_operation(Arc::clone(&store), request, &different, false).await,
                Err(StorageError::PreconditionFailed)
            ));
        }
        assert_eq!(
            lookup_operation_claim(Arc::clone(&store), request, &binding)
                .await
                .expect("read original admission"),
            Some(receipt.clone())
        );
        assert_eq!(
            claim_operation(Arc::clone(&store), request, &binding, false)
                .await
                .expect("load original admission"),
            Admission::Replayed(receipt.clone())
        );

        let other_caller = ReplicationRuleRequest {
            caller_digest: [4; 32],
            ..request
        };
        assert!(matches!(
            claim_operation(Arc::clone(&store), other_caller, &binding, false)
                .await
                .unwrap(),
            Admission::Created(_)
        ));

        let commit = ReplicationRuleCommit {
            request,
            rule_id: "rule".to_owned(),
            target_arn: "arn:rustfs:replication::id:destination".to_owned(),
            revision: OffsetDateTime::now_utc(),
        };
        let (first, second) = tokio::join!(
            record_replication_commit(Arc::clone(&store), &binding.bucket, binding.bucket_incarnation, commit.clone()),
            record_replication_commit(Arc::clone(&store), &binding.bucket, binding.bucket_incarnation, commit.clone()),
        );
        let confirmed = OperationReceipt {
            admitted_at: receipt.admitted_at,
            commit: Some(commit.clone()),
            conflict_at: None,
            propagation: SitePropagation::NotRequired,
        };
        assert_eq!(first.expect("confirm first"), confirmed);
        assert_eq!(second.expect("confirm again"), confirmed);
        assert!(matches!(
            record_replication_commit(
                Arc::clone(&store),
                &binding.bucket,
                binding.bucket_incarnation,
                ReplicationRuleCommit {
                    rule_id: "other".to_owned(),
                    ..commit
                }
            )
            .await,
            Err(StorageError::PreconditionFailed)
        ));
        assert_eq!(
            claim_operation(store, request, &binding, false)
                .await
                .expect("replay confirmed operation"),
            Admission::Replayed(confirmed.clone())
        );
        let reopened = open_store_over_temp_disks(&dirs).await;
        assert_eq!(
            claim_operation(reopened, request, &binding, false)
                .await
                .expect("replay confirmed operation after reopening the store"),
            Admission::Replayed(confirmed)
        );
    }

    #[tokio::test]
    async fn site_propagation_is_bound_to_the_confirmed_commit_and_survives_reopen() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let request = ReplicationRuleRequest {
            id: Uuid::new_v4(),
            caller_digest: [1; 32],
        };
        let binding = OperationBinding {
            bucket: "source-bucket".to_owned(),
            bucket_incarnation: Uuid::new_v4(),
            request_digest: [2; 32],
        };
        let commit = ReplicationRuleCommit {
            request,
            rule_id: "rule".to_owned(),
            target_arn: "arn:rustfs:replication::id:destination".to_owned(),
            revision: OffsetDateTime::now_utc(),
        };
        let admitted = claim_operation(Arc::clone(&store), request, &binding, true).await.unwrap();
        assert!(matches!(admitted, Admission::Created(receipt) if receipt.propagation == SitePropagation::Pending));
        assert!(matches!(
            record_site_propagation(Arc::clone(&store), &commit, SitePropagationOutcome::Succeeded).await,
            Err(StorageError::PreconditionFailed)
        ));
        let pending = record_replication_commit(Arc::clone(&store), &binding.bucket, binding.bucket_incarnation, commit.clone())
            .await
            .unwrap();
        assert_eq!(pending.propagation, SitePropagation::Pending);

        let (first, second) = tokio::join!(
            record_site_propagation(Arc::clone(&store), &commit, SitePropagationOutcome::Failed),
            record_site_propagation(Arc::clone(&store), &commit, SitePropagationOutcome::Failed),
        );
        let finished = first.unwrap();
        assert_eq!(second.unwrap(), finished);
        assert!(matches!(
            record_site_propagation(Arc::clone(&store), &commit, SitePropagationOutcome::Succeeded).await,
            Err(StorageError::PreconditionFailed)
        ));
        drop(store);

        let reopened = open_store_over_temp_disks(&dirs).await;
        let replayed = claim_operation(Arc::clone(&reopened), request, &binding, false)
            .await
            .unwrap();
        assert_eq!(replayed, Admission::Replayed(finished.clone()));
        let confirmed = record_replication_commit(reopened, &binding.bucket, binding.bucket_incarnation, commit)
            .await
            .unwrap();
        assert_eq!(confirmed, finished);
    }

    #[tokio::test]
    async fn confirmed_precondition_failure_replays_without_a_commit() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        let request = ReplicationRuleRequest {
            id: Uuid::new_v4(),
            caller_digest: [1; 32],
        };
        let binding = OperationBinding {
            bucket: "source-bucket".to_owned(),
            bucket_incarnation: Uuid::new_v4(),
            request_digest: [2; 32],
        };
        claim_operation(Arc::clone(&store), request, &binding, true).await.unwrap();
        let (first, second) = tokio::join!(
            record_replication_conflict(Arc::clone(&store), request, &binding),
            record_replication_conflict(Arc::clone(&store), request, &binding),
        );
        let conflict = first.unwrap();
        assert_eq!(second.unwrap(), conflict);
        assert!(conflict.commit.is_none() && conflict.conflict_at.is_some());
        let commit = ReplicationRuleCommit {
            request,
            rule_id: "rule".to_owned(),
            target_arn: "arn:rustfs:replication::id:destination".to_owned(),
            revision: OffsetDateTime::now_utc(),
        };
        assert!(matches!(
            record_replication_commit(Arc::clone(&store), &binding.bucket, binding.bucket_incarnation, commit).await,
            Err(StorageError::PreconditionFailed)
        ));
        drop(store);
        let reopened = open_store_over_temp_disks(&dirs).await;
        assert_eq!(
            claim_operation(reopened, request, &binding, true).await.unwrap(),
            Admission::Replayed(conflict)
        );
    }

    #[tokio::test]
    async fn expired_operations_are_hidden_but_their_requests_stay_claimed() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let request = ReplicationRuleRequest {
            id: Uuid::new_v4(),
            caller_digest: [1; 32],
        };
        let binding = OperationBinding {
            bucket: "source-bucket".to_owned(),
            bucket_incarnation: Uuid::new_v4(),
            request_digest: [2; 32],
        };
        let now = OffsetDateTime::now_utc();
        let finished_at = now - TERMINAL_RETENTION;
        let record = ClaimRecord {
            version: RECORD_VERSION,
            request,
            binding: binding.clone(),
            receipt: OperationReceipt {
                admitted_at: finished_at - Duration::minutes(1),
                commit: Some(ReplicationRuleCommit {
                    request,
                    rule_id: "rule".to_owned(),
                    target_arn: "arn:rustfs:replication::id:destination".to_owned(),
                    revision: finished_at,
                }),
                conflict_at: None,
                propagation: SitePropagation::NotRequired,
            },
        };
        assert!(!record.receipt.expired(now - Duration::nanoseconds(1)));
        assert!(record.receipt.expired(now));
        let mut in_flight = record.receipt.clone();
        in_flight.propagation = SitePropagation::Pending;
        assert!(!in_flight.expired(now));
        in_flight.propagation = SitePropagation::Confirmed {
            outcome: SitePropagationOutcome::Succeeded,
            completed_at: now,
        };
        assert!(!in_flight.expired(now));
        assert!(in_flight.expired(now + TERMINAL_RETENTION));
        write_claim(Arc::clone(&store), &record, HTTPPreconditions::default())
            .await
            .unwrap();

        assert!(
            replication_operation_resource(Arc::clone(&store), request)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            claim_operation(store, request, &binding, false).await.unwrap(),
            Admission::Replayed(record.receipt)
        );
    }

    #[tokio::test]
    async fn larger_operation_records_keep_the_original_default_bound_and_compare_and_swap() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let path = "admin-v5/operations/test/batched.json";
        let value = "x".repeat(MAX_RECORD_BYTES);
        let bytes = serde_json::to_vec(&value).expect("serialized payload");
        let create = || HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        };
        assert!(write_operation_record(store.clone(), path, &value, create()).await.is_err());
        assert!(
            write_bounded_operation_record(store.clone(), path, &value, create(), bytes.len() - 1)
                .await
                .is_err()
        );
        write_bounded_operation_record(store.clone(), path, &value, create(), bytes.len())
            .await
            .expect("exact limit");
        assert!(
            write_bounded_operation_record(store.clone(), path, &"other", create(), bytes.len())
                .await
                .is_err()
        );
        let (actual, _) = com::read_config_limited_preserve_empty_with_metadata_opts(
            store,
            path,
            &StorageObjectOptions::default(),
            bytes.len(),
        )
        .await
        .expect("read stored payload");
        assert_eq!(actual, bytes);
    }

    #[tokio::test]
    async fn corrupt_operation_claim_is_never_replaced() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let request = ReplicationRuleRequest {
            id: Uuid::new_v4(),
            caller_digest: [1; 32],
        };
        let path = claim_path(request);
        let binding = OperationBinding {
            bucket: "source-bucket".to_owned(),
            bucket_incarnation: Uuid::new_v4(),
            request_digest: [2; 32],
        };
        com::save_config_with_opts(Arc::clone(&store), &path, Vec::new(), &StorageObjectOptions::default())
            .await
            .expect("seed an existing empty claim record");
        assert!(matches!(
            claim_operation(Arc::clone(&store), request, &binding, false).await,
            Err(StorageError::Io(_))
        ));
        let (data, _) = com::read_config_limited_preserve_empty_with_metadata_opts(
            store,
            &path,
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        .expect("corrupt record must remain available for diagnosis");
        assert!(data.is_empty());
    }

    #[tokio::test]
    async fn replication_receipt_recovers_after_reopen_and_later_replication_write() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        let bucket = "replication-claim-source";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        store
            .update_bucket_metadata_config(
                bucket,
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .unwrap();
        let snapshot = BucketSettingsSnapshot::read(Arc::clone(&store), bucket).await.unwrap();
        let binding = OperationBinding {
            bucket: bucket.to_owned(),
            bucket_incarnation: snapshot.metadata().unwrap().bucket_incarnation_id,
            request_digest: [2; 32],
        };
        let request = ReplicationRuleRequest {
            id: Uuid::new_v4(),
            caller_digest: [1; 32],
        };
        assert!(matches!(
            claim_operation(Arc::clone(&store), request, &binding, false).await.unwrap(),
            Admission::Created(_)
        ));
        let destination = "arn:rustfs:replication::id:destination";
        let rules = format!(
            "<ReplicationConfiguration><Role/><Rule><ID>save-rule</ID><Status>Enabled</Status><Priority>1</Priority><Filter/><Destination><Bucket>{destination}</Bucket></Destination></Rule></ReplicationConfiguration>"
        )
        .into_bytes();
        let commit = snapshot
            .replace_replication_with_targets(rules, None, request, "save-rule".to_owned(), destination.to_owned(), None)
            .await
            .unwrap();
        store
            .update_bucket_metadata_config(bucket, BUCKET_REPLICATION_CONFIG, Vec::new())
            .await
            .unwrap();
        drop(snapshot);
        drop(store);

        let reopened = open_store_over_temp_disks(&dirs).await;
        init_bucket_metadata_sys(Arc::clone(&reopened), Vec::new()).await;
        let reopened_snapshot = BucketSettingsSnapshot::read(Arc::clone(&reopened), bucket).await.unwrap();
        assert!(reopened_snapshot.metadata().unwrap().replication_config_xml.is_empty());
        assert!(
            lookup_operation_claim(Arc::clone(&reopened), request, &binding)
                .await
                .unwrap()
                .unwrap()
                .commit
                .is_none()
        );
        assert_eq!(
            replication_operation_resource(Arc::clone(&reopened), request).await.unwrap(),
            Some((bucket.to_owned(), binding.bucket_incarnation))
        );
        let receipt = read_replication_operation(Arc::clone(&reopened), request, &reopened_snapshot)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.commit.as_ref(), Some(&commit));
        recover_replication_commit(Arc::clone(&reopened), &reopened_snapshot)
            .await
            .unwrap();
        let admission = claim_operation(Arc::clone(&reopened), request, &binding, false)
            .await
            .unwrap();
        assert_eq!(admission, Admission::Replayed(receipt));
        let other_caller = ReplicationRuleRequest {
            caller_digest: [3; 32],
            ..request
        };
        assert!(
            replication_operation_resource(Arc::clone(&reopened), other_caller)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            read_replication_operation(Arc::clone(&reopened), other_caller, &reopened_snapshot)
                .await
                .unwrap()
                .is_none()
        );

        reopened.delete_bucket(bucket, &DeleteBucketOptions::default()).await.unwrap();
        reopened.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let recreated = BucketSettingsSnapshot::read(Arc::clone(&reopened), bucket).await.unwrap();
        assert!(recreated.replication_rule_commit().unwrap().is_none());
        assert!(
            read_replication_operation(Arc::clone(&reopened), request, &recreated)
                .await
                .unwrap()
                .is_none()
        );
        let recreated_binding = OperationBinding {
            bucket_incarnation: recreated.metadata().unwrap().bucket_incarnation_id,
            ..binding
        };
        assert!(matches!(
            lookup_operation_claim(reopened, request, &recreated_binding).await,
            Err(StorageError::PreconditionFailed)
        ));
    }
}
