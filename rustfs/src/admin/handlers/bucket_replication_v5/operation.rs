// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{
    AdminRequest, AdminResponse, BucketSettingsSnapshot, Operation, Params, READ_RULES, S3Result, StatusCode,
    authenticate_settings_request, authorize_bucket_setting_read, json, owned_json_response, valid_bucket,
};
use crate::admin::handlers::artifact_v5::read_export_operation;
use crate::admin::handlers::bucket_provision_v5 as provisioning;
use crate::admin::handlers::groups_v5::batch;
use crate::admin::handlers::iam_directory_v5::authorize;
use crate::admin::handlers::operation_cancel_v5::{parse_target, read_managed_operation};
use crate::admin::handlers::operation_claims_v5::{
    OperationReceipt, SitePropagation, SitePropagationOutcome, caller_digest, list_replication_operation_ids,
    read_replication_operation, replication_operation_resource,
};
use crate::admin::handlers::pagination_v5::{PageScope, invalid_page_token, page_size, parse_query};
use crate::admin::handlers::{
    artifact_v5::{diagnostic_report_v5 as diagnostics, profile_v5 as profiles},
    bucket_meta_v5 as imports,
    diagnostics::speed_v5 as speeds,
    ilm_transition::reconcile_v5 as transitions,
    object_data_cache::flush_v5 as flushes,
    object_deletion_v5 as deletions, object_transfer_v5 as transfers, object_upload as uploads,
    on_demand_migration as migrations, pool_actions_v5 as reloads, quota_migration_v5 as quotas,
    rebalance::start_v5 as rebalances,
    replication::legacy_repair as legacy,
    scanner::reset_v5 as resets,
    site_replication::network_v5 as networks,
    site_replication::rotation_v5 as rotations,
    site_replication::{add_v5 as additions, removal_v5 as removals, repair_v5 as site_repairs},
    tier,
    user::iam_import_v5 as iam_imports,
};
use crate::admin::storage_api::runtime::ECStore;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::ReplicationRuleRequest;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3ErrorCode, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::{Uuid, Variant, Version};

const OPERATION_PREFIX: &str = "save-replication-rule-";
const MAX_LIST_SCAN: usize = 512;

#[cfg(test)]
static LIST_SCAN_BUDGET_OVERRIDE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn list_scan_budget() -> usize {
    #[cfg(test)]
    {
        let override_limit = LIST_SCAN_BUDGET_OVERRIDE.load(std::sync::atomic::Ordering::SeqCst);
        if override_limit > 0 {
            return override_limit;
        }
    }
    MAX_LIST_SCAN
}

pub(in crate::admin::handlers) struct GetOperationV5Handler;
pub(in crate::admin::handlers) struct ListOperationsV5Handler;
pub(in crate::admin::handlers) struct ListOperationResultsV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListQuery {
    target: Option<String>,
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
struct ListCursor {
    after: Uuid,
    admitted_by: OffsetDateTime,
    #[serde(default)]
    groups: bool,
    #[serde(default, alias = "setup")]
    family: Option<CursorFamily>,
}

// Only these three positions have different successors in name order. Use new
// wire names so an older node rejects them instead of silently skipping receipts.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
enum CursorFamily {
    ImportByName,
    DiagnosticByName,
    IamImportByName,
    #[serde(untagged)]
    Plain(Family),
}

impl CursorFamily {
    fn family(self) -> Family {
        match self {
            Self::ImportByName => Family::Import,
            Self::DiagnosticByName => Family::Diagnostic,
            Self::IamImportByName => Family::IamImport,
            Self::Plain(family) => family,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
enum Family {
    SiteAdd,
    DeleteServiceAccounts,
    DeleteUsers,
    Groups,
    ReplaceBindings,
    Import,
    Diagnostic,
    IamImport,
    CacheFlush,
    Quota,
    Deletion,
    Transfer,
    Upload,
    Provision,
    Rebalance,
    TransitionState,
    Transaction,
    PoolReload,
    SiteRemove,
    LegacyRepair,
    SiteRepair,
    Resume,
    Retry,
    Rotation,
    Replication,
    ScannerReset,
    SpeedTest,
    Backfill,
    Profile,
    Network,
    Tier,
}

impl Family {
    fn batch_kind(self) -> Option<batch::Kind> {
        match self {
            Self::Groups => Some(batch::Kind::Groups),
            Self::DeleteUsers => Some(batch::Kind::DeleteUsers),
            Self::DeleteServiceAccounts => Some(batch::Kind::DeleteServiceAccounts),
            Self::ReplaceBindings => Some(batch::Kind::ReplaceBindings),
            _ => None,
        }
    }

    fn standalone_target(self) -> Option<&'static str> {
        match self {
            Self::DeleteServiceAccounts | Self::DeleteUsers | Self::ReplaceBindings => self.batch_kind().map(batch::Kind::target),
            Self::IamImport => Some("iamImports"),
            Self::Upload => Some("objectUploads"),
            Self::Import => Some("bucketMetadataImports"),
            Self::CacheFlush => Some("objectDataCache"),
            Self::SpeedTest => Some("speedTests"),
            Self::Quota => Some("buckets"),
            Self::LegacyRepair => Some("legacyReplicaMetadata"),
            Self::Network | Self::Rotation | Self::SiteAdd | Self::SiteRemove | Self::SiteRepair => Some("siteReplication"),
            Self::TransitionState => Some("transitionState"),
            Self::Transaction => Some("transitionTransactions"),
            Self::Retry => Some("recoveryRecords"),
            Self::PoolReload => Some("storage"),
            Self::ScannerReset => Some("scanner"),
            Self::Diagnostic => Some("diagnosticReports"),
            Self::Profile => Some("profiles"),
            Self::Rebalance => Some("rebalance"),
            Self::Tier => Some("tiers"),
            _ => None,
        }
    }

    fn list_target(self, operation: &Value) -> Option<&str> {
        // Standalone filters select the collection even when the receipt names a child resource.
        self.standalone_target().or_else(|| operation["metadata"]["target"].as_str())
    }
}

impl ListCursor {
    fn family(&self) -> Family {
        // Earlier tokens carried a group flag and optionally a setup kind.
        self.family
            .map(CursorFamily::family)
            .unwrap_or(if self.groups { Family::Groups } else { Family::Replication })
    }
}

fn receipt_families(cursor: Option<&ListCursor>, target: Option<&str>) -> impl Iterator<Item = CursorFamily> {
    use CursorFamily::{DiagnosticByName, IamImportByName, ImportByName, Plain};

    // A target can select at most one create family. Preserve the original
    // wire format there, and finish any in-flight traversal in its own order.
    let creates = match (target, cursor.and_then(|c| c.family)) {
        (Some(_), _) | (_, Some(Plain(Family::IamImport | Family::Import | Family::Diagnostic))) => {
            [Family::IamImport, Family::Import, Family::Diagnostic].map(Plain)
        }
        _ => [ImportByName, DiagnosticByName, IamImportByName],
    };
    let start = cursor.map(ListCursor::family);
    [
        Family::SiteAdd,
        Family::DeleteServiceAccounts,
        Family::DeleteUsers,
        Family::Groups,
        Family::ReplaceBindings,
    ]
    .map(Plain)
    .into_iter()
    .chain(creates)
    .chain(
        [
            Family::CacheFlush,
            Family::Quota,
            Family::Deletion,
            Family::Transfer,
            Family::Upload,
            Family::Provision,
            Family::Rebalance,
            Family::TransitionState,
            Family::Transaction,
            Family::PoolReload,
            Family::SiteRemove,
            Family::LegacyRepair,
            Family::SiteRepair,
            Family::Resume,
            Family::Retry,
            Family::Rotation,
            Family::Replication,
            Family::ScannerReset,
            Family::SpeedTest,
            Family::Backfill,
            Family::Profile,
            Family::Network,
            Family::Tier,
        ]
        .map(Plain),
    )
    .skip_while(move |kind| start.is_some_and(|first| kind.family() != first))
}

#[derive(Deserialize, Serialize)]
struct ResultsCursor {
    offset: usize,
    issued_at: OffsetDateTime,
    #[serde(default)]
    upper: Option<usize>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ResultsQuery {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

fn filter_state(expression: &str) -> S3Result<String> {
    parse_state_filter(
        expression,
        &[
            "PENDING",
            "RUNNING",
            "STOPPING",
            "SUCCEEDED",
            "PARTIAL",
            "FAILED",
            "CANCELLED",
            "UNKNOWN",
        ],
    )
}

fn parse_state_filter(expression: &str, states: &[&str]) -> S3Result<String> {
    let invalid = || s3_error!(InvalidArgument, "expected a single operation state equality");
    let literal = expression.trim().strip_prefix("state").ok_or_else(invalid)?.trim_start();
    let literal = literal.strip_prefix('=').ok_or_else(invalid)?;
    let state: String = serde_json::from_str(literal).map_err(|_| invalid())?;
    states.contains(&state.as_str()).then_some(state).ok_or_else(invalid)
}

fn target_bucket(target: &str) -> S3Result<&str> {
    let invalid = || s3_error!(InvalidArgument, "invalid operation target");
    let bucket = target
        .strip_prefix("buckets/")
        .map(|rest| {
            rest.strip_suffix("/replication")
                .or_else(|| rest.strip_suffix("/backfill"))
                .unwrap_or(rest)
        })
        .ok_or_else(invalid)?;
    valid_bucket(bucket).map_err(|_| invalid())?;
    Ok(bucket)
}

fn operation_id(name: &str) -> Option<Uuid> {
    let id = name.strip_prefix(OPERATION_PREFIX)?;
    let parsed = Uuid::try_parse(id).ok()?;
    (parsed.get_variant() == Variant::RFC4122
        && parsed.get_version() == Some(Version::Random)
        && parsed.hyphenated().to_string() == id)
        .then_some(parsed)
}

fn time_string(time: OffsetDateTime) -> S3Result<String> {
    time.format(&Rfc3339).map_err(|_| s3_error!(ServiceUnavailable))
}

fn operation_results(bucket: &str, id: Uuid, receipt: &OperationReceipt, state: Option<&str>) -> S3Result<Vec<Value>> {
    let mut rows = Vec::new();
    let mut append = |sequence: u64, step, status, updated, error| -> S3Result<()> {
        if state.is_some_and(|state| state != status) {
            return Ok(());
        }
        let mut result = json!({
            "name": format!("operations/{OPERATION_PREFIX}{id}/results/{step}"),
            "sequence": sequence.to_string(),
            "target": format!("buckets/{bucket}/replication"),
            "state": status,
            "retryable": false,
            "updateTime": time_string(updated)?,
        });
        if let Some((code, message)) = error {
            result["error"] = json!({"code": code, "message": message, "details": []});
        }
        rows.push(result);
        Ok(())
    };
    if let Some(at) = receipt.conflict_at {
        append(
            1,
            "save-rule",
            "FAILED",
            at,
            Some((10, "replication configuration changed before the commit")),
        )?;
    } else if let Some(commit) = &receipt.commit {
        // Terminal receipts are immutable, so pages always see the same sequence.
        match receipt.propagation {
            SitePropagation::Pending => (),
            SitePropagation::NotRequired => append(1, "save-rule", "SUCCEEDED", commit.revision, None)?,
            SitePropagation::Confirmed { outcome, completed_at } => {
                append(1, "save-rule", "SUCCEEDED", commit.revision, None)?;
                let (state, error) = match outcome {
                    SitePropagationOutcome::Succeeded => ("SUCCEEDED", None),
                    SitePropagationOutcome::Failed => ("FAILED", Some((14, "replication site update failed"))),
                    SitePropagationOutcome::Unconfirmed => {
                        ("UNCONFIRMED", Some((2, "replication site update remains unconfirmed")))
                    }
                };
                append(2, "site-replication", state, completed_at, error)?;
            }
        }
    }
    Ok(rows)
}

pub(super) fn render_operation(bucket: &str, id: Uuid, receipt: OperationReceipt) -> S3Result<Value> {
    let mut output = json!({
        "name": format!("operations/{OPERATION_PREFIX}{id}"),
        "done": false,
        "metadata": {
            "target": format!("buckets/{bucket}/replication"),
            "createTime": time_string(receipt.admitted_at)?,
            "resultsAvailable": false,
            "cancelable": false,
            "state": "PENDING",
        },
    });
    if let Some(conflict_at) = receipt.conflict_at {
        output["done"] = json!(true);
        output["metadata"]["resultsAvailable"] = json!(true);
        output["metadata"]["state"] = json!("FAILED");
        output["metadata"]["updateTime"] = json!(time_string(conflict_at)?);
        output["error"] = json!({
            "code": 10,
            "message": "replication configuration changed before the commit",
            "details": [],
        });
        return Ok(output);
    }
    let Some(commit) = receipt.commit else {
        return Ok(output);
    };
    let mut steps = vec![json!({"step": "SAVE_RULE", "state": "SUCCEEDED"})];
    let (state, updated) = match receipt.propagation {
        SitePropagation::NotRequired => ("SUCCEEDED", commit.revision),
        SitePropagation::Pending => {
            output["metadata"]["state"] = json!("RUNNING");
            output["metadata"]["updateTime"] = json!(time_string(commit.revision)?);
            return Ok(output);
        }
        SitePropagation::Confirmed { outcome, completed_at } => match outcome {
            SitePropagationOutcome::Succeeded => {
                steps.push(json!({"step": "SITE_REPLICATION", "state": "SUCCEEDED"}));
                ("SUCCEEDED", completed_at)
            }
            SitePropagationOutcome::Failed => {
                steps.push(json!({"step": "SITE_REPLICATION", "state": "FAILED", "reason": "PEER_UPDATE_FAILED"}));
                ("PARTIAL", completed_at)
            }
            SitePropagationOutcome::Unconfirmed => {
                steps.push(json!({"step": "SITE_REPLICATION", "state": "FAILED", "reason": "PEER_UPDATE_UNCONFIRMED"}));
                ("PARTIAL", completed_at)
            }
        },
    };
    output["done"] = json!(true);
    output["metadata"]["resultsAvailable"] = json!(true);
    output["metadata"]["state"] = json!(state);
    output["metadata"]["updateTime"] = json!(time_string(updated)?);
    output["response"] = json!({"state": state, "steps": steps, "ruleId": commit.rule_id, "targetArn": commit.target_arn});
    Ok(output)
}

async fn read_operation(
    store: Arc<ECStore>,
    req: &mut AdminRequest,
    request: ReplicationRuleRequest,
    target: Option<&str>,
) -> S3Result<Option<(String, OperationReceipt)>> {
    let Some((bucket, incarnation)) = replication_operation_resource(store.clone(), request)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
    else {
        return Ok(None);
    };
    if target.is_some_and(|target| target != bucket) {
        return Ok(None);
    }
    valid_bucket(&bucket)?;
    let snapshot = BucketSettingsSnapshot::read(store.clone(), &bucket)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    if snapshot.metadata().is_none_or(|row| row.bucket_incarnation_id != incarnation) {
        return Ok(None);
    }
    authorize_bucket_setting_read(req.envelope_mut(), &bucket, READ_RULES, &snapshot).await?;
    let receipt = read_replication_operation(store, request, &snapshot)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    Ok(receipt.map(|receipt| (bucket, receipt)))
}

#[async_trait::async_trait]
impl Operation for GetOperationV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument, "operation reads take no query parameters"));
        }
        let not_found = || s3_error!(NoSuchKey, "operation not found");
        let name = params.get("operation").ok_or_else(not_found)?;
        if let Some(operation) = read_export_operation(&mut req, store.clone(), name).await? {
            return Ok(operation);
        }
        if let Some(operation) =
            crate::admin::handlers::config_admin::writes_v5::configuration::read_operation(&req, &store, name).await?
        {
            return Ok(operation);
        }
        if let Some(operation) = crate::admin::handlers::tls_certificate::publish_v5::read_operation(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = crate::admin::handlers::kms_backup::v5::read_operation(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(id) = iam_imports::operation_id(name) {
            return owned_json_response(StatusCode::OK, &iam_imports::get(&req, &store, id).await?.render()?);
        }
        if let Some(operation) = imports::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = legacy::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = additions::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = removals::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = transitions::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = crate::admin::handlers::kms_v5::get_rotation(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = crate::admin::handlers::kms_v5::get_reload(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = rotations::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = tier::get_change(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = reloads::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = resets::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = flushes::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = speeds::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = quotas::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = networks::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(id) = name
            .strip_prefix("object-upload-")
            .and_then(crate::admin::handlers::upload_v5::canonical_id)
        {
            let operation = uploads::visible(&req, &store, id, None).await?.ok_or_else(not_found)?;
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = transfers::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = crate::admin::handlers::site_replication::repair_operation(&req, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = migrations::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(operation) = provisioning::get(&req, &store, name).await? {
            return owned_json_response(StatusCode::OK, &operation);
        }
        if let Some(target) = parse_target(name) {
            let operation = read_managed_operation(&req, &store, name, target).await?;
            return owned_json_response(StatusCode::OK, &operation);
        }
        let id = operation_id(name).ok_or_else(not_found)?;
        let request = ReplicationRuleRequest {
            id,
            caller_digest: caller_digest(&req)?,
        };
        let (bucket, receipt) = read_operation(store, &mut req, request, None).await?.ok_or_else(not_found)?;
        owned_json_response(StatusCode::OK, &render_operation(&bucket, id, receipt)?)
    }
}

#[async_trait::async_trait]
impl Operation for ListOperationResultsV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let not_found = || s3_error!(NoSuchKey, "operation not found");
        let name = params.get("operation").ok_or_else(not_found)?;
        let caller = caller_digest(&req)?;
        let query: ResultsQuery = parse_query(req.uri().query())?;
        let size = page_size(query.page_size.as_deref())?;
        if let Some(id) = deletions::operation_id(name) {
            let state = query
                .filter
                .as_deref()
                .map(|expr| parse_state_filter(expr, &["SUCCEEDED", "FAILED", "SKIPPED", "CANCELLED"]))
                .transpose()?;
            return deletions::results(&req, &store, id, size, state, query.page_token.as_deref()).await;
        }
        if let Some(id) = iam_imports::operation_id(name) {
            let receipt = iam_imports::get(&req, &store, id).await?;
            let state = query
                .filter
                .as_deref()
                .map(|expression| parse_state_filter(expression, &["SUCCEEDED", "SKIPPED", "FAILED", "UNCONFIRMED"]))
                .transpose()?;
            let scope = PageScope::new(&req, "ListOperationResults", &(batch::owner(&req).await?, name, &state))?;
            return result_page(query, scope, size, Some(receipt.completed()), |upper| {
                Ok(receipt.results(upper, state.as_deref()))
            });
        }
        if let Some((kind, id)) = batch::parse_operation(name) {
            let receipt = batch::get(&req, &store, kind, id).await?;
            if kind == batch::Kind::Groups {
                authorize(&req, AdminAction::GetGroupAdminAction).await?;
            }
            let state = query
                .filter
                .as_deref()
                .map(|expression| parse_state_filter(expression, &["SUCCEEDED", "FAILED", "UNCONFIRMED", "CANCELLED"]))
                .transpose()?;
            let scope = PageScope::new(&req, "ListOperationResults", &(batch::owner(&req).await?, name, &state))?;
            return result_page(query, scope, size, Some(receipt.completed()), |upper| {
                Ok(receipt.results(upper, state.as_deref()))
            });
        }
        let id = operation_id(name).ok_or_else(not_found)?;
        let request = ReplicationRuleRequest {
            id,
            caller_digest: caller,
        };
        let (bucket, receipt) = read_operation(store, &mut req, request, None).await?.ok_or_else(not_found)?;
        let state = query
            .filter
            .as_deref()
            .map(|expression| parse_state_filter(expression, &["SUCCEEDED", "FAILED", "UNCONFIRMED"]))
            .transpose()?;
        let scope = PageScope::new(&req, "ListOperationResults", &(caller, id, &state))?;
        result_page(query, scope, size, None, |_| operation_results(&bucket, id, &receipt, state.as_deref()))
    }
}

fn result_page(
    query: ResultsQuery,
    scope: PageScope,
    size: usize,
    completed: Option<usize>,
    collect: impl FnOnce(usize) -> S3Result<Vec<Value>>,
) -> S3Result<AdminResponse> {
    let now = OffsetDateTime::now_utc();
    let cursor = scope
        .decode::<ResultsCursor>(query.page_token.as_deref())?
        .unwrap_or(ResultsCursor {
            offset: 0,
            issued_at: now,
            upper: completed,
        });
    if now - cursor.issued_at >= Duration::minutes(15) {
        return Err(invalid_page_token());
    }
    if cursor.upper.is_some() != completed.is_some() || cursor.upper > completed {
        return Err(invalid_page_token());
    }
    let rows = collect(cursor.upper.unwrap_or_default())?;
    if cursor.offset != 0 && cursor.offset >= rows.len() {
        return Err(invalid_page_token());
    }
    let next_offset = cursor.offset + size;
    let more = next_offset < rows.len();
    let mut response = json!({"results": rows.into_iter().skip(cursor.offset).take(size).collect::<Vec<_>>()});
    if more {
        response["nextPageToken"] = json!(scope.encode(&ResultsCursor {
            offset: next_offset,
            issued_at: cursor.issued_at,
            upper: cursor.upper,
        })?);
    }
    owned_json_response(StatusCode::OK, &response)
}

#[async_trait::async_trait]
impl Operation for ListOperationsV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let query: ListQuery = parse_query(req.uri().query())?;
        let groups_only = query.target.as_deref() == Some("groups");
        let standalone = query.target.as_deref().filter(|target| {
            matches!(
                *target,
                "buckets"
                    | "siteReplication"
                    | "users"
                    | "serviceAccounts"
                    | "policyBindings"
                    | "iamImports"
                    | "bucketMetadataImports"
                    | "legacyReplicaMetadata"
                    | "storage"
                    | "scanner"
                    | "diagnosticReports"
                    | "profiles"
                    | "objectDataCache"
                    | "objectUploads"
                    | "speedTests"
                    | "rebalance"
                    | "tiers"
                    | "transitionState"
                    | "transitionTransactions"
                    | "recoveryRecords"
            )
        });
        let bucket = query
            .target
            .as_deref()
            .filter(|_| !groups_only && standalone.is_none())
            .map(target_bucket)
            .transpose()?;
        let replication_only = query.target.as_deref().is_some_and(|target| target.ends_with("/replication"));
        let backfill_only = query.target.as_deref().is_some_and(|target| target.ends_with("/backfill"));
        let state = query.filter.as_deref().map(filter_state).transpose()?;
        let size = page_size(query.page_size.as_deref())?;
        let caller_digest = caller_digest(&req)?;
        let principal_batch = matches!(
            standalone,
            Some("users" | "serviceAccounts" | "policyBindings" | "iamImports" | "objectUploads")
        );
        let group_owner = if principal_batch || (bucket.is_none() && standalone.is_none()) {
            match batch::owner(&req).await {
                Ok(owner) => Some(owner),
                Err(error) if error.code() == &S3ErrorCode::AccessDenied => None,
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let scope = if principal_batch {
            PageScope::new(&req, "ListOperations", &(caller_digest, group_owner, &query.target, &state))?
        } else if standalone.is_some() || (bucket.is_some() && !replication_only) {
            PageScope::new(&req, "ListOperations", &(caller_digest, &query.target, &state))?
        } else if bucket.is_some() {
            PageScope::new(&req, "ListOperations", &(caller_digest, bucket, &state))?
        } else {
            PageScope::new(&req, "ListOperations", &(caller_digest, group_owner, groups_only, &state))?
        };
        let cursor = scope.decode::<ListCursor>(query.page_token.as_deref())?;
        let now = OffsetDateTime::now_utc();
        let admitted_by = cursor.as_ref().map_or(now, |cursor| cursor.admitted_by);
        if now - admitted_by >= Duration::minutes(15) {
            return Err(invalid_page_token());
        }

        // Iterate the receipt prefixes in operation-name order.
        // Only emit a continuation when there is another authorized, matching receipt,
        // or when the per-request scan budget is reached before exhausting candidates.
        let budget = list_scan_budget();
        let mut scanned = 0usize;
        let mut scanned_cursor = None;
        let mut operations = Vec::with_capacity(size);
        let mut last = None;
        let mut more = false;
        'kinds: for position in receipt_families(cursor.as_ref(), query.target.as_deref()) {
            let family = position.family();
            let groups = family == Family::Groups;
            if (replication_only && family != Family::Replication)
                || (backfill_only && family != Family::Backfill)
                || (bucket.is_some() && (groups || family.standalone_target().is_some()))
                || standalone.is_some() && standalone != family.standalone_target()
                || (groups_only && !groups)
            {
                continue;
            }
            let Some(owner) = (if family.batch_kind().is_some() || matches!(family, Family::IamImport | Family::Upload) {
                group_owner
            } else {
                Some(caller_digest)
            }) else {
                continue;
            };
            let start = cursor.as_ref().filter(|c| c.family() == family).map(|c| c.after);
            let mut continuation = None;
            loop {
                if scanned >= budget {
                    more = true;
                    last = scanned_cursor;
                    break 'kinds;
                }
                let (ids, next) = match family {
                    Family::Groups | Family::DeleteServiceAccounts | Family::DeleteUsers | Family::ReplaceBindings => {
                        batch::list_ids(
                            store.clone(),
                            &owner,
                            family.batch_kind().ok_or_else(|| s3_error!(ServiceUnavailable))?,
                            start,
                            continuation,
                        )
                        .await
                    }
                    Family::Deletion => deletions::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::IamImport => iam_imports::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Import => imports::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::LegacyRepair => legacy::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::SiteAdd => additions::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::TransitionState => transitions::state::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Transaction => transitions::transaction::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::SiteRemove => removals::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::SiteRepair => site_repairs::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Retry => transitions::recovery::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Rotation => rotations::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Tier => tier::list_change_ids(store.clone(), &owner, start, continuation).await,
                    Family::PoolReload => reloads::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::ScannerReset => resets::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Diagnostic => diagnostics::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Profile => profiles::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Rebalance => rebalances::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::CacheFlush => flushes::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::SpeedTest => speeds::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Quota => quotas::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Network => networks::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Upload => uploads::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Transfer => transfers::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Backfill => migrations::list_ids(store.clone(), &owner, start, continuation).await,
                    Family::Provision | Family::Resume => {
                        provisioning::list_ids(store.clone(), &owner, family == Family::Resume, start, continuation).await
                    }
                    Family::Replication => list_replication_operation_ids(store.clone(), &owner, start, continuation).await,
                }
                .map_err(|_| s3_error!(ServiceUnavailable))?;
                for id in ids {
                    if scanned >= budget {
                        more = true;
                        last = scanned_cursor;
                        break 'kinds;
                    }
                    scanned += 1;
                    let candidate_cursor = ListCursor {
                        after: id,
                        admitted_by,
                        groups,
                        family: Some(position),
                    };
                    let visible = match family {
                        Family::Groups | Family::DeleteServiceAccounts | Family::DeleteUsers | Family::ReplaceBindings => {
                            match batch::get(&req, &store, family.batch_kind().ok_or_else(|| s3_error!(ServiceUnavailable))?, id)
                                .await
                            {
                                Ok(receipt) if receipt.created <= admitted_by => receipt.render().map(Some),
                                Ok(_) => Ok(None),
                                Err(error) => Err(error),
                            }
                        }
                        Family::Deletion => deletions::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::IamImport => iam_imports::visible(&req, &store, id, admitted_by).await,
                        Family::Import => imports::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::LegacyRepair => legacy::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::SiteAdd => additions::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::TransitionState => transitions::state::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Transaction => transitions::transaction::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::SiteRemove => removals::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::SiteRepair => site_repairs::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Retry => transitions::recovery::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Rotation => rotations::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Tier => tier::visible_change(&req, &store, id, Some(admitted_by)).await,
                        Family::PoolReload => reloads::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::ScannerReset => resets::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Diagnostic => diagnostics::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Profile => profiles::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Rebalance => rebalances::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::CacheFlush => flushes::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::SpeedTest => speeds::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Quota => quotas::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Network => networks::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Upload => uploads::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Transfer => transfers::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Backfill => migrations::visible(&req, &store, id, Some(admitted_by)).await,
                        Family::Provision | Family::Resume => {
                            provisioning::visible(&req, &store, id, family == Family::Resume, Some(admitted_by)).await
                        }
                        Family::Replication => {
                            let request = ReplicationRuleRequest { id, caller_digest };
                            match read_operation(store.clone(), &mut req, request, bucket).await {
                                Ok(Some((name, receipt))) if receipt.admitted_at <= admitted_by => {
                                    render_operation(&name, id, receipt).map(Some)
                                }
                                Ok(_) => Ok(None),
                                Err(error) => Err(error),
                            }
                        }
                    };
                    let operation = match visible {
                        Ok(Some(operation)) => operation,
                        Ok(None) => {
                            scanned_cursor = Some(candidate_cursor);
                            continue;
                        }
                        Err(error)
                            if matches!(
                                error.code(),
                                S3ErrorCode::AccessDenied | S3ErrorCode::NoSuchKey | S3ErrorCode::NoSuchBucket
                            ) =>
                        {
                            scanned_cursor = Some(candidate_cursor);
                            continue;
                        }
                        Err(error) => return Err(error),
                    };
                    if (bucket.is_some() || standalone.is_some()) && query.target.as_deref() != family.list_target(&operation) {
                        scanned_cursor = Some(candidate_cursor);
                        continue;
                    }
                    if state.as_deref().is_some_and(|state| operation["metadata"]["state"] != state) {
                        scanned_cursor = Some(candidate_cursor);
                        continue;
                    }
                    if operations.len() == size {
                        more = true;
                        break 'kinds;
                    }
                    operations.push(operation);
                    last = Some(candidate_cursor.clone());
                    scanned_cursor = Some(candidate_cursor);
                }
                if next.is_none() {
                    break;
                }
                continuation = next;
            }
        }
        let mut result = json!({"operations": operations});
        if let Some(last) = last.filter(|_| more) {
            result["nextPageToken"] = json!(scope.encode(&last)?);
        }
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::handlers::operation_claims_v5::{
        OperationBinding, claim_operation, record_replication_commit, record_site_propagation,
    };
    use crate::admin::operation::test_support::TestRequest;
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::ReplicationRuleCommit;
    use http::Method;
    use proptest::prelude::*;

    #[test]
    fn profile_cursor_preserves_lexical_operation_order() {
        // Cursor families are serialized by name, including pre-profile tokens.
        let cursor = |name: &str| serde_json::from_value::<Family>(json!(name)).unwrap();
        let profile = cursor("Profile");
        assert!(cursor("Backfill") < profile);
        assert!(profile < cursor("Network"));
        assert!(profile < cursor("Tier"));
    }

    #[test]
    fn list_operations_resumes_each_create_cursor_in_its_issued_order() {
        use CursorFamily::{DiagnosticByName, IamImportByName, ImportByName, Plain};

        let by_name = [ImportByName, DiagnosticByName, IamImportByName];
        let legacy = [Family::IamImport, Family::Import, Family::Diagnostic].map(Plain);
        let fresh: Vec<_> = receipt_families(None, None).collect();
        assert!(fresh.windows(2).all(|pair| pair[0].family() < pair[1].family()));
        assert!(fresh.windows(3).any(|window| window == by_name));

        // Each position can be the last returned receipt or the last one scanned
        // on an empty page. Re-enter that family after its UUID, then visit each successor once.
        for (order, old_reader_accepts) in [(by_name, false), (legacy, true)] {
            for (index, position) in order.into_iter().enumerate() {
                let after = Uuid::new_v4();
                let wire = json!({"after":after, "admitted_by":OffsetDateTime::UNIX_EPOCH, "family":position});
                assert_eq!(serde_json::from_value::<Family>(wire["family"].clone()).is_ok(), old_reader_accepts);
                let cursor: ListCursor = serde_json::from_value(wire).unwrap();
                assert_eq!(cursor.after, after);
                let resumed: Vec<_> = receipt_families(Some(&cursor), None)
                    .take_while(|kind| kind.family() != Family::CacheFlush)
                    .collect();
                assert_eq!(resumed, order[index..]);
            }
        }
    }

    #[test]
    fn list_operations_preserves_scoped_and_legacy_cursor_formats() {
        for family in [Family::Import, Family::Diagnostic, Family::IamImport] {
            let target = family.standalone_target().unwrap();
            let selected: Vec<_> = receipt_families(None, Some(target))
                .filter(|kind| kind.family().standalone_target() == Some(target))
                .collect();
            assert_eq!(selected, [CursorFamily::Plain(family)]);
        }
        for (field, value, expected) in [
            ("groups", json!(false), Family::Replication),
            ("groups", json!(true), Family::Groups),
            ("setup", json!("Provision"), Family::Provision),
            ("setup", json!("IamImport"), Family::IamImport),
        ] {
            let mut wire = json!({"after":Uuid::new_v4(), "admitted_by":OffsetDateTime::UNIX_EPOCH});
            wire[field] = value;
            let cursor: ListCursor = serde_json::from_value(wire).unwrap();
            assert_eq!(receipt_families(Some(&cursor), None).next().unwrap().family(), expected);
        }
    }

    #[test]
    fn list_operations_selects_collections_and_preserves_exact_bucket_targets() {
        for (family, resource, filter) in [
            (Family::DeleteUsers, "users", "users"),
            (Family::DeleteServiceAccounts, "serviceAccounts", "serviceAccounts"),
            (Family::ReplaceBindings, "policyBindings", "policyBindings"),
            (Family::Retry, "recoveryRecords/record", "recoveryRecords"),
            (Family::CacheFlush, "objectDataCache", "objectDataCache"),
            (Family::SpeedTest, "speedTests/one", "speedTests"),
            (Family::Profile, "profiles/one", "profiles"),
            (Family::Transaction, "transitionTransactions/transaction", "transitionTransactions"),
            (Family::SiteRepair, "siteReplication/repairStatus", "siteReplication"),
            (Family::Replication, "buckets/source/replication", "buckets/source/replication"),
            (Family::Backfill, "buckets/source/backfill", "buckets/source/backfill"),
            (Family::Upload, "objectUploads/id", "objectUploads"),
            (Family::Deletion, "buckets/source", "buckets/source"),
        ] {
            let operation = json!({"metadata": {"target": resource}});
            assert_eq!(family.list_target(&operation), Some(filter));
            assert_ne!(family.list_target(&operation), Some("buckets/other"));
        }
    }

    async fn listed_operations(req: AdminRequest) -> S3Result<Value> {
        let response = ListOperationsV5Handler.call(req, Params::new()).await?;
        let (status, _, mut body) = response.into_parts();
        assert_eq!(status, StatusCode::OK);
        Ok(serde_json::from_slice(&body.store_all_limited(8192).await.unwrap()).unwrap())
    }

    #[tokio::test]
    async fn replication_operation_requires_an_authenticated_context() {
        let req = TestRequest::new(Method::GET, "/rustfs/admin/v5/operations/not-found").build();
        let error = GetOperationV5Handler
            .call(req, Params::new())
            .await
            .expect_err("no server context");
        assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
    }

    #[test]
    #[serial_test::serial]
    fn replication_operation_reads_authorized_original_bucket_only() {
        use super::super::{revision, save::SaveBucketReplicationRuleV5Handler};
        use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
        use crate::admin::storage_api::bucket::target::{BucketTarget, BucketTargetType, BucketTargets};
        use crate::storage::access_owned::bucket_replication_lifecycle::{
            SITE_REPLICATION_GATE_FORCE_DISABLED, SITE_REPLICATION_GATE_TEST_OVERRIDE,
        };
        use crate::storage::storage_api::ecstore_bucket::metadata::{
            BUCKET_REPLICATION_CONFIG, BUCKET_TARGETS_FILE, BUCKET_VERSIONING_CONFIG,
        };
        use crate::storage::storage_api::{
            contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions},
            ecstore_bucket::metadata_sys::init_bucket_metadata_sys,
        };
        use rustfs_iam::store::{Store as _, UserType, object::IAM_CONFIG_PREFIX, object::ObjectStore};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        use std::sync::{Arc, atomic::Ordering};

        struct RestoreSiteReplicationGate(u8);

        impl Drop for RestoreSiteReplicationGate {
            fn drop(&mut self) {
                SITE_REPLICATION_GATE_TEST_OVERRIDE.store(self.0, Ordering::SeqCst);
            }
        }

        crate::app::gating_test_env::run_large_stack_test("replication-operation-read", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            assert!(crate::admin::handlers::admin_v5::single_node_deployment(&store));
            ObjectStore::new(Arc::clone(&store))
                .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.unwrap();
            let access_key = "operation-reader";
            let secret_key = "operation-reader-fixture-secret";
            iam.create_user(
                access_key,
                &AddOrUpdateUserReq {
                    secret_key: secret_key.to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .unwrap();
            let policy = "replication-operation-read";
            iam.set_policy(
                policy,
                Policy::parse_config(br#"{
                    "Version":"2012-10-17",
                    "Statement":[{"Effect":"Allow","Action":["s3:GetReplicationConfiguration","s3:PutReplicationConfiguration"],"Resource":"arn:aws:s3:::replication-operation-read"}]
                }"#).unwrap(),
            )
            .await
            .unwrap();
            iam.policy_db_set(access_key, UserType::Reg, false, policy).await.unwrap();
            init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
            let bucket = "replication-operation-read";
            store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
            let slot = ServerContextSlot::new();
            assert!(slot.install(Arc::new(AppContext::with_default_interfaces(
                Arc::clone(&store),
                Arc::clone(&iam),
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ))));
            assert!(
                slot.installed_app_context()
                    .unwrap()
                    .publish_action_credentials(rustfs_credentials::Credentials {
                        access_key: "operation-root".to_owned(),
                        secret_key: "operation-fixture-secret".to_owned(),
                        status: "on".to_owned(),
                        ..Default::default()
                    })
            );
            let id = Uuid::from_u128(0x10000000_0000_4000_8000_000000000000);
            let path = format!("/rustfs/admin/v5/operations/{OPERATION_PREFIX}{id}");
            let build = || TestRequest::new(Method::GET, path.as_str()).extension(slot.clone());
            let caller = || build().credentials(access_key, secret_key, None).build();
            let list = |query: &str| {
                TestRequest::new(Method::GET, format!("/rustfs/admin/v5/operations{query}").as_str())
                    .header("host", "manage.test")
                    .extension(slot.clone())
            };
            let list_caller = |query: &str| list(query).credentials(access_key, secret_key, None).build();
            let list_root = |query: &str| {
                list(query)
                    .credentials("operation-root", "operation-fixture-secret", None)
                    .build()
            };
            store
                .update_bucket_metadata_config(
                    bucket,
                    BUCKET_VERSIONING_CONFIG,
                    b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
                )
                .await
                .unwrap();
            let target = "arn:rustfs:replication::operation-test:replica";
            store
                .update_bucket_metadata_config(
                    bucket,
                    BUCKET_TARGETS_FILE,
                    serde_json::to_vec(&BucketTargets {
                        targets: vec![BucketTarget {
                            arn: target.to_owned(),
                            source_bucket: bucket.to_owned(),
                            target_bucket: "replica".to_owned(),
                            endpoint: "replica.test".to_owned(),
                            target_type: BucketTargetType::ReplicationService,
                            ..Default::default()
                        }],
                    })
                    .unwrap(),
                )
                .await
                .unwrap();
            let snapshot = BucketSettingsSnapshot::read(Arc::clone(&store), bucket).await.unwrap();
            let row = snapshot.metadata().unwrap();
            let etag = revision(row, &format!("buckets/{bucket}/replication"), row.replication_config_updated_at, &[]);
            let input = json!({
                "intent": "CREATE",
                "rule": {"status": "Enabled", "priority": 1},
                "destination": {"target": format!("buckets/{bucket}/replicationTargets/{target}")},
                "requestId": id,
                "etag": etag,
            });
            let save_path = format!("/rustfs/admin/v5/buckets/{bucket}/replication:saveRule");
            let mut router = matchit::Router::new();
            router.insert("/rustfs/admin/v5/operations/{operation}", ()).unwrap();
            router.insert("/rustfs/admin/v5/operations/{operation}/results", ()).unwrap();
            router
                .insert("/rustfs/admin/v5/buckets/{bucket}/replication:saveRule", ())
                .unwrap();
            let save = |body: &Value| {
                TestRequest::new(Method::POST, save_path.as_str())
                    .credentials(access_key, secret_key, None)
                    .extension(slot.clone())
                    .header("content-type", "application/json")
                    .body(body.to_string())
                    .build()
            };
            let save_params = || router.at(&save_path).unwrap().params;
            let _site_gate = RestoreSiteReplicationGate(
                SITE_REPLICATION_GATE_TEST_OVERRIDE.swap(SITE_REPLICATION_GATE_FORCE_DISABLED, Ordering::SeqCst),
            );
            let (first, concurrent) = tokio::join!(
                SaveBucketReplicationRuleV5Handler.call(save(&input), save_params()),
                SaveBucketReplicationRuleV5Handler.call(save(&input), save_params()),
            );
            let (status, _, mut body) = first.unwrap().into_parts();
            assert_eq!(status, StatusCode::ACCEPTED);
            let receipt: Value = serde_json::from_slice(&body.store_all_limited(4096).await.unwrap()).unwrap();
            assert_eq!(receipt["response"]["ruleId"], id.to_string());
            assert_eq!(receipt["response"]["state"], "SUCCEEDED");
            let (_, _, mut replay) = concurrent.unwrap().into_parts();
            let replay: Value = serde_json::from_slice(&replay.store_all_limited(4096).await.unwrap()).unwrap();
            assert_eq!(receipt, replay);

            store
                .update_bucket_metadata_config(bucket, BUCKET_REPLICATION_CONFIG, Vec::new())
                .await
                .unwrap();
            let (_, _, mut replay) = SaveBucketReplicationRuleV5Handler
                .call(save(&input), save_params())
                .await
                .unwrap()
                .into_parts();
            let replay: Value = serde_json::from_slice(&replay.store_all_limited(4096).await.unwrap()).unwrap();
            assert_eq!(receipt, replay);
            let row = BucketSettingsSnapshot::read(Arc::clone(&store), bucket).await.unwrap();
            assert!(row.metadata().unwrap().replication_config_xml.is_empty());
            let mut different = input.clone();
            different["rule"]["priority"] = json!(2);
            let reused = SaveBucketReplicationRuleV5Handler
                .call(save(&different), save_params())
                .await
                .unwrap_err();
            assert_eq!(reused.code().as_str(), "RequestIdReused");
            let params = || router.at(&path).unwrap().params;
            let denied = GetOperationV5Handler.call(build().build(), params()).await.unwrap_err();
            assert_eq!(denied.code(), &S3ErrorCode::AccessDenied);
            let (status, _, _) = GetOperationV5Handler.call(caller(), params()).await.unwrap().into_parts();
            assert_eq!(status, StatusCode::OK);

            let mut authenticated = list_caller("");
            authenticate_settings_request(&mut authenticated).await.unwrap();
            let owner = caller_digest(&authenticated).unwrap();
            let pending = Uuid::from_u128(0x30000000_0000_4000_8000_000000000000);
            let hidden = Uuid::from_u128(0x20000000_0000_4000_8000_000000000000);
            let hidden_bucket = "replication-operation-hidden";
            store.make_bucket(hidden_bucket, &MakeBucketOptions::default()).await.unwrap();
            let hidden_snapshot = BucketSettingsSnapshot::read(Arc::clone(&store), hidden_bucket).await.unwrap();
            let binding = OperationBinding {
                bucket: bucket.to_owned(),
                bucket_incarnation: row.metadata().unwrap().bucket_incarnation_id,
                request_digest: [42; 32],
            };
            let hidden_binding = OperationBinding {
                bucket: hidden_bucket.to_owned(),
                bucket_incarnation: hidden_snapshot.metadata().unwrap().bucket_incarnation_id,
                ..binding.clone()
            };
            claim_operation(
                Arc::clone(&store),
                ReplicationRuleRequest {
                    id: pending,
                    caller_digest: owner,
                },
                &binding,
                false,
            )
            .await
            .unwrap();
            claim_operation(
                Arc::clone(&store),
                ReplicationRuleRequest {
                    id: hidden,
                    caller_digest: owner,
                },
                &hidden_binding,
                false,
            )
            .await
            .unwrap();

            let first_page = listed_operations(list_caller("?pageSize=1")).await.unwrap();
            assert_eq!(first_page["operations"], json!([receipt]));
            let token = first_page["nextPageToken"].as_str().unwrap();
            let next = format!("?pageSize=2&pageToken={token}");

            let late = Uuid::from_u128(0x40000000_0000_4000_8000_000000000000);
            claim_operation(
                Arc::clone(&store),
                ReplicationRuleRequest {
                    id: late,
                    caller_digest: owner,
                },
                &binding,
                false,
            )
            .await
            .unwrap();
            let page = listed_operations(list_caller(&next)).await.unwrap();
            assert_eq!(page["operations"].as_array().unwrap().len(), 1);
            assert_eq!(page["operations"][0]["name"], format!("operations/{OPERATION_PREFIX}{pending}"));
            assert!(page.get("nextPageToken").is_none());

            for query in [
                format!("{next}&target=buckets/{bucket}/replication"),
                format!("{next}&filter=state%3D%22PENDING%22"),
            ] {
                let error = listed_operations(list_caller(&query)).await.unwrap_err();
                assert_eq!(error.code().as_str(), "InvalidPageToken");
            }
            assert_eq!(listed_operations(list_root("")).await.unwrap(), json!({"operations": []}));
            assert_eq!(listed_operations(list_root(&next)).await.unwrap_err().code().as_str(), "InvalidPageToken");
            assert_eq!(listed_operations(list("").build()).await.unwrap_err().code(), &S3ErrorCode::AccessDenied);
            let selected = format!("?target=buckets/{bucket}/replication&filter=state%3D%22SUCCEEDED%22");
            assert_eq!(listed_operations(list_caller(&selected)).await.unwrap(), json!({"operations": [receipt]}));
            let group_owner = batch::owner(&authenticated).await.ok();
            let scope = PageScope::new(&authenticated, "ListOperations", &(owner, group_owner, false, None::<String>)).unwrap();
            let expired = scope
                .encode(&ListCursor {
                    after: id,
                    groups: false,
                    family: None,
                    admitted_by: OffsetDateTime::now_utc() - Duration::minutes(16),
                })
                .unwrap();
            assert_eq!(
                listed_operations(list_caller(&format!("?pageToken={expired}")))
                    .await
                    .unwrap_err()
                    .code()
                    .as_str(),
                "InvalidPageToken"
            );

            let details = ReplicationRuleRequest {
                id: Uuid::from_u128(0x50000000_0000_4000_8000_000000000000),
                caller_digest: owner,
            };
            let details_path = format!("/rustfs/admin/v5/operations/{OPERATION_PREFIX}{}/results", details.id);
            let read_details = |query: &str, owner: bool| {
                let path = format!("{details_path}{query}");
                let req = TestRequest::new(Method::GET, path.as_str())
                    .header("host", "manage.test")
                    .extension(slot.clone());
                let req = if owner {
                    req.credentials(access_key, secret_key, None)
                } else {
                    req.credentials("operation-root", "operation-fixture-secret", None)
                };
                let params = router.at(&details_path).unwrap().params;
                async move {
                    let response = ListOperationResultsV5Handler.call(req.build(), params).await?;
                    let (status, _, mut body) = response.into_parts();
                    assert_eq!(status, StatusCode::OK);
                    Ok::<Value, rustfs_s3_types::S3Error>(
                        serde_json::from_slice(&body.store_all_limited(8192).await.unwrap()).unwrap(),
                    )
                }
            };
            claim_operation(Arc::clone(&store), details, &binding, true).await.unwrap();
            let commit = ReplicationRuleCommit {
                request: details,
                rule_id: "detail-rule".into(),
                target_arn: target.into(),
                revision: OffsetDateTime::now_utc(),
            };
            record_replication_commit(Arc::clone(&store), bucket, binding.bucket_incarnation, commit.clone())
                .await
                .unwrap();
            assert_eq!(read_details("", true).await.unwrap(), json!({"results":[]}));
            record_site_propagation(Arc::clone(&store), &commit, SitePropagationOutcome::Unconfirmed)
                .await
                .unwrap();
            let first = read_details("?pageSize=1", true).await.unwrap();
            assert_eq!(first["results"][0]["sequence"], "1");
            assert_eq!(first["results"][0]["state"], "SUCCEEDED");
            let cursor = first["nextPageToken"].as_str().unwrap();
            let after = format!("?pageSize=2&pageToken={cursor}");
            let last = read_details(&after, true).await.unwrap();
            assert_eq!(last["results"][0]["sequence"], "2");
            assert_eq!(last["results"][0]["state"], "UNCONFIRMED");
            assert_eq!(last["results"][0]["retryable"], false);
            assert!(last.get("nextPageToken").is_none());
            let filtered = read_details("?filter=state%3D%22UNCONFIRMED%22", true).await.unwrap();
            assert_eq!(filtered["results"][0], last["results"][0]);
            let changed_filter = format!("{after}&filter=state%3D%22UNCONFIRMED%22");
            assert_eq!(read_details(&changed_filter, true).await.unwrap_err().code().as_str(), "InvalidPageToken");
            assert_eq!(read_details(&after, false).await.unwrap_err().code(), &S3ErrorCode::NoSuchKey);

            iam.policy_db_set(access_key, UserType::Reg, false, "").await.unwrap();
            let revoked = GetOperationV5Handler.call(caller(), params()).await.unwrap_err();
            assert_eq!(revoked.code(), &S3ErrorCode::AccessDenied);
            assert_eq!(read_details(&after, true).await.unwrap_err().code(), &S3ErrorCode::AccessDenied);
            assert_eq!(listed_operations(list_caller(&next)).await.unwrap(), json!({"operations": []}));
            iam.policy_db_set(access_key, UserType::Reg, false, policy).await.unwrap();
            store.delete_bucket(bucket, &DeleteBucketOptions::default()).await.unwrap();
            store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
            let gone = GetOperationV5Handler.call(caller(), params()).await.unwrap_err();
            assert_eq!(gone.code(), &S3ErrorCode::NoSuchKey);
            assert_eq!(read_details(&after, true).await.unwrap_err().code(), &S3ErrorCode::NoSuchKey);
            assert_eq!(listed_operations(list_caller("")).await.unwrap(), json!({"operations": []}));
            let rebound = SaveBucketReplicationRuleV5Handler
                .call(save(&input), save_params())
                .await
                .unwrap_err();
            assert_eq!(rebound.code().as_str(), "RequestIdReused");
        });
    }

    #[test]
    fn list_operations_accepts_unknown_outcomes_but_not_arbitrary_states() {
        assert_eq!(filter_state(r#"state = "UNKNOWN""#).unwrap(), "UNKNOWN");
        assert!(filter_state(r#"state = "UNRECOGNIZED""#).is_err());
    }

    proptest! {
        #[test]
        fn list_operation_cursor_requires_exact_create_names(suffix in any::<String>()) {
            for name in ["ImportByName", "DiagnosticByName", "IamImportByName"] {
                let wire = json!(format!("{name}{suffix}"));
                prop_assert_eq!(serde_json::from_value::<CursorFamily>(wire).is_ok(), suffix.is_empty());
            }
        }

        #[test]
        fn list_operation_filter_only_accepts_known_states(state in any::<String>()) {
            let expression = format!("state = {}", serde_json::to_string(&state).unwrap());
            prop_assert_eq!(filter_state(&expression).is_ok(), matches!(state.as_str(), "PENDING" | "RUNNING" | "STOPPING" | "SUCCEEDED" | "PARTIAL" | "FAILED" | "CANCELLED" | "UNKNOWN"));
        }

        #[test]
        fn replication_operation_id_only_accepts_the_canonical_resource_segment(
            seed in any::<[u8; 16]>(),
            suffix in any::<String>(),
        ) {
            let id = uuid::Builder::from_random_bytes(seed).into_uuid();
            let canonical = format!("{OPERATION_PREFIX}{id}");
            prop_assert_eq!(operation_id(&canonical), Some(id));
            if !suffix.is_empty() {
                prop_assert_eq!(operation_id(&format!("{canonical}{suffix}")), None);
            }
        }
    }

    #[test]
    fn replication_operation_distinguishes_local_commit_from_site_delivery() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let id = Uuid::new_v4();
        let operation = format!("{OPERATION_PREFIX}{id}");
        assert_eq!(operation_id(&operation), Some(id));
        assert_eq!(operation_id(&format!("{OPERATION_PREFIX}{}", id.simple())), None);
        let mut receipt = OperationReceipt {
            admitted_at: now,
            commit: None,
            conflict_at: None,
            propagation: SitePropagation::Pending,
        };
        let pending = render_operation("source", id, receipt.clone()).unwrap();
        assert_eq!(pending["metadata"]["state"], "PENDING");
        assert_eq!(pending["done"], false);
        assert!(pending.get("response").is_none());
        let mut conflicted = receipt.clone();
        conflicted.conflict_at = Some(now);
        let failure = operation_results("source", id, &conflicted, None).unwrap();
        assert_eq!(failure[0]["state"], "FAILED");
        assert_eq!(failure[0]["error"]["code"], 10);
        let conflicted = render_operation("source", id, conflicted).unwrap();
        assert_eq!(conflicted["done"], true);
        assert_eq!(conflicted["error"]["code"], 10);
        assert!(conflicted.get("response").is_none());
        receipt.commit = Some(ReplicationRuleCommit {
            request: ReplicationRuleRequest {
                id,
                caller_digest: [0; 32],
            },
            rule_id: "rule".to_owned(),
            target_arn: "arn:rustfs:replication::id:destination".to_owned(),
            revision: now,
        });
        let running = render_operation("source", id, receipt.clone()).unwrap();
        assert_eq!(running["name"], format!("operations/{operation}"));
        assert_eq!(running["metadata"]["state"], "RUNNING");
        assert_eq!(running["done"], false);
        assert_eq!(running["metadata"]["resultsAvailable"], false);
        assert!(running.get("response").is_none());
        receipt.propagation = SitePropagation::NotRequired;
        let success = render_operation("source", id, receipt.clone()).unwrap();
        assert_eq!(success["response"]["state"], "SUCCEEDED");
        assert_eq!(success["metadata"]["resultsAvailable"], true);
        assert_eq!(success["response"]["steps"].as_array().unwrap().len(), 1);
        receipt.propagation = SitePropagation::Confirmed {
            outcome: SitePropagationOutcome::Failed,
            completed_at: now,
        };
        let partial = render_operation("source", id, receipt).unwrap();
        assert_eq!(partial["metadata"]["updateTime"], "1970-01-01T00:00:00Z");
        assert_eq!(partial["done"], true);
        assert_eq!(partial["response"]["state"], "PARTIAL");
        assert_eq!(partial["response"]["steps"][1]["reason"], "PEER_UPDATE_FAILED");
        assert!(partial.get("error").is_none());
    }

    #[test]
    #[serial_test::serial]
    fn list_operations_stops_at_scan_budget_and_resumes_without_skipping() {
        use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
        use crate::storage::storage_api::{
            contract::bucket::{BucketOperations as _, MakeBucketOptions},
            ecstore_bucket::metadata_sys::init_bucket_metadata_sys,
        };
        use rustfs_iam::store::{Store as _, UserType, object::IAM_CONFIG_PREFIX, object::ObjectStore};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        use std::sync::{Arc, atomic::Ordering};

        struct RestoreScanBudget(usize);

        impl Drop for RestoreScanBudget {
            fn drop(&mut self) {
                LIST_SCAN_BUDGET_OVERRIDE.store(self.0, Ordering::SeqCst);
            }
        }

        crate::app::gating_test_env::run_large_stack_test("list-operations-scan-budget", || async {
            let _budget_guard = RestoreScanBudget(LIST_SCAN_BUDGET_OVERRIDE.swap(3, Ordering::SeqCst));
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            ObjectStore::new(Arc::clone(&store))
                .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.unwrap();
            let access_key = "scan-budget-reader";
            let secret_key = "scan-budget-fixture-secret";
            iam.create_user(
                access_key,
                &AddOrUpdateUserReq {
                    secret_key: secret_key.to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .unwrap();
            let bucket = "scan-budget-visible";
            let hidden_bucket = "scan-budget-hidden";
            let policy = "scan-budget-policy";
            iam.set_policy(
                policy,
                Policy::parse_config(br#"{
                    "Version":"2012-10-17",
                    "Statement":[{"Effect":"Allow","Action":["s3:GetReplicationConfiguration"],"Resource":"arn:aws:s3:::scan-budget-visible"}]
                }"#).unwrap(),
            )
            .await
            .unwrap();
            iam.policy_db_set(access_key, UserType::Reg, false, policy).await.unwrap();
            init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
            store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
            store.make_bucket(hidden_bucket, &MakeBucketOptions::default()).await.unwrap();

            let slot = ServerContextSlot::new();
            assert!(slot.install(Arc::new(AppContext::with_default_interfaces(
                Arc::clone(&store),
                Arc::clone(&iam),
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ))));
            assert!(
                slot.installed_app_context()
                    .unwrap()
                    .publish_action_credentials(rustfs_credentials::Credentials {
                        access_key: "scan-budget-root".to_owned(),
                        secret_key: "scan-budget-root-secret".to_owned(),
                        status: "on".to_owned(),
                        ..Default::default()
                    })
            );

            let list_caller = |query: &str| {
                TestRequest::new(Method::GET, format!("/rustfs/admin/v5/operations{query}").as_str())
                    .header("host", "manage.test")
                    .extension(slot.clone())
                    .credentials(access_key, secret_key, None)
                    .build()
            };
            let mut auth_req = list_caller("");
            authenticate_settings_request(&mut auth_req).await.unwrap();
            let owner = caller_digest(&auth_req).unwrap();

            let visible_snap = BucketSettingsSnapshot::read(Arc::clone(&store), bucket).await.unwrap();
            let hidden_snap = BucketSettingsSnapshot::read(Arc::clone(&store), hidden_bucket).await.unwrap();
            let hidden_binding = OperationBinding {
                bucket: hidden_bucket.to_owned(),
                bucket_incarnation: hidden_snap.metadata().unwrap().bucket_incarnation_id,
                request_digest: [1; 32],
            };
            let visible_binding = OperationBinding {
                bucket: bucket.to_owned(),
                bucket_incarnation: visible_snap.metadata().unwrap().bucket_incarnation_id,
                request_digest: [2; 32],
            };

            // Seed 5 hidden operations before 1 matching visible operation, followed by 1 more visible operation.
            for index in 1u128..=5 {
                let id = Uuid::from_u128((index << 96) | 0x0000_4000_8000_0000_0000_0000);
                claim_operation(
                    Arc::clone(&store),
                    ReplicationRuleRequest {
                        id,
                        caller_digest: owner,
                    },
                    &hidden_binding,
                    false,
                )
                .await
                .unwrap();
            }
            let match_one = Uuid::from_u128((6u128 << 96) | 0x0000_4000_8000_0000_0000_0000);
            let match_two = Uuid::from_u128((7u128 << 96) | 0x0000_4000_8000_0000_0000_0000);
            for id in [match_one, match_two] {
                claim_operation(
                    Arc::clone(&store),
                    ReplicationRuleRequest {
                        id,
                        caller_digest: owner,
                    },
                    &visible_binding,
                    false,
                )
                .await
                .unwrap();
            }

            let fetch = |query: String| async move {
                let response = ListOperationsV5Handler
                    .call(list_caller(&query), Params::new())
                    .await
                    .unwrap();
                let (status, _, mut body) = response.into_parts();
                assert_eq!(status, StatusCode::OK);
                serde_json::from_slice::<Value>(&body.store_all_limited(8192).await.unwrap()).unwrap()
            };

            // Page 1 scans 3 hidden entries and stops at the budget with an empty page + valid continuation token.
            let page1 = fetch(format!("?target=buckets/{bucket}/replication&pageSize=10")).await;
            assert_eq!(page1["operations"], json!([]));
            let token1 = page1["nextPageToken"]
                .as_str()
                .expect("budget exhaustion must emit a continuation token")
                .to_owned();

            // Page 2 scans the remaining 2 hidden entries + match_one, stopping at budget=3 before match_two.
            let page2 = fetch(format!("?target=buckets/{bucket}/replication&pageSize=10&pageToken={token1}")).await;
            assert_eq!(page2["operations"].as_array().unwrap().len(), 1);
            assert_eq!(page2["operations"][0]["name"], format!("operations/{OPERATION_PREFIX}{match_one}"));
            let token2 = page2["nextPageToken"]
                .as_str()
                .expect("budget exhaustion before match_two must emit a continuation token")
                .to_owned();

            // Page 3 scans match_two and completes with no nextPageToken.
            let page3 = fetch(format!("?target=buckets/{bucket}/replication&pageSize=10&pageToken={token2}")).await;
            assert_eq!(page3["operations"].as_array().unwrap().len(), 1);
            assert_eq!(page3["operations"][0]["name"], format!("operations/{OPERATION_PREFIX}{match_two}"));
            assert!(page3.get("nextPageToken").is_none());
        });
    }
}
