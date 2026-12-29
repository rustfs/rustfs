// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Integrity admission, bounded inventory and durable job checkpoints.

mod changes;

pub(super) use changes::{
    CancelIntegrityJobV5Handler, CreateIntegrityJobFromManifestV5Handler, CreateIntegrityJobV5Handler,
    PauseIntegrityJobV5Handler, ResumeIntegrityJobV5Handler,
};

use super::integrity::map_error;
use super::pagination_v5::parse_query;
use super::recovery_identity;
use crate::admin::auth::{
    AdminRequestOrigin, AdminResourceScope, action_credentials_from_envelope, authenticate_envelope_credentials_with_context,
    authorize_admin_envelope_with_context_and_scope, validate_admin_request_with_bucket_object,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, utils::check_valid_bucket_name_strict};
use crate::admin::storage_api::integrity as service;
use crate::admin::utils::owned_json_response;
use crate::storage::storage_api::ecstore_bucket::utils::has_bad_path_component;
use http::{Method, StatusCode};
use jiff::Timestamp;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub(super) struct GetIntegrityReadinessV5Handler;
pub(super) struct GetBucketIntegrityInventoryV5Handler;
pub(super) struct GetIntegrityJobV5Handler;

fn validate_bucket(bucket: &str) -> S3Result<()> {
    check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
    if BucketMetadata::is_canonical_vector_storage_bucket_id(bucket) {
        return Err(s3_error!(NoSuchBucket));
    }
    Ok(())
}

fn request_object_keys(request: &service::JobRequest) -> impl Iterator<Item = &str> {
    request
        .items
        .iter()
        .flat_map(|item| std::iter::once(item.key.as_str()).chain(item.target_key.as_deref()))
}

async fn authorize_objects<'a>(
    req: &AdminRequest,
    action: AdminAction,
    bucket: &str,
    keys: impl IntoIterator<Item = &'a str>,
) -> S3Result<()> {
    let mut keys = keys.into_iter().peekable();
    if keys.peek().is_none() {
        return Ok(());
    }
    let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
    let (cred, owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
    let owner = owner && cred.session_token.is_empty() && !cred.is_service_account();
    // Inventory already checked the requested prefix. For jobs the initial grant
    // names only the bucket, so a bounded session must also allow each selected key.
    let deny_only =
        action == AdminAction::InspectDataAction || !rustfs_iam::sys::claims_have_policy_boundary(cred.claims_or_empty());
    let actions = vec![Action::AdminAction(action)];
    rustfs_iam::sys::with_scoped_root_credentials(action_credentials_from_envelope(req.envelope()), async {
        for key in keys {
            validate_admin_request_with_bucket_object(
                req.headers(),
                &cred,
                owner,
                deny_only,
                actions.clone(),
                AdminRequestOrigin::with_server_context(req.envelope()),
                AdminResourceScope::bucket_object(bucket, key),
            )
            .await?;
        }
        Ok::<(), rustfs_s3_types::S3Error>(())
    })
    .await
}

async fn authorize_read(req: &AdminRequest, action: AdminAction, target: Option<(&str, &str)>) -> S3Result<Arc<AppContext>> {
    if req.method() != Method::GET {
        return Err(s3_error!(MethodNotAllowed));
    }
    if !req.body_is_known_empty()
        || (action != AdminAction::InspectDataAction && !matches!(req.uri().query(), None | Some("view=DETAIL")))
    {
        return Err(s3_error!(InvalidArgument));
    }
    let scope = if let Some((bucket, object)) = target {
        validate_bucket(bucket)?;
        AdminResourceScope::bucket_object(bucket, object)
    } else {
        AdminResourceScope::bucket_object("", "")
    };
    authorize_admin_envelope_with_context_and_scope(req.envelope(), vec![Action::AdminAction(action)], scope).await?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    recovery_identity::require_active(req, &app)?;
    Ok(app)
}

fn readiness(status: &service::Readiness) -> Value {
    let mut blockers = Vec::new();
    for (satisfied, field, reason) in [
        (status.local_reader_supported, "localReaderSupported", "UNSUPPORTED_READER"),
        (status.write_requested, "writeRequested", "WRITE_DISABLED"),
        (status.fleet_operator_attested, "fleetOperatorAttested", "ATTESTATION_REQUIRED"),
    ] {
        if !satisfied {
            blockers.push(json!({"field":field,"reason":reason}));
        }
    }
    if !status.fleet_capability_verified {
        for requirement in status.unverified_requirements {
            blockers.push(json!({"field":"fleetCapabilityVerified","reason":requirement.to_ascii_uppercase()}));
        }
    }
    json!({"name":"integrityReadiness","ready":status.new_writes_enabled_here && blockers.is_empty(),"blockers":blockers})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct InventoryQuery {
    #[serde(default)]
    prefix: String,
    view: Option<String>,
    key_marker: Option<String>,
    version_marker: Option<String>,
    limit: Option<i32>,
}

fn inventory_query(query: Option<&str>) -> S3Result<InventoryQuery> {
    let page: InventoryQuery = parse_query(query)?;
    if page.prefix.len() > 1024
        || page.prefix.contains('\0')
        || has_bad_path_component(&page.prefix)
        || !matches!(page.view.as_deref(), None | Some("DETAIL"))
        || (page.view.is_none() && (page.key_marker.is_some() || page.version_marker.is_some() || page.limit.is_some()))
        || (page.version_marker.is_some() && page.key_marker.is_none())
        || page.limit.is_some_and(|limit| !(1..=100).contains(&limit))
    {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(page)
}

fn inventory(bucket: &str, prefix: &str, truncated: bool, items: impl IntoIterator<Item = service::Protection>) -> Value {
    use service::Protection;
    let scope = match (prefix.is_empty(), truncated) {
        (true, false) => "BUCKET",
        (true, true) => "BUCKET_FIRST_100_VERSIONS",
        (false, false) => "PREFIX",
        (false, true) => "PREFIX_FIRST_100_VERSIONS",
    };
    let mut view = json!({
        "name":format!("buckets/{bucket}/integrityInventory"),
        "sampleTime":Timestamp::now(),
        "scope":scope,
    });
    // Count payloads without a usable independent commitment. A failed metadata
    // observation cannot be treated as either a protected or a missing version.
    let mut missing = 0;
    for protection in items {
        match protection {
            Protection::Legacy | Protection::InvalidDeclaration => missing += 1,
            Protection::IndependentCommitment | Protection::NoPayload => {}
            Protection::Unknown => return view,
        }
    }
    view["missingCount"] = json!(missing.to_string());
    view
}

fn job_id(raw: &str) -> S3Result<Uuid> {
    Uuid::parse_str(raw)
        .ok()
        .filter(|id| !id.is_nil() && id.to_string() == raw)
        .ok_or_else(|| s3_error!(InvalidArgument))
}

fn public_bucket_incarnation(deployment: Uuid, bucket: &str, generation: Uuid) -> Uuid {
    let name = format!("rustfs.admin.v5.integrityBucket/{bucket}/{generation}");
    Uuid::new_v5(&deployment, name.as_bytes())
}

fn inventory_detail(deployment: Uuid, bucket: &str, mut page: service::InventoryPage) -> service::InventoryPage {
    page.bucket_incarnation = public_bucket_incarnation(deployment, bucket, page.bucket_incarnation);
    page
}

fn job_etag(deployment: Uuid, job: &service::Job) -> S3Result<String> {
    let revision = serde_json::to_vec(&(
        "rustfs.admin.v5.integrityJob",
        deployment,
        &job.bucket,
        job.bucket_incarnation,
        job.id,
        job.revision,
    ))
    .map_err(|_| s3_error!(InternalError))?;
    let digest = faster_hex::hex_string(&Sha256::digest(revision));
    Ok(format!("\"{digest}\""))
}

#[derive(Serialize)]
struct IntegrityItemResultDetail<'a> {
    state: service::ItemState,
    expected_sha256: Option<&'a str>,
    evidence_source: Option<&'a str>,
    source_size: Option<u64>,
    target_version_id: Option<Uuid>,
}

#[derive(Serialize)]
struct IntegrityJobDetail<'a> {
    format_version: u32,
    id: Uuid,
    bucket: &'a str,
    bucket_incarnation: Uuid,
    request: &'a service::JobRequest,
    state: service::JobState,
    revision: u64,
    results: Vec<IntegrityItemResultDetail<'a>>,
    etag: String,
}

fn job_detail(deployment: Uuid, bucket: &str, id: Uuid, job: &service::Job) -> S3Result<Value> {
    if job.bucket != bucket || job.id != id {
        return Err(s3_error!(NoSuchKey));
    }
    let detail = IntegrityJobDetail {
        format_version: job.format_version,
        id: job.id,
        bucket: &job.bucket,
        bucket_incarnation: public_bucket_incarnation(deployment, &job.bucket, job.bucket_incarnation),
        request: &job.request,
        state: job.state,
        revision: job.revision,
        results: job
            .results
            .iter()
            .map(|item| IntegrityItemResultDetail {
                state: item.state,
                expected_sha256: item.expected_sha256.as_deref(),
                evidence_source: item.evidence_source.as_deref(),
                source_size: item.source_size,
                target_version_id: item.target_version_id,
            })
            .collect(),
        etag: job_etag(deployment, job)?,
    };
    serde_json::to_value(detail).map_err(|_| s3_error!(InternalError))
}

fn job_view(deployment: Uuid, bucket: &str, id: Uuid, job: &service::Job) -> S3Result<Value> {
    use service::{ItemState, JobMode, JobState};
    if job.bucket != bucket || job.id != id {
        return Err(s3_error!(NoSuchKey));
    }
    let mode = match job.request.mode {
        JobMode::Audit => "AUDIT",
        JobMode::Migrate => "MIGRATE",
    };
    let state = match job.state {
        JobState::Paused => "PAUSED",
        JobState::Running => "RUNNING",
        JobState::PauseRequested => "PAUSE_REQUESTED",
        JobState::CancelRequested => "CANCEL_REQUESTED",
        JobState::Cancelled => "CANCELLED",
        JobState::Complete => "COMPLETED",
        JobState::Failed => "FAILED",
    };
    let mut completed = 0;
    let mut unverified = false;
    for item in &job.results {
        // The runner retries these three states on resume.
        match item.state {
            ItemState::Pending | ItemState::Prepared | ItemState::Unavailable => continue,
            ItemState::Verified | ItemState::Migrated => {}
            ItemState::Unsupported | ItemState::Mismatch | ItemState::Stale | ItemState::Conflict => unverified = true,
        }
        completed += 1;
    }
    let mut progress = json!({"state":state,"completed":completed.to_string(),"total":job.results.len().to_string()});
    if job.state == JobState::Failed || job.last_error.is_some() {
        progress["lastError"] = json!({"field":"job","reason":"INTEGRITY_JOB_FAILED"});
    } else if unverified {
        progress["lastError"] = json!({"field":"results","reason":"INTEGRITY_ITEM_NOT_VERIFIED"});
    }
    Ok(json!({
        "name":format!("buckets/{bucket}/integrityJobs/{id}"),
        "mode":mode,
        "progress":progress,
        "etag":job_etag(deployment, job)?,
    }))
}

#[async_trait::async_trait]
impl Operation for GetIntegrityReadinessV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize_read(&req, AdminAction::ServerInfoAdminAction, None).await?;
        if req.uri().query() == Some("view=DETAIL") {
            return owned_json_response(StatusCode::OK, &service::readiness());
        }
        owned_json_response(StatusCode::OK, &readiness(&service::readiness()))
    }
}

#[async_trait::async_trait]
impl Operation for GetBucketIntegrityInventoryV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidArgument))?;
        let query = inventory_query(req.uri().query());
        let target = (bucket, query.as_ref().map_or("", |page| page.prefix.as_str()));
        let app = authorize_read(&req, AdminAction::InspectDataAction, Some(target)).await?;
        let InventoryQuery {
            prefix,
            view,
            key_marker,
            version_marker,
            limit,
        } = query?;
        let store = app.object_store();
        let deployment = store.id;
        let page = service::inventory(store, bucket, &prefix, key_marker, version_marker, limit.unwrap_or(100))
            .await
            .map_err(map_error)?;
        // A permitted prefix may still contain objects covered by a more specific deny.
        let keys: Vec<&str> = page.items.iter().map(|item| item.key.as_str()).collect();
        authorize_objects(&req, AdminAction::InspectDataAction, bucket, keys).await?;
        recovery_identity::require_active(&req, &app)?;
        if view.is_some() {
            return owned_json_response(StatusCode::OK, &inventory_detail(deployment, bucket, page));
        }
        let view = inventory(bucket, &prefix, page.is_truncated, page.items.iter().map(|item| item.protection));
        owned_json_response(StatusCode::OK, &view)
    }
}

#[async_trait::async_trait]
impl Operation for GetIntegrityJobV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidArgument))?;
        let app = authorize_read(&req, AdminAction::DescribeBatchJobAction, Some((bucket, ""))).await?;
        let id = job_id(params.get("job").ok_or_else(|| s3_error!(InvalidArgument))?)?;
        let store = app.object_store();
        let deployment = store.id;
        recovery_identity::check(req.headers(), req.uri().query(), deployment)?;
        let job = service::get_job(store, bucket, id).await.map_err(map_error)?;
        authorize_objects(&req, AdminAction::DescribeBatchJobAction, bucket, request_object_keys(&job.request)).await?;
        recovery_identity::require_active(&req, &app)?;
        let view = if req.uri().query() == Some("view=DETAIL") {
            job_detail(deployment, bucket, id, &job)?
        } else {
            job_view(deployment, bucket, id, &job)?
        };
        owned_json_response(StatusCode::OK, &view).map(|response| recovery_identity::attach(response, deployment))
    }
}

#[cfg(test)]
mod tests;
