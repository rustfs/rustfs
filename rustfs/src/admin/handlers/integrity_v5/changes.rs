// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Job creation selects a bounded snapshot. Controls consume the revision
//! returned by the same deployment, bucket incarnation and durable job.

mod receipt;

use super::*;
use crate::admin::handlers::admin_v5::{etag_mismatch, read_json_body_with_validated_query, read_limited_json_body, valid_etag};
use crate::admin::handlers::bucket_settings_v5::present_value;
use crate::admin::handlers::operation_claims_v5::credential_digest;
use crate::admin::handlers::upload_v5::{request_id, request_id_reused};
use crate::storage::storage_api::{ECStore, ecstore_error::Error as StorageError, with_config_object_write_lock};
use rustfs_s3_types::{S3Error, s3_error};
use serde::Serialize;

const BODY_LIMIT: usize = 16 * 1024;

pub(in crate::admin::handlers) struct CreateIntegrityJobFromManifestV5Handler;
pub(in crate::admin::handlers) struct CreateIntegrityJobV5Handler;
pub(in crate::admin::handlers) struct PauseIntegrityJobV5Handler;
pub(in crate::admin::handlers) struct ResumeIntegrityJobV5Handler;
pub(in crate::admin::handlers) struct CancelIntegrityJobV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    mode: String,
    #[serde(default)]
    prefix: String,
    #[serde(default, deserialize_with = "present_value")]
    version_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Control {
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Serialize)]
enum Change {
    Create {
        prefix: String,
        version: Option<String>,
    },
    Control {
        id: Uuid,
        etag: String,
        #[serde(skip)]
        action: service::JobControl,
    },
}

impl Create {
    fn change(self) -> S3Result<Change> {
        if self.mode != "AUDIT" || self.prefix.len() > 1024 || self.prefix.contains('\0') || has_bad_path_component(&self.prefix)
        {
            return Err(s3_error!(InvalidArgument));
        }
        if let Some(version) = &self.version_id
            && (self.prefix.is_empty() || self.prefix.ends_with('/') || (version != "null" && job_id(version).is_err()))
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(Change::Create {
            prefix: self.prefix,
            version: self.version_id,
        })
    }
}

fn validate_manifest_key(key: &str) -> S3Result<()> {
    if key.is_empty() || key.len() > 1024 || key.ends_with('/') || key.contains('\0') || has_bad_path_component(key) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(())
}

fn validate_manifest_admission(request: &service::JobRequest) -> S3Result<()> {
    if request.items.is_empty() || request.items.len() > service::MAX_ITEMS {
        return Err(s3_error!(InvalidArgument));
    }
    for item in &request.items {
        validate_manifest_key(&item.key)?;
        if let Some(target) = item.target_key.as_deref() {
            validate_manifest_key(target)?;
        }
    }
    Ok(())
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn create_query(raw: Option<&str>) -> S3Result<Option<Uuid>> {
    let query: CreateQuery = parse_query(raw)?;
    request_id(query.request_id.as_deref())
}

async fn authorize(req: &AdminRequest, bucket: &str) -> S3Result<[u8; 32]> {
    if req.method() != Method::POST {
        return Err(s3_error!(MethodNotAllowed));
    }
    validate_bucket(bucket)?;
    let credential = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::StartBatchJobAction)],
        AdminResourceScope::bucket(bucket),
    )
    .await?;
    Ok(credential_digest(&credential))
}

#[async_trait::async_trait]
impl Operation for CreateIntegrityJobFromManifestV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        let caller = authorize(&req, bucket).await?;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let store = app.object_store();
        let deployment = store.id;
        recovery_identity::check(req.headers(), req.uri().query(), deployment)?;
        let request: service::JobRequest = read_limited_json_body(&mut req, 128 * 1024).await?;
        if authorize(&req, bucket).await? != caller {
            return Err(s3_error!(AccessDenied));
        }
        validate_manifest_admission(&request)?;
        authorize_objects(&req, AdminAction::StartBatchJobAction, bucket, request_object_keys(&request)).await?;
        recovery_identity::require_active(&req, &app)?;
        // The manifest names exact versions. Never substitute a prefix-based audit.
        let job = service::create_job(store, bucket, request).await.map_err(map_error)?;
        let detail = job_detail(deployment, bucket, job.id, &job)?;
        owned_json_response(StatusCode::CREATED, &detail).map(|response| recovery_identity::attach(response, deployment))
    }
}

#[async_trait::async_trait]
impl Operation for CreateIntegrityJobV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        let caller = authorize(&req, bucket).await?;
        let id = create_query(req.uri().query())?;
        let body: Create = read_json_body_with_validated_query(&mut req, BODY_LIMIT).await?;
        mutate(req, bucket.to_owned(), caller, id, body.change()?).await
    }
}

#[async_trait::async_trait]
impl Operation for PauseIntegrityJobV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        control(req, params, service::JobControl::Pause).await
    }
}

#[async_trait::async_trait]
impl Operation for ResumeIntegrityJobV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        control(req, params, service::JobControl::Resume).await
    }
}

#[async_trait::async_trait]
impl Operation for CancelIntegrityJobV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        control(req, params, service::JobControl::Cancel).await
    }
}

async fn control(mut req: AdminRequest, params: Params<'_, '_>, action: service::JobControl) -> S3Result<AdminResponse> {
    let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
    let caller = authorize(&req, bucket).await?;
    let id = job_id(params.get("job").ok_or_else(|| s3_error!(InvalidArgument))?)?;
    let body: Control = read_limited_json_body(&mut req, BODY_LIMIT).await?;
    if !valid_etag(&body.etag) {
        return Err(s3_error!(InvalidArgument));
    }
    let request = request_id(body.request_id.as_deref())?;
    let change = Change::Control {
        id,
        etag: body.etag,
        action,
    };
    mutate(req, bucket.to_owned(), caller, request, change).await
}

async fn mutate(
    req: AdminRequest,
    bucket: String,
    caller: [u8; 32],
    request: Option<Uuid>,
    change: Change,
) -> S3Result<AdminResponse> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    recovery_identity::require_active(&req, &app)?;
    let store = app.object_store();
    recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
    let Some(request) = request else {
        return change.apply(&req, &app, &bucket, None).await;
    };
    let path = change.path(store.id, &caller, request)?;
    with_config_object_write_lock(store, format!("{path}:attempt"), move |guard| async move {
        if authorize(&req, &bucket).await? != caller {
            return Err(s3_error!(AccessDenied));
        }
        recovery_identity::require_active(&req, &app)?;
        let claim = receipt::Claim::lookup(&app.object_store(), &path, &change, &bucket, &guard).await?;
        change.apply(&req, &app, &bucket, Some(claim)).await
    })
    .await
    .map_err(|_| unavailable())?
}

enum Pending {
    Create(service::AuditPlan),
    Control(service::Job, service::JobControl),
}

impl Change {
    async fn prepare(&self, req: &AdminRequest, store: &Arc<ECStore>, bucket: &str, id: Uuid) -> S3Result<Pending> {
        match self {
            Self::Create { prefix, version } => {
                if !prefix.is_empty() {
                    authorize_objects(req, AdminAction::StartBatchJobAction, bucket, [prefix.as_str()]).await?;
                }
                let plan = service::plan_audit(store.clone(), bucket, prefix, version.as_deref(), id)
                    .await
                    .map_err(map_error)?;
                authorize_objects(
                    req,
                    AdminAction::StartBatchJobAction,
                    bucket,
                    request_object_keys(&plan.snapshot().request),
                )
                .await?;
                Ok(Pending::Create(plan))
            }
            Self::Control { etag, action, .. } => {
                let job = service::get_job(store.clone(), bucket, id).await.map_err(map_error)?;
                authorize_objects(req, AdminAction::StartBatchJobAction, bucket, request_object_keys(&job.request)).await?;
                if job_etag(store.id, &job)? != *etag {
                    return Err(etag_mismatch());
                }
                // Reject legacy paths before reserving a request ID for a resume that cannot run.
                if matches!(action, service::JobControl::Resume) {
                    validate_manifest_admission(&job.request)?;
                }
                Ok(Pending::Control(job, *action))
            }
        }
    }

    async fn apply(
        &self,
        req: &AdminRequest,
        app: &Arc<AppContext>,
        bucket: &str,
        mut claim: Option<receipt::Claim<'_>>,
    ) -> S3Result<AdminResponse> {
        let store = app.object_store();
        let id = match self {
            Self::Create { .. } => claim.as_ref().map_or_else(Uuid::new_v4, receipt::Claim::id),
            Self::Control { id, .. } => *id,
        };
        if let Some(retry) = &claim
            && let Some(job) = retry.replay(&store, bucket).await?
        {
            authorize_objects(req, AdminAction::StartBatchJobAction, bucket, request_object_keys(&job.request)).await?;
            return respond(req, app, bucket, id, &job);
        }
        let pending = self.prepare(req, &store, bucket, id).await?;
        if let Some(retry) = &mut claim {
            retry.admit(&store, &pending).await?;
        }
        recovery_identity::require_active(req, app)?;
        let job = match pending {
            Pending::Create(plan) => plan.publish(&store).await.map_err(map_error)?,
            Pending::Control(job, action) => service::control_if_current(store.clone(), &job, action)
                .await
                .map_err(|error| match error {
                    service::IntegrityError::Conflict | service::IntegrityError::Storage(StorageError::PreconditionFailed) => {
                        etag_mismatch()
                    }
                    other => map_error(other),
                })?,
        };
        if let Some(retry) = claim {
            retry.finish(&store).await?;
        }
        respond(req, app, bucket, id, &job)
    }
}

fn respond(req: &AdminRequest, app: &Arc<AppContext>, bucket: &str, id: Uuid, job: &service::Job) -> S3Result<AdminResponse> {
    recovery_identity::require_active(req, app)?;
    let deployment = app.object_store().id;
    let view = job_view(deployment, bucket, id, job)?;
    owned_json_response(StatusCode::OK, &view).map(|response| recovery_identity::attach(response, deployment))
}

#[cfg(test)]
mod tests;
