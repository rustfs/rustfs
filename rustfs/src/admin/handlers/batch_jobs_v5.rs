// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Owner-scoped batch jobs backed by a persisted replication reset.
//! Each job names one bucket incarnation, configured target and worker run.

mod journal;
mod reads;

use super::admin_v5::{
    deployment_methods, etag_mismatch, read_json_body_with_validated_query, read_limited_json_body, valid_etag,
};
use super::bucket_settings_v5::{authenticate_settings_request, iam_access, present_value};
use super::groups_v5::batch::owner;
use super::pagination_v5::parse_query;
use super::s3_extension;
use super::upload_v5::{canonical_id, request_id, request_id_reused};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{current_object_store_handle, current_replication_pool_handle};
use crate::admin::storage_api::bucket::{
    is_reserved_or_invalid_bucket, metadata_sys, replication, utils::check_valid_bucket_name_strict,
};
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::storage::storage_api::lock_bucket_targets_metadata;
use hyper::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

use journal::{Job, Scope};
pub(super) use reads::{GetBatchJobStatusV5Handler, GetBatchJobV5Handler, ListBatchJobsV5Handler};

pub(super) struct CreateBatchJobV5Handler;
pub(super) struct CancelBatchJobV5Handler;

const BODY_LIMIT: usize = 16 * 1024;

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn conflict() -> S3Error {
    let mut error = s3_error!(OperationAborted, "another batch job is active for this target");
    error.set_status_code(StatusCode::CONFLICT);
    error
}

fn job_id(params: Params<'_, '_>) -> S3Result<Uuid> {
    params.get("job").and_then(canonical_id).ok_or_else(invalid)
}

async fn authenticate(req: &mut AdminRequest) -> S3Result<Arc<ECStore>> {
    if req.credentials().is_none() {
        return Err(s3_error!(AccessDenied));
    }
    authenticate_settings_request(req).await
}

async fn authorize(req: &mut AdminRequest, action: AdminAction, method: &'static str) -> S3Result<Scope> {
    let store = authenticate(req).await?;
    iam_access(req, "", vec![Action::AdminAction(action)]).await?;
    job_scope(req, store, method).await
}

async fn job_scope(req: &AdminRequest, store: Arc<ECStore>, method: &'static str) -> S3Result<Scope> {
    if !current_object_store_handle().is_some_and(|current| Arc::ptr_eq(&current, &store))
        || !deployment_methods(req, &store).await.contains(&method)
    {
        return Err(unavailable());
    }
    Ok(Scope {
        store,
        caller: owner(req).await?,
    })
}

async fn authorize_reset(req: &mut AdminRequest, scope: &Scope, bucket: &str) -> S3Result<()> {
    s3_extension::authorize(req, Some(bucket), Action::S3Action(S3Action::ResetBucketReplicationStateAction)).await?;
    if owner(req).await? != scope.caller {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    #[serde(default)]
    validate_only: bool,
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    kind: String,
    specification: Specification,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Specification {
    bucket: String,
    target_arn: String,
}

impl Specification {
    fn validate(&self) -> S3Result<()> {
        check_valid_bucket_name_strict(&self.bucket).map_err(|_| invalid())?;
        if is_reserved_or_invalid_bucket(&self.bucket, false)
            || !self.target_arn.starts_with("arn:")
            || self.target_arn.len() > 1024
            || self.target_arn.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(invalid());
        }
        Ok(())
    }

    async fn incarnation(&self, store: &Arc<ECStore>) -> S3Result<Uuid> {
        let snapshot = metadata_sys::BucketSettingsSnapshot::read(store.clone(), &self.bucket)
            .await
            .map_err(|_| unavailable())?;
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        if row.engine_config().is_some() {
            return Err(s3_error!(AccessDenied));
        }
        if row.bucket_incarnation_id.is_nil() {
            return Err(unavailable());
        }
        Ok(row.bucket_incarnation_id)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Cancel {
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

impl Job {
    fn reset_id(&self) -> String {
        format!("batch-{}", self.run)
    }

    fn options(&self) -> replication::ResyncOpts {
        let spec = &self.specification;
        replication::resync_opts(&spec.bucket, spec.target_arn.clone(), &self.reset_id(), Some(self.cutoff))
    }

    async fn start(&self, validate_only: bool) -> S3Result<()> {
        let spec = &self.specification;
        s3_extension::batch_resync(
            &spec.bucket,
            &spec.target_arn,
            self.reset_id(),
            self.cutoff,
            self.incarnation,
            validate_only,
        )
        .await
        .map_err(|e| match e.code() {
            S3ErrorCode::OperationAborted => conflict(),
            S3ErrorCode::InvalidArgument | S3ErrorCode::InvalidRequest | S3ErrorCode::ReplicationConfigurationNotFoundError => {
                invalid()
            }
            S3ErrorCode::AccessDenied => s3_error!(AccessDenied),
            _ => unavailable(),
        })
    }

    async fn stop(&self) -> S3Result<()> {
        let bucket = &self.specification.bucket;
        let started = self.started.ok_or_else(unavailable)?;
        let pool = current_replication_pool_handle().ok_or_else(unavailable)?;
        let _targets = lock_bucket_targets_metadata(bucket).await;
        let _guard = metadata_sys::acquire_bucket_metadata_transaction_lock_for_incarnation(bucket, self.incarnation)
            .await
            .map_err(|error| match error {
                StorageError::BucketNotFound(_) => etag_mismatch(),
                _ => unavailable(),
            })?;
        if !pool
            .cancel_bucket_resync_run(self.options(), started)
            .await
            .map_err(|_| unavailable())?
        {
            return Err(etag_mismatch());
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Operation for CreateBatchJobV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate(&mut req).await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let input: Create = read_json_body_with_validated_query(&mut req, BODY_LIMIT).await?;
        if input.kind != "REPLICATE" {
            return Err(invalid());
        }
        let spec = input.specification;
        spec.validate()?;
        iam_access(&req, &spec.bucket, vec![Action::AdminAction(AdminAction::StartBatchJobAction)]).await?;
        let scope = job_scope(&req, store, "CreateBatchJob").await?;
        authorize_reset(&mut req, &scope, &spec.bucket).await?;
        let incarnation = spec.incarnation(&scope.store).await?;
        let proposed = Job::new(&scope, id, incarnation, spec);
        if query.validate_only {
            proposed.start(true).await?;
            return owned_json_response(StatusCode::OK, &proposed.view("VALIDATED")?);
        }
        // Complete admission and persist the receipt even if the HTTP request is dropped.
        let store = scope.store.clone();
        let job = tokio::spawn(async move { scope.submit(proposed).await })
            .await
            .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &job.summary(&store).await?)
    }
}

#[async_trait::async_trait]
impl Operation for CancelBatchJobV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let scope = authorize(&mut req, AdminAction::CancelBatchJobAction, "CancelBatchJob").await?;
        let id = job_id(params)?;
        let input: Cancel = read_limited_json_body(&mut req, BODY_LIMIT).await?;
        if !valid_etag(&input.etag) {
            return Err(invalid());
        }
        let request = request_id(input.request_id.as_deref())?;
        let job = scope.lookup(id).await?;
        authorize_reset(&mut req, &scope, &job.specification.bucket).await?;
        if job.etag()? != input.etag {
            return Err(etag_mismatch());
        }
        tokio::spawn(async move { scope.cancel(&job, request).await })
            .await
            .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &json!({"accepted": true}))
    }
}

#[cfg(test)]
mod tests;
