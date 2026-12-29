// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Hourly expiration has its own revision and sidecar. A configuration write
//! must not replace the bucket's standard S3 lifecycle document.

mod receipt;
mod rules;
#[cfg(test)]
mod tests;

use super::admin_v5::{etag_mismatch, read_json_body_with_validated_query};
use super::bucket_settings_v5::{authenticate_settings_request, iam_access};
use super::hourly_lifecycle::require_hourly_lifecycle_support;
use super::operation_claims_v5::caller_digest;
use super::pagination_v5::parse_query;
use super::upload_v5::request_id;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::{
    metadata_sys::{
        BucketSettingsSnapshot, HourlyLifecycleConfiguration, HourlyLifecycleUpdate, MAX_HOURLY_LIFECYCLE_CONFIG_BYTES,
    },
    utils::check_valid_bucket_name_strict,
};
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::publish_hourly_lifecycle_update;
use crate::error::ApiError;
use crate::storage::authorization::{authorize_bucket_setting_read, authorize_bucket_setting_write};
use crate::storage::storage_api::{
    ECStore, ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, with_config_object_write_lock,
};
use http::StatusCode;
use matchit::Params;
use rules::Resource;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

pub(super) struct GetHourlyLifecycleV5Handler;
pub(super) struct UpdateHourlyLifecycleV5Handler;

const READ: S3Action = S3Action::GetBucketLifecycleAction;
const WRITE: S3Action = S3Action::PutBucketLifecycleAction;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    update_mask: String,
    request_id: Option<String>,
}

struct Change {
    bucket: String,
    etag: String,
    update: HourlyLifecycleUpdate,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn name(bucket: &str) -> String {
    format!("buckets/{bucket}/hourlyLifecycle")
}

fn etag(revision: Uuid) -> String {
    format!("\"{revision}\"")
}

fn parameter(req: &AdminRequest, params: Params<'_, '_>) -> S3Result<String> {
    if req.credentials().is_none() {
        return Err(s3_error!(AccessDenied));
    }
    let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
    check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
    Ok(bucket.to_owned())
}

fn update_query(query: Option<&str>) -> S3Result<Option<Uuid>> {
    let query: Query = parse_query(query)?;
    if query.update_mask != "rules" {
        return Err(s3_error!(InvalidArgument));
    }
    request_id(query.request_id.as_deref())
}

fn resource(bucket: &str, config: HourlyLifecycleConfiguration) -> S3Result<AdminResponse> {
    owned_json_response(StatusCode::OK, &Resource::from_config(bucket, config))
}

async fn authorized_snapshot(
    req: &mut AdminRequest,
    store: &Arc<ECStore>,
    bucket: &str,
    action: S3Action,
) -> S3Result<BucketSettingsSnapshot> {
    crate::admin::runtime_sources::license_check(req.envelope()).map_err(|error| {
        if error.kind() == std::io::ErrorKind::PermissionDenied {
            s3_error!(AccessDenied)
        } else {
            unavailable()
        }
    })?;
    let Ok(snapshot) = BucketSettingsSnapshot::read(store.clone(), bucket).await else {
        iam_access(req, bucket, vec![Action::S3Action(action)]).await?;
        return Err(unavailable());
    };
    match action {
        READ => authorize_bucket_setting_read(req.envelope_mut(), bucket, READ, &snapshot).await?,
        WRITE => authorize_bucket_setting_write(req.envelope_mut(), bucket, WRITE, &snapshot).await?,
        _ => return Err(s3_error!(AccessDenied)),
    }
    Ok(snapshot)
}

async fn read_current(store: &Arc<ECStore>, bucket: &str, incarnation: Uuid) -> S3Result<HourlyLifecycleConfiguration> {
    let metadata = store.instance_bucket_metadata_sys().await.map_err(|_| unavailable())?;
    metadata
        .read_hourly_lifecycle_config(bucket, incarnation)
        .await
        .map_err(|error| match error {
            StorageError::PreconditionFailed => etag_mismatch(),
            _ => ApiError::from(error).into(),
        })
}

#[async_trait::async_trait]
impl Operation for GetHourlyLifecycleV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = parameter(&req, params)?;
        if !req.body_is_known_empty() || req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidRequest));
        }
        let store = authenticate_settings_request(&mut req).await?;
        let snapshot = authorized_snapshot(&mut req, &store, &bucket, READ).await?;
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        resource(&bucket, read_current(&store, &bucket, row.bucket_incarnation_id).await?)
    }
}

#[async_trait::async_trait]
impl Operation for UpdateHourlyLifecycleV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = parameter(&req, params)?;
        let store = authenticate_settings_request(&mut req).await?;
        let id = update_query(req.uri().query())?;
        let body: Resource = read_json_body_with_validated_query(&mut req, MAX_HOURLY_LIFECYCLE_CONFIG_BYTES).await?;
        let change = Change::new(bucket, body)?;
        let Some(id) = id else { return change.commit(&mut req, &store, None).await };
        let caller = caller_digest(&req)?;
        if store.id.is_nil() {
            return Err(unavailable());
        }
        let path = format!("admin-v5/operations/hourly/{}/{}/{id}.json", store.id, faster_hex::hex_string(&caller));
        with_config_object_write_lock(store.clone(), format!("{path}:attempt"), move |lock| async move {
            let current = authenticate_settings_request(&mut req).await?;
            if !Arc::ptr_eq(&store, &current) || caller_digest(&req)? != caller {
                return Err(s3_error!(AccessDenied));
            }
            change.commit(&mut req, &store, Some((&path, &lock))).await
        })
        .await
        .map_err(|_| unavailable())?
    }
}

impl Change {
    fn new(bucket: String, body: Resource) -> S3Result<Self> {
        if body.name != name(&bucket)
            || !body
                .etag
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
                .is_some_and(|value| !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic() && b != b'"'))
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(Self {
            bucket,
            etag: body.etag.clone(),
            update: body.into_update()?,
        })
    }

    async fn commit(
        self,
        req: &mut AdminRequest,
        store: &Arc<ECStore>,
        attempt: Option<(&str, &WriteCommitGuard)>,
    ) -> S3Result<AdminResponse> {
        let snapshot = authorized_snapshot(req, store, &self.bucket, WRITE).await?;
        let incarnation = snapshot
            .metadata()
            .ok_or_else(|| s3_error!(NoSuchBucket))?
            .bucket_incarnation_id;
        let mut claim = if let Some((path, lock)) = attempt {
            let binding = receipt::binding(path, incarnation, &self)?;
            let claim = receipt::Claim::open(store, path, lock, binding).await?;
            if let Some(revision) = claim.confirmed() {
                // The hashed request already contains every returned rule. A
                // write-only caller must not see a subsequent writer's policy.
                return resource(
                    &self.bucket,
                    HourlyLifecycleConfiguration {
                        version: self.update.version,
                        revision,
                        rules: self.update.rules,
                    },
                );
            }
            Some(claim)
        } else {
            None
        };

        let generation = store.topology_generation();
        let current = read_current(store, &self.bucket, incarnation).await?;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let config = if claim.as_ref().is_some_and(|claim| claim.committed(current.revision)) {
            // The sidecar was committed before its receipt could be finalized.
            if current.rules != self.update.rules {
                return Err(unavailable());
            }
            current
        } else {
            if etag(current.revision) != self.etag {
                return Err(etag_mismatch());
            }
            let server = req.envelope().server_context().ok_or_else(unavailable)?;
            require_hourly_lifecycle_support(&app, store, server).await?;
            let admission = match &mut claim {
                Some(claim) => Some(claim.admit(store).await?),
                None => None,
            };
            snapshot
                .replace_hourly_lifecycle_with_receipt(current.revision, generation, self.update, admission)
                .await
                .map_err(|error| match error {
                    StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => etag_mismatch(),
                    _ => ApiError::from(error).into(),
                })?
        };
        publish_hourly_lifecycle_update(self.bucket.clone(), store.clone(), app, req.request_context().cloned(), &config).await;
        if let Some(claim) = claim {
            claim.finish(store).await?;
        }
        resource(&self.bucket, config)
    }
}
