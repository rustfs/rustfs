// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Creation settings are installed with the bucket generation before publication.
//! An unconfirmed peer reload can be retried without reapplying any configuration.

mod receipt;
#[cfg(test)]
mod tests;

use super::admin_v5::{deployment_methods, etag_mismatch, read_json_body, valid_etag};
use super::bucket_settings_v5::{
    DefaultRetentionRequest, authenticate_settings_request, iam_access, named_fields, present_value,
};
use super::operation_claims_v5::caller_digest;
use super::quota::positive_quota_limit;
use super::upload_v5::{canonical_id, request_id_reused};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{app_context_from_envelope, current_notification_system_for_context};
use crate::admin::storage_api::bucket::{
    metadata_sys::BucketSettingsSnapshot,
    quota::{BucketQuota, QUOTA_RESERVATION_PROTOCOL_V1, QUOTA_RESERVATION_PROTOCOL_V2},
    utils::check_valid_bucket_name_strict,
};
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::validate_object_lock_configuration_input;
use crate::site_replication::{site_replication_enabled, with_site_replication_bucket_mutation_lock};
use crate::storage::storage_api::managed::BUCKET_VECTOR_STORAGE_PREFIX;
use crate::storage::storage_api::{
    ECStore, ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, with_config_object_write_lock,
};
use http::StatusCode;
use matchit::Params;
use receipt::{Key, Receipt, State};
use rustfs_gateway_types::persistence::PersistedObjectLockConfiguration;
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use uuid::Uuid;

pub(super) struct ProvisionBucketV5Handler;
pub(super) struct ResumeBucketProvisioningV5Handler;

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InitialQuota {
    limit_bytes: String,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    reservation_protocol: Option<u32>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Plan {
    bucket: String,
    versioning: bool,
    object_lock: bool,
    #[serde(default, deserialize_with = "optional_object", skip_serializing_if = "Option::is_none")]
    retention: Option<DefaultRetentionRequest>,
    #[serde(default, deserialize_with = "optional_object", skip_serializing_if = "Option::is_none")]
    quota: Option<InitialQuota>,
    request_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Resume {
    etag: String,
    request_id: String,
}

fn optional_object<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(decoder: D) -> Result<Option<T>, D::Error> {
    named_fields(decoder).map(Some)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn not_found() -> S3Error {
    s3_error!(NoSuchKey, "operation not found")
}

fn id(raw: &str) -> S3Result<Uuid> {
    canonical_id(raw).ok_or_else(|| s3_error!(InvalidArgument, "expected a canonical UUIDv4"))
}

impl Plan {
    fn settings(&self) -> S3Result<(Option<PersistedObjectLockConfiguration>, Option<BucketQuota>)> {
        check_valid_bucket_name_strict(&self.bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if self.bucket.starts_with(BUCKET_VECTOR_STORAGE_PREFIX) {
            return Err(s3_error!(InvalidBucketName));
        }
        if (self.object_lock && !self.versioning) || (self.retention.is_some() && !self.object_lock) {
            return Err(s3_error!(
                InvalidArgument,
                "retention requires Object Lock and Object Lock requires versioning"
            ));
        }
        let lock = self.object_lock.then(|| PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: self.retention.clone().map(Into::into),
        });
        if let Some(config) = &lock {
            validate_object_lock_configuration_input(config)?;
        }
        let quota = self
            .quota
            .as_ref()
            .map(|quota| {
                let limit = positive_quota_limit(&quota.limit_bytes)?;
                match quota.reservation_protocol {
                    Some(QUOTA_RESERVATION_PROTOCOL_V2) => Ok(BucketQuota::new_sharded(limit)),
                    None if rustfs_utils::get_env_bool("RUSTFS_QUOTA_V2", false) => Ok(BucketQuota::new_sharded(limit)),
                    Some(QUOTA_RESERVATION_PROTOCOL_V1) | None => Ok(BucketQuota::new(Some(limit))),
                    _ => Err(s3_error!(InvalidArgument, "unknown quota reservation protocol")),
                }
            })
            .transpose()?;
        Ok((lock, quota))
    }

    async fn authorize(&self, req: &AdminRequest, resume: bool) -> S3Result<()> {
        // Each option needs its own grant. A match on any one action is insufficient.
        if !resume || self.quota.is_none() {
            iam_access(req, &self.bucket, vec![Action::S3Action(S3Action::CreateBucketAction)]).await?;
            if self.versioning {
                iam_access(req, &self.bucket, vec![Action::S3Action(S3Action::PutBucketVersioningAction)]).await?;
            }
            if self.object_lock {
                iam_access(
                    req,
                    &self.bucket,
                    vec![Action::S3Action(S3Action::PutBucketObjectLockConfigurationAction)],
                )
                .await?;
            }
        }
        if self.quota.is_some() {
            iam_access(req, &self.bucket, vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)]).await?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Operation for ProvisionBucketV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let plan: Plan = read_json_body(&mut req).await?;
        let key = Key::new(&req, &store, id(&plan.request_id)?, false)?;
        let (lock, quota) = plan.settings()?;
        plan.authorize(&req, false).await?;
        let setup_lock = key.setup_lock();
        let bucket = plan.bucket.clone();
        with_config_object_write_lock(store.clone(), setup_lock, move |guard| async move {
            plan.authorize(&req, false).await?;
            if let Some((record, revision)) = key.read(&store).await? {
                if !record.matches(&plan)? {
                    return Err(request_id_reused());
                }
                return recover(&req, store, record, revision, &guard).await;
            }
            if !deployment_methods(&req, &store).await.contains(&"ProvisionBucket") {
                return Err(unavailable());
            }
            with_site_replication_bucket_mutation_lock(store.clone(), &bucket, move || async move {
                // The legacy peer make hook cannot publish retention and quota in the same intent.
                if site_replication_enabled().await? {
                    return Err(s3_error!(
                        OperationAborted,
                        "coordinated bucket setup is unavailable during site replication"
                    ));
                }
                plan.authorize(&req, false).await?;
                if current(&store, &plan.bucket).await?.is_some() {
                    return Err(s3_error!(BucketAlreadyExists));
                }
                let mut entry = Receipt::new(key, plan);
                let revision = entry.admit(&store, &guard).await?;
                let bucket = &entry.plan.bucket;
                let result = store
                    .provision_bucket(bucket, entry.incarnation, entry.plan.versioning, lock.as_ref(), quota.as_ref(), &guard)
                    .await;
                if let Err(error) = result {
                    if matches!(error, StorageError::BucketExists(_)) {
                        entry.finish(&store, revision, State::Conflict, &guard).await?;
                        return Err(s3_error!(BucketAlreadyExists));
                    }
                    return recover(&req, store, entry, revision, &guard).await;
                }
                confirm(&req, store, &mut entry, revision, &guard).await
            })
            .await?
        })
        .await
        .map_err(|_| unavailable())?
    }
}

async fn current(store: &Arc<ECStore>, bucket: &str) -> S3Result<Option<Uuid>> {
    let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket)
        .await
        .map_err(|_| unavailable())?;
    Ok(snapshot.metadata().map(|row| row.bucket_incarnation_id))
}

async fn recover(
    req: &AdminRequest,
    store: Arc<ECStore>,
    mut entry: Receipt,
    revision: String,
    guard: &WriteCommitGuard,
) -> S3Result<AdminResponse> {
    if entry.state == State::Conflict {
        return Err(s3_error!(BucketAlreadyExists));
    }
    match current(&store, &entry.plan.bucket).await? {
        // Absence alone cannot prove whether the original write committed. Keep the
        // receipt pending and never create another incarnation for the same request.
        None if entry.state == State::Pending => return Err(unavailable()),
        Some(id) if id == entry.incarnation => {}
        _ => return Err(etag_mismatch()),
    }
    if entry.state == State::Pending {
        return confirm(req, store, &mut entry, revision, guard).await;
    }
    owned_json_response(StatusCode::OK, &entry.render()?)
}

async fn confirm(
    req: &AdminRequest,
    store: Arc<ECStore>,
    entry: &mut Receipt,
    revision: String,
    guard: &WriteCommitGuard,
) -> S3Result<AdminResponse> {
    let bucket = &entry.plan.bucket;
    let context = app_context_from_envelope(req.envelope());
    let confirmed = match current_notification_system_for_context(context.as_deref()) {
        Some(sys) => sys
            .load_bucket_metadata_report(bucket)
            .await
            .is_ok_and(|peers| peers.iter().all(|peer| peer.err.is_none())),
        None => false,
    };
    let result = if confirmed { State::Complete } else { State::Partial };
    if current(&store, bucket).await? != Some(entry.incarnation) {
        return Err(etag_mismatch());
    }
    entry.finish(&store, revision, result, guard).await?;
    owned_json_response(StatusCode::OK, &entry.render()?)
}

#[async_trait::async_trait]
impl Operation for ResumeBucketProvisioningV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let setup = params.get("setup").and_then(canonical_id).ok_or_else(not_found)?;
        let input: Resume = read_json_body(&mut req).await?;
        if !valid_etag(&input.etag) {
            return Err(s3_error!(InvalidArgument, "a setup etag is required"));
        }
        let key = Key::new(&req, &store, id(&input.request_id)?, true)?;
        let original = Key::new(&req, &store, setup, false)?;
        with_config_object_write_lock(store.clone(), key.setup_lock(), move |request_guard| async move {
            with_config_object_write_lock(store.clone(), original.setup_lock(), move |guard| async move {
                let (mut root, revision) = original.read(&store).await?.ok_or_else(not_found)?;
                root.plan.authorize(&req, true).await?;
                let snapshot = BucketSettingsSnapshot::read(store.clone(), &root.plan.bucket)
                    .await
                    .map_err(|_| unavailable())?;
                let row = snapshot.metadata().ok_or_else(etag_mismatch)?;
                if row.bucket_incarnation_id != root.incarnation {
                    return Err(etag_mismatch());
                }
                let prior = key.read(&store).await?;
                let quota_changed = root.plan.quota.is_some() && row.quota_config_updated_at != row.created;
                let (mut resume, write_revision) = match prior {
                    Some((entry, tag)) => {
                        if entry.bound_etag.as_deref() != Some(&input.etag) || entry.incarnation != root.incarnation {
                            return Err(request_id_reused());
                        }
                        (entry, tag)
                    }
                    None => {
                        if !deployment_methods(&req, &store).await.contains(&"ResumeBucketProvisioning") {
                            return Err(unavailable());
                        }
                        if quota_changed || !root.can_resume(&input.etag) {
                            return Err(etag_mismatch());
                        }
                        let entry = root.resume(key, input.etag);
                        let tag = entry.admit(&store, &request_guard).await?;
                        (entry, tag)
                    }
                };
                let response = if resume.state == State::Pending {
                    if quota_changed || !root.can_resume(resume.bound_etag.as_deref().ok_or_else(unavailable)?) {
                        resume.finish(&store, write_revision, State::Failed, &request_guard).await?;
                        return Err(etag_mismatch());
                    }
                    confirm(&req, store.clone(), &mut resume, write_revision, &request_guard).await?
                } else if resume.state == State::Failed {
                    return Err(etag_mismatch());
                } else {
                    owned_json_response(StatusCode::OK, &resume.render()?)?
                };
                if root.can_resume(resume.bound_etag.as_deref().ok_or_else(unavailable)?) {
                    root.advance(&store, revision, &resume, &guard).await?;
                }
                Ok(response)
            })
            .await
            .map_err(|_| unavailable())?
        })
        .await
        .map_err(|_| unavailable())?
    }
}

pub(super) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some((resume, id)) = receipt::parse_name(name) else { return Ok(None) };
    Ok(Some(receipt::visible(req, store, id, resume, None).await?.ok_or_else(not_found)?))
}

pub(super) use receipt::{list_ids, visible};
