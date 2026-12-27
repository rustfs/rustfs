// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Individual target writes share rule validation and never replace a rule document.

use super::super::save::check_target_not_owned_by_site;
use super::super::{
    AdminAction, AdminRequest, AdminResourceScope, AdminResponse, BucketSettingsSnapshot, Operation, Params, StatusCode,
    StorageError, acquire_site_removal_read_admission, app_context_from_envelope, authenticate_settings_request, authorize_admin,
    lock_bucket_targets_metadata, notify_bucket_metadata_reload_with_context, owned_json_response, parse_query,
    settings_etag_mismatch, target, target_at, valid_bucket,
};
use super::{
    BucketMetadata, BucketTarget, BucketTargetSys, Destination, PreparedDestination, S3Result, TargetCredentials, TargetInput,
    TargetOptions, TargetPatch, TargetSource, Uuid, valid_id, valid_settings_etag,
};
use crate::admin::handlers::admin_v5::read_json_body_with_validated_query;
use crate::admin::handlers::bucket_settings_v5::{named_fields, present_value};
use crate::admin::handlers::operation_claims_v5::caller_digest;
use crate::admin::handlers::pagination_v5::valid_escapes;
use crate::admin::handlers::upload_v5::request_id;
use crate::storage::storage_api::{ECStore, ecstore_object::WriteCommitGuard, with_config_object_write_lock};
use percent_encoding::percent_decode_str;
use rustfs_s3_types::s3_error;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

mod receipt;
#[cfg(test)]
mod tests;

pub(in crate::admin::handlers) struct CreateReplicationTargetV5Handler;
pub(in crate::admin::handlers) struct UpdateReplicationTargetV5Handler;

const MAX_BODY: usize = 128 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    update_mask: Option<String>,
    #[serde(default)]
    validate_only: bool,
    request_id: Option<String>,
}

fn optional_fields<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(decoder: D) -> Result<Option<T>, D::Error> {
    named_fields(decoder).map(Some)
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Input {
    #[serde(default, deserialize_with = "present_value")]
    name: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    etag: Option<String>,
    #[serde(default, deserialize_with = "optional_fields")]
    source: Option<TargetSource>,
    #[serde(default, deserialize_with = "optional_fields")]
    credentials: Option<TargetCredentials>,
    #[serde(default, deserialize_with = "optional_fields")]
    options: Option<TargetOptions>,
}

impl Input {
    fn destination(self, bucket: &str, arn: Option<String>, mask: Option<&str>) -> S3Result<Destination> {
        let invalid = || s3_error!(InvalidArgument, "the target name, etag and updateMask must match the request");
        let Self {
            name,
            etag,
            source,
            credentials,
            options,
        } = self;
        let Some(target_arn) = arn else {
            if mask.is_some() || name.is_some() || etag.is_some() {
                return Err(invalid());
            }
            return Ok(Destination::Create(TargetInput {
                source: source.ok_or_else(invalid)?,
                credentials: credentials.ok_or_else(invalid)?,
                options,
            }));
        };
        if name.as_deref() != Some(format!("buckets/{bucket}/replicationTargets/{target_arn}").as_str())
            || options.as_ref().is_some_and(TargetOptions::is_empty)
        {
            return Err(invalid());
        }
        let mut fields = [source.is_some(), credentials.is_some(), options.is_some()];
        for path in mask.ok_or_else(invalid)?.split(',') {
            let index = match path {
                "source" => 0,
                "credentials" => 1,
                "options" => 2,
                _ => return Err(invalid()),
            };
            if !std::mem::take(&mut fields[index]) {
                return Err(invalid());
            }
        }
        if fields.contains(&true) {
            return Err(invalid());
        }
        Ok(Destination::Update {
            target_arn,
            etag: etag.filter(|value| valid_settings_etag(value)).ok_or_else(invalid)?,
            patch: TargetPatch {
                source,
                credentials,
                options,
            },
            // The standalone request explicitly addresses this target and pins its etag.
            confirm_shared_change: true,
        })
    }
}

fn target_id(raw: &str) -> S3Result<String> {
    let invalid = || s3_error!(InvalidArgument, "invalid replication target identifier");
    let arn = percent_decode_str(raw).decode_utf8().map_err(|_| invalid())?;
    if !valid_escapes(raw) || !valid_id(&arn) {
        return Err(invalid());
    }
    Ok(arn.into_owned())
}

#[async_trait::async_trait]
impl Operation for CreateReplicationTargetV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        write_target(req, params, None).await
    }
}

#[async_trait::async_trait]
impl Operation for UpdateReplicationTargetV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let arn = target_id(params.get("target").unwrap_or_default())?;
        write_target(req, params, Some(arn)).await
    }
}

async fn write_target(mut req: AdminRequest, params: Params<'_, '_>, arn: Option<String>) -> S3Result<AdminResponse> {
    let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?.to_owned();
    let store = authenticate_settings_request(&mut req).await?;
    valid_bucket(&bucket)?;
    authorize_admin(&req, AdminResourceScope::bucket(&bucket), AdminAction::SetBucketTargetAction).await?;
    let caller = caller_digest(&req)?;
    let query: Query = parse_query(req.uri().query())?;
    let id = request_id(query.request_id.as_deref())?;
    let input: Input = read_json_body_with_validated_query(&mut req, MAX_BODY).await?;
    let attempt = id
        .filter(|_| !query.validate_only)
        .map(|id| receipt::Attempt::new(store.id, &caller, id, arn.is_some(), &bucket, &input))
        .transpose()?;
    let change = Change {
        destination: input.destination(&bucket, arn, query.update_mask.as_deref())?,
        bucket,
        caller,
        validate_only: query.validate_only,
    };
    let Some(attempt) = attempt else {
        return change.apply(&mut req, &store, None).await;
    };
    with_config_object_write_lock(store.clone(), format!("{}:attempt", attempt.path), move |guard| async move {
        reauthorize(&mut req, &store, &change.bucket, &change.caller).await?;
        change.apply(&mut req, &store, Some((&attempt, &guard))).await
    })
    .await
    .map_err(|_| s3_error!(ServiceUnavailable))?
}

struct Change {
    destination: Destination,
    bucket: String,
    caller: [u8; 32],
    validate_only: bool,
}

async fn reauthorize(req: &mut AdminRequest, store: &Arc<ECStore>, bucket: &str, caller: &[u8; 32]) -> S3Result<()> {
    let current = authenticate_settings_request(req).await?;
    if !Arc::ptr_eq(&current, store) || caller_digest(req)? != *caller {
        return Err(s3_error!(AccessDenied));
    }
    authorize_admin(req, AdminResourceScope::bucket(bucket), AdminAction::SetBucketTargetAction).await
}

impl Change {
    async fn apply(
        self,
        req: &mut AdminRequest,
        store: &Arc<ECStore>,
        attempt: Option<(&receipt::Attempt, &WriteCommitGuard)>,
    ) -> S3Result<AdminResponse> {
        let bucket = &self.bucket;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .with_replication_configs();
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        if row.bucket_targets_unreadable() || (!row.replication_config_xml.is_empty() && row.replication_config.is_none()) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let prior = match attempt {
            None => None,
            Some((request, _)) => request.lookup(store, row).await?,
        };
        if let Some(record) = &prior
            && let Some(saved) = record.replay(row)?
        {
            return owned_json_response(StatusCode::OK, &target(row, saved));
        }
        let updating = matches!(self.destination, Destination::Update { .. });
        let mut plan = self.destination.prepare(row, None)?;
        let PreparedDestination::Replace { targets, index } = &mut plan else {
            return Err(s3_error!(ServiceUnavailable));
        };
        let candidate = &mut targets.targets[*index];
        if !updating && let Some(record) = &prior {
            candidate.arn.clone_from(&record.arn);
        }
        check_unique(row, candidate, updating)?;
        check_target_not_owned_by_site(row.bucket_target_config.as_ref(), candidate).await?;
        plan.validate_target_change(bucket).await?;
        let PreparedDestination::Replace { targets, index } = plan else {
            return Err(s3_error!(ServiceUnavailable));
        };
        let candidate = &targets.targets[index];
        reauthorize(req, store, bucket, &self.caller).await?;
        if self.validate_only {
            return owned_json_response(StatusCode::OK, &target(row, candidate));
        }
        let admission = acquire_site_removal_read_admission(store.clone()).await?;
        check_target_not_owned_by_site(row.bucket_target_config.as_ref(), candidate).await?;
        if let Some((request, guard)) = attempt {
            request.admit(store, row, candidate, prior.as_ref(), guard).await?;
        }
        let lock = lock_bucket_targets_metadata(bucket).await;
        let updated = snapshot
            .replace_replication_targets(&targets, attempt.map(|(_, guard)| guard))
            .await;
        drop(lock);
        drop(admission);
        let revision = match updated {
            Ok(revision) => revision,
            Err(StorageError::PreconditionFailed | StorageError::BucketNotFound(_) | StorageError::ConfigNotFound)
                if !attempt.is_some_and(|(_, guard)| guard.is_lock_lost()) =>
            {
                return Err(settings_etag_mismatch());
            }
            Err(_) => return Err(s3_error!(ServiceUnavailable)),
        };
        notify_bucket_metadata_reload_with_context(
            bucket.to_owned(),
            "save bucket replication target",
            req.envelope().request_context().cloned(),
            true,
            Some(app),
        )
        .await;
        owned_json_response(StatusCode::OK, &target_at(row, candidate, revision))
    }
}

fn check_unique(row: &BucketMetadata, candidate: &BucketTarget, updating: bool) -> S3Result<()> {
    let mut current = row.bucket_target_config.clone().unwrap_or_default();
    BucketTargetSys::upsert_target_entry(&mut current.targets, candidate, updating)
        .map_err(|_| s3_error!(InvalidRequest, "the destination already exists"))
}
