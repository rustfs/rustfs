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
use crate::admin::handlers::site_replication::{reject_site_replicator_on_public_admin, validate_site_replication_admin_request};
use crate::admin::handlers::upload_v5::request_id;
use crate::storage::storage_api::{ECStore, ecstore_object::WriteCommitGuard, with_config_object_write_lock};
use percent_encoding::percent_decode_str;
use rustfs_s3_types::{S3Error, S3ErrorCode, s3_error};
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
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present_value")]
    bind_site: Option<String>,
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
        if self.bind_site.is_some() && (arn.is_none() || self.source.is_none() || self.credentials.is_none()) {
            return Err(invalid());
        }
        let Self {
            bind_site: _,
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
        bind_site: input.bind_site.clone(),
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
    bind_site: Option<String>,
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

fn managed_target_error() -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::Custom("SiteManagedReplicationTarget".into()),
        "site replication targets are managed by the site topology",
    );
    error.set_status_code(StatusCode::BAD_REQUEST);
    error
}

async fn authorize_binding(req: &AdminRequest) -> S3Result<()> {
    let caller = validate_site_replication_admin_request(req, AdminAction::SiteReplicationOperationAction).await?;
    reject_site_replicator_on_public_admin(&caller)
}

// Only an explicit handoff of an ordinary target may enter a site's control.
// Recheck the exact peer and both origins under the site removal admission.
async fn check_ownership(
    row: &BucketMetadata,
    target: &BucketTarget,
    binding: Option<&str>,
    local: Uuid,
) -> S3Result<Option<(u64, String)>> {
    let targets = row.bucket_target_config.as_ref();
    let Some(resource) = binding else {
        return check_target_not_owned_by_site(targets, target).await.map(|()| None);
    };
    let previous = targets
        .and_then(|list| list.targets.iter().find(|item| item.arn == target.arn))
        .ok_or_else(settings_etag_mismatch)?;
    let state = crate::site_replication::load_site_replication_state().await?;
    if !state.enabled() || state.removal_pending() || state.pending_endpoint_refresh.is_some() || state.pending_rotation.is_some()
    {
        return Err(s3_error!(PreconditionFailed));
    }
    let peer = state
        .peers
        .get(&target.deployment_id)
        .ok_or_else(|| s3_error!(PreconditionFailed))?;
    let registration = crate::admin::handlers::site_replication::target_peer_registration(&peer.deployment_id).await?;
    let connection = registration.admin_connection(peer)?;
    let binding = target
        .replica_repair_endpoint
        .as_ref()
        .ok_or_else(|| s3_error!(PreconditionFailed))?;
    let endpoint = rustfs_site_replication::bucket_target_endpoint_parts(target.secure, &target.endpoint);
    if local.is_nil()
        || peer.deployment_id == local.to_string()
        || resource != format!("replicationSites/{}", peer.deployment_id)
        || peer.deployment_id != target.deployment_id
        || rustfs_site_replication::identity::canonical_endpoint(&peer.endpoint) != endpoint
        || registration.admin_origin() != binding.origin
        || binding.deployment_id != Some(registration.deployment_id())
        || previous.target_bucket != target.target_bucket
    {
        return Err(s3_error!(PreconditionFailed));
    }
    if [previous, target].iter().any(|item| {
        item.credentials
            .as_ref()
            .is_none_or(|credentials| credentials.access_key == state.service_account_access_key)
    }) {
        return Err(managed_target_error());
    }
    // An operator target can be re-bound after a peer address change only
    // with new credentials and only to the same registered deployment.
    if previous.deployment_id == target.deployment_id {
        return Ok(Some((registration.revision(), connection.ca_cert_pem)));
    }
    if !previous.deployment_id.trim().is_empty()
        || state.peers.values().any(|item| {
            [false, true].iter().any(|secure| {
                rustfs_site_replication::identity::same_identity_endpoint(
                    &item.endpoint,
                    &rustfs_site_replication::bucket_target_endpoint_parts(*secure, &previous.endpoint),
                )
            })
        })
    {
        return Err(managed_target_error());
    }
    Ok(Some((registration.revision(), connection.ca_cert_pem)))
}

impl Change {
    async fn apply(
        self,
        req: &mut AdminRequest,
        store: &Arc<ECStore>,
        attempt: Option<(&receipt::Attempt, &WriteCommitGuard)>,
    ) -> S3Result<AdminResponse> {
        let bucket = &self.bucket;
        if self.bind_site.is_some() {
            authorize_binding(req).await?;
        }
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
        let binding = self
            .bind_site
            .as_deref()
            .map(|value| {
                value
                    .strip_prefix("replicationSites/")
                    .filter(|id| Uuid::parse_str(id).is_ok_and(|uuid| !uuid.is_nil()))
                    .ok_or_else(|| s3_error!(InvalidArgument))
            })
            .transpose()?;
        if binding.is_none()
            && let Destination::Update { target_arn, etag, .. } = &self.destination
            && super::target_etag(row, target_arn) == *etag
            && row.bucket_target_config.as_ref().is_some_and(|list| {
                list.targets
                    .iter()
                    .any(|item| item.arn == *target_arn && !item.deployment_id.trim().is_empty())
            })
        {
            return Err(managed_target_error());
        }
        let updating = matches!(self.destination, Destination::Update { .. });
        let mut plan = self.destination.prepare_destination(row, None, binding)?;
        let PreparedDestination::Replace { targets, index } = &mut plan else {
            return Err(s3_error!(ServiceUnavailable));
        };
        let candidate = &mut targets.targets[*index];
        if !updating && let Some(record) = &prior {
            candidate.arn.clone_from(&record.arn);
        }
        if let Some(id) = binding {
            let registered = crate::admin::handlers::site_replication::target_peer_registration(id).await?;
            let mut repair =
                super::ReplicaRepairEndpoint::parse(registered.admin_origin()).map_err(|_| s3_error!(PreconditionFailed))?;
            if candidate.replica_repair_endpoint.as_ref().is_some_and(|existing| {
                existing.origin != repair.origin && existing.deployment_id != Some(registered.deployment_id())
            }) {
                return Err(s3_error!(PreconditionFailed));
            }
            // validate_target_change checks both listeners against this ID
            // before the candidate or its receipt can be persisted.
            repair.deployment_id = Some(registered.deployment_id());
            candidate.replica_repair_endpoint = Some(repair);
            candidate.deployment_id = id.to_owned();
        }
        check_unique(row, candidate, updating)?;
        let registration = check_ownership(row, candidate, self.bind_site.as_deref(), store.id).await?;
        let revision = registration.as_ref().map(|(revision, _)| *revision);
        plan.validate_target_change(bucket, registration.map(|(_, ca)| ca)).await?;
        let PreparedDestination::Replace { targets, index } = plan else {
            return Err(s3_error!(ServiceUnavailable));
        };
        let candidate = &targets.targets[index];
        reauthorize(req, store, bucket, &self.caller).await?;
        if self.bind_site.is_some() {
            authorize_binding(req).await?;
        }
        if self.validate_only {
            return owned_json_response(StatusCode::OK, &target(row, candidate));
        }
        let admission = acquire_site_removal_read_admission(store.clone()).await?;
        let current = check_ownership(row, candidate, self.bind_site.as_deref(), store.id).await?;
        if current.map(|(revision, _)| revision) != revision {
            return Err(s3_error!(PreconditionFailed));
        }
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
