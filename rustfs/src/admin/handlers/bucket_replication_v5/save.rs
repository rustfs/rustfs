// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::admin_v5::deployment_methods;
use super::operation::render_operation;
use super::save_request::{PreparedDestination, PreparedSave, SaveRuleRequest};
use super::{
    AdminAction, AdminRequest, AdminResourceScope, AdminResponse, BucketSettingsSnapshot, Operation, OperatorRuleContract,
    Params, READ_RULES, S3Error, S3Result, StatusCode, StorageError, WRITE_RULES, acquire_site_removal_read_admission,
    app_context_from_envelope, authenticate_settings_request, authorize_admin, authorize_bucket_setting_read,
    authorize_bucket_setting_write, iam_access, lock_bucket_targets_metadata, notify_bucket_metadata_reload_with_context,
    owned_json_response, prepare_replication_config_edit, read_json_body, site_replication_bucket_meta_hook, sr_bucket_meta_item,
    valid_bucket,
};
use crate::admin::handlers::operation_claims_v5::{
    Admission, OperationBinding, OperationReceipt, SitePropagation, SitePropagationOutcome, caller_digest, claim_attempt_path,
    claim_operation, lookup_operation_claim, record_replication_commit, record_replication_conflict, record_site_propagation,
    recover_replication_commit,
};
use crate::admin::handlers::site_replication::site_replication_peer_deployment_id_for_endpoint;
use crate::admin::runtime_sources::current_runtime_port;
use crate::admin::storage_api::bucket::target::{BucketTarget, BucketTargets};
use crate::admin::storage_api::bucket::target_sys::BucketTargetSys;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::ReplicationRuleRequest;
use crate::storage::storage_api::{ECStore, ecstore_object::WriteCommitGuard, with_config_object_write_lock};
use rustfs_policy::policy::action::Action;
use rustfs_s3_types::{S3ErrorCode, s3_error};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use url::Host;

pub(in crate::admin::handlers) struct SaveBucketReplicationRuleV5Handler;

impl PreparedDestination {
    pub(super) async fn validate_target_change(&mut self, bucket: &str, admin_ca: Option<String>) -> S3Result<()> {
        let Self::Replace { targets, index } = self else {
            return Ok(());
        };
        let target = &mut targets.targets[*index];
        let endpoint = target
            .url()
            .map_err(|_| s3_error!(InvalidArgument, "invalid replication target endpoint"))?;
        if target.target_bucket == bucket
            && rustfs_utils::net::is_local_host(
                endpoint.host().unwrap_or(Host::Domain("localhost")),
                endpoint.port_or_known_default().unwrap_or(80),
                current_runtime_port(),
            )
            .unwrap_or_default()
        {
            return Err(s3_error!(InvalidRequest, "a replication target cannot point to the source bucket"));
        }
        let targets = BucketTargetSys::get();
        targets.validate_target(bucket, target).await.map_err(|error| match error {
            crate::admin::storage_api::bucket::target_sys::BucketTargetError::BucketRemoteTargetObjectLockNotEnabled {
                ..
            } => super::super::replication::map_bucket_target_error(error),
            _ => s3_error!(InvalidRequest, "the replication target could not be validated"),
        })?;
        targets
            .bind_replica_repair_endpoint_with_ca(target, admin_ca)
            .await
            .map_err(|_| s3_error!(InvalidRequest, "the replication target management endpoint could not be verified"))
    }
}

async fn configured_peer_target(target: &BucketTarget) -> bool {
    if !target.deployment_id.trim().is_empty() {
        return true;
    }
    for secure in [true, false] {
        let endpoint = rustfs_site_replication::bucket_target_endpoint_parts(secure, &target.endpoint);
        if site_replication_peer_deployment_id_for_endpoint(&endpoint).await.is_some() {
            return true;
        }
    }
    false
}

fn claim_error(error: StorageError) -> S3Error {
    if matches!(error, StorageError::PreconditionFailed) {
        let mut conflict = S3Error::new(S3ErrorCode::Custom("RequestIdReused".into()));
        conflict.set_status_code(StatusCode::CONFLICT);
        return conflict;
    }
    s3_error!(ServiceUnavailable)
}

#[async_trait::async_trait]
impl Operation for SaveBucketReplicationRuleV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?.to_owned();
        let store = authenticate_settings_request(&mut req).await?;
        let input: SaveRuleRequest = read_json_body(&mut req).await?;
        input.validate()?;
        valid_bucket(&bucket)?;
        let request = ReplicationRuleRequest {
            id: input.request_id,
            caller_digest: caller_digest(&req)?,
        };

        let attempt_path = claim_attempt_path(request);
        with_config_object_write_lock(Arc::clone(&store), attempt_path, move |attempt| async move {
            let receipt = save_rule(&mut req, store, &bucket, input, request, &attempt).await?;
            owned_json_response(StatusCode::ACCEPTED, &render_operation(&bucket, request.id, receipt)?)
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
    }
}

async fn save_rule(
    req: &mut AdminRequest,
    store: Arc<ECStore>,
    bucket: &str,
    input: SaveRuleRequest,
    request: ReplicationRuleRequest,
    attempt: &WriteCommitGuard,
) -> S3Result<OperationReceipt> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let Ok(snapshot) = BucketSettingsSnapshot::read(Arc::clone(&store), bucket).await else {
        iam_access(req, bucket, vec![Action::S3Action(WRITE_RULES)]).await?;
        return Err(s3_error!(ServiceUnavailable));
    };
    let changes_target = input.changes_target();
    authorize_save(req, bucket, &snapshot, changes_target).await?;
    if !deployment_methods(req, &store).await.contains(&"SaveBucketReplicationRule") {
        return Err(s3_error!(ServiceUnavailable));
    }
    let snapshot = snapshot.with_replication_configs();
    let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    let binding = OperationBinding {
        bucket: bucket.to_owned(),
        bucket_incarnation: row.bucket_incarnation_id,
        request_digest: Sha256::digest(serde_json::to_vec(&input).map_err(|_| s3_error!(InternalError))?).into(),
    };

    recover_replication_commit(Arc::clone(&store), &snapshot)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    if attempt.is_lock_lost() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let prior = lookup_operation_claim(Arc::clone(&store), request, &binding)
        .await
        .map_err(claim_error)?;
    if let Some(receipt) = &prior {
        if let Some(commit) = &receipt.commit
            && receipt.propagation == SitePropagation::Pending
        {
            // A peer may already have applied the old write. Do not send it again by bucket name.
            return record_site_propagation(store, commit, SitePropagationOutcome::Unconfirmed)
                .await
                .map_err(|_| s3_error!(ServiceUnavailable));
        }
        if receipt.commit.is_some() || receipt.conflict_at.is_some() {
            return Ok(receipt.clone());
        }
    }

    let mut plan = match input.prepare(row) {
        Ok(plan) => plan,
        Err(error)
            if prior.is_some()
                && (error.status_code() == Some(StatusCode::CONFLICT)
                    || matches!(
                        error.code(),
                        S3ErrorCode::InvalidArgument | S3ErrorCode::InvalidRequest | S3ErrorCode::NoSuchKey
                    )) =>
        {
            if attempt.is_lock_lost() {
                return Err(s3_error!(ServiceUnavailable));
            }
            return record_replication_conflict(store, request, &binding)
                .await
                .map_err(|_| s3_error!(ServiceUnavailable));
        }
        Err(error) => return Err(error),
    };
    let (_, contract) = prepare_replication_config_edit(req.envelope()).await?;
    if contract == OperatorRuleContract::Legacy {
        return Err(s3_error!(InvalidRequest, "site peers must support preserving replication rules"));
    }
    if let PreparedDestination::Replace { targets, index } = &plan.destination {
        check_target_not_owned_by_site(row.bucket_target_config.as_ref(), &targets.targets[*index]).await?;
    }
    plan.destination.validate_target_change(bucket, None).await?;

    authenticate_settings_request(req).await?;
    if caller_digest(req)? != request.caller_digest {
        return Err(s3_error!(AccessDenied));
    }
    authorize_save(req, bucket, &snapshot, changes_target).await?;
    let _admission = acquire_site_removal_read_admission(Arc::clone(&store)).await?;
    let (peers, contract) = prepare_replication_config_edit(req.envelope()).await?;
    if contract == OperatorRuleContract::Legacy {
        return Err(s3_error!(InvalidRequest, "site peers must support preserving replication rules"));
    }
    let PreparedSave {
        rules,
        rule_id,
        target_arn,
        destination,
    } = plan;
    let targets = match destination {
        PreparedDestination::Existing(_) => None,
        PreparedDestination::Replace { targets, index } => {
            check_target_not_owned_by_site(row.bucket_target_config.as_ref(), &targets.targets[index]).await?;
            Some(targets)
        }
    };
    if attempt.is_lock_lost() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let admitted = match claim_operation(Arc::clone(&store), request, &binding, !peers.is_empty())
        .await
        .map_err(claim_error)?
    {
        Admission::Created(receipt) | Admission::Replayed(receipt) => receipt,
    };
    if admitted.commit.is_some() || admitted.conflict_at.is_some() {
        return Ok(admitted);
    }
    let propagate = admitted.propagation == SitePropagation::Pending;
    if propagate == peers.is_empty() {
        return record_replication_conflict(store, request, &binding)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable));
    }
    let replication_config = propagate
        .then(|| String::from_utf8(rules.clone()))
        .transpose()
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let targets_guard = lock_bucket_targets_metadata(bucket).await;
    if attempt.is_lock_lost() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let local_commit = snapshot
        .replace_replication_with_targets(rules, targets, request, rule_id, target_arn, Some(attempt))
        .await;
    drop(targets_guard);
    let commit = match local_commit {
        Ok(commit) => commit,
        Err(StorageError::PreconditionFailed | StorageError::BucketNotFound(_) | StorageError::ConfigNotFound)
            if !attempt.is_lock_lost() =>
        {
            let observed = BucketSettingsSnapshot::read(Arc::clone(&store), bucket)
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?;
            if observed
                .metadata()
                .is_some_and(|row| row.bucket_incarnation_id == binding.bucket_incarnation)
            {
                recover_replication_commit(Arc::clone(&store), &observed)
                    .await
                    .map_err(|_| s3_error!(ServiceUnavailable))?;
            }
            if let Some(receipt) = lookup_operation_claim(Arc::clone(&store), request, &binding)
                .await
                .map_err(claim_error)?
                && receipt.commit.is_some()
            {
                return Ok(receipt);
            }
            if attempt.is_lock_lost() {
                return Err(s3_error!(ServiceUnavailable));
            }
            return record_replication_conflict(store, request, &binding)
                .await
                .map_err(|_| s3_error!(ServiceUnavailable));
        }
        Err(_) => return Err(s3_error!(ServiceUnavailable)),
    };
    let receipt = record_replication_commit(Arc::clone(&store), bucket, row.bucket_incarnation_id, commit.clone())
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    notify_bucket_metadata_reload_with_context(
        bucket.to_owned(),
        "save bucket replication rule",
        req.envelope().request_context().cloned(),
        true,
        Some(app),
    )
    .await;
    if !propagate {
        return Ok(receipt);
    }
    if attempt.is_lock_lost() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let mut item = sr_bucket_meta_item(bucket.to_owned(), "replication-config", commit.revision);
    item.replication_config = replication_config;
    let outcome = if site_replication_bucket_meta_hook(item).await.is_ok() {
        SitePropagationOutcome::Succeeded
    } else {
        SitePropagationOutcome::Failed
    };
    record_site_propagation(store, &commit, outcome)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))
}

async fn authorize_save(
    req: &mut AdminRequest,
    bucket: &str,
    snapshot: &BucketSettingsSnapshot,
    changes_target: bool,
) -> S3Result<()> {
    authorize_bucket_setting_write(req.envelope_mut(), bucket, WRITE_RULES, snapshot).await?;
    authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_RULES, snapshot).await?;
    if changes_target {
        authorize_admin(req, AdminResourceScope::bucket(bucket), AdminAction::SetBucketTargetAction).await?;
    }
    Ok(())
}

pub(in crate::admin::handlers) async fn check_target_not_owned_by_site(
    current: Option<&BucketTargets>,
    target: &BucketTarget,
) -> S3Result<()> {
    let previous = current.and_then(|targets| targets.targets.iter().find(|previous| previous.arn == target.arn));
    if configured_peer_target(target).await
        || (match previous {
            Some(previous) if previous.endpoint != target.endpoint => configured_peer_target(previous).await,
            _ => false,
        })
    {
        return Err(s3_error!(InvalidRequest, "site replication targets are managed by the site topology"));
    }
    Ok(())
}
