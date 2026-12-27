// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Vault KV2 is the provider with a conditional, version-preserving rotation.
//! An admitted attempt without a confirmed result is not safe to run again.

use super::{
    AdminRequest, AdminResourceScope, AdminResponse, KmsAdminAudit, KmsServiceStatus, Operation, app_context_from_envelope,
    authenticate_settings_request, authorize_authenticated_admin_envelope_with_context_and_scope,
    keys::{encode_id, key_id, valid_id},
    metadata::{revision, revision_etag},
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body},
    bucket_settings_v5::present_request_id,
    operation_claims_v5::{TERMINAL_RETENTION, caller_digest, write_bounded_operation_record},
    recovery_identity,
    upload_v5::{canonical_id, request_id, request_id_reused},
};
use crate::admin::utils::owned_json_response;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{ECStore, ecstore_object::WriteCommitGuard, with_config_object_write_lock};
use http::StatusCode;
use matchit::Params;
use rustfs_kms::{KeyState, KmsAuditOperation, KmsBackend, KmsError, service_manager::KmsAdminSnapshot};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

mod receipt;
use receipt::{Attempt, Outcome, Record};

pub(in crate::admin::handlers) struct RotateKmsKeyV5Handler;

fn supported(snapshot: &KmsAdminSnapshot) -> bool {
    snapshot.status == KmsServiceStatus::Running && snapshot.backend == Some(KmsBackend::VaultKv2)
}

pub(in crate::admin::handlers) fn rotation_available(req: &AdminRequest) -> bool {
    app_context_from_envelope(req.envelope()).is_some_and(|app| supported(&app.kms().handle().admin_snapshot(false)))
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Rotate {
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

async fn authorize(req: &AdminRequest, id: &str) -> S3Result<KmsAdminAudit> {
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    let audit = KmsAdminAudit::from_envelope(req.envelope(), caller);
    let allowed = authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        caller,
        info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
        vec![Action::KmsAction(KmsAction::RotateKeyAction)],
        AdminResourceScope::kms_key(id),
    )
    .await;
    audit.gate(allowed, KmsAuditOperation::RotateKey, Some(id))?;
    Ok(audit)
}

fn rotation_error(error: &KmsError) -> Outcome {
    match error {
        KmsError::KeyNotFound { .. } => Outcome::Missing,
        // Vault KV2 checks for missing baseline metadata before the first
        // write of this attempt, even when a previous attempt lost its reply.
        KmsError::BaselineVersionLost { .. } | KmsError::InvalidOperation { .. } | KmsError::UnsupportedCapability { .. } => {
            Outcome::Rejected
        }
        KmsError::AccessDenied { .. } => Outcome::Denied,
        KmsError::InvalidKey { .. } | KmsError::ValidationError { .. } => Outcome::Invalid,
        // A provider or transport error can follow a successful CAS.
        _ => Outcome::Unknown,
    }
}

impl Record {
    async fn apply(mut self, req: AdminRequest, store: Arc<ECStore>, lock: WriteCommitGuard) -> S3Result<Value> {
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        if !Arc::ptr_eq(&store, &app.object_store()) || caller_digest(&req)? != self.attempt.owner {
            return Err(unavailable());
        }
        let service = app.kms().handle();
        let mut guard = service.admin_write().await;
        let audit = authorize(&req, &self.key_id).await?;
        if !supported(&guard.admin_snapshot(false)) || !deployment_methods(&req, &store).await.contains(&"RotateKmsKey") {
            audit.reject_key_control(KmsAuditOperation::RotateKey, &self.key_id, "service_unavailable");
            return Err(s3_error!(PreconditionFailed));
        }
        if let Some((saved, _)) = self.attempt.read(&store).await? {
            saved.matches(&self)?;
            return saved.reply();
        }
        let version = self.persist(&store, &lock, None).await?;
        if lock.is_lock_lost() {
            return Err(unavailable());
        }
        let outcome = match guard.rotate_if_current(&self.key_id, &self.expected, audit.context()).await {
            Ok(Some(key))
                if key.metadata.key_id == self.key_id
                    && key.metadata.key_state == KeyState::Enabled
                    && key.revision != self.expected =>
            {
                Outcome::Committed(key.revision)
            }
            Ok(None) => Outcome::Conflict,
            Ok(Some(_)) => Outcome::Unknown,
            Err(error) => rotation_error(&error),
        };
        drop(guard);
        self.finish(outcome);
        self.persist(&store, &lock, Some(version)).await?;
        self.reply()
    }
}

#[async_trait::async_trait]
impl Operation for RotateKmsKeyV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let id = key_id(
            req.uri()
                .path()
                .strip_suffix(":rotate")
                .ok_or_else(|| s3_error!(InvalidArgument))?,
        )?;
        let audit = authorize(&req, &id).await?;
        recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
        let body: Rotate = read_limited_json_body(&mut req, 16 * 1024).await?;
        let attempt = Attempt {
            deployment: store.id,
            owner: caller_digest(&req)?,
            id: request_id(body.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4),
        };
        let record = Record::new(attempt, id, revision(&body.etag)?);
        if !deployment_methods(&req, &store).await.contains(&"RotateKmsKey") {
            audit.reject_key_control(KmsAuditOperation::RotateKey, &record.key_id, "service_unavailable");
            return Err(s3_error!(PreconditionFailed));
        }
        let value = spawn_detached_mutation_owner(async move {
            with_config_object_write_lock(store.clone(), attempt.lock(), move |lock| record.apply(req, store, lock))
                .await
                .map_err(|_| unavailable())?
        })
        .await
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &value)
    }
}

pub(in crate::admin::handlers) async fn get_rotation(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    name: &str,
) -> S3Result<Option<Value>> {
    let Some(raw) = name.strip_prefix("rotate-kms-key-") else { return Ok(None) };
    if !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    let id = canonical_id(raw).ok_or_else(|| s3_error!(InvalidArgument))?;
    let attempt = Attempt {
        deployment: store.id,
        owner: caller_digest(req)?,
        id,
    };
    let Some((saved, _)) = attempt.read(store).await? else { return Ok(None) };
    if saved.expired() {
        return Ok(None);
    }
    authorize(req, &saved.key_id).await?;
    saved.operation().map(Some)
}

#[cfg(test)]
mod tests;
