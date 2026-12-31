// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Admit a named sweep before any rewrites. The durable record binds a
//! request to its scope without storing the bucket list or object prefix.
//! Only the live legacy worker can perform or cancel the actual sweep.

use super::{
    AdminRequest, AdminResponse, KmsAdminSnapshot, KmsServiceStatus, Operation, app_context_from_envelope,
    authenticate_settings_request, owned_json_response,
};
use crate::admin::handlers::mutation_v5::present_request_id;
use crate::admin::{
    handlers::{
        admin_v5::{deployment_methods, read_limited_json_body},
        bucket_settings_v5::present_value,
        operation_cancel_v5::{authorize_rekey, live_rekey, managed_operation, rekey_view},
        operation_claims_v5::{MAX_RECORD_BYTES, TERMINAL_RETENTION, caller_digest, write_operation_record},
        recovery_identity,
        upload_v5::{request_id, request_id_reused},
    },
    storage_api::bucket::{metadata::BucketMetadata, utils::check_valid_bucket_name_strict},
};
use crate::kms_rekey::{self, RekeyJobSnapshot, RekeyJobState, RekeyStartError};
use crate::storage::{
    helper::spawn_detached_mutation_owner,
    storage_api::{ECStore, ecstore_object::WriteCommitGuard, with_config_object_write_lock},
};
use http::StatusCode;
use matchit::Params;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::HashSet, sync::Arc};
use time::OffsetDateTime;
use uuid::Uuid;

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_KMS_KEYS: &str = "kms_keys";
const EVENT_ADMIN_KMS_KEYS_STATE: &str = "admin_kms_keys_state";

mod receipt;
use receipt::Record;

pub(in crate::admin::handlers) struct RekeyKmsV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Scope {
    buckets: Vec<String>,
    #[serde(default, deserialize_with = "present_value")]
    prefix: Option<String>,
    #[serde(default)]
    all_buckets: bool,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

impl Scope {
    fn validate(&self) -> S3Result<()> {
        if self.buckets.is_empty() != self.all_buckets
            || self
                .prefix
                .as_ref()
                .is_some_and(|prefix| prefix.len() > 1024 || prefix.contains('\0'))
        {
            return Err(s3_error!(InvalidArgument));
        }
        let mut seen = HashSet::new();
        for bucket in &self.buckets {
            if check_valid_bucket_name_strict(bucket).is_err()
                || BucketMetadata::is_canonical_vector_storage_bucket_id(bucket)
                || !seen.insert(bucket)
            {
                return Err(s3_error!(InvalidArgument));
            }
        }
        Ok(())
    }

    fn binding(&self) -> S3Result<[u8; 32]> {
        self.validate()?;
        let bytes = serde_json::to_vec(&(self.all_buckets, &self.buckets, self.prefix.as_deref().unwrap_or_default()))
            .map_err(|_| unavailable())?;
        Ok(Sha256::digest(bytes).into())
    }
}

fn supported(snapshot: &KmsAdminSnapshot) -> bool {
    snapshot.status == KmsServiceStatus::Running
        && snapshot
            .service
            .as_ref()
            .is_some_and(|service| service.backend_capabilities().rewrap)
}

pub(in crate::admin::handlers) fn rekey_available(req: &AdminRequest) -> bool {
    app_context_from_envelope(req.envelope()).is_some_and(|app| supported(&app.kms().handle().admin_snapshot(false)))
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn start_error(error: RekeyStartError) -> S3Error {
    match error {
        RekeyStartError::AlreadyRunning(_) => {
            let mut error = S3Error::new(S3ErrorCode::Custom("KmsRekeyInProgress".into()));
            error.set_status_code(StatusCode::CONFLICT);
            error
        }
        RekeyStartError::Storage(_) => unavailable(),
    }
}

fn operation(id: Uuid, state: &str, scanned: u64) -> Value {
    let name = format!("operations/kms-rekey-{id}");
    let view = rekey_view(&id.to_string(), state, scanned);
    managed_operation(&name, "kms/rekeyStatus", view, state, state == "RUNNING")
}

pub(in crate::admin::handlers) async fn historical_rekey(req: &AdminRequest, store: &Arc<ECStore>, id: Uuid) -> S3Result<Value> {
    let owner = caller_digest(req)?;
    let Some((record, _)) = Record::read(store, id).await? else { return Err(s3_error!(NoSuchKey)) };
    record.operation(owner)
}

async fn launch(
    mut req: AdminRequest,
    store: Arc<ECStore>,
    lock: WriteCommitGuard,
    scope: Scope,
    record: Record,
) -> S3Result<Value> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    recovery_identity::require_active(&req, &app)?;
    if !Arc::ptr_eq(&store, &app.object_store())
        || !Arc::ptr_eq(&store, &authenticate_settings_request(&mut req).await?)
        || record.owner != caller_digest(&req)?
    {
        return Err(s3_error!(AccessDenied));
    }
    authorize_rekey(&req).await?;
    if let Some((saved, _)) = Record::read(&store, record.id).await? {
        saved.matches(&record)?;
        if let Some(snapshot) = kms_rekey::status(&store, Some(&record.id.to_string())) {
            return Ok(live_rekey(&snapshot));
        }
        return saved.operation(record.owner);
    }
    if !deployment_methods(&req, &store).await.contains(&"RekeyKms") {
        return Err(s3_error!(PreconditionFailed));
    }
    let buckets = if scope.all_buckets {
        kms_rekey::all_buckets(&store).await.map_err(start_error)?
    } else {
        scope.buckets
    };
    let admission = kms_rekey::admit().await.map_err(start_error)?;
    let manager = app.kms().handle();
    let guard = manager.admin_write().await;
    recovery_identity::require_active(&req, &app)?;
    authorize_rekey(&req).await?;
    if !supported(&guard.admin_snapshot(false)) {
        return Err(s3_error!(PreconditionFailed));
    }
    let revision = record.admit(&store, &lock).await?;
    if lock.is_lock_lost() {
        return Err(unavailable());
    }
    let (snapshot, run) = admission.launch(store.clone(), record.id, buckets, scope.prefix.unwrap_or_default());
    spawn_detached_mutation_owner(async move {
        let finished = run.await;
        // A missing terminal write leaves an explicit unknown outcome. It can
        // never turn the persisted admission back into a fresh sweep.
        if record.finish(store, revision, &finished).await.is_err() {
            tracing::warn!(
                event = EVENT_ADMIN_KMS_KEYS_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_KMS_KEYS,
                result = "rekey_outcome_unconfirmed",
                "KMS rekey terminal status could not be confirmed"
            );
        }
    });
    Ok(live_rekey(&snapshot))
}

#[async_trait::async_trait]
impl Operation for RekeyKmsV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        authorize_rekey(&req).await?;
        recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
        let scope: Scope = read_limited_json_body(&mut req, 16 * 1024).await?;
        let record = Record::new(store.id, caller_digest(&req)?, &scope)?;
        let operation = spawn_detached_mutation_owner(async move {
            with_config_object_write_lock(store.clone(), record.lock(), move |lock| launch(req, store, lock, scope, record))
                .await
                .map_err(|_| unavailable())?
        })
        .await
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &operation)
    }
}

#[cfg(test)]
mod tests;
