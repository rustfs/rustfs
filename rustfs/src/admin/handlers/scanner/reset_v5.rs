// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional scanner recovery using the same leader and publishing fences
//! as the scanner, its startup cleanup and the legacy admin reset handlers.
mod receipt;

use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body, valid_etag},
    operation_claims_v5::{caller_digest, credential_digest},
    scanner_v5::current_scanner_status,
    upload_v5::{canonical_id, request_id, request_id_reused},
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, object_store_from_envelope};
use crate::admin::utils::owned_json_response;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{
    ECStore, StorageObjectOptions, ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard,
    with_config_object_write_lock,
};
use http::{Method, StatusCode};
use matchit::Params;
use receipt::{Key, Outcome, Receipt};
pub(in crate::admin::handlers) use receipt::{get, list_ids, usage_intent, visible};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use rustfs_scanner::scanner::{ScannerResetGuard, validate_scanner_usage_reset};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

pub(in crate::admin::handlers) struct ResetScannerCycleV5Handler;
pub(in crate::admin::handlers) struct ResetScannerUsageV5Handler;

const MAX_BODY: usize = 16 * 1024;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
enum Kind {
    Cycle,
    Usage,
}

impl Kind {
    fn method(self) -> &'static str {
        match self {
            Self::Cycle => "ResetScannerCycle",
            Self::Usage => "ResetScannerUsage",
        }
    }
}

fn supplied<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(de: D) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    etag: String,
    reason: String,
    #[serde(default, deserialize_with = "supplied")]
    validate_only: Option<bool>,
    #[serde(default, deserialize_with = "supplied")]
    request_id: Option<String>,
}

struct Reset {
    kind: Kind,
    key: Key,
    etag: String,
    digest: [u8; 32],
    preview: bool,
}

impl Request {
    fn prepare(self, kind: Kind, deployment: Uuid, owner: [u8; 32]) -> S3Result<Reset> {
        if (kind == Kind::Usage) != self.validate_only.is_some()
            || !valid_etag(&self.etag)
            || self.reason.trim().is_empty()
            || self.reason.len() > 512
            || self.reason.chars().any(char::is_control)
        {
            return Err(s3_error!(InvalidArgument));
        }
        let request = request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let digest =
            Sha256::digest(serde_json::to_vec(&(kind, &self.etag, &self.reason, self.validate_only)).map_err(|_| unavailable())?)
                .into();
        Ok(Reset {
            kind,
            key: Key::derive(deployment, owner, kind, request),
            etag: self.etag,
            digest,
            preview: self.validate_only.unwrap_or(false),
        })
    }
}

async fn authorize(req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<[u8; 32]> {
    let cred = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::ConfigUpdateAdminAction)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    if store.id.is_nil()
        || !Arc::ptr_eq(&app.object_store(), store)
        || !Arc::ptr_eq(&object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?, store)
    {
        return Err(unavailable());
    }
    Ok(credential_digest(&cred))
}

impl Reset {
    async fn recheck(&self, req: &AdminRequest, app: &AppContext) -> S3Result<()> {
        let store = app.object_store();
        if authorize(req, &store).await? != self.key.owner {
            return Err(s3_error!(AccessDenied));
        }
        if !deployment_methods(req, &store).await.contains(&self.kind.method()) {
            return Err(unavailable());
        }
        self.compare(app).await
    }

    async fn compare(&self, app: &AppContext) -> S3Result<()> {
        if current_scanner_status(app, true).await?["etag"] != self.etag {
            return Err(etag_mismatch());
        }
        Ok(())
    }

    async fn replay(&self, store: &Arc<ECStore>) -> S3Result<Option<Value>> {
        self.key.read(store).await?.map(|row| row.replay(self)).transpose()
    }

    async fn apply(
        self,
        req: AdminRequest,
        app: Arc<AppContext>,
        lock: WriteCommitGuard,
        tx: tokio::sync::oneshot::Sender<Value>,
    ) -> S3Result<Value> {
        let store = app.object_store();
        if authorize(&req, &store).await? != self.key.owner {
            return Err(s3_error!(AccessDenied));
        }
        if let Some(operation) = self.replay(&store).await? {
            return Ok(operation);
        }
        // Refuse a stale observation before asking the scanner to pause, then
        // compare again after any in-flight legacy publication has drained.
        self.compare(&app).await?;
        let permit = ScannerResetGuard::acquire(store.clone()).await.map_err(|_| unavailable())?;
        self.recheck(&req, &app).await?;
        if permit.is_lock_lost() {
            return Err(unavailable());
        }
        let mut receipt = Receipt::new(&self);
        let revision = receipt.save(&store, &lock, None).await?;
        let _ = tx.send(receipt.render()?);
        // Admission owns this one attempt. Neither a retry nor the legacy
        // startup worker may reapply it to an unobserved generation.
        let result = if lock.is_lock_lost() || permit.is_lock_lost() {
            Err(unavailable())
        } else {
            match self.kind {
                Kind::Cycle => match permit.reset_cycle().await {
                    Ok(()) => current_scanner_status(&app, true).await.map(Outcome::cycle),
                    Err(_) => Err(unavailable()),
                },
                Kind::Usage => permit.reset_usage().await.map(Outcome::UsageReset).map_err(|_| unavailable()),
            }
        };
        receipt.finish(result);
        receipt.save(&store, &lock, Some(revision)).await?;
        receipt.render()
    }
}

async fn submit(mut req: AdminRequest, kind: Kind) -> S3Result<AdminResponse> {
    if req.method() != Method::POST {
        return Err(s3_error!(MethodNotAllowed));
    }
    if req.uri().query().is_some() {
        return Err(s3_error!(InvalidArgument));
    }
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let store = app.object_store();
    let owner = authorize(&req, &store).await?;
    if !deployment_methods(&req, &store).await.contains(&kind.method()) {
        return Err(unavailable());
    }
    let reset = read_limited_json_body::<Request>(&mut req, MAX_BODY)
        .await?
        .prepare(kind, store.id, owner)?;
    if let Some(operation) = reset.replay(&store).await? {
        return owned_json_response(StatusCode::OK, &operation);
    }
    if reset.preview {
        reset.compare(&app).await?;
        validate_scanner_usage_reset(store.clone()).await.map_err(|_| unavailable())?;
        reset.recheck(&req, &app).await?;
        return owned_json_response(StatusCode::OK, &Receipt::new(&reset).preview()?);
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut worker = spawn_detached_mutation_owner(async move {
        with_config_object_write_lock(store, reset.key.lock(), move |lock| reset.apply(req, app, lock, tx))
            .await
            .map_err(|_| unavailable())?
    });
    let operation = tokio::select! {
        biased;
        result=&mut worker=>result,
        admitted=rx=>match admitted{
            Ok(operation)=>return owned_json_response(StatusCode::OK,&operation),
            Err(_)=>worker.await,
        }
    }
    .map_err(|_| unavailable())??;
    owned_json_response(StatusCode::OK, &operation)
}

#[async_trait::async_trait]
impl Operation for ResetScannerCycleV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, Kind::Cycle).await
    }
}

#[async_trait::async_trait]
impl Operation for ResetScannerUsageV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        submit(req, Kind::Usage).await
    }
}

#[cfg(test)]
mod tests;
