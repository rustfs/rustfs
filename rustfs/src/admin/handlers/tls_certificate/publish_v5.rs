// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A publication is local to the native listener. The operation reserves a
//! generation before consuming the sealed upload; only that generation can
//! satisfy a read after a lost response or restart.

use super::*;
use crate::admin::handlers::{
    admin_v5::{can_write_local_settings, deployment_methods, read_limited_json_body},
    bucket_settings_v5::present_request_id,
    operation_cancel_v5::managed_operation,
    operation_claims_v5::{MAX_RECORD_BYTES, TERMINAL_RETENTION, caller_digest, write_operation_record},
    upload_v5::{
        canonical_id,
        metadata::{ArchiveUploads, parse_tls_name},
        request_id, request_id_reused,
    },
};
use crate::storage::{
    helper::spawn_detached_mutation_owner,
    storage_api::{
        ECStore, StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com,
        ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, with_config_object_write_lock,
    },
};
use rustfs_s3_types::s3_error;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod media;
mod receipt;
use receipt::{Outcome, Receipt};

pub(in crate::admin::handlers) struct PublishTlsCertificateV5Handler;

const PREFIX: &str = "publish-tls-certificate-";

pub(in crate::admin) fn dependency_disabled(disabled: &[String]) -> bool {
    disabled.iter().any(|name| {
        matches!(
            name.as_str(),
            "GetTlsCertificate" | "CreateUpload" | "WriteUpload" | "GetUpload" | "DeleteUpload" | "GetOperation"
        )
    })
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable, "certificate publication cannot be confirmed")
}

fn missing() -> S3Error {
    s3_error!(NoSuchKey, "operation not found")
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument, "invalid TLS publication or upload")
}

pub(in crate::admin::handlers) fn transport(req: &AdminRequest, store: &ECStore) -> S3Result<()> {
    require_native_tls(req)?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    if req.envelope().server_context().is_none()
        || !current_app_context().is_some_and(|current| Arc::ptr_eq(&current, &app))
        || !std::ptr::eq(app.object_store().as_ref(), store)
    {
        return Err(unavailable());
    }
    Ok(())
}

pub(in crate::admin::handlers) fn available(req: &AdminRequest, store: &ECStore) -> bool {
    transport(req, store).is_ok() && can_write_local_settings(store) && tls_publish::publication_enabled() && tls_path().is_ok()
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Input {
    resource_id: String,
    expected_target_revision: String,
    issuance_id: String,
    upload: String,
    #[serde(default, deserialize_with = "present_request_id", skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
}

impl Input {
    fn ids(&self) -> S3Result<(Uuid, Uuid)> {
        let upload = parse_tls_name(&self.upload)?;
        let issuance = Uuid::try_parse(&self.issuance_id).map_err(|_| invalid())?;
        let revision = &self.expected_target_revision;
        if self.resource_id != tls_publish::RESOURCE
            || issuance.is_nil()
            || issuance.to_string() != self.issuance_id
            || !(canonical_id(revision).is_some() || revision.strip_prefix("bootstrap-").is_some_and(valid_fingerprint))
        {
            return Err(invalid());
        }
        // Even callers without requestId can recover the operation for the
        // original single-use upload. The complete input still fences reuse.
        Ok((upload, request_id(self.request_id.as_deref())?.unwrap_or(upload)))
    }

    async fn publish(self, mut req: AdminRequest, uploads: ArchiveUploads, guard: WriteCommitGuard) -> S3Result<Value> {
        let (upload, id) = self.ids()?;
        let owner = caller_digest(&req)?;
        let store = uploads.store();
        ArchiveUploads::authorize_tls_operation(&req, store.clone()).await?;
        if let Some((receipt, revision)) = Receipt::load(store, owner, id).await? {
            if receipt.input != self {
                return Err(request_id_reused());
            }
            return receipt.reconcile(store, revision, &guard).await;
        }

        let archive = uploads.read(&mut req, upload).await?;
        let path = tls_path().map_err(|_| unavailable())?;
        let state = tls_publish::certificate_state(path.clone())
            .await
            .map_err(publication_error)?;
        if self.expected_target_revision != state.target_revision
            || state.last_issuance_id.is_some_and(|id| id.to_string() == self.issuance_id)
        {
            return Err(publication_error(PublishError::Conflict));
        }
        let receipt = Receipt::new(store.id, owner, id, self);
        let (mut receipt, request) = tokio::task::spawn_blocking(move || {
            let request = media::decode(&receipt.input, &archive.body, receipt.generation)?;
            Ok::<_, S3Error>((receipt, request))
        })
        .await
        .map_err(|_| unavailable())??;
        if guard.is_lock_lost() || archive.expires <= OffsetDateTime::now_utc() || !available(&req, store) {
            return Err(unavailable());
        }
        let revision = receipt.admit(store).await?;
        if let Err(error) = uploads.consume(&mut req, upload, archive.revision).await {
            receipt.outcome = Outcome::Failed;
            receipt.save(store, revision, &guard).await?;
            return Err(error);
        }
        if guard.is_lock_lost() {
            return Err(unavailable());
        }
        receipt.outcome = match tls_publish::publish(path, request).await {
            Ok(result) => receipt.published(&result)?,
            // A filesystem error may occur after the durable pointer rename.
            // Never publish again to determine whether that rename succeeded.
            Err(PublishError::Storage) => return receipt.reconcile(store, revision, &guard).await,
            Err(PublishError::Conflict) => Outcome::Conflict,
            Err(PublishError::Invalid | PublishError::Busy | PublishError::Disabled) => Outcome::Failed,
        };
        receipt.save(store, revision, &guard).await?;
        receipt.operation()
    }
}

fn valid_fingerprint(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|ch| ch.is_ascii_digit() || (b'a'..=b'f').contains(&ch))
}

#[async_trait::async_trait]
impl Operation for PublishTlsCertificateV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let uploads = ArchiveUploads::tls_publish(&mut req).await?;
        let store = uploads.store().clone();
        if !deployment_methods(&req, &store).await.contains(&"PublishTlsCertificate") {
            return Err(unavailable());
        }
        let input = read_limited_json_body::<Input>(&mut req, 16 * 1024).await?;
        spawn_detached_mutation_owner(async move {
            let result = with_config_object_write_lock(store, uploads.lock(), move |guard| input.publish(req, uploads, guard))
                .await
                .map_err(|_| unavailable())??;
            owned_json_response(StatusCode::OK, &result)
        })
        .await
        .map_err(|_| unavailable())?
    }
}

pub(in crate::admin::handlers) async fn read_operation(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    name: &str,
) -> S3Result<Option<Value>> {
    let Some(raw) = name.strip_prefix(PREFIX) else { return Ok(None) };
    let id = canonical_id(raw).ok_or_else(missing)?;
    if !req.body_is_known_empty() {
        return Err(invalid());
    }
    let uploads = ArchiveUploads::authorize_tls_operation(req, store.clone()).await?;
    let owner = caller_digest(req)?;
    let value = with_config_object_write_lock(store.clone(), uploads.lock(), move |guard| async move {
        let store = uploads.store();
        let (receipt, revision) = Receipt::load(store, owner, id).await?.ok_or_else(missing)?;
        receipt.reconcile(store, revision, &guard).await
    })
    .await
    .map_err(|_| unavailable())??;
    ArchiveUploads::authorize_tls_operation(req, store.clone()).await?;
    Ok(Some(value))
}

#[cfg(test)]
mod tests;
