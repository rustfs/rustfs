// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Neither an irreversible removal nor a one-time plaintext response can
//! be replayed from a receipt. In particular, never record the data key in
//! an Operation, an error or an audit entry.

use super::{
    AdminRequest, AdminResourceScope, AdminResponse, AppContext, KmsAdminAudit, KmsAdminOperation, KmsAdminSnapshot,
    KmsServiceStatus, Operation, app_context_from_envelope, authenticate_settings_request,
    authorize_authenticated_admin_envelope_with_context_and_scope,
    keys::{key_id, valid_id},
    metadata::{revision, supported},
    owned_json_response,
    write::{refusal, reply},
};
use crate::admin::{
    handlers::{
        admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body},
        kms_dynamic::{kms_config_is_unchanged, load_kms_config_from_store},
        recovery_identity,
    },
    runtime_sources::current_object_store_handle,
};
use crate::storage::helper::spawn_detached_mutation_owner;
use base64_simd::STANDARD;
use http::StatusCode;
use matchit::Params;
use rustfs_kms::{
    KmsAuditOperation, KmsBackend, KmsError,
    types::{GenerateDataKeyRequest, GenerateDataKeyResponse, KeySpec},
};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::{
    Deserialize, Serialize,
    de::{Error as _, MapAccess, Visitor},
};
use std::{collections::HashMap, fmt, sync::Arc};
use zeroize::Zeroizing;

#[derive(Clone, Copy)]
pub(in crate::admin::handlers) enum OneShotKmsV5Handler {
    Destroy,
    GenerateDataKey,
}

impl OneShotKmsV5Handler {
    fn details(self) -> (&'static str, &'static str, KmsAction) {
        match self {
            Self::Destroy => ("DestroyKmsKey", ":destroy", KmsAction::DeleteKeyAction),
            Self::GenerateDataKey => ("GenerateDataKey", ":generateDataKey", KmsAction::GenerateDataKeyAction),
        }
    }

    fn supported(self, snapshot: &KmsAdminSnapshot) -> bool {
        let Some(service) = snapshot.service.as_ref() else { return false };
        match self {
            Self::Destroy => supported(snapshot) && service.supports_conditional_destruction(),
            // These providers generate one local key. The existing AWS adapter
            // retries its remote GenerateDataKey request and is not eligible.
            Self::GenerateDataKey => {
                snapshot.status == KmsServiceStatus::Running
                    && matches!(
                        snapshot.backend,
                        Some(KmsBackend::Local | KmsBackend::Static | KmsBackend::VaultKv2 | KmsBackend::VaultTransit)
                    )
                    && service.backend_capabilities().generate_data_key
            }
        }
    }
}

pub(in crate::admin::handlers) fn retain_one_shot_methods(req: &AdminRequest, methods: &mut Vec<&'static str>) {
    let snapshot = app_context_from_envelope(req.envelope()).map(|app| app.kms().handle().admin_snapshot(false));
    for operation in [OneShotKmsV5Handler::Destroy, OneShotKmsV5Handler::GenerateDataKey] {
        if !snapshot.as_ref().is_some_and(|state| operation.supported(state)) {
            methods.retain(|method| *method != operation.details().0);
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Destroy {
    etag: String,
    confirm_key_id: String,
}

#[derive(Deserialize)]
enum Spec {
    #[serde(rename = "AES_256")]
    Aes256,
    #[serde(rename = "AES_128")]
    Aes128,
    #[serde(rename = "CHACHA20")]
    ChaCha20,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Generate {
    key_spec: Spec,
    #[serde(default, deserialize_with = "unique_context")]
    encryption_context: HashMap<String, String>,
}

fn unique_context<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<HashMap<String, String>, D::Error> {
    struct Context;

    impl<'de> Visitor<'de> for Context {
        type Value = HashMap<String, String>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a map of unique encryption-context strings")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut values = HashMap::new();
            while let Some((key, value)) = map.next_entry::<String, String>()? {
                if values.insert(key, value).is_some() {
                    return Err(M::Error::custom("duplicate encryption context key"));
                }
            }
            Ok(values)
        }
    }
    decoder.deserialize_map(Context)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DataKey<'a> {
    key_id: &'a str,
    plaintext_key: &'a str,
    ciphertext_blob: &'a str,
}

fn data_key_response(generated: GenerateDataKeyResponse, length: usize) -> S3Result<AdminResponse> {
    let plaintext = Zeroizing::new(generated.plaintext_key);
    if !valid_id(&generated.key_id) || plaintext.len() != length || generated.ciphertext_blob.is_empty() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let encoded = Zeroizing::new(STANDARD.encode_to_string(plaintext.as_slice()));
    owned_json_response(
        StatusCode::OK,
        &DataKey {
            key_id: &generated.key_id,
            plaintext_key: &encoded,
            ciphertext_blob: &STANDARD.encode_to_string(&generated.ciphertext_blob),
        },
    )
}

async fn generate(app: Arc<AppContext>, id: String, body: Generate, audit: KmsAdminAudit) -> S3Result<AdminResponse> {
    let snapshot = app.kms().handle().admin_snapshot(false);
    if !OneShotKmsV5Handler::GenerateDataKey.supported(&snapshot) {
        audit.finish_with_class(KmsAdminOperation::GenerateDataKey, Some("service_unavailable"));
        return Err(s3_error!(PreconditionFailed));
    }
    let service = snapshot.service.ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let key_spec = match body.key_spec {
        Spec::Aes256 => KeySpec::Aes256,
        Spec::Aes128 => KeySpec::Aes128,
        Spec::ChaCha20 => KeySpec::ChaCha20,
    };
    let length = key_spec.key_size();
    let result = service
        .generate_data_key(GenerateDataKeyRequest {
            key_id: id.clone(),
            key_spec,
            encryption_context: body.encryption_context,
        })
        .await;
    audit.finish(KmsAdminOperation::GenerateDataKey, Some(&id), result.as_ref().err());
    match result {
        Ok(data) => data_key_response(data, length),
        Err(error) => reply(refusal(&error)?),
    }
}

async fn destroy(
    app: Arc<AppContext>,
    id: String,
    expected: [u8; 32],
    confirmation: String,
    audit: KmsAdminAudit,
) -> S3Result<AdminResponse> {
    let store = app.object_store();
    let manager = app.kms().handle();
    let mut guard = manager.admin_write().await;
    let snapshot = guard.admin_snapshot(false);
    // The installed bucket checker consults the published object store.
    // Don't combine another server's bucket references with this request.
    if !OneShotKmsV5Handler::Destroy.supported(&snapshot)
        || current_object_store_handle().is_none_or(|active| !Arc::ptr_eq(&active, &store))
    {
        audit.reject_key_control(KmsAuditOperation::DeleteKey, &id, "service_unavailable");
        return Err(s3_error!(PreconditionFailed));
    }
    let current = manager.get_config().await;
    let persisted = load_kms_config_from_store(store).await.ok().flatten();
    if !current.as_ref().zip(persisted.as_ref()).is_some_and(|(live, saved)| {
        kms_config_is_unchanged(live, saved)
            && live.default_key_id.as_ref() == snapshot.service.as_ref().and_then(|service| service.get_default_key_id())
    }) {
        audit.reject_key_control(KmsAuditOperation::DeleteKey, &id, "service_unavailable");
        return Err(s3_error!(ServiceUnavailable));
    }
    match guard.destroy_local_key(&id, &expected, &confirmation, audit.context()).await {
        Ok(Some(())) => owned_json_response(StatusCode::OK, &serde_json::json!({})),
        Ok(None) => Err(etag_mismatch()),
        Err(KmsError::KeyStillReferenced { .. }) => Err(s3_error!(PreconditionFailed)),
        Err(error) => reply(refusal(&error)?),
    }
}

#[async_trait::async_trait]
impl Operation for OneShotKmsV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let (name, suffix, action) = self.details();
        let id = key_id(
            req.uri()
                .path()
                .strip_suffix(suffix)
                .ok_or_else(|| s3_error!(InvalidArgument))?,
        )?;
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        let audit = KmsAdminAudit::from_envelope(req.envelope(), caller);
        let allowed = authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            caller,
            info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
            vec![Action::KmsAction(action)],
            AdminResourceScope::kms_key(&id),
        )
        .await;
        match self {
            Self::Destroy => audit.gate(allowed, KmsAuditOperation::DeleteKey, Some(&id))?,
            Self::GenerateDataKey => audit.gate_admin(allowed, KmsAdminOperation::GenerateDataKey, Some(&id))?,
        }
        recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
        if !deployment_methods(&req, &store).await.contains(&name) {
            match self {
                Self::Destroy => audit.reject_key_control(KmsAuditOperation::DeleteKey, &id, "service_unavailable"),
                Self::GenerateDataKey => audit.finish_with_class(KmsAdminOperation::GenerateDataKey, Some("service_unavailable")),
            }
            return Err(s3_error!(PreconditionFailed));
        }
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        match self {
            Self::Destroy => {
                let body: Destroy = read_limited_json_body(&mut req, 16 * 1024).await?;
                let expected = revision(&body.etag)?;
                if body.confirm_key_id != id {
                    audit.reject_key_control(KmsAuditOperation::DeleteKey, &id, "invalid_operation");
                    return Err(s3_error!(InvalidArgument));
                }
                spawn_detached_mutation_owner(destroy(app, id, expected, body.confirm_key_id, audit))
                    .await
                    .map_err(|_| s3_error!(ServiceUnavailable))?
            }
            Self::GenerateDataKey => {
                let body: Generate = read_limited_json_body(&mut req, 16 * 1024).await?;
                generate(app, id, body, audit).await
            }
        }
    }
}

#[cfg(test)]
mod tests;
