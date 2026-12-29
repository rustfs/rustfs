// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! KMS dynamic configuration admin API handlers

use super::kms_audit::{KmsAdminAudit, KmsAdminOperation};
use crate::admin::auth::validate_admin_request;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    AppContext, app_context_from_envelope, current_app_context, current_kms_runtime_service_manager,
    current_notification_system_for_context, current_object_store_handle_for_context,
    current_or_init_kms_runtime_service_manager,
};
use crate::admin::storage_api::config::{read_admin_config, save_admin_config};
use crate::admin::storage_api::ecstore_topology::is_dist_erasure;
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::storage_api::s3::{S3ErrorCode, error as admin_s3_error};
use crate::auth::{check_key_valid, get_session_token};
use crate::server::ADMIN_PREFIX;
use futures::future::BoxFuture;
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_kms::{
    ConfigureKmsRequest, ConfigureKmsResponse, KmsConfig, KmsConfigSummary, KmsServiceStatus, KmsStatusResponse, StartKmsRequest,
    StartKmsResponse, StopKmsResponse,
};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{Body, S3Result, s3_error};
use sha2::{Digest, Sha256};
use std::future::Future;
use std::sync::Arc;
use tracing::{Instrument, error, info, warn};

/// Path to store KMS configuration in the cluster metadata
const KMS_CONFIG_PATH: &str = "config/kms_config.json";

pub(super) mod default_key;
pub(crate) mod reload_v5;
const STATIC_KMS_LOCAL_CONFIG_REQUIRED: &str =
    "Static KMS must be configured through RUSTFS_KMS_STATIC_SECRET_KEY or RUSTFS_KMS_STATIC_SECRET_KEY_FILE";
const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_KMS: &str = "kms";
const EVENT_ADMIN_KMS_DYNAMIC_STATE: &str = "admin_kms_dynamic_state";
/// Substituted for every secret value before a configuration is fingerprinted,
/// so the digest depends on the shape of the configuration and never on key
/// material an operator could recover by replaying candidate secrets.
const REDACTED_CONFIG_VALUE: &str = "[redacted]";
/// Configuration field names carrying secrets. Matched at any depth so a
/// backend that nests its credentials cannot leak them into the fingerprint.
const REDACTED_CONFIG_FIELDS: [&str; 6] = ["token", "secret_key", "secret_id", "master_key", "password", "client_secret"];

fn kms_service_manager_from_context() -> std::sync::Arc<rustfs_kms::KmsServiceManager> {
    current_kms_runtime_service_manager().unwrap_or_else(|| {
        warn!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            event = "kms_service_manager_fallback",
            result = "service_manager_fallback_initialized",
            "admin kms dynamic state"
        );
        current_or_init_kms_runtime_service_manager()
    })
}

fn token_is_blank(auth_method: &rustfs_kms::config::VaultAuthMethod) -> bool {
    matches!(
        auth_method,
        rustfs_kms::config::VaultAuthMethod::Token { token } if token.trim().is_empty()
    )
}

fn existing_vault_auth(config: &KmsConfig) -> Option<rustfs_kms::config::VaultAuthMethod> {
    match &config.backend_config {
        rustfs_kms::config::BackendConfig::VaultKv2(vault) => Some(vault.auth_method.clone()),
        rustfs_kms::config::BackendConfig::VaultTransit(vault) => Some(vault.auth_method.clone()),
        rustfs_kms::config::BackendConfig::Local(_) => None,
        rustfs_kms::config::BackendConfig::Static(_) => None,
        // AWS credentials come from the aws-config chain, not from KMS config.
        rustfs_kms::config::BackendConfig::Aws(_) => None,
    }
}

fn kms_configure_actions() -> Vec<Action> {
    vec![Action::KmsAction(KmsAction::ConfigureAction)]
}

fn kms_service_control_actions() -> Vec<Action> {
    vec![Action::KmsAction(KmsAction::ServiceControlAction)]
}

/// Describe a JSON decode failure by category and position only. serde's own
/// message includes the offending scalar, which for KMS configuration requests
/// can be credential material and would otherwise reach logs and HTTP bodies.
fn sanitized_json_decode_error(error: &serde_json::Error) -> String {
    format!("{:?} at line {}, column {}", error.classify(), error.line(), error.column())
}

// A remote KMS administrator may reuse operator-provisioned files, but cannot
// select new files or redirect the credentials read from them.
struct VaultConnection<'a> {
    address: &'a str,
    namespace: Option<&'a str>,
    auth: &'a rustfs_kms::VaultAuthMethod,
    tls: Option<&'a rustfs_kms::config::TlsConfig>,
}

fn vault_connection(config: &KmsConfig) -> Option<VaultConnection<'_>> {
    match &config.backend_config {
        rustfs_kms::BackendConfig::VaultKv2(vault) => Some(VaultConnection {
            address: &vault.address,
            namespace: vault.namespace.as_deref(),
            auth: &vault.auth_method,
            tls: vault.tls.as_ref(),
        }),
        rustfs_kms::BackendConfig::VaultTransit(vault) => Some(VaultConnection {
            address: &vault.address,
            namespace: vault.namespace.as_deref(),
            auth: &vault.auth_method,
            tls: vault.tls.as_ref(),
        }),
        _ => None,
    }
}

fn vault_auth_uses_file(auth: &rustfs_kms::VaultAuthMethod) -> bool {
    use rustfs_kms::VaultAuthMethod;
    matches!(
        auth,
        VaultAuthMethod::AppRole {
            secret_id_file: Some(_),
            ..
        } | VaultAuthMethod::Kubernetes { .. }
            | VaultAuthMethod::TokenFile { .. }
    )
}

fn same_vault_file_auth(requested: &rustfs_kms::VaultAuthMethod, existing: &rustfs_kms::VaultAuthMethod) -> bool {
    use rustfs_kms::VaultAuthMethod;
    match (requested, existing) {
        (
            VaultAuthMethod::AppRole {
                role_id,
                secret_id_file,
                mount,
                ..
            },
            VaultAuthMethod::AppRole {
                role_id: old_role,
                secret_id_file: old_file,
                mount: old_mount,
                ..
            },
        ) => role_id == old_role && secret_id_file == old_file && mount == old_mount,
        (
            VaultAuthMethod::Kubernetes {
                role, jwt_path, mount, ..
            },
            VaultAuthMethod::Kubernetes {
                role: old_role,
                jwt_path: old_path,
                mount: old_mount,
                ..
            },
        ) => role == old_role && jwt_path == old_path && mount == old_mount,
        (VaultAuthMethod::TokenFile { path, .. }, VaultAuthMethod::TokenFile { path: old_path, .. }) => path == old_path,
        _ => false,
    }
}

fn validate_vault_local_file_access(
    requested: &KmsConfig,
    existing: Option<&KmsConfig>,
    inherited_auth: bool,
) -> Result<(), String> {
    let Some(requested) = vault_connection(requested) else {
        return Ok(());
    };
    let auth_file = vault_auth_uses_file(requested.auth);
    let tls_files = requested
        .tls
        .is_some_and(|tls| tls.ca_cert_path.is_some() || tls.client_cert_path.is_some() || tls.client_key_path.is_some());
    if !auth_file && !tls_files && !inherited_auth {
        return Ok(());
    }
    let error = "Vault server-local files and reused credentials must retain their operator-configured connection";
    let existing = existing.and_then(vault_connection).ok_or_else(|| error.to_string())?;
    if requested.address != existing.address || requested.namespace != existing.namespace {
        return Err(error.to_string());
    }
    if auth_file && !same_vault_file_auth(requested.auth, existing.auth) {
        return Err(error.to_string());
    }
    let tls_settings = |tls: Option<&rustfs_kms::config::TlsConfig>| {
        tls.map(|tls| {
            (
                tls.ca_cert_path.clone(),
                tls.client_cert_path.clone(),
                tls.client_key_path.clone(),
                tls.skip_verify,
            )
        })
        .unwrap_or_default()
    };
    if tls_settings(requested.tls) != tls_settings(existing.tls) {
        return Err(error.to_string());
    }
    Ok(())
}

fn inherit_existing_vault_tls_paths(request: &mut ConfigureKmsRequest, existing_config: Option<&KmsConfig>) {
    let Some(existing) = existing_config.and_then(vault_connection) else {
        return;
    };
    let Some(existing_tls) = existing.tls else {
        return;
    };
    let (address, namespace, ca_cert_path, client_cert_path, client_key_path) = match request {
        ConfigureKmsRequest::VaultKv2(req) => (
            req.address.as_str(),
            req.namespace.as_deref(),
            &mut req.ca_cert_path,
            &mut req.client_cert_path,
            &mut req.client_key_path,
        ),
        ConfigureKmsRequest::VaultTransit(req) => (
            req.address.as_str(),
            req.namespace.as_deref(),
            &mut req.ca_cert_path,
            &mut req.client_cert_path,
            &mut req.client_key_path,
        ),
        ConfigureKmsRequest::Local(_) | ConfigureKmsRequest::Static(_) | ConfigureKmsRequest::Aws(_) => return,
    };
    if address != existing.address || namespace != existing.namespace {
        return;
    }
    let inherit_path = |target: &mut Option<String>, source: Option<&std::path::PathBuf>| {
        if target.as_deref().is_none_or(|value| value.trim().is_empty())
            && let Some(path) = source.and_then(|p| p.to_str())
        {
            *target = Some(path.to_owned());
        }
    };
    inherit_path(ca_cert_path, existing_tls.ca_cert_path.as_ref());
    inherit_path(client_cert_path, existing_tls.client_cert_path.as_ref());
    inherit_path(client_key_path, existing_tls.client_key_path.as_ref());
}

fn normalize_configure_request_secrets(
    request: &mut ConfigureKmsRequest,
    existing_config: Option<&KmsConfig>,
) -> Result<(), String> {
    if existing_config.is_some_and(|config| matches!(&config.backend_config, rustfs_kms::BackendConfig::Local(_)))
        && !matches!(request, ConfigureKmsRequest::Local(_))
    {
        return Err("Changing from the Local KMS backend is not supported".to_string());
    }

    if let ConfigureKmsRequest::Local(request) = request
        && let Some(KmsConfig {
            backend_config: rustfs_kms::BackendConfig::Local(existing),
            allow_insecure_dev_defaults,
            ..
        }) = existing_config
    {
        if request.key_dir != existing.key_dir {
            return Err("Changing the Local KMS key directory is not supported".to_string());
        }
        match request.file_permissions {
            Some(permissions) if Some(permissions) != existing.file_permissions => {
                return Err("Changing Local KMS file permissions is not supported".to_string());
            }
            None => request.file_permissions = existing.file_permissions,
            Some(_) => {}
        }
        if request.master_key.as_deref().is_some_and(|master_key| !master_key.is_empty()) {
            return Err("Changing the Local KMS master key is not supported".to_string());
        }
        request.master_key.clone_from(&existing.master_key);
        request.allow_insecure_dev_defaults = Some(*allow_insecure_dev_defaults);
    }

    // `/kms/service-status` redacts server-local Vault TLS file paths to booleans,
    // so Console updates (e.g., setting default_key_id) omit those path fields.
    // Carry forward the existing operator-configured paths when targeting the
    // unchanged Vault connection.
    inherit_existing_vault_tls_paths(request, existing_config);

    let needs_existing_auth = match request {
        ConfigureKmsRequest::VaultKv2(req) => token_is_blank(&req.auth_method),
        ConfigureKmsRequest::VaultTransit(req) => token_is_blank(&req.auth_method),
        ConfigureKmsRequest::Local(_) => false,
        ConfigureKmsRequest::Static(_) => false,
        // AWS credentials come from the aws-config chain, so there is nothing
        // to carry over from the existing configuration.
        ConfigureKmsRequest::Aws(_) => false,
    };

    if !needs_existing_auth {
        return validate_vault_local_file_access(&request.to_kms_config(), existing_config, false);
    }

    let existing_auth = existing_config
        .and_then(existing_vault_auth)
        .ok_or_else(|| "Vault token is required when no existing KMS credentials are available".to_string())?;

    match request {
        ConfigureKmsRequest::VaultKv2(req) => req.auth_method = existing_auth,
        ConfigureKmsRequest::VaultTransit(req) => req.auth_method = existing_auth,
        ConfigureKmsRequest::Local(_) => {}
        ConfigureKmsRequest::Static(_) => {}
        ConfigureKmsRequest::Aws(_) => {}
    }

    validate_vault_local_file_access(&request.to_kms_config(), existing_config, true)
}

/// Apply exactly the same credential inheritance and path restrictions as the
/// existing dynamic service. Never forward provider errors to the caller.
pub(super) fn prepare_configuration(mut request: ConfigureKmsRequest, existing: Option<&KmsConfig>) -> S3Result<KmsConfig> {
    normalize_configure_request_secrets(&mut request, existing).map_err(|_| s3_error!(InvalidArgument))?;
    ensure_kms_request_persistable(&request).map_err(|_| s3_error!(PreconditionFailed))?;
    let config = request.to_kms_config();
    config.validate().map_err(|_| s3_error!(InvalidArgument))?;
    Ok(config)
}

fn ensure_kms_config_persistable(config: &KmsConfig) -> Result<(), String> {
    if matches!(&config.backend_config, rustfs_kms::BackendConfig::Static(_)) {
        return Err(STATIC_KMS_LOCAL_CONFIG_REQUIRED.to_string());
    }
    Ok(())
}

fn ensure_kms_request_persistable(request: &ConfigureKmsRequest) -> Result<(), String> {
    if matches!(request, ConfigureKmsRequest::Static(_)) {
        return Err(STATIC_KMS_LOCAL_CONFIG_REQUIRED.to_string());
    }
    Ok(())
}

/// Save KMS configuration to cluster storage
fn save_kms_config(config: &KmsConfig) -> BoxFuture<'_, Result<(), String>> {
    Box::pin(
        async move {
            ensure_kms_config_persistable(config)?;

            let context = current_app_context();
            let Some(store) = current_object_store_handle_for_context(context.as_deref()) else {
                return Err("Storage layer not initialized".to_string());
            };

            let data = seal_persisted_kms_config(config, rustfs_kms::config_secret::config_secret_from_env().as_deref())?;

            save_admin_config(store, KMS_CONFIG_PATH, data)
                .await
                .map_err(|e| format!("Failed to save KMS config to storage: {e}"))?;

            info!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_KMS,
                event = "kms_config_persisted",
                storage_path = KMS_CONFIG_PATH,
                state = "config_persisted",
                "admin kms dynamic state"
            );
            Ok(())
        }
        .instrument(tracing::info_span!("save_kms_config")),
    )
}

/// Serialize a config for persistence, sealing its secret fields when the
/// per-node config secret is set.
///
/// Without a secret this is warn-only by contract: existing clusters persist
/// plaintext exactly as before, and the warning names the exposed fields.
fn seal_persisted_kms_config(config: &KmsConfig, config_secret: Option<&str>) -> Result<Vec<u8>, String> {
    if let Some(secret) = config_secret {
        rustfs_kms::config_secret::ensure_config_secret_is_independent(secret, config).map_err(|e| e.to_string())?;
    }
    let mut document = serde_json::to_value(config).map_err(|e| format!("Failed to serialize KMS config: {e}"))?;
    let seal_outcome = rustfs_kms::config_secret::seal_config_secrets(&mut document, config_secret)
        .map_err(|e| format!("Failed to seal KMS config secrets: {e}"))?;
    if !seal_outcome.plaintext.is_empty() {
        warn!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            event = "kms_config_secret_unset",
            exposed_fields = ?seal_outcome.plaintext,
            state = "persisting_plaintext_secrets",
            "persisted KMS configuration carries cleartext secrets; set RUSTFS_KMS_CONFIG_SECRET on every node to seal them"
        );
    }
    serde_json::to_vec(&document).map_err(|e| format!("Failed to serialize KMS config: {e}"))
}

/// Unseal any sealed secret fields of the persisted config document.
///
/// Returns the opened bytes plus the outcome (which fields were sealed vs
/// still plaintext). Fails closed: a sealed field with a missing or wrong
/// `RUSTFS_KMS_CONFIG_SECRET` is a load error, never treated as plaintext.
fn open_persisted_kms_config(
    data: &[u8],
    config_secret: Option<&str>,
) -> Result<(Vec<u8>, rustfs_kms::config_secret::ConfigSecretOutcome), String> {
    let mut document: serde_json::Value = serde_json::from_slice(data).map_err(|e| e.to_string())?;
    let outcome = rustfs_kms::config_secret::open_config_secrets(&mut document, config_secret).map_err(|e| e.to_string())?;
    let bytes = serde_json::to_vec(&document).map_err(|e| e.to_string())?;
    Ok((bytes, outcome))
}

fn decode_persisted_kms_config(data: &[u8]) -> serde_json::Result<(KmsConfig, bool)> {
    // The observing loader warns about fields this build ignores, per the
    // repository unknown-field rule for compatibility-bound formats.
    let mut config: KmsConfig = rustfs_kms::config::kms_config_from_persisted_json(data)?;
    // The immediate-deletion gate is per-server operator state, never stored,
    // so a config loaded from cluster storage still has to pick it up here.
    config.allow_immediate_deletion = rustfs_kms::config::allow_immediate_deletion_from_env();
    let value: serde_json::Value = serde_json::from_slice(data)?;
    let is_missing_development_flag = value
        .as_object()
        .is_some_and(|object| !object.contains_key("allow_insecure_dev_defaults"));
    let mut uses_legacy_local_defaults = false;

    if is_missing_development_flag
        && matches!(&config.backend_config, rustfs_kms::BackendConfig::Local(_))
        && config.validate().is_err()
    {
        // RUSTFS_COMPAT_TODO(rustfs-5063): Remove after pre-beta.9 configurations are rewritten with this field.
        // Pre-beta.9 persisted Local KMS configurations predate the explicit
        // development-default flag.
        config.allow_insecure_dev_defaults = true;
        if config.validate().is_ok() {
            uses_legacy_local_defaults = true;
        } else {
            config.allow_insecure_dev_defaults = false;
        }
    }

    Ok((config, uses_legacy_local_defaults))
}

#[derive(Debug, thiserror::Error)]
pub enum KmsConfigLoadError {
    #[error("storage layer is not initialized")]
    StorageUnavailable,
    #[error("failed to read persisted KMS configuration: {0}")]
    StorageRead(#[source] StorageError),
    #[error("failed to unseal persisted KMS configuration: {0}")]
    Unseal(String),
    #[error("failed to decode persisted KMS configuration: {0}")]
    Decode(#[source] serde_json::Error),
}

fn load_kms_config_with<'a, Read, ReadFuture>(read: Read) -> BoxFuture<'a, Result<Option<KmsConfig>, KmsConfigLoadError>>
where
    Read: FnOnce() -> ReadFuture,
    ReadFuture: Future<Output = Result<Vec<u8>, StorageError>> + Send + 'a,
{
    let read_fut = read();
    Box::pin(async move {
        match read_fut.await {
            Ok(data) => {
                let (data, unseal_outcome) =
                    match open_persisted_kms_config(&data, rustfs_kms::config_secret::config_secret_from_env().as_deref()) {
                        Ok(opened) => opened,
                        Err(e) => {
                            error!(
                                event = "kms_config_unseal_failed",
                                component = LOG_COMPONENT_ADMIN,
                                subsystem = LOG_SUBSYSTEM_KMS,
                                result = "config_unseal_failed",
                                storage_path = KMS_CONFIG_PATH,
                                error = %e,
                                "admin kms dynamic state"
                            );
                            return Err(KmsConfigLoadError::Unseal(e));
                        }
                    };
                if !unseal_outcome.plaintext.is_empty() {
                    warn!(
                        event = "kms_config_secret_unset",
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_KMS,
                        state = "loaded_plaintext_secrets",
                        exposed_fields = ?unseal_outcome.plaintext,
                        "persisted KMS configuration carries cleartext secrets; set RUSTFS_KMS_CONFIG_SECRET on every node and re-save to seal them"
                    );
                }
                match decode_persisted_kms_config(&data) {
                    Ok((config, is_legacy_local)) => {
                        if is_legacy_local {
                            warn!(
                                event = "kms_legacy_local_config_loaded",
                                component = LOG_COMPONENT_ADMIN,
                                subsystem = LOG_SUBSYSTEM_KMS,
                                state = "legacy_config_accepted",
                                storage_path = KMS_CONFIG_PATH,
                                "admin kms dynamic state"
                            );
                        }
                        info!(
                            event = "kms_config_loaded",
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_KMS,
                            state = "config_loaded",
                            storage_path = KMS_CONFIG_PATH,
                            "admin kms dynamic state"
                        );
                        Ok(Some(config))
                    }
                    Err(e) => {
                        error!(
                            event = "kms_config_deserialize_failed",
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_KMS,
                            result = "config_deserialize_failed",
                            storage_path = KMS_CONFIG_PATH,
                            error = %e,
                            "admin kms dynamic state"
                        );
                        Err(KmsConfigLoadError::Decode(e))
                    }
                }
            }
            Err(e) => {
                // Config not found is normal on first run: `read_config` maps a missing or
                // empty config object to `ConfigNotFound`, so that variant is the only
                // "absent" signal reaching here. Every other not-found variant (disk,
                // volume, bucket) means degraded storage and must stay a warning.
                if matches!(e, StorageError::ConfigNotFound) {
                    info!(
                        event = "kms_config_loaded",
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_KMS,
                        state = "not_found",
                        storage_path = KMS_CONFIG_PATH,
                        "admin kms dynamic state"
                    );
                    Ok(None)
                } else {
                    warn!(
                        event = "kms_config_load_failed",
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_KMS,
                        result = "config_load_failed",
                        storage_path = KMS_CONFIG_PATH,
                        error = %e,
                        "admin kms dynamic state"
                    );
                    Err(KmsConfigLoadError::StorageRead(e))
                }
            }
        }
    })
}

/// Load KMS configuration through an explicitly initialized cluster store.
pub fn load_kms_config_from_store(store: Arc<ECStore>) -> BoxFuture<'static, Result<Option<KmsConfig>, KmsConfigLoadError>> {
    Box::pin(
        load_kms_config_with(|| read_admin_config(store, KMS_CONFIG_PATH))
            .instrument(tracing::info_span!("load_kms_config_from_store")),
    )
}

/// Load KMS configuration through the running server context.
pub fn load_kms_config() -> BoxFuture<'static, Option<KmsConfig>> {
    Box::pin(
        async move {
            let context = current_app_context();
            let Some(store) = current_object_store_handle_for_context(context.as_deref()) else {
                warn!(
                    event = "kms_config_load_skipped",
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    result = "config_load_skipped",
                    reason = "storage_uninitialized",
                    "admin kms dynamic state"
                );
                return None;
            };

            load_kms_config_from_store(store).await.ok().flatten()
        }
        .instrument(tracing::info_span!("load_kms_config")),
    )
}

fn redact_config_secrets(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(object) => {
            for (key, field) in object.iter_mut() {
                if REDACTED_CONFIG_FIELDS.contains(&key.as_str()) {
                    *field = serde_json::Value::String(REDACTED_CONFIG_VALUE.to_string());
                } else {
                    redact_config_secrets(field);
                }
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(redact_config_secrets),
        _ => {}
    }
}

/// Serialize with object keys ordered so two nodes holding the same
/// configuration always hash the same bytes, whatever their map iteration order.
fn write_canonical_json(value: &serde_json::Value, out: &mut String) {
    match value {
        serde_json::Value::Object(object) => {
            let mut keys = object.keys().collect::<Vec<_>>();
            keys.sort_unstable();
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::Value::String(key.clone()).to_string());
                out.push(':');
                write_canonical_json(&object[key], out);
            }
            out.push('}');
        }
        serde_json::Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

fn redacted_canonical_config(config: &KmsConfig) -> Option<String> {
    let mut value = serde_json::to_value(config).ok()?;
    redact_config_secrets(&mut value);
    let mut canonical = String::new();
    write_canonical_json(&value, &mut canonical);
    Some(canonical)
}

/// Fingerprint of a KMS configuration in its persisted form, with every secret
/// replaced before hashing.
///
/// Comparing fingerprints across nodes makes a configuration split visible
/// without exposing what any node is configured with. Redaction is deliberate:
/// two nodes holding the same backend with different credentials fingerprint
/// alike, which is the price of a digest that is safe to report.
pub fn kms_config_fingerprint(config: &KmsConfig) -> Option<String> {
    let canonical = redacted_canonical_config(config)?;
    Some(hex_simd::encode_to_string(
        Sha256::digest(canonical.as_bytes()),
        hex_simd::AsciiCase::Lower,
    ))
}

/// Fingerprint of the configuration this node is currently running.
///
/// `None` when KMS has never been configured on this node, which is itself a
/// divergence from a cluster that has.
pub fn current_kms_config_fingerprint() -> BoxFuture<'static, Option<String>> {
    Box::pin(async move { kms_config_fingerprint(&kms_service_manager_from_context().get_config().await?) })
}

pub(super) fn kms_config_is_unchanged(current: &KmsConfig, candidate: &KmsConfig) -> bool {
    match (serde_json::to_vec(current), serde_json::to_vec(candidate)) {
        (Ok(current), Ok(candidate)) => current == candidate,
        _ => false,
    }
}

/// Re-read the cluster-persisted KMS configuration and switch this node to it.
///
/// Invoked on peers by the reload signal that a configure or reconfigure
/// request broadcasts, so that a runtime change reaches every node instead of
/// only the one that served the admin request.
pub fn reload_persisted_kms_config() -> BoxFuture<'static, Result<(), String>> {
    Box::pin(async move {
        let context = current_app_context();
        let Some(store) = current_object_store_handle_for_context(context.as_deref()) else {
            return Err(KmsConfigLoadError::StorageUnavailable.to_string());
        };
        reload_persisted_kms_config_from_store(store, kms_service_manager_from_context(), "peer_reload").await
    })
}

/// Whether a reload may return early because this node is already serving
/// exactly the persisted configuration.
///
/// Byte-identical configuration is not sufficient on its own. A node whose KMS
/// failed to start keeps its configuration and sits in `Error`, so comparing
/// only the bytes turned the documented recovery call
/// (`POST /rustfs/admin/v3/kms/reload`) into a no-op that reported success and
/// left the node down — including on every peer, which reaches this same
/// function through the reload broadcast (backlog#2369 P1). Any state other
/// than `Running` falls through to `reconfigure`, which starts the service when
/// none is running.
fn kms_reload_is_already_current(status: rustfs_kms::KmsServiceStatus, config_is_unchanged: bool) -> bool {
    matches!(status, rustfs_kms::KmsServiceStatus::Running) && config_is_unchanged
}

fn reload_persisted_kms_config_from_store(
    store: Arc<ECStore>,
    service_manager: Arc<rustfs_kms::KmsServiceManager>,
    operation: &'static str,
) -> BoxFuture<'static, Result<(), String>> {
    Box::pin(async move {
        let config = match load_kms_config_from_store(store).await {
            Ok(config) => config,
            Err(err) => {
                service_manager
                    .record_initialization_error(format!("Failed to load persisted KMS configuration: {err}"))
                    .await;
                return Err(err.to_string());
            }
        };
        let Some(config) = config else {
            return Err("no persisted KMS configuration is available".to_string());
        };

        let config_is_unchanged = service_manager
            .get_config()
            .await
            .is_some_and(|current| kms_config_is_unchanged(&current, &config));
        if kms_reload_is_already_current(service_manager.get_status().await, config_is_unchanged) {
            info!(
                event = "kms_service_state",
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_KMS,
                state = "already_current",
                operation,
                "admin kms dynamic state"
            );
            return Ok(());
        }

        service_manager.reconfigure(config).await.map_err(|err| {
            error!(
                event = "kms_service_state",
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_KMS,
                state = "reload_failed",
                operation,
                error = %err,
                "admin kms dynamic state"
            );
            format!("failed to apply persisted KMS configuration: {err}")
        })?;

        info!(
            event = "kms_service_state",
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            state = "reconfigured",
            operation,
            "admin kms dynamic state"
        );
        Ok(())
    })
}

/// Ask every peer to adopt the configuration that was just persisted.
///
/// Returns the hosts that did not converge. Reporting is best effort by
/// design: this node has already switched and KMS configuration has no quorum
/// or authoritative holder to roll back to, so refusing the local change would
/// trade a bounded divergence window for an outage.
fn broadcast_kms_config_reload() -> BoxFuture<'static, Vec<String>> {
    Box::pin(async move {
        let context = current_app_context();
        broadcast_kms_config_reload_for_context(context.as_deref()).await
    })
}

pub(super) fn broadcast_kms_config_reload_for_context(context: Option<&AppContext>) -> BoxFuture<'_, Vec<String>> {
    Box::pin(async move {
        let Some(notification_sys) = current_notification_system_for_context(context) else {
            return Vec::new();
        };

        let mut unconverged = Vec::new();
        for outcome in notification_sys.reload_kms_config().await {
            let Some(err) = outcome.err else {
                continue;
            };
            let host = if outcome.host.is_empty() {
                "<unknown>".to_string()
            } else {
                outcome.host
            };
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_KMS,
                event = "kms_peer_config_reload_failed",
                peer = %host,
                result = "peer_reload_failed",
                error = %err,
                "admin kms dynamic state"
            );
            unconverged.push(host);
        }
        unconverged
    })
}

/// Fold a best-effort peer reload result into the local outcome.
///
/// The local outcome stays successful whatever the peers reported: this node
/// has already switched, and a failed peer is named in the message so the
/// operator can act on the divergence instead of being told nothing happened.
fn local_success_with_peer_report(message: &str, unconverged: &[String]) -> (bool, String) {
    if unconverged.is_empty() {
        return (true, message.to_string());
    }
    (
        true,
        format!(
            "{message}. {} peer(s) did not reload the new configuration and keep serving their previous KMS configuration until they do: {}",
            unconverged.len(),
            unconverged.join(", ")
        ),
    )
}

/// What a node-local KMS backend means for a multi-node deployment
/// (backlog#2369 P7.4).
///
/// The Local backend keeps key material on each node's own disk and generates
/// its KDF salt per node, so two nodes derive different keys from the same
/// `master_key`. An object encrypted on node A cannot be decrypted on node B:
/// behind a load balancer that shows up as intermittent 500s on reads that
/// worked a moment earlier. The product decision to warn rather than refuse
/// stands; the generic "development only" warning simply never said what
/// actually goes wrong, so an operator had no way to connect the symptom to
/// the cause.
///
/// Returns the sentence to append to the configure response, or `None` when the
/// combination does not apply.
fn node_local_backend_warning(backend: &rustfs_kms::KmsBackend) -> BoxFuture<'_, Option<&'static str>> {
    Box::pin(async move {
        if !matches!(backend, rustfs_kms::KmsBackend::Local) || !is_dist_erasure().await {
            return None;
        }

        warn!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            event = "kms_node_local_backend_in_distributed_deployment",
            backend = rustfs_kms::KmsBackend::Local.as_str(),
            "The Local KMS backend stores key material on each node's own disk with a per-node salt, so objects \
             encrypted on one node cannot be decrypted on another. In a distributed deployment this surfaces as \
             intermittent 500s on reads behind a load balancer. Use Vault Transit, Vault KV2 or AWS KMS for a \
             multi-node deployment"
        );

        Some(
            "Warning: the Local KMS backend is node-local. Key material and its salt live on each node's own disk, so \
             objects encrypted on one node cannot be decrypted on another and reads behind a load balancer will fail \
             intermittently. Use Vault Transit, Vault KV2 or AWS KMS for a distributed deployment",
        )
    })
}

/// Append the node-local backend warning to a successful configure message.
fn with_node_local_backend_warning(message: String, warning: Option<&'static str>) -> String {
    match warning {
        Some(warning) => format!("{message}. {warning}"),
        None => message,
    }
}

pub fn register_kms_dynamic_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/kms/configure").as_str(),
        AdminOperation(&ConfigureKmsHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/kms/start").as_str(),
        AdminOperation(&StartKmsHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/kms/stop").as_str(),
        AdminOperation(&StopKmsHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/kms/service-status").as_str(),
        AdminOperation(&GetKmsStatusHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/kms/reconfigure").as_str(),
        AdminOperation(&ReconfigureKmsHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/kms/reload").as_str(),
        AdminOperation(&ReloadKmsHandler {}),
    )?;

    Ok(())
}

/// Configure KMS service handler
pub struct ConfigureKmsHandler;

#[async_trait::async_trait]
impl Operation for ConfigureKmsHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let audit = KmsAdminAudit::from_envelope(req.envelope(), &cred);

        audit.gate_admin(
            validate_admin_request(req.headers(), &cred, owner, false, kms_configure_actions(), req.envelope()).await,
            KmsAdminOperation::Configure,
            None,
        )?;

        let body = req
            .take_body()
            .store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|e| s3_error!(InvalidRequest, "failed to read request body: {}", e))?;

        let mut configure_request: ConfigureKmsRequest = if body.is_empty() {
            return Ok(AdminResponse::new(
                StatusCode::BAD_REQUEST,
                Body::from("Request body is required".to_string()),
            ));
        } else {
            match serde_json::from_slice(&body) {
                Ok(req) => req,
                Err(e) => {
                    error!(
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_KMS,
                        event = "kms_request_decode_failed",
                        operation = "configure",
                        result = "request_decode_failed",
                        error = %sanitized_json_decode_error(&e),
                        "admin kms dynamic state"
                    );
                    let message = format!("Invalid JSON ({})", sanitized_json_decode_error(&e));
                    return Ok(AdminResponse::new(StatusCode::BAD_REQUEST, Body::from(message)));
                }
            }
        };

        info!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            event = "kms_service_state",
            operation = "configure",
            state = "requested",
            "admin kms dynamic state"
        );

        let service_manager = kms_service_manager_from_context();
        let existing_config = service_manager.get_config().await;

        if let Err(e) = normalize_configure_request_secrets(&mut configure_request, existing_config.as_ref()) {
            return Ok(AdminResponse::new(StatusCode::BAD_REQUEST, Body::from(e)));
        }

        if let Err(e) = ensure_kms_request_persistable(&configure_request) {
            return Ok(AdminResponse::new(StatusCode::BAD_REQUEST, Body::from(e)));
        }

        // Convert request to KmsConfig
        let kms_config = configure_request.to_kms_config();

        let persisted_config = kms_config.clone();
        let node_local_warning = node_local_backend_warning(&kms_config.backend).await;
        let (success, message, status) = match service_manager
            .configure_with_persistence(kms_config, || async move {
                save_kms_config(&persisted_config)
                    .await
                    .map_err(|error| rustfs_kms::KmsError::backend_error(format!("Failed to persist KMS configuration: {error}")))
            })
            .await
        {
            Ok(()) => {
                let status = service_manager.get_status().await;
                info!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "configure",
                    state = "configured",
                    status = ?status,
                    "admin kms dynamic state"
                );
                let unconverged = broadcast_kms_config_reload().await;
                let (success, message) = local_success_with_peer_report("KMS configured successfully", &unconverged);
                audit.finish(KmsAdminOperation::Configure, None, None);
                (success, with_node_local_backend_warning(message, node_local_warning), status)
            }
            Err(e) => {
                let error_msg = format!("Failed to configure KMS: {e}");
                error!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "configure",
                    state = "configure_failed",
                    error = %e,
                    "admin kms dynamic state"
                );
                audit.finish(KmsAdminOperation::Configure, None, Some(&e));
                let status = service_manager.get_status().await;
                (false, error_msg, status)
            }
        };

        let response = ConfigureKmsResponse {
            success,
            message,
            status,
        };

        let json_response = match serde_json::to_string(&response) {
            Ok(json) => json,
            Err(e) => {
                error!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = EVENT_ADMIN_KMS_DYNAMIC_STATE,
                    operation = "configure",
                    result = "response_serialize_failed",
                    error = %e,
                    "admin kms dynamic state"
                );
                return Ok(AdminResponse::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Body::from("Serialization error".to_string()),
                ));
            }
        };

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json_response)))
    }
}

/// Start KMS service handler
pub struct StartKmsHandler;

#[async_trait::async_trait]
impl Operation for StartKmsHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let audit = KmsAdminAudit::from_envelope(req.envelope(), &cred);

        audit.gate_admin(
            validate_admin_request(req.headers(), &cred, owner, false, kms_service_control_actions(), req.envelope()).await,
            KmsAdminOperation::Start,
            None,
        )?;

        let body = req
            .take_body()
            .store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|e| s3_error!(InvalidRequest, "failed to read request body: {}", e))?;

        let start_request: StartKmsRequest = if body.is_empty() {
            StartKmsRequest { force: None }
        } else {
            match serde_json::from_slice(&body) {
                Ok(req) => req,
                Err(e) => {
                    error!(
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_KMS,
                        event = "kms_request_decode_failed",
                        operation = "start",
                        result = "request_decode_failed",
                        error = %sanitized_json_decode_error(&e),
                        "admin kms dynamic state"
                    );
                    let message = format!("Invalid JSON ({})", sanitized_json_decode_error(&e));
                    return Ok(AdminResponse::new(StatusCode::BAD_REQUEST, Body::from(message)));
                }
            }
        };

        info!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            event = "kms_service_state",
            operation = "start",
            state = "requested",
            force = start_request.force.unwrap_or(false),
            "admin kms dynamic state"
        );

        let service_manager = kms_service_manager_from_context();
        let force = start_request.force.unwrap_or(false);
        let (success, message, status) = match service_manager.start_or_restart(force).await {
            Ok(rustfs_kms::KmsStartOutcome::Started) => {
                let status = service_manager.get_status().await;
                info!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "start",
                    state = "running",
                    status = ?status,
                    "admin kms dynamic state"
                );
                audit.finish(KmsAdminOperation::Start, None, None);
                (true, "KMS service started successfully".to_string(), status)
            }
            Ok(rustfs_kms::KmsStartOutcome::Restarted) => {
                let status = service_manager.get_status().await;
                info!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "restart",
                    state = "running",
                    status = ?status,
                    "admin kms dynamic state"
                );
                audit.finish(KmsAdminOperation::Start, None, None);
                (true, "KMS service restarted successfully".to_string(), status)
            }
            Ok(rustfs_kms::KmsStartOutcome::AlreadyRunning) => {
                let status = service_manager.get_status().await;
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "start",
                    state = "already_running",
                    "admin kms dynamic state"
                );
                // A refusal, not an outage: recorded as a failed attempt so the
                // trail shows the request without inventing a KMS error for it.
                audit.finish_with_class(KmsAdminOperation::Start, Some("invalid_operation"));
                (false, "KMS service is already running. Use force=true to restart.".to_string(), status)
            }
            Err(e) => {
                let error_msg = format!("Failed to start or restart KMS service: {e}");
                error!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "start",
                    state = "start_failed",
                    error = %e,
                    "admin kms dynamic state"
                );
                audit.finish(KmsAdminOperation::Start, None, Some(&e));
                let status = service_manager.get_status().await;
                (false, error_msg, status)
            }
        };

        let response = StartKmsResponse {
            success,
            message,
            status,
        };

        let json_response = match serde_json::to_string(&response) {
            Ok(json) => json,
            Err(e) => {
                error!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = EVENT_ADMIN_KMS_DYNAMIC_STATE,
                    operation = "start",
                    result = "response_serialize_failed",
                    error = %e,
                    "admin kms dynamic state"
                );
                return Ok(AdminResponse::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Body::from("Serialization error".to_string()),
                ));
            }
        };

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json_response)))
    }
}

/// Stop KMS service handler
pub struct StopKmsHandler;

#[async_trait::async_trait]
impl Operation for StopKmsHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let audit = KmsAdminAudit::from_envelope(req.envelope(), &cred);

        audit.gate_admin(
            validate_admin_request(req.headers(), &cred, owner, false, kms_service_control_actions(), req.envelope()).await,
            KmsAdminOperation::Stop,
            None,
        )?;

        info!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            event = "kms_service_state",
            operation = "stop",
            state = "requested",
            "admin kms dynamic state"
        );

        let service_manager = kms_service_manager_from_context();

        let (success, message, status) = match service_manager.stop().await {
            Ok(()) => {
                let status = service_manager.get_status().await;
                info!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "stop",
                    state = "stopped",
                    status = ?status,
                    "admin kms dynamic state"
                );
                audit.finish(KmsAdminOperation::Stop, None, None);
                (true, "KMS service stopped successfully".to_string(), status)
            }
            Err(e) => {
                let error_msg = format!("Failed to stop KMS service: {e}");
                error!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "stop",
                    state = "stop_failed",
                    error = %e,
                    "admin kms dynamic state"
                );
                audit.finish(KmsAdminOperation::Stop, None, Some(&e));
                let status = service_manager.get_status().await;
                (false, error_msg, status)
            }
        };

        let response = StopKmsResponse {
            success,
            message,
            status,
        };

        let json_response = match serde_json::to_string(&response) {
            Ok(json) => json,
            Err(e) => {
                error!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = EVENT_ADMIN_KMS_DYNAMIC_STATE,
                    operation = "stop",
                    result = "response_serialize_failed",
                    error = %e,
                    "admin kms dynamic state"
                );
                return Ok(AdminResponse::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Body::from("Serialization error".to_string()),
                ));
            }
        };

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json_response)))
    }
}

/// Reload the cluster-persisted KMS configuration.
pub struct ReloadKmsHandler;

#[async_trait::async_trait]
impl Operation for ReloadKmsHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let context = app_context_from_envelope(req.envelope())
            .ok_or_else(|| admin_s3_error(S3ErrorCode::ServiceUnavailable, "server context is not ready"))?;
        let Some(cred) = req.credentials() else {
            return Err(admin_s3_error(S3ErrorCode::InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;
        let audit = KmsAdminAudit::from_envelope(req.envelope(), &cred);

        audit.gate_admin(
            validate_admin_request(req.headers(), &cred, owner, false, kms_service_control_actions(), req.envelope()).await,
            KmsAdminOperation::Reload,
            None,
        )?;

        info!(
            event = "kms_service_state",
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            state = "requested",
            operation = "reload",
            "admin kms dynamic state"
        );

        let service_manager = context.kms().handle();
        let (success, message, status) =
            match reload_persisted_kms_config_from_store(context.object_store(), service_manager.clone(), "admin_reload").await {
                Ok(()) => {
                    let unconverged = broadcast_kms_config_reload_for_context(Some(context.as_ref())).await;
                    let status = service_manager.get_status().await;
                    let (success, message) =
                        local_success_with_peer_report("Persisted KMS configuration reloaded successfully", &unconverged);
                    info!(
                        event = "kms_service_state",
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_KMS,
                        state = "reloaded",
                        operation = "reload",
                        status = ?status,
                        "admin kms dynamic state"
                    );
                    audit.finish(KmsAdminOperation::Reload, None, None);
                    (success, message, status)
                }
                Err(err) => {
                    let kms_error = rustfs_kms::KmsError::backend_error(&err);
                    error!(
                        event = "kms_service_state",
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_KMS,
                        state = "reload_failed",
                        operation = "reload",
                        error = %err,
                        "admin kms dynamic state"
                    );
                    audit.finish(KmsAdminOperation::Reload, None, Some(&kms_error));
                    let status = service_manager.get_status().await;
                    (false, format!("Failed to reload persisted KMS configuration: {err}"), status)
                }
            };

        let response = ConfigureKmsResponse {
            success,
            message,
            status,
        };
        let json_response = serde_json::to_string(&response).map_err(|err| {
            error!(
                event = EVENT_ADMIN_KMS_DYNAMIC_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_KMS,
                result = "response_serialize_failed",
                operation = "reload",
                error = %err,
                "admin kms dynamic state"
            );
            admin_s3_error(S3ErrorCode::InternalError, "failed to serialize KMS reload response")
        })?;

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json_response)))
    }
}

/// Get KMS status handler
pub struct GetKmsStatusHandler;

#[async_trait::async_trait]
impl Operation for GetKmsStatusHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let audit = KmsAdminAudit::from_envelope(req.envelope(), &cred);

        // Audit authorization denials through `gate_admin` to match the rest of
        // the KMS dynamic handler family (rustfs/backlog#1886). Successful
        // status reads intentionally skip `audit.finish` so polling does not
        // flood the audit trail.
        audit.gate_admin(
            validate_admin_request(req.headers(), &cred, owner, false, kms_service_control_actions(), req.envelope()).await,
            KmsAdminOperation::Status,
            None,
        )?;

        info!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            event = "kms_status_requested",
            state = "status_requested",
            "admin kms dynamic state"
        );

        let service_manager = kms_service_manager_from_context();

        let (status, config) = service_manager.get_redacted_state().await;

        // Get backend type and health status
        let backend_type = config.as_ref().map(|c| c.backend.clone());
        let healthy = if matches!(status, KmsServiceStatus::Running) {
            match service_manager.health_check().await {
                Ok(healthy) => Some(healthy),
                Err(_) => Some(false),
            }
        } else {
            None
        };

        // Create config summary (without sensitive data)
        let config_summary = config.as_ref().map(KmsConfigSummary::from);

        let response = KmsStatusResponse {
            status,
            backend_type,
            healthy,
            config_summary,
        };

        info!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            event = "kms_status_resolved",
            status = ?response.status,
            backend_type = ?response.backend_type,
            healthy = response.healthy,
            has_config_summary = response.config_summary.is_some(),
            state = "status_resolved",
            "admin kms dynamic state"
        );

        let json_response = match serde_json::to_string(&response) {
            Ok(json) => json,
            Err(e) => {
                error!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = EVENT_ADMIN_KMS_DYNAMIC_STATE,
                    operation = "status",
                    result = "response_serialize_failed",
                    error = %e,
                    "admin kms dynamic state"
                );
                return Ok(AdminResponse::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Body::from("Serialization error".to_string()),
                ));
            }
        };

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json_response)))
    }
}

/// Reconfigure KMS service handler
pub struct ReconfigureKmsHandler;

#[async_trait::async_trait]
impl Operation for ReconfigureKmsHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let audit = KmsAdminAudit::from_envelope(req.envelope(), &cred);

        audit.gate_admin(
            validate_admin_request(req.headers(), &cred, owner, false, kms_configure_actions(), req.envelope()).await,
            KmsAdminOperation::Reconfigure,
            None,
        )?;

        let body = req
            .take_body()
            .store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|e| s3_error!(InvalidRequest, "failed to read request body: {}", e))?;

        let mut configure_request: ConfigureKmsRequest = if body.is_empty() {
            return Ok(AdminResponse::new(
                StatusCode::BAD_REQUEST,
                Body::from("Request body is required".to_string()),
            ));
        } else {
            match serde_json::from_slice(&body) {
                Ok(req) => req,
                Err(e) => {
                    error!(
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_KMS,
                        event = "kms_request_decode_failed",
                        operation = "reconfigure",
                        result = "request_decode_failed",
                        error = %sanitized_json_decode_error(&e),
                        "admin kms dynamic state"
                    );
                    let message = format!("Invalid JSON ({})", sanitized_json_decode_error(&e));
                    return Ok(AdminResponse::new(StatusCode::BAD_REQUEST, Body::from(message)));
                }
            }
        };

        info!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_KMS,
            event = "kms_service_state",
            operation = "reconfigure",
            state = "requested",
            "admin kms dynamic state"
        );

        let service_manager = kms_service_manager_from_context();
        let existing_config = service_manager.get_config().await;

        if let Err(e) = normalize_configure_request_secrets(&mut configure_request, existing_config.as_ref()) {
            return Ok(AdminResponse::new(StatusCode::BAD_REQUEST, Body::from(e)));
        }

        if let Err(e) = ensure_kms_request_persistable(&configure_request) {
            return Ok(AdminResponse::new(StatusCode::BAD_REQUEST, Body::from(e)));
        }

        // Convert request to KmsConfig
        let kms_config = configure_request.to_kms_config();

        let persisted_config = kms_config.clone();
        let node_local_warning = node_local_backend_warning(&kms_config.backend).await;
        let (success, message, status) = match service_manager
            .reconfigure_with_persistence(kms_config, || async move {
                save_kms_config(&persisted_config)
                    .await
                    .map_err(|error| rustfs_kms::KmsError::backend_error(format!("Failed to persist KMS configuration: {error}")))
            })
            .await
        {
            Ok(()) => {
                let status = service_manager.get_status().await;
                info!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "reconfigure",
                    state = "reconfigured",
                    status = ?status,
                    "admin kms dynamic state"
                );
                let unconverged = broadcast_kms_config_reload().await;
                let (success, message) =
                    local_success_with_peer_report("KMS reconfigured and restarted successfully", &unconverged);
                audit.finish(KmsAdminOperation::Reconfigure, None, None);
                (success, with_node_local_backend_warning(message, node_local_warning), status)
            }
            Err(e) => {
                let error_msg = format!("Failed to reconfigure KMS: {e}");
                error!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = "kms_service_state",
                    operation = "reconfigure",
                    state = "reconfigure_failed",
                    error = %e,
                    "admin kms dynamic state"
                );
                audit.finish(KmsAdminOperation::Reconfigure, None, Some(&e));
                let status = service_manager.get_status().await;
                (false, error_msg, status)
            }
        };

        let response = ConfigureKmsResponse {
            success,
            message,
            status,
        };

        let json_response = match serde_json::to_string(&response) {
            Ok(json) => json,
            Err(e) => {
                error!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_KMS,
                    event = EVENT_ADMIN_KMS_DYNAMIC_STATE,
                    operation = "reconfigure",
                    result = "response_serialize_failed",
                    error = %e,
                    "admin kms dynamic state"
                );
                return Ok(AdminResponse::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Body::from("Serialization error".to_string()),
                ));
            }
        };

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json_response)))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        KmsConfigLoadError, decode_persisted_kms_config, ensure_kms_config_persistable, ensure_kms_request_persistable,
        kms_config_fingerprint, kms_config_is_unchanged, kms_configure_actions, kms_reload_is_already_current,
        kms_service_control_actions, load_kms_config_with, local_success_with_peer_report, normalize_configure_request_secrets,
        open_persisted_kms_config, redacted_canonical_config, register_kms_dynamic_route, seal_persisted_kms_config,
        with_node_local_backend_warning,
    };
    use crate::admin::router::{AdminOperation, S3Router};
    use crate::admin::storage_api::error::StorageError;
    use crate::server::ADMIN_PREFIX;
    use hyper::Method;
    use rustfs_policy::policy::action::{Action, AdminAction, KmsAction};
    use std::path::PathBuf;
    use tempfile::TempDir;

    /// backlog#2369 P1: a node whose KMS failed to start keeps its persisted
    /// configuration, so an unchanged-bytes comparison made the documented
    /// recovery call a no-op that still reported success.
    #[test]
    fn kms_reload_only_short_circuits_for_a_running_service() {
        use rustfs_kms::KmsServiceStatus;

        assert!(
            kms_reload_is_already_current(KmsServiceStatus::Running, true),
            "a running service on identical configuration has nothing to apply"
        );
        assert!(
            !kms_reload_is_already_current(KmsServiceStatus::Running, false),
            "changed configuration must always be applied"
        );

        for status in [
            KmsServiceStatus::NotConfigured,
            KmsServiceStatus::Configured,
            KmsServiceStatus::Error("vault unreachable at startup".to_string()),
        ] {
            assert!(
                !kms_reload_is_already_current(status.clone(), true),
                "reload must reconfigure instead of reporting success from {status:?}"
            );
        }
    }

    /// backlog#2369 P7.4: the operator has to learn the consequence from the
    /// response, not just from a log line the configuring client never sees.
    #[test]
    fn a_node_local_backend_warning_reaches_the_configure_response() {
        let plain = with_node_local_backend_warning("KMS configured successfully".to_string(), None);
        assert_eq!(plain, "KMS configured successfully");

        let warned = with_node_local_backend_warning(
            "KMS configured successfully".to_string(),
            Some("Warning: the Local KMS backend is node-local"),
        );
        assert!(warned.starts_with("KMS configured successfully."), "{warned}");
        assert!(warned.contains("node-local"), "{warned}");
    }

    fn assert_has_action(actions: &[Action], action: Action) {
        assert!(actions.contains(&action), "expected action list to contain {action:?}");
    }

    fn assert_lacks_action(actions: &[Action], action: Action) {
        assert!(!actions.contains(&action), "expected action list not to contain {action:?}");
    }

    #[test]
    fn kms_decode_errors_do_not_echo_secret_values() {
        let credential_value = "hvs-secret-token-must-not-leak";
        let body = format!(
            r#"{{"backend_type":"Static","key_id":"k","secret_key":"field-value","timeout_seconds":"{credential_value}"}}"#
        );
        let error = serde_json::from_str::<rustfs_kms::ConfigureKmsRequest>(&body).expect_err("wrong type must fail to decode");
        let summary = super::sanitized_json_decode_error(&error);
        assert!(!summary.contains(credential_value), "decode error echoed a credential value: {summary}");
        assert!(summary.contains("at line "), "decode error must keep the position: {summary}");
        assert!(summary.contains(", column "), "decode error must keep the position: {summary}");
    }

    #[test]
    fn kms_dynamic_auth_actions_use_dedicated_kms_actions() {
        assert_has_action(&kms_configure_actions(), Action::KmsAction(KmsAction::ConfigureAction));
        assert_has_action(&kms_service_control_actions(), Action::KmsAction(KmsAction::ServiceControlAction));
    }

    #[test]
    fn kms_dynamic_actions_reject_server_info_fallback() {
        assert_lacks_action(&kms_configure_actions(), Action::AdminAction(AdminAction::ServerInfoAdminAction));
        assert_lacks_action(&kms_service_control_actions(), Action::AdminAction(AdminAction::ServerInfoAdminAction));
    }

    #[test]
    fn kms_reload_route_is_registered() {
        let mut router: S3Router<AdminOperation> = S3Router::new(false);
        register_kms_dynamic_route(&mut router).expect("register KMS dynamic routes");

        assert!(router.contains_route(Method::POST, &format!("{ADMIN_PREFIX}/v3/kms/reload")));
    }

    #[tokio::test]
    async fn persisted_config_loader_distinguishes_absence_from_storage_failure() {
        let absent = load_kms_config_with(|| async { Err(StorageError::ConfigNotFound) })
            .await
            .expect("missing configuration is not a load failure");
        assert!(absent.is_none());

        let error = load_kms_config_with(|| async { Err(StorageError::FaultyDisk) })
            .await
            .expect_err("storage failure must not look like missing configuration");
        assert!(matches!(error, KmsConfigLoadError::StorageRead(StorageError::FaultyDisk)));
    }

    #[tokio::test]
    async fn persisted_config_loader_returns_decoded_configuration() {
        let expected = aws_configure_request("us-east-1").to_kms_config();
        let data = serde_json::to_vec(&expected).expect("serialize persisted KMS config");

        let loaded = load_kms_config_with(|| async { Ok(data) })
            .await
            .expect("load persisted KMS config")
            .expect("persisted KMS config exists");

        assert_eq!(loaded.backend, expected.backend);
        assert_eq!(loaded.default_key_id, expected.default_key_id);
    }

    #[test]
    fn persisted_beta5_local_config_retains_legacy_development_mode() {
        let temp_dir = TempDir::new().expect("create legacy local KMS directory");
        let config = rustfs_kms::KmsConfig::local(temp_dir.path().to_path_buf());
        let mut value = serde_json::to_value(config).expect("serialize local KMS config");
        value
            .as_object_mut()
            .expect("KMS config is a JSON object")
            .remove("allow_insecure_dev_defaults");

        let (config, migrated) = decode_persisted_kms_config(&serde_json::to_vec(&value).expect("serialize beta.5 config"))
            .expect("decode beta.5 persisted config");
        assert!(migrated);
        assert!(config.allow_insecure_dev_defaults);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn persisted_local_config_with_explicit_secure_mode_stays_secure() {
        let temp_dir = TempDir::new().expect("create secure local KMS directory");
        let config = rustfs_kms::KmsConfig::local(temp_dir.path().to_path_buf());

        let (config, migrated) = decode_persisted_kms_config(&serde_json::to_vec(&config).expect("serialize current config"))
            .expect("decode current persisted config");
        assert!(!migrated);
        assert!(!config.allow_insecure_dev_defaults);
        assert!(config.validate().is_err());
    }

    #[test]
    fn persisted_config_rejects_duplicate_security_field() {
        let temp_dir = TempDir::new().expect("create local KMS directory");
        let config = rustfs_kms::KmsConfig::local(temp_dir.path().to_path_buf());
        let serialized = serde_json::to_string(&config).expect("serialize current config");
        let duplicate = serialized.replacen('{', r#"{"allow_insecure_dev_defaults":true,"#, 1);

        assert!(decode_persisted_kms_config(duplicate.as_bytes()).is_err());
    }

    fn vault_token_config(token: &str) -> rustfs_kms::KmsConfig {
        rustfs_kms::KmsConfig {
            backend: rustfs_kms::KmsBackend::VaultKv2,
            backend_config: rustfs_kms::BackendConfig::VaultKv2(Box::new(rustfs_kms::VaultConfig {
                auth_method: rustfs_kms::VaultAuthMethod::Token {
                    token: token.to_string(),
                },
                ..rustfs_kms::VaultConfig::default()
            })),
            ..rustfs_kms::KmsConfig::default()
        }
    }

    #[test]
    fn persisted_config_secrets_seal_and_open_round_trip() {
        let config = vault_token_config("s.vault-root-token");

        let sealed_bytes = seal_persisted_kms_config(&config, Some("operator-secret")).expect("sealing succeeds");
        let rendered = String::from_utf8(sealed_bytes.clone()).expect("persisted config is utf-8 JSON");
        assert!(!rendered.contains("s.vault-root-token"), "sealed persistence must not carry the token");

        // Fail closed without the secret, and with a wrong secret.
        open_persisted_kms_config(&sealed_bytes, None).expect_err("sealed config must not load without the secret");
        open_persisted_kms_config(&sealed_bytes, Some("wrong")).expect_err("sealed config must not load with a wrong secret");

        // The right secret recovers the original configuration.
        let (opened_bytes, outcome) =
            open_persisted_kms_config(&sealed_bytes, Some("operator-secret")).expect("unsealing succeeds");
        assert_eq!(outcome.sealed, vec!["kms.vault.token"]);
        let (decoded, _) = decode_persisted_kms_config(&opened_bytes).expect("decode opened config");
        match &decoded.backend_config {
            rustfs_kms::BackendConfig::VaultKv2(vault) => match &vault.auth_method {
                rustfs_kms::VaultAuthMethod::Token { token } => assert_eq!(token, "s.vault-root-token"),
                other => panic!("unexpected auth method after unseal: {other:?}"),
            },
            other => panic!("unexpected backend after unseal: {other:?}"),
        }
    }

    #[test]
    fn persisted_config_without_config_secret_stays_plaintext_and_loads() {
        let config = vault_token_config("s.vault-root-token");

        let bytes = seal_persisted_kms_config(&config, None).expect("warn-only persistence stays allowed");
        let rendered = String::from_utf8(bytes.clone()).expect("persisted config is utf-8 JSON");
        assert!(
            rendered.contains("s.vault-root-token"),
            "without a secret the legacy plaintext format is kept"
        );

        let (opened_bytes, outcome) = open_persisted_kms_config(&bytes, None).expect("plaintext config loads without a secret");
        assert_eq!(outcome.plaintext, vec!["kms.vault.token"]);
        assert!(outcome.sealed.is_empty());
        let (decoded, _) = decode_persisted_kms_config(&opened_bytes).expect("decode plaintext config");
        assert!(matches!(decoded.backend_config, rustfs_kms::BackendConfig::VaultKv2(_)));
    }

    #[test]
    fn config_secret_reusing_a_backend_secret_is_refused() {
        let temp_dir = TempDir::new().expect("create local KMS directory");
        let mut config = rustfs_kms::KmsConfig::local(temp_dir.path().to_path_buf());
        if let rustfs_kms::BackendConfig::Local(local) = &mut config.backend_config {
            local.master_key = Some("shared-secret".to_string());
        }

        seal_persisted_kms_config(&config, Some("shared-secret"))
            .expect_err("the config secret must be an independent trust root");
        seal_persisted_kms_config(&config, Some("independent-secret")).expect("an independent secret seals");
    }

    #[test]
    fn persisted_secure_local_config_without_legacy_field_stays_secure() {
        #[cfg(unix)]
        let key_dir = std::path::PathBuf::from("/var/lib/rustfs/kms");
        #[cfg(windows)]
        let key_dir = std::path::PathBuf::from(r"C:\rustfs-kms");
        let mut config = rustfs_kms::KmsConfig::local(key_dir);
        let rustfs_kms::BackendConfig::Local(local) = &mut config.backend_config else {
            panic!("local constructor must create local backend config");
        };
        local.master_key = Some("configured-master-key".to_string());
        let mut value = serde_json::to_value(config).expect("serialize secure local KMS config");
        value
            .as_object_mut()
            .expect("KMS config is a JSON object")
            .remove("allow_insecure_dev_defaults");

        let (config, migrated) = decode_persisted_kms_config(&serde_json::to_vec(&value).expect("serialize old config"))
            .expect("decode secure persisted config");
        assert!(!migrated);
        assert!(!config.allow_insecure_dev_defaults);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn static_kms_config_is_not_persisted_with_cluster_configuration() {
        let config =
            rustfs_kms::KmsConfig::static_kms("static-key".to_string(), base64_simd::STANDARD.encode_to_string([0x5au8; 32]));

        assert!(ensure_kms_config_persistable(&config).is_err());
    }

    #[test]
    fn local_reconfigure_preserves_hidden_master_key_for_same_directory() {
        let key_dir = PathBuf::from("/var/lib/rustfs/kms");
        let mut existing = rustfs_kms::KmsConfig::local(key_dir.clone());
        let rustfs_kms::BackendConfig::Local(existing_local) = &mut existing.backend_config else {
            panic!("local constructor must create local backend config");
        };
        existing_local.master_key = Some("stored-master-key".to_string());

        let mut request = rustfs_kms::ConfigureKmsRequest::Local(rustfs_kms::ConfigureLocalKmsRequest {
            key_dir,
            master_key: None,
            file_permissions: Some(0o600),
            default_key_id: Some("experience-key".to_string()),
            timeout_seconds: Some(30),
            retry_attempts: Some(3),
            enable_cache: Some(true),
            max_cached_keys: Some(1000),
            cache_ttl_seconds: Some(3600),
            allow_insecure_dev_defaults: Some(false),
        });

        normalize_configure_request_secrets(&mut request, Some(&existing)).expect("normalize local request");
        let rustfs_kms::ConfigureKmsRequest::Local(request) = request else {
            panic!("request must remain local");
        };
        assert_eq!(request.master_key.as_deref(), Some("stored-master-key"));
    }

    #[test]
    fn local_reconfigure_preserves_unspecified_legacy_file_permissions() {
        let key_dir = PathBuf::from("/var/lib/rustfs/kms");
        let mut existing = rustfs_kms::KmsConfig::local(key_dir.clone());
        let rustfs_kms::BackendConfig::Local(existing_local) = &mut existing.backend_config else {
            panic!("local constructor must create local backend config");
        };
        existing_local.master_key = Some("stored-master-key".to_string());
        existing_local.file_permissions = None;

        let mut request = rustfs_kms::ConfigureKmsRequest::Local(rustfs_kms::ConfigureLocalKmsRequest {
            key_dir,
            master_key: None,
            file_permissions: None,
            default_key_id: Some("experience-key".to_string()),
            timeout_seconds: None,
            retry_attempts: None,
            enable_cache: None,
            max_cached_keys: None,
            cache_ttl_seconds: None,
            allow_insecure_dev_defaults: Some(false),
        });

        normalize_configure_request_secrets(&mut request, Some(&existing)).expect("normalize legacy local request");
        let rustfs_kms::ConfigureKmsRequest::Local(request) = request else {
            panic!("request must remain local");
        };
        assert!(request.file_permissions.is_none());
    }

    #[test]
    fn local_reconfigure_does_not_reuse_master_key_for_different_directory() {
        let mut existing = rustfs_kms::KmsConfig::local(PathBuf::from("/var/lib/rustfs/kms"));
        let rustfs_kms::BackendConfig::Local(existing_local) = &mut existing.backend_config else {
            panic!("local constructor must create local backend config");
        };
        existing_local.master_key = Some("stored-master-key".to_string());

        let mut request = rustfs_kms::ConfigureKmsRequest::Local(rustfs_kms::ConfigureLocalKmsRequest {
            key_dir: PathBuf::from("/var/lib/rustfs/other-kms"),
            master_key: None,
            file_permissions: Some(0o600),
            default_key_id: None,
            timeout_seconds: None,
            retry_attempts: None,
            enable_cache: None,
            max_cached_keys: None,
            cache_ttl_seconds: None,
            allow_insecure_dev_defaults: Some(false),
        });

        let error = normalize_configure_request_secrets(&mut request, Some(&existing))
            .expect_err("changing the local key directory must be rejected");
        assert_eq!(error, "Changing the Local KMS key directory is not supported");
    }

    #[test]
    fn local_reconfigure_rejects_file_permission_and_master_key_changes() {
        let key_dir = PathBuf::from("/var/lib/rustfs/kms");
        let mut existing = rustfs_kms::KmsConfig::local(key_dir.clone());
        let rustfs_kms::BackendConfig::Local(existing_local) = &mut existing.backend_config else {
            panic!("local constructor must create local backend config");
        };
        existing_local.master_key = Some("stored-master-key".to_string());
        existing_local.file_permissions = Some(0o600);

        let request = |master_key, file_permissions| {
            rustfs_kms::ConfigureKmsRequest::Local(rustfs_kms::ConfigureLocalKmsRequest {
                key_dir: key_dir.clone(),
                master_key,
                file_permissions,
                default_key_id: None,
                timeout_seconds: None,
                retry_attempts: None,
                enable_cache: None,
                max_cached_keys: None,
                cache_ttl_seconds: None,
                allow_insecure_dev_defaults: Some(false),
            })
        };

        let mut permissions_change = request(None, Some(0o666));
        let permissions_error = normalize_configure_request_secrets(&mut permissions_change, Some(&existing))
            .expect_err("changing file permissions must be rejected");
        assert_eq!(permissions_error, "Changing Local KMS file permissions is not supported");

        let mut master_key_change = request(Some("replacement-master-key".to_string()), Some(0o600));
        let master_key_error = normalize_configure_request_secrets(&mut master_key_change, Some(&existing))
            .expect_err("changing the master key must be rejected");
        assert_eq!(master_key_error, "Changing the Local KMS master key is not supported");

        let mut backend_change = rustfs_kms::ConfigureKmsRequest::Static(rustfs_kms::ConfigureStaticKmsRequest {
            key_id: "static-key".to_string(),
            secret_key: "not-used-by-normalization".to_string(),
            default_key_id: None,
            timeout_seconds: None,
            retry_attempts: None,
            enable_cache: None,
            max_cached_keys: None,
            cache_ttl_seconds: None,
            allow_insecure_dev_defaults: None,
        });
        let backend_error = normalize_configure_request_secrets(&mut backend_change, Some(&existing))
            .expect_err("changing from the local backend must be rejected");
        assert_eq!(backend_error, "Changing from the Local KMS backend is not supported");
    }

    fn aws_configure_request(region: &str) -> rustfs_kms::ConfigureKmsRequest {
        rustfs_kms::ConfigureKmsRequest::Aws(rustfs_kms::ConfigureAwsKmsRequest {
            region: region.to_string(),
            endpoint_url: None,
            default_key_id: Some("arn:aws:kms:us-east-1:111122223333:key/1234abcd".to_string()),
            timeout_seconds: None,
            retry_attempts: None,
            enable_cache: None,
            max_cached_keys: None,
            cache_ttl_seconds: None,
            allow_insecure_dev_defaults: None,
        })
    }

    /// The AWS backend holds no credential material of its own, so its
    /// configuration is safe to persist cluster-wide and needs nothing carried
    /// over from a previous configuration.
    #[test]
    fn aws_configure_request_is_persistable_and_needs_no_existing_credentials() {
        let mut request = aws_configure_request("us-east-1");
        normalize_configure_request_secrets(&mut request, None).expect("aws request needs no existing credentials");
        assert!(ensure_kms_request_persistable(&request).is_ok());

        let config = request.to_kms_config();
        assert!(ensure_kms_config_persistable(&config).is_ok());

        let canonical = redacted_canonical_config(&config).expect("aws configuration should serialize");
        assert!(canonical.contains("us-east-1"), "the pinned region must drive the fingerprint");
        for credential_field in ["access_key", "secret_access_key", "session_token"] {
            assert!(
                !canonical.contains(credential_field),
                "aws configuration must carry no credential material: {canonical}"
            );
        }
    }

    /// Two nodes cannot be allowed to read the same AWS configuration as
    /// different regions, so the pinned region has to be part of what a
    /// fingerprint comparison would flag as a split.
    #[test]
    fn aws_config_fingerprint_tracks_the_pinned_region() {
        let first = kms_config_fingerprint(&aws_configure_request("us-east-1").to_kms_config())
            .expect("fingerprint should be computable");
        let same = kms_config_fingerprint(&aws_configure_request("us-east-1").to_kms_config())
            .expect("fingerprint should be computable");
        let other = kms_config_fingerprint(&aws_configure_request("eu-central-1").to_kms_config())
            .expect("fingerprint should be computable");

        assert_eq!(first, same);
        assert_ne!(first, other);
    }

    #[test]
    fn local_backend_cannot_be_switched_to_aws() {
        let mut existing = rustfs_kms::KmsConfig::local(PathBuf::from("/var/lib/rustfs/kms"));
        let rustfs_kms::BackendConfig::Local(existing_local) = &mut existing.backend_config else {
            panic!("local constructor must create local backend config");
        };
        existing_local.master_key = Some("stored-master-key".to_string());

        let mut request = aws_configure_request("us-east-1");
        let error = normalize_configure_request_secrets(&mut request, Some(&existing))
            .expect_err("switching away from the local backend must be rejected");
        assert_eq!(error, "Changing from the Local KMS backend is not supported");
    }

    const VAULT_TOKEN: &str = "hvs-super-secret-token";

    fn vault_config(address: &str, token: &str) -> rustfs_kms::KmsConfig {
        let vault = rustfs_kms::config::VaultConfig {
            address: address.to_string(),
            auth_method: rustfs_kms::config::VaultAuthMethod::Token {
                token: token.to_string(),
            },
            ..Default::default()
        };
        rustfs_kms::KmsConfig {
            backend: rustfs_kms::KmsBackend::VaultKv2,
            backend_config: rustfs_kms::BackendConfig::VaultKv2(Box::new(vault)),
            ..Default::default()
        }
    }

    fn vault_request(backend: &str, auth: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "backend_type": backend,
            "address": "https://vault.internal:8200",
            "auth_method": auth,
        })
    }

    fn decode_vault_request(value: serde_json::Value) -> rustfs_kms::ConfigureKmsRequest {
        serde_json::from_value(value).expect("valid Vault configure request")
    }

    fn vault_file_auth_methods() -> [serde_json::Value; 3] {
        [
            serde_json::json!({"TokenFile": {"path": "/etc/rustfs/vault-token"}}),
            serde_json::json!({"AppRole": {
                "role_id": "rustfs", "secret_id": "", "secret_id_file": "/etc/rustfs/secret-id"
            }}),
            serde_json::json!({"Kubernetes": {"role": "rustfs", "jwt_path": "/etc/rustfs/service-account"}}),
        ]
    }

    #[test]
    fn vault_local_files_require_existing_operator_configuration() {
        for backend in ["VaultKV2", "VaultTransit"] {
            for auth in vault_file_auth_methods() {
                let mut request = decode_vault_request(vault_request(backend, auth));
                normalize_configure_request_secrets(&mut request, None)
                    .expect_err("remote requests cannot bootstrap server-local credential reads");
                let existing = vault_config("https://vault.internal:8200", VAULT_TOKEN);
                normalize_configure_request_secrets(&mut request, Some(&existing))
                    .expect_err("inline-token configuration grants no local-file access");
            }
            // Omitting jwt_path selects the pod's projected token, which is
            // still a server-local credential and must not bypass the guard.
            let mut request = decode_vault_request(vault_request(backend, serde_json::json!({"Kubernetes": {"role": "rustfs"}})));
            normalize_configure_request_secrets(&mut request, None)
                .expect_err("default Kubernetes path also needs operator configuration");
        }
    }

    #[test]
    fn vault_local_files_allow_unchanged_connections_but_reject_redirects() {
        for backend in ["VaultKV2", "VaultTransit"] {
            for auth in vault_file_auth_methods() {
                let value = vault_request(backend, auth);
                let existing = decode_vault_request(value.clone()).to_kms_config();
                let mut request = decode_vault_request(value.clone());
                normalize_configure_request_secrets(&mut request, Some(&existing))
                    .expect("existing operator-provisioned credentials remain usable");

                for (field, replacement) in [
                    ("address", serde_json::json!("https://attacker.invalid:8200")),
                    ("namespace", serde_json::json!("attacker")),
                    ("skip_tls_verify", serde_json::json!(true)),
                    ("ca_cert_path", serde_json::json!("/tmp/attacker-ca.pem")),
                ] {
                    let mut changed = value.clone();
                    changed[field] = replacement;
                    normalize_configure_request_secrets(&mut decode_vault_request(changed), Some(&existing))
                        .expect_err("file credentials cannot be redirected or lose their trust boundary");
                }
            }
        }
    }

    #[test]
    fn vault_local_files_reject_changed_auth_paths_and_routes() {
        for backend in ["VaultKV2", "VaultTransit"] {
            for (auth, variant, path) in [
                (vault_file_auth_methods()[0].clone(), "TokenFile", "path"),
                (vault_file_auth_methods()[1].clone(), "AppRole", "secret_id_file"),
                (vault_file_auth_methods()[2].clone(), "Kubernetes", "jwt_path"),
            ] {
                let value = vault_request(backend, auth);
                let existing = decode_vault_request(value.clone()).to_kms_config();
                let mut changed = value.clone();
                changed["auth_method"][variant][path] = serde_json::json!("/proc/self/environ");
                normalize_configure_request_secrets(&mut decode_vault_request(changed), Some(&existing))
                    .expect_err("the request cannot select an arbitrary server file");
                if variant != "TokenFile" {
                    let mut changed = value;
                    changed["auth_method"][variant]["mount"] = serde_json::json!("attacker-auth");
                    normalize_configure_request_secrets(&mut decode_vault_request(changed), Some(&existing))
                        .expect_err("file contents cannot be sent to a different authentication mount");
                }
            }
        }
    }

    #[test]
    fn vault_local_files_reject_new_or_repurposed_tls_paths() {
        for backend in ["VaultKV2", "VaultTransit"] {
            for field in ["ca_cert_path", "client_cert_path", "client_key_path"] {
                let mut value = vault_request(backend, serde_json::json!({"Token": {"token": "explicit-token"}}));
                value[field] = serde_json::json!("/etc/rustfs/operator.pem");
                let mut request = decode_vault_request(value.clone());
                normalize_configure_request_secrets(&mut request, None).expect_err("TLS paths cannot be provisioned remotely");
                let existing = request.to_kms_config();
                normalize_configure_request_secrets(&mut request, Some(&existing)).expect("unchanged TLS paths remain usable");
                value[field] = serde_json::json!("/proc/self/environ");
                normalize_configure_request_secrets(&mut decode_vault_request(value), Some(&existing))
                    .expect_err("TLS paths cannot be changed remotely");
            }
        }
    }

    #[test]
    fn vault_local_files_validate_inherited_auth_after_normalization() {
        for backend in ["VaultKV2", "VaultTransit"] {
            for auth in vault_file_auth_methods()
                .into_iter()
                .chain([serde_json::json!({"Token": {"token": VAULT_TOKEN}})])
            {
                let existing = decode_vault_request(vault_request(backend, auth)).to_kms_config();
                let value = vault_request(backend, serde_json::json!({"Token": {"token": "  "}}));
                let mut request = decode_vault_request(value.clone());
                normalize_configure_request_secrets(&mut request, Some(&existing))
                    .expect("blank token preserves credentials for the same connection");
                let mut changed = value;
                changed["address"] = serde_json::json!("http://attacker.invalid:8200");
                normalize_configure_request_secrets(&mut decode_vault_request(changed), Some(&existing))
                    .expect_err("blank token cannot forward existing credentials elsewhere");
            }
        }
    }

    #[test]
    fn vault_local_files_allow_explicit_credentials_without_files() {
        for backend in ["VaultKV2", "VaultTransit"] {
            for auth in [
                serde_json::json!({"Token": {"token": "explicit-token"}}),
                serde_json::json!({"AppRole": {"role_id": "role", "secret_id": "explicit-secret"}}),
            ] {
                let mut request = decode_vault_request(vault_request(backend, auth));
                normalize_configure_request_secrets(&mut request, None)
                    .expect("explicit credentials need no server-local access");
            }
        }
    }

    #[test]
    fn config_fingerprint_input_carries_no_credentials() {
        let canonical = redacted_canonical_config(&vault_config("https://vault.internal:8200", VAULT_TOKEN))
            .expect("vault configuration should serialize");
        assert!(!canonical.contains(VAULT_TOKEN), "fingerprint input must not carry the vault token");
        assert!(canonical.contains(super::REDACTED_CONFIG_VALUE));
        assert!(
            canonical.contains("vault.internal"),
            "non-secret configuration must still drive the fingerprint"
        );
    }

    #[test]
    fn config_fingerprint_agrees_across_nodes_holding_the_same_configuration() {
        let first = kms_config_fingerprint(&vault_config("https://vault.internal:8200", VAULT_TOKEN))
            .expect("fingerprint should be computable");
        let second = kms_config_fingerprint(&vault_config("https://vault.internal:8200", VAULT_TOKEN))
            .expect("fingerprint should be computable");
        assert_eq!(first, second);

        let other_backend = kms_config_fingerprint(&vault_config("https://vault.other:8200", VAULT_TOKEN))
            .expect("fingerprint should be computable");
        assert_ne!(first, other_backend, "a different backend address must be visible as a split");

        // Credentials are redacted before hashing, so a rotated token is not a
        // split. Documented here so the trade-off is not silently regressed.
        let rotated_token = kms_config_fingerprint(&vault_config("https://vault.internal:8200", "hvs-rotated-token"))
            .expect("fingerprint should be computable");
        assert_eq!(first, rotated_token);
    }

    #[test]
    fn peer_reload_replays_only_when_the_persisted_configuration_moved() {
        let current = vault_config("https://vault.internal:8200", VAULT_TOKEN);
        assert!(kms_config_is_unchanged(
            &current,
            &vault_config("https://vault.internal:8200", VAULT_TOKEN)
        ));
        assert!(!kms_config_is_unchanged(&current, &vault_config("https://vault.other:8200", VAULT_TOKEN)));
        assert!(
            !kms_config_is_unchanged(&current, &vault_config("https://vault.internal:8200", "hvs-rotated-token")),
            "a credential-only change must still be adopted, unlike the redacted fingerprint"
        );
    }

    #[test]
    fn peer_reload_failures_are_reported_without_failing_the_local_change() {
        let (success, message) = local_success_with_peer_report("KMS configured successfully", &[]);
        assert!(success);
        assert_eq!(message, "KMS configured successfully");

        let (success, message) = local_success_with_peer_report(
            "KMS configured successfully",
            &["10.0.0.2:9000".to_string(), "10.0.0.3:9000".to_string()],
        );
        assert!(success, "a peer that failed to reload must not fail the node that already switched");
        assert!(message.contains("2 peer(s)"));
        assert!(message.contains("10.0.0.2:9000"));
        assert!(message.contains("10.0.0.3:9000"));
    }

    #[test]
    fn get_kms_status_handler_audits_denials_via_gate_admin_without_polling_finish_noise() {
        let production = include_str!("kms_dynamic.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        let status_block = production
            .split_once("impl Operation for GetKmsStatusHandler")
            .and_then(|(_, rest)| rest.split_once("/// Reconfigure KMS service handler"))
            .map(|(block, _)| block)
            .expect("GetKmsStatusHandler block should exist");

        assert!(
            status_block.contains("KmsAdminAudit::from_envelope(req.envelope(), &cred)"),
            "GetKmsStatusHandler must construct KmsAdminAudit from the request envelope"
        );
        assert!(
            status_block.contains("audit.gate_admin(") && status_block.contains("KmsAdminOperation::Status"),
            "GetKmsStatusHandler must wrap validate_admin_request in audit.gate_admin for KmsAdminOperation::Status"
        );
        assert!(
            !status_block.contains("audit.finish("),
            "GetKmsStatusHandler should only audit authorization denials via gate_admin to avoid polling noise"
        );
    }

    #[test]
    fn vault_update_inherits_redacted_tls_paths_when_connection_is_unchanged() {
        for backend in ["VaultKV2", "VaultTransit"] {
            let mut initial = vault_request(backend, serde_json::json!({"Token": {"token": VAULT_TOKEN}}));
            initial["namespace"] = serde_json::json!("tenant-a");
            initial["ca_cert_path"] = serde_json::json!("/etc/rustfs/vault-ca.pem");
            initial["client_cert_path"] = serde_json::json!("/etc/rustfs/vault-client.pem");
            initial["client_key_path"] = serde_json::json!("/etc/rustfs/vault-client.key");
            let existing = decode_vault_request(initial).to_kms_config();

            // Simulate a Console "Set as Default" update built from /kms/service-status,
            // where secret token is blank and TLS file paths are redacted to booleans (omitted).
            let mut update = vault_request(backend, serde_json::json!({"Token": {"token": ""}}));
            update["namespace"] = serde_json::json!("tenant-a");
            update["default_key_id"] = serde_json::json!("new-default-key");
            let mut request = decode_vault_request(update);

            normalize_configure_request_secrets(&mut request, Some(&existing))
                .expect("unchanged Vault (address, namespace) with omitted redacted TLS paths must inherit existing TLS paths");

            let resulting = request.to_kms_config();
            let tls = super::vault_connection(&resulting)
                .expect("vault connection")
                .tls
                .expect("inherited TLS config");
            assert_eq!(tls.ca_cert_path.as_deref(), Some(std::path::Path::new("/etc/rustfs/vault-ca.pem")));
            assert_eq!(
                tls.client_cert_path.as_deref(),
                Some(std::path::Path::new("/etc/rustfs/vault-client.pem"))
            );
            assert_eq!(tls.client_key_path.as_deref(), Some(std::path::Path::new("/etc/rustfs/vault-client.key")));

            // Changing skip_tls_verify with omitted TLS paths must still be rejected.
            let mut downgrade = vault_request(backend, serde_json::json!({"Token": {"token": ""}}));
            downgrade["namespace"] = serde_json::json!("tenant-a");
            downgrade["skip_tls_verify"] = serde_json::json!(true);
            normalize_configure_request_secrets(&mut decode_vault_request(downgrade), Some(&existing))
                .expect_err("changing skip_tls_verify must remain rejected even when TLS paths are omitted");
        }
    }
}
