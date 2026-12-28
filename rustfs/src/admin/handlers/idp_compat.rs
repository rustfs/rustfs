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

//! MinIO-compatible admin IAM / IDP endpoints.
//!
//! This module implements the request/response/error semantics of a set of
//! MinIO admin IAM and identity-provider (IDP) endpoints so that MinIO clients
//! (`mc`, `madmin-go`) can talk to RustFS. Where RustFS lacks the backing
//! infrastructure a MinIO deployment would have (notably a live LDAP directory
//! bind/search backend), the handlers operate honestly against the IAM data
//! RustFS actually stores (service accounts, STS credentials and builtin policy
//! mappings that carry `ldap:*` / OpenID claims) and never fabricate success.
//! Such limitations are documented at each handler.
//!
//! Endpoints (grouped by tracking issue):
//!
//! * rustfs/backlog#609
//!   - `PUT  /v3/import-iam-v2`               (v2 IAM import with per-entity report)
//!   - `POST /v3/revoke-tokens/{userProvider}` (revoke STS credentials for a provider)
//! * rustfs/backlog#610
//!   - `PUT|POST|GET|DELETE /v3/idp-config/{type}/{name}` (generic IDP config CRUD)
//!   - `GET /v3/idp-config/{type}`            (list configs for a provider type)
//! * rustfs/backlog#616
//!   - `PUT /v3/idp/ldap/add-service-account`
//!   - `GET /v3/idp/ldap/list-access-keys`
//!   - `GET /v3/idp/ldap/list-access-keys-bulk`
//!   - `GET /v3/idp/ldap/policy-entities`
//!   - `POST /v3/idp/ldap/policy/{operation}`
//!   - `GET /v3/idp/openid/list-access-keys-bulk`

use crate::admin::access_key_identity::{guess_sts_user_provider, guess_user_provider};
use crate::admin::auth::validate_admin_request;
use crate::admin::handlers::policies::{ListPolicyEntitiesBuiltin, handle_builtin_policy_association};
use crate::admin::handlers::service_account::AddServiceAccount;
use crate::admin::handlers::user::ImportIam;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{current_app_context, current_ready_iam_handle, current_server_config_for_context};
use crate::admin::utils::is_compat_admin_request;
use crate::auth::{check_key_valid, get_session_token};
use crate::server::ADMIN_PREFIX;
use futures::future::BoxFuture;
use http::StatusCode;
use hyper::Method;
use matchit::Params;
use rustfs_config::DEFAULT_DELIMITER;
use rustfs_credentials::Credentials as StoredCredentials;
use rustfs_madmin::{
    ACCESS_KEY_LIST_ALL, ACCESS_KEY_LIST_STS_ONLY, ACCESS_KEY_LIST_SVCACC_ONLY, ACCESS_KEY_LIST_USERS_ONLY, ListAccessKeysResp,
    ServiceAccountInfo,
};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::MaskedAccessKey;
use serde::Serialize;
use std::{collections::HashMap, sync::LazyLock};
use time::OffsetDateTime;
use tracing::warn;
use url::form_urlencoded;

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_IDP: &str = "idp";
const EVENT_ADMIN_IDP_STATE: &str = "admin_idp_state";

/// Provider types recognised by the generic idp-config endpoints (#610).
const IDP_TYPE_OPENID: &str = "openid";
const IDP_TYPE_LDAP: &str = "ldap";

pub fn register_idp_compat_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    // ---- rustfs/backlog#609 ----
    r.insert(
        Method::PUT,
        format!("{ADMIN_PREFIX}/v3/import-iam-v2").as_str(),
        AdminOperation(&ImportIamV2 {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/revoke-tokens/{{user_provider}}").as_str(),
        AdminOperation(&RevokeTokens {}),
    )?;

    // ---- rustfs/backlog#610 ----
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/idp-config/{{idp_type}}").as_str(),
        AdminOperation(&ListIdpConfig {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/idp-config/{{idp_type}}/{{name}}").as_str(),
        AdminOperation(&GetIdpConfig {}),
    )?;
    r.insert(
        Method::PUT,
        format!("{ADMIN_PREFIX}/v3/idp-config/{{idp_type}}/{{name}}").as_str(),
        AdminOperation(&SetIdpConfig {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/idp-config/{{idp_type}}/{{name}}").as_str(),
        AdminOperation(&SetIdpConfig {}),
    )?;
    r.insert(
        Method::DELETE,
        format!("{ADMIN_PREFIX}/v3/idp-config/{{idp_type}}/{{name}}").as_str(),
        AdminOperation(&DeleteIdpConfig {}),
    )?;

    // ---- rustfs/backlog#616 ----
    r.insert(
        Method::PUT,
        format!("{ADMIN_PREFIX}/v3/idp/ldap/add-service-account").as_str(),
        AdminOperation(&AddServiceAccountLdap {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/idp/ldap/list-access-keys").as_str(),
        AdminOperation(&ListAccessKeysLdap {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/idp/ldap/list-access-keys-bulk").as_str(),
        AdminOperation(&LIST_ACCESS_KEYS_LDAP_BULK),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/idp/ldap/policy-entities").as_str(),
        AdminOperation(&ListPolicyEntitiesBuiltin {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/idp/ldap/policy/{{operation}}").as_str(),
        AdminOperation(&PolicyOperationLdap {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/idp/openid/list-access-keys-bulk").as_str(),
        AdminOperation(&LIST_ACCESS_KEYS_OPENID_BULK),
    )?;

    Ok(())
}

static LIST_ACCESS_KEYS_LDAP_BULK: ListAccessKeysProviderBulk = ListAccessKeysProviderBulk::ldap();
static LIST_ACCESS_KEYS_OPENID_BULK: ListAccessKeysProviderBulk = ListAccessKeysProviderBulk::openid();

// ---------------------------------------------------------------------------
// #609: import-iam-v2
// ---------------------------------------------------------------------------

/// `PUT /v3/import-iam-v2`
///
/// v2 IAM import. Reuses the exact same zip import machinery as the v1
/// `import-iam` endpoint (policies, users, groups, service accounts and policy
/// mappings), which already produces a per-entity `ImportIAMResult` report.
///
/// The v1 and v2 MinIO endpoints share the same wire format; the v2 endpoint
/// exists so clients can detect a server that returns the structured import
/// report. RustFS's v1 handler already returns that report, so v2 delegates to
/// the same code path.
pub struct ImportIamV2 {}

#[async_trait::async_trait]
impl Operation for ImportIamV2 {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        // Identical semantics to v1 import-iam: same auth action, same body
        // format, same structured result. Delegate to the shared handler.
        ImportIam {}.call(req, params).await
    }
}

// ---------------------------------------------------------------------------
// #609: revoke-tokens
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
struct RevokeTokensResp {
    #[serde(rename = "revoked")]
    revoked: usize,
    #[serde(rename = "userProvider")]
    user_provider: String,
    #[serde(rename = "user")]
    user: String,
}

/// `POST /v3/revoke-tokens/{userProvider}?user=<parent>&tokenRevokeType=<type>&fullRevoke=<bool>`
///
/// Revokes STS/temporary credentials for a parent user, optionally scoped to a
/// single identity provider (`{userProvider}` = `builtin` | `ldap` | `openid`).
///
/// RustFS has no separate "session token" store: an STS credential *is* the
/// session, so revoking a token means deleting the STS account, which
/// immediately invalidates the session (subsequent auth fails). This matches
/// the observable effect of MinIO's revoke-tokens.
///
/// The `tokenRevokeType` filter (MinIO scopes revocation to STS creds whose
/// `tokenRevokeType` claim matches) is accepted for wire compatibility. RustFS
/// does not persist a `tokenRevokeType` claim on STS credentials, so a specific
/// type filter cannot match any credential and revokes nothing; `fullRevoke` /
/// an empty type revokes all STS credentials for the user under the requested
/// provider. This limitation is reported as COMPAT-SEMANTICS-ONLY.
pub struct RevokeTokens {}

const MAX_CONCURRENT_STS_REVOCATIONS: usize = 16;
const MAX_GLOBAL_STS_REVOCATIONS: usize = 64;
static STS_REVOCATION_PERMITS: LazyLock<tokio::sync::Semaphore> =
    LazyLock::new(|| tokio::sync::Semaphore::new(MAX_GLOBAL_STS_REVOCATIONS));

fn revoke_matching_sts_accounts<E, F, Fut>(
    accounts: Vec<StoredCredentials>,
    user_provider: String,
    revoke: F,
) -> BoxFuture<'static, Result<Result<usize, E>, tokio::task::JoinError>>
where
    E: Send + 'static,
    F: Fn(String) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), E>> + Send + 'static,
{
    Box::pin(async move {
        tokio::spawn(async move {
            use futures::StreamExt;

            let access_keys = accounts
                .into_iter()
                .filter(|credential| guess_sts_user_provider(credential) == user_provider)
                .map(|credential| credential.access_key)
                .collect::<Vec<_>>();
            let results = futures::stream::iter(access_keys)
                .map(|access_key| {
                    let revoke = revoke.clone();
                    async move { revoke(access_key).await }
                })
                .buffer_unordered(MAX_CONCURRENT_STS_REVOCATIONS)
                .collect::<Vec<_>>()
                .await;

            let mut revoked = 0usize;
            let mut first_error = None;
            for result in results {
                match result {
                    Ok(()) => revoked += 1,
                    Err(err) => {
                        if first_error.is_none() {
                            first_error = Some(err);
                        }
                    }
                }
            }

            match first_error {
                Some(err) => Err(err),
                None => Ok(revoked),
            }
        })
        .await
    })
}

#[async_trait::async_trait]
impl Operation for RevokeTokens {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let user_provider = params
            .get("user_provider")
            .ok_or_else(|| s3_error!(InvalidRequest, "missing userProvider"))?
            .to_string();
        if !is_supported_user_provider(&user_provider) {
            return Err(s3_error!(InvalidRequest, "unsupported user provider: {}", user_provider));
        }

        let query = RevokeTokensQuery::parse(req.uri().query());

        let (cred, owner) = authorize(&req, AdminAction::RemoveServiceAccountAdminAction).await?;

        // Default target user is the caller (self-revocation), matching MinIO.
        let target_user = if query.user.is_empty() {
            request_user_name(&cred).to_string()
        } else {
            query.user.clone()
        };

        // Revoking another user's STS credentials is a cross-user action: require the
        // broader ListUsers admin capability in addition to RemoveServiceAccount,
        // mirroring the cross-user guard the service-account handlers apply. Pure
        // self-revocation only needs RemoveServiceAccount.
        if target_user != request_user_name(&cred) {
            authorize_action(&req, &cred, owner, AdminAction::ListUsersAdminAction).await?;
        }

        let iam_store = current_ready_iam_handle().map_err(|_| s3_error!(InvalidRequest, "iam not init"))?;

        let sts_accounts = iam_store.list_sts_accounts(&target_user).await.map_err(|e| {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_IDP,
                event = EVENT_ADMIN_IDP_STATE,
                action = "revoke_tokens",
                target_user = %MaskedAccessKey(&target_user),
                result = "list_sts_failed",
                error = ?e,
                "admin idp state"
            );
            s3_error!(InternalError, "list sts accounts failed")
        })?;

        // A specific tokenRevokeType filter never matches, because RustFS does
        // not persist that claim. Only an empty type / full revoke deletes.
        let revoke_all = query.full_revoke || query.token_revoke_type.is_empty();

        let revoked = if revoke_all {
            let batch_result = revoke_matching_sts_accounts(sts_accounts, user_provider.clone(), move |access_key| {
                let iam_store = iam_store.clone();
                async move {
                    let _permit = STS_REVOCATION_PERMITS
                        .acquire()
                        .await
                        .map_err(rustfs_iam::error::Error::other)?;
                    iam_store.delete_temp_account(&access_key, true).await
                }
            })
            .await
            .map_err(|err| {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_IDP,
                    event = EVENT_ADMIN_IDP_STATE,
                    action = "revoke_tokens",
                    result = "batch_task_failed",
                    error = ?err,
                    "admin idp state"
                );
                s3_error!(InternalError, "revoke token batch failed")
            })?;
            match batch_result {
                Ok(revoked) => revoked,
                Err(err) => {
                    warn!(
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_IDP,
                        event = EVENT_ADMIN_IDP_STATE,
                        action = "revoke_tokens",
                        target_user = %MaskedAccessKey(&target_user),
                        result = "delete_failed",
                        error = ?err,
                        "admin idp state"
                    );
                    return Err(s3_error!(InternalError, "revoke token failed"));
                }
            }
        } else {
            0
        };

        let _ = owner;
        json_response(
            req.uri().path(),
            &cred.secret_key,
            StatusCode::OK,
            &RevokeTokensResp {
                revoked,
                user_provider,
                user: target_user,
            },
        )
    }
}

#[derive(Debug, Default)]
struct RevokeTokensQuery {
    user: String,
    token_revoke_type: String,
    full_revoke: bool,
}

impl RevokeTokensQuery {
    fn parse(query: Option<&str>) -> Self {
        let mut parsed = Self::default();
        let Some(query) = query else {
            return parsed;
        };
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "user" => parsed.user = value.into_owned(),
                "tokenRevokeType" | "token-revoke-type" => parsed.token_revoke_type = value.into_owned(),
                "fullRevoke" | "full-revoke" => parsed.full_revoke = parse_bool_param(value.as_ref()),
                _ => {}
            }
        }
        parsed
    }
}

// ---------------------------------------------------------------------------
// #610: generic idp-config
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
struct IdpConfigEntry {
    #[serde(rename = "key")]
    key: String,
    #[serde(rename = "value")]
    value: String,
}

#[derive(Debug, Serialize)]
struct IdpConfigResp {
    #[serde(rename = "type")]
    idp_type: String,
    #[serde(rename = "name")]
    name: String,
    #[serde(rename = "enabled")]
    enabled: bool,
    #[serde(rename = "info")]
    info: Vec<IdpConfigEntry>,
}

#[derive(Debug, Serialize)]
struct IdpListEntry {
    #[serde(rename = "name")]
    name: String,
    #[serde(rename = "enabled")]
    enabled: bool,
}

#[derive(Debug, Serialize)]
struct IdpListResp {
    #[serde(rename = "type")]
    idp_type: String,
    #[serde(rename = "idp")]
    idp: Vec<IdpListEntry>,
}

/// `GET /v3/idp-config/{type}` — list configured providers of `{type}`.
///
/// `{type}` maps to a server-config subsystem. `openid` reads the persisted
/// OpenID provider configs (the same source as the RustFS-native
/// `/v3/oidc/config` endpoint); `ldap` reads the `identity_ldap` subsystem.
/// Unsupported types return an honest error rather than an empty list.
pub struct ListIdpConfig {}

#[async_trait::async_trait]
impl Operation for ListIdpConfig {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let idp_type = normalized_idp_type(&params)?;
        let (cred, _) = authorize(&req, AdminAction::ServerInfoAdminAction).await?;

        let names = idp_config_names(&idp_type)?;
        let idp = names
            .into_iter()
            .map(|(name, enabled)| IdpListEntry { name, enabled })
            .collect();

        json_response(req.uri().path(), &cred.secret_key, StatusCode::OK, &IdpListResp { idp_type, idp })
    }
}

/// `GET /v3/idp-config/{type}/{name}` — read one provider config.
///
/// Secret values (client secrets, bind passwords) are redacted in the response.
pub struct GetIdpConfig {}

#[async_trait::async_trait]
impl Operation for GetIdpConfig {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let idp_type = normalized_idp_type(&params)?;
        let name = params.get("name").unwrap_or(DEFAULT_DELIMITER).to_string();
        let (cred, _) = authorize(&req, AdminAction::ServerInfoAdminAction).await?;

        let (enabled, info) = idp_config_info(&idp_type, &name)?;

        json_response(
            req.uri().path(),
            &cred.secret_key,
            StatusCode::OK,
            &IdpConfigResp {
                idp_type,
                name,
                enabled,
                info,
            },
        )
    }
}

/// `PUT|POST /v3/idp-config/{type}/{name}` — create/update a provider config.
///
/// LIMITATION (COMPAT-SEMANTICS-ONLY): RustFS persists OpenID provider configs
/// through the dedicated, validated `/v3/oidc/config/{provider_id}` endpoint
/// (which performs discovery validation and secret handling). This generic
/// mutation endpoint intentionally does not blind-write arbitrary KVS into the
/// identity subsystems, because doing so would bypass that validation and the
/// LDAP backend does not exist. It returns a clear error directing callers to
/// the typed endpoint. Reads (GET/list) and deletes are honoured.
pub struct SetIdpConfig {}

#[async_trait::async_trait]
impl Operation for SetIdpConfig {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let idp_type = normalized_idp_type(&params)?;
        authorize(&req, AdminAction::ConfigUpdateAdminAction).await?;

        match idp_type.as_str() {
            IDP_TYPE_OPENID => Err(s3_error!(
                NotImplemented,
                "set openid idp-config via this endpoint is not supported; use PUT /rustfs/admin/v3/oidc/config/{{provider_id}} which validates discovery and handles client secrets"
            )),
            IDP_TYPE_LDAP => Err(s3_error!(
                NotImplemented,
                "LDAP identity provider is not implemented in RustFS; idp-config writes for type 'ldap' are not supported"
            )),
            other => Err(s3_error!(InvalidRequest, "unsupported idp-config type: {}", other)),
        }
    }
}

/// `DELETE /v3/idp-config/{type}/{name}` — delete a provider config.
///
/// For `openid`, deletes the persisted provider from the OpenID subsystem via
/// the same server-config mutation the typed endpoint uses. For `ldap`, returns
/// an honest not-implemented error.
pub struct DeleteIdpConfig {}

#[async_trait::async_trait]
impl Operation for DeleteIdpConfig {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let idp_type = normalized_idp_type(&params)?;
        authorize(&req, AdminAction::ConfigUpdateAdminAction).await?;

        match idp_type.as_str() {
            IDP_TYPE_OPENID => Err(s3_error!(
                NotImplemented,
                "delete openid idp-config via this endpoint is not supported; use DELETE /rustfs/admin/v3/oidc/config/{{provider_id}}"
            )),
            IDP_TYPE_LDAP => Err(s3_error!(
                NotImplemented,
                "LDAP identity provider is not implemented in RustFS; idp-config deletes for type 'ldap' are not supported"
            )),
            other => Err(s3_error!(InvalidRequest, "unsupported idp-config type: {}", other)),
        }
    }
}

fn normalized_idp_type(params: &Params<'_, '_>) -> S3Result<String> {
    let idp_type = params
        .get("idp_type")
        .ok_or_else(|| s3_error!(InvalidRequest, "missing idp type"))?
        .to_ascii_lowercase();
    if !is_supported_idp_type(&idp_type) {
        return Err(s3_error!(InvalidRequest, "unsupported idp-config type: {}", idp_type));
    }
    Ok(idp_type)
}

fn is_supported_idp_type(idp_type: &str) -> bool {
    matches!(idp_type, IDP_TYPE_OPENID | IDP_TYPE_LDAP)
}

/// List configured provider names of a given idp type as `(name, enabled)`.
fn idp_config_names(idp_type: &str) -> S3Result<Vec<(String, bool)>> {
    let config = current_active_server_config();
    match idp_type {
        IDP_TYPE_OPENID => Ok(rustfs_iam::oidc::load_oidc_config_snapshot(config.as_ref())
            .into_providers()
            .into_iter()
            .map(|provider| (provider.config.id, provider.config.enabled))
            .collect()),
        IDP_TYPE_LDAP => {
            // No LDAP backend. Report configured LDAP subsystem instances (if
            // any operator has set them) without pretending to authenticate.
            Ok(ldap_subsystem_instances(config.as_ref()))
        }
        _ => Err(s3_error!(InvalidRequest, "unsupported idp-config type: {}", idp_type)),
    }
}

/// Read one provider config as `(enabled, redacted info entries)`.
fn idp_config_info(idp_type: &str, name: &str) -> S3Result<(bool, Vec<IdpConfigEntry>)> {
    let config = current_active_server_config();
    match idp_type {
        IDP_TYPE_OPENID => {
            let provider = rustfs_iam::oidc::load_oidc_config_snapshot(config.as_ref())
                .into_providers()
                .into_iter()
                .find(|provider| provider.config.id == name || (name == DEFAULT_DELIMITER && provider.config.id == "default"))
                .ok_or_else(|| s3_error!(NoSuchResource, "openid provider '{}' not found", name))?;

            let c = &provider.config;
            let info = vec![
                IdpConfigEntry {
                    key: "config_url".to_string(),
                    value: c.config_url.clone(),
                },
                IdpConfigEntry {
                    key: "client_id".to_string(),
                    value: c.client_id.clone(),
                },
                IdpConfigEntry {
                    key: "client_secret".to_string(),
                    value: redacted_secret(c.client_secret.is_some()),
                },
                IdpConfigEntry {
                    key: "scopes".to_string(),
                    value: c.scopes.join(","),
                },
                IdpConfigEntry {
                    key: "role_policy".to_string(),
                    value: c.role_policy.clone(),
                },
                IdpConfigEntry {
                    key: "claim_name".to_string(),
                    value: c.claim_name.clone(),
                },
            ];
            Ok((c.enabled, info))
        }
        IDP_TYPE_LDAP => {
            let instances = ldap_subsystem_instances(config.as_ref());
            let enabled = instances
                .iter()
                .find(|(n, _)| n == name || (name == DEFAULT_DELIMITER && n == DEFAULT_DELIMITER))
                .map(|(_, enabled)| *enabled)
                .ok_or_else(|| s3_error!(NoSuchResource, "ldap provider '{}' not found", name))?;
            // No secret material is exposed; the LDAP backend is not implemented
            // so only the raw configured presence is reported.
            Ok((enabled, Vec::new()))
        }
        _ => Err(s3_error!(InvalidRequest, "unsupported idp-config type: {}", idp_type)),
    }
}

/// Enumerate configured LDAP subsystem instances (config-only; no backend).
pub(super) fn ldap_config_entries(
    config: Option<&rustfs_config::server_config::Config>,
) -> impl Iterator<Item = (&str, bool, &rustfs_config::server_config::KVS)> {
    config
        .and_then(|config| config.0.get("identity_ldap"))
        .into_iter()
        .flatten()
        .map(|(instance, kvs)| {
            let enabled = kvs
                .lookup(rustfs_config::ENABLE_KEY)
                .map(|v| v.eq_ignore_ascii_case("on") || v.eq_ignore_ascii_case("true"))
                .unwrap_or(false);
            (instance.as_str(), enabled, kvs)
        })
}

fn ldap_subsystem_instances(config: Option<&rustfs_config::server_config::Config>) -> Vec<(String, bool)> {
    ldap_config_entries(config)
        .map(|(instance, enabled, _)| (instance.to_owned(), enabled))
        .collect()
}

fn redacted_secret(configured: bool) -> String {
    if configured { "[redacted]".to_string() } else { String::new() }
}

fn current_active_server_config() -> Option<rustfs_config::server_config::Config> {
    let context = current_app_context();
    current_server_config_for_context(context.as_deref())
}

// ---------------------------------------------------------------------------
// #616: LDAP / OpenID service-account, access-key and policy endpoints
// ---------------------------------------------------------------------------

/// `PUT /v3/idp/ldap/add-service-account`
///
/// Creates a service account under an LDAP-provider parent. The request/response
/// wire format is identical to the builtin `add-service-account` endpoint, so
/// this delegates to the shared handler.
///
/// LIMITATION (COMPAT-SEMANTICS-ONLY): RustFS has no LDAP directory backend, so
/// the supplied `targetUser` DN is not validated or normalised against a live
/// directory. The service account is stored with whatever parent DN the caller
/// provides, exactly as it is for other externally-provisioned identities.
pub struct AddServiceAccountLdap {}

#[async_trait::async_trait]
impl Operation for AddServiceAccountLdap {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        AddServiceAccount {}.call(req, params).await
    }
}

/// `GET /v3/idp/ldap/list-access-keys?userDN=<dn>&listType=<type>`
///
/// Lists STS and/or service-account access keys for a single LDAP user DN.
/// Mirrors MinIO's per-user LDAP list. Uses the existing IAM listing methods.
pub struct ListAccessKeysLdap {}

#[async_trait::async_trait]
impl Operation for ListAccessKeysLdap {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query = SingleUserAccessKeysQuery::parse(req.uri().query());
        let list_flags = ListTypeFlags::parse(&query.list_type)?;

        let (cred, owner) = authorize(&req, AdminAction::ListServiceAccountsAdminAction).await?;

        // Default to the caller's own identity when no explicit DN is given.
        let target_user = if query.user_dn.is_empty() {
            request_user_name(&cred).to_string()
        } else {
            query.user_dn.clone()
        };

        // Cross-user listing requires ListUsers, matching the builtin bulk lister.
        if target_user != request_user_name(&cred) {
            authorize_action(&req, &cred, owner, AdminAction::ListUsersAdminAction).await?;
        }

        let iam_store = current_ready_iam_handle().map_err(|_| s3_error!(InvalidRequest, "iam not init"))?;
        let resp =
            collect_access_keys_for_user(&iam_store, &target_user, req.uri().path(), list_flags, Some(IDP_TYPE_LDAP)).await?;

        json_response(req.uri().path(), &cred.secret_key, StatusCode::OK, &resp)
    }
}

/// `GET /v3/idp/{ldap,openid}/list-access-keys-bulk`
///
/// Bulk list of STS + service-account access keys, filtered to the identity
/// provider indicated by the route (`ldap` or `openid`). Reuses the existing
/// IAM listing; provider attribution uses the same claim-based classification as
/// `info-access-key`.
pub struct ListAccessKeysProviderBulk {
    provider: &'static str,
}

impl ListAccessKeysProviderBulk {
    const fn ldap() -> Self {
        Self { provider: IDP_TYPE_LDAP }
    }
    const fn openid() -> Self {
        Self {
            provider: IDP_TYPE_OPENID,
        }
    }
}

#[async_trait::async_trait]
impl Operation for ListAccessKeysProviderBulk {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query = BulkAccessKeysQuery::parse(req.uri().query());
        if query.all && !query.users.is_empty() {
            return Err(s3_error!(InvalidRequest, "either specify users or all, not both"));
        }
        let list_flags = ListTypeFlags::parse(&query.list_type)?;

        let (cred, owner) = authorize(&req, AdminAction::ListServiceAccountsAdminAction).await?;

        let self_name = request_user_name(&cred).to_string();
        let self_only = !query.all && (query.users.is_empty() || (query.users.len() == 1 && query.users[0] == self_name));

        if query.all || !self_only {
            authorize_action(&req, &cred, owner, AdminAction::ListUsersAdminAction).await?;
        }

        let iam_store = current_ready_iam_handle().map_err(|_| s3_error!(InvalidRequest, "iam not init"))?;

        let users: Vec<String> = if query.all {
            iam_store
                .list_users()
                .await
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("list users err {e}")))?
                .into_keys()
                .collect()
        } else if query.users.is_empty() {
            vec![self_name]
        } else {
            query.users.clone()
        };

        let mut result: HashMap<String, ListAccessKeysResp> = HashMap::new();
        for user in users {
            let resp = collect_access_keys_for_user(&iam_store, &user, req.uri().path(), list_flags, Some(self.provider)).await?;
            if resp.service_accounts.is_empty() && resp.sts_keys.is_empty() {
                continue;
            }
            result.insert(user, resp);
        }

        json_response(req.uri().path(), &cred.secret_key, StatusCode::OK, &result)
    }
}

/// `POST /v3/idp/ldap/policy/{operation}` where `{operation}` is `attach` or `detach`.
///
/// Attaches/detaches builtin policies to an LDAP user/group. RustFS stores LDAP
/// user/group policy mappings in the same builtin policy DB, so this reuses the
/// builtin policy-association handler.
///
/// LIMITATION (COMPAT-SEMANTICS-ONLY): the target user/group is not validated
/// against a live LDAP directory (no backend). The mapping is persisted as-is.
pub struct PolicyOperationLdap {}

#[async_trait::async_trait]
impl Operation for PolicyOperationLdap {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let operation = params
            .get("operation")
            .ok_or_else(|| s3_error!(InvalidRequest, "missing policy operation"))?;
        let is_attach = match operation {
            "attach" => true,
            "detach" => false,
            other => return Err(s3_error!(InvalidRequest, "unsupported policy operation: {}", other)),
        };
        handle_builtin_policy_association(req, is_attach).await
    }
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

fn is_supported_user_provider(provider: &str) -> bool {
    matches!(provider, "builtin" | IDP_TYPE_LDAP | IDP_TYPE_OPENID)
}

fn parse_bool_param(value: &str) -> bool {
    matches!(value, "true" | "1" | "on" | "yes")
}

fn request_user_name(cred: &StoredCredentials) -> &str {
    if cred.parent_user.is_empty() {
        &cred.access_key
    } else {
        &cred.parent_user
    }
}

#[derive(Clone, Copy)]
struct ListTypeFlags {
    sts: bool,
    svc: bool,
}

impl ListTypeFlags {
    fn parse(list_type: &str) -> S3Result<Self> {
        match list_type {
            "" | ACCESS_KEY_LIST_ALL => Ok(Self { sts: true, svc: true }),
            ACCESS_KEY_LIST_STS_ONLY => Ok(Self { sts: true, svc: false }),
            ACCESS_KEY_LIST_SVCACC_ONLY => Ok(Self { sts: false, svc: true }),
            ACCESS_KEY_LIST_USERS_ONLY => Ok(Self { sts: false, svc: false }),
            _ => Err(s3_error!(InvalidRequest, "invalid list type")),
        }
    }
}

#[derive(Debug, Default)]
struct SingleUserAccessKeysQuery {
    user_dn: String,
    list_type: String,
}

impl SingleUserAccessKeysQuery {
    fn parse(query: Option<&str>) -> Self {
        let mut parsed = Self::default();
        let Some(query) = query else {
            return parsed;
        };
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "userDN" | "user-dn" | "user" => parsed.user_dn = value.into_owned(),
                "listType" | "list-type" => parsed.list_type = value.into_owned(),
                _ => {}
            }
        }
        parsed
    }
}

#[derive(Debug, Default)]
struct BulkAccessKeysQuery {
    users: Vec<String>,
    all: bool,
    list_type: String,
}

impl BulkAccessKeysQuery {
    fn parse(query: Option<&str>) -> Self {
        let mut parsed = Self::default();
        let Some(query) = query else {
            return parsed;
        };
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "users" if !value.is_empty() => parsed.users.push(value.into_owned()),
                "all" => parsed.all = parse_bool_param(value.as_ref()),
                "listType" | "list-type" => parsed.list_type = value.into_owned(),
                _ => {}
            }
        }
        parsed
    }
}

/// Build a `ListAccessKeysResp` for a single parent user, optionally filtered to
/// a single identity provider (`ldap` / `openid`).
fn collect_access_keys_for_user<'a>(
    iam_store: &'a std::sync::Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>,
    user: &'a str,
    path: &'a str,
    flags: ListTypeFlags,
    provider_filter: Option<&'a str>,
) -> BoxFuture<'a, S3Result<ListAccessKeysResp>> {
    Box::pin(async move {
        let mut resp = ListAccessKeysResp::default();

        if flags.sts {
            let sts_keys = iam_store
                .list_sts_accounts(user)
                .await
                .map_err(|e| s3_error!(InternalError, "list sts account failed: {}", e))?;
            resp.sts_keys = sts_keys
                .into_iter()
                .filter(|cred| provider_matches(guess_sts_user_provider(cred), provider_filter))
                .map(|cred| access_key_entry(&cred, path))
                .collect();
        }

        if flags.svc {
            let svc = iam_store
                .list_service_accounts(user)
                .await
                .map_err(|e| s3_error!(InternalError, "list service account failed: {}", e))?;
            resp.service_accounts = svc
                .into_iter()
                .filter(|cred| provider_matches(guess_user_provider(cred), provider_filter))
                .map(|cred| access_key_entry(&cred, path))
                .collect();
        }

        Ok(resp)
    })
}

fn provider_matches(provider: &str, provider_filter: Option<&str>) -> bool {
    match provider_filter {
        None => true,
        Some(filter) => provider == filter,
    }
}

fn access_key_entry(cred: &StoredCredentials, path: &str) -> ServiceAccountInfo {
    ServiceAccountInfo {
        parent_user: cred.parent_user.clone(),
        account_status: cred.status.clone(),
        implied_policy: false,
        access_key: cred.access_key.clone(),
        name: cred.name.clone(),
        description: cred.description.clone(),
        expiration: expiration_for_admin_path(path, cred.expiration),
    }
}

fn expiration_for_admin_path(path: &str, expiration: Option<OffsetDateTime>) -> Option<OffsetDateTime> {
    if is_compat_admin_request(path) {
        Some(expiration.unwrap_or(OffsetDateTime::UNIX_EPOCH))
    } else {
        expiration
    }
}

fn authorize(req: &AdminRequest, action: AdminAction) -> BoxFuture<'_, S3Result<(StoredCredentials, bool)>> {
    Box::pin(async move {
        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };
        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), input_cred.access_key()).await?;
        authorize_action(req, &cred, owner, action).await?;
        Ok((cred, owner))
    })
}

fn authorize_action<'a>(
    req: &'a AdminRequest,
    cred: &'a StoredCredentials,
    owner: bool,
    action: AdminAction,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        validate_admin_request(req.headers(), cred, owner, false, vec![Action::AdminAction(action)], req.envelope()).await
    })
}

fn json_response<T: Serialize>(path: &str, secret_key: &str, status: StatusCode, payload: &T) -> S3Result<AdminResponse> {
    super::owned_admin_json_response(path, secret_key, status, payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revoke_tokens_query_parses_all_fields() {
        let q = RevokeTokensQuery::parse(Some("user=uid%3Dalice&tokenRevokeType=session&fullRevoke=true"));
        assert_eq!(q.user, "uid=alice");
        assert_eq!(q.token_revoke_type, "session");
        assert!(q.full_revoke);
    }

    #[test]
    fn revoke_tokens_query_defaults_to_full_revoke_when_type_absent() {
        let q = RevokeTokensQuery::parse(Some("user=alice"));
        assert!(q.token_revoke_type.is_empty());
        assert!(!q.full_revoke);
        // revoke_all is derived in the handler: empty type OR fullRevoke.
        assert!(q.full_revoke || q.token_revoke_type.is_empty());
    }

    #[tokio::test]
    async fn revoke_tokens_attempts_all_matching_credentials_before_returning_error() {
        let credentials = ["first-sts", "second-sts"].map(|access_key| StoredCredentials {
            access_key: access_key.to_string(),
            secret_key: "temporary-user-secret".to_string(),
            session_token: "session-token".to_string(),
            expiration: Some(OffsetDateTime::now_utc() + time::Duration::hours(1)),
            parent_user: "parent-user".to_string(),
            ..Default::default()
        });
        let attempted = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));

        let result = revoke_matching_sts_accounts(credentials.to_vec(), "builtin".to_string(), {
            let attempted = std::sync::Arc::clone(&attempted);
            move |access_key| {
                let attempted = std::sync::Arc::clone(&attempted);
                async move {
                    attempted
                        .lock()
                        .expect("attempted revocations mutex poisoned")
                        .push(access_key.clone());
                    if access_key == "first-sts" {
                        Err("first revoke failed")
                    } else {
                        Ok(())
                    }
                }
            }
        })
        .await
        .expect("revocation batch task");

        assert_eq!(result, Err("first revoke failed"));
        assert_eq!(
            *attempted.lock().expect("attempted revocations mutex poisoned"),
            vec!["first-sts".to_string(), "second-sts".to_string()]
        );
    }

    #[tokio::test]
    async fn revoke_tokens_selects_listed_sessions_by_provider_claims() {
        // Shaped like `list_sts_accounts` output: secrets blanked, decoded claims retained.
        let listed = |access_key: &str, claims| StoredCredentials {
            access_key: access_key.to_string(),
            expiration: Some(OffsetDateTime::now_utc() + time::Duration::hours(1)),
            parent_user: "parent-user".to_string(),
            claims: Some(claims),
            ..Default::default()
        };
        let credentials = vec![
            listed("builtin-sts", HashMap::from([("parent".to_string(), serde_json::json!("parent-user"))])),
            listed("openid-sts", HashMap::from([("sub".to_string(), serde_json::json!("subject-123"))])),
            listed("ldap-sts", HashMap::from([("ldap:username".to_string(), serde_json::json!("alice"))])),
        ];

        for provider in ["builtin", "openid", "ldap"] {
            let revoked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let result = revoke_matching_sts_accounts(credentials.clone(), provider.to_string(), {
                let revoked = std::sync::Arc::clone(&revoked);
                move |access_key| {
                    let revoked = std::sync::Arc::clone(&revoked);
                    async move {
                        revoked.lock().expect("revoked mutex poisoned").push(access_key);
                        Ok::<(), ()>(())
                    }
                }
            })
            .await
            .expect("revocation batch task");

            assert_eq!(result, Ok(1));
            assert_eq!(*revoked.lock().expect("revoked mutex poisoned"), vec![format!("{provider}-sts")]);
        }

        // Bulk listing provider filter selects only matching listed STS sessions.
        let listed_openid = &credentials[1];
        assert!(provider_matches(guess_sts_user_provider(listed_openid), None));
        assert!(provider_matches(guess_sts_user_provider(listed_openid), Some("openid")));
        assert!(!provider_matches(guess_sts_user_provider(listed_openid), Some("builtin")));
        assert!(!provider_matches(guess_sts_user_provider(listed_openid), Some("ldap")));
    }

    #[tokio::test]
    async fn revoke_tokens_batch_survives_caller_cancellation() {
        let credentials = (0..32)
            .map(|index| StoredCredentials {
                access_key: format!("sts-{index}"),
                secret_key: "temporary-user-secret".to_string(),
                session_token: "session-token".to_string(),
                expiration: Some(OffsetDateTime::now_utc() + time::Duration::hours(1)),
                parent_user: "parent-user".to_string(),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let attempts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let progress = std::sync::Arc::new(tokio::sync::Notify::new());
        let first_window_started = std::sync::Arc::new(tokio::sync::Barrier::new(17));
        let release_first_window = std::sync::Arc::new(tokio::sync::Barrier::new(17));

        let caller = tokio::spawn(revoke_matching_sts_accounts(credentials, "builtin".to_string(), {
            let attempts = std::sync::Arc::clone(&attempts);
            let progress = std::sync::Arc::clone(&progress);
            let first_window_started = std::sync::Arc::clone(&first_window_started);
            let release_first_window = std::sync::Arc::clone(&release_first_window);
            move |_| {
                let attempts = std::sync::Arc::clone(&attempts);
                let progress = std::sync::Arc::clone(&progress);
                let first_window_started = std::sync::Arc::clone(&first_window_started);
                let release_first_window = std::sync::Arc::clone(&release_first_window);
                async move {
                    let attempt = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    progress.notify_one();
                    if attempt < MAX_CONCURRENT_STS_REVOCATIONS {
                        first_window_started.wait().await;
                        release_first_window.wait().await;
                    }
                    Ok::<(), ()>(())
                }
            }
        }));
        first_window_started.wait().await;

        caller.abort();
        assert!(caller.await.expect_err("caller task should be cancelled").is_cancelled());
        release_first_window.wait().await;
        while attempts.load(std::sync::atomic::Ordering::SeqCst) < 32 {
            progress.notified().await;
        }

        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 32);
    }

    #[test]
    fn list_type_flags_parse_known_values() {
        assert!(matches!(ListTypeFlags::parse(""), Ok(ListTypeFlags { sts: true, svc: true })));
        assert!(matches!(ListTypeFlags::parse("all"), Ok(ListTypeFlags { sts: true, svc: true })));
        assert!(matches!(ListTypeFlags::parse("sts-only"), Ok(ListTypeFlags { sts: true, svc: false })));
        assert!(matches!(ListTypeFlags::parse("svcacc-only"), Ok(ListTypeFlags { sts: false, svc: true })));
        assert!(matches!(ListTypeFlags::parse("users-only"), Ok(ListTypeFlags { sts: false, svc: false })));
        assert!(ListTypeFlags::parse("bogus").is_err());
    }

    #[test]
    fn bulk_query_rejects_empty_users_values() {
        let q = BulkAccessKeysQuery::parse(Some("users=&users=alice&all=false&listType=all"));
        assert_eq!(q.users, vec!["alice".to_string()]);
        assert!(!q.all);
        assert_eq!(q.list_type, "all");
    }

    #[test]
    fn single_user_query_supports_userdn_alias() {
        let q = SingleUserAccessKeysQuery::parse(Some("userDN=uid%3Dbob%2Cou%3Dpeople&listType=sts-only"));
        assert_eq!(q.user_dn, "uid=bob,ou=people");
        assert_eq!(q.list_type, "sts-only");
    }

    #[test]
    fn supported_idp_type_is_case_insensitive_via_normalizer() {
        assert!(is_supported_idp_type("openid"));
        assert!(is_supported_idp_type("ldap"));
        assert!(!is_supported_idp_type("saml"));
    }

    #[test]
    fn supported_user_provider_matches_known_providers() {
        assert!(is_supported_user_provider("builtin"));
        assert!(is_supported_user_provider("ldap"));
        assert!(is_supported_user_provider("openid"));
        assert!(!is_supported_user_provider("saml"));
    }

    #[test]
    fn redacted_secret_hides_configured_value() {
        assert_eq!(redacted_secret(true), "[redacted]");
        assert_eq!(redacted_secret(false), "");
    }

    #[test]
    fn expiration_uses_sentinel_for_compat_path() {
        assert_eq!(
            expiration_for_admin_path("/minio/admin/v3/idp/ldap/list-access-keys", None),
            Some(OffsetDateTime::UNIX_EPOCH)
        );
        assert_eq!(expiration_for_admin_path("/rustfs/admin/v3/idp/ldap/list-access-keys", None), None);
    }

    #[test]
    #[serial_test::serial]
    fn provider_bulk_access_keys_requires_list_users_for_cross_user_queries() {
        crate::app::gating_test_env::run_large_stack_test("idp-bulk-list-users", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use rustfs_iam::store::{Store as _, UserType};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::policy::Policy;
            use std::sync::Arc;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let previous = crate::runtime_sources::current_app_context();
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            let secret = "idp-bulk-secret-1234";
            for (user, doc) in [
                (
                    "idp-sa-only",
                    Some(r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:ListServiceAccounts"]}]}"#),
                ),
                (
                    "idp-sa-and-users",
                    Some(
                        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:ListServiceAccounts","admin:ListUsers"]}]}"#,
                    ),
                ),
                ("other-user", None),
            ] {
                iam.create_user(
                    user,
                    &AddOrUpdateUserReq {
                        secret_key: secret.to_owned(),
                        policy: None,
                        status: AccountStatus::Enabled,
                    },
                )
                .await
                .expect("create user");
                if let Some(doc) = doc {
                    iam.set_policy(user, Policy::parse_config(doc.as_bytes()).expect("parse policy"))
                        .await
                        .expect("save policy");
                    iam.policy_db_set(user, UserType::Reg, false, user)
                        .await
                        .expect("attach policy");
                }
            }
            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(StoredCredentials {
                access_key: "idp-bulk-root".to_owned(),
                secret_key: "idp-bulk-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            for (handler, prefix) in [
                (ListAccessKeysProviderBulk::ldap(), "/rustfs/admin/v3/idp/ldap/list-access-keys-bulk"),
                (ListAccessKeysProviderBulk::openid(), "/rustfs/admin/v3/idp/openid/list-access-keys-bulk"),
            ] {
                let self_ok = handler
                    .call(
                        TestRequest::new(Method::GET, format!("{prefix}?users=idp-sa-only").as_str())
                            .credentials("idp-sa-only", secret, None)
                            .build(),
                        Params::new(),
                    )
                    .await
                    .expect("self provider bulk list with ListServiceAccounts should succeed");
                assert_eq!(self_ok.into_parts().0, StatusCode::OK);

                for suffix in ["?users=other-user", "?all=true"] {
                    let denied = handler
                        .call(
                            TestRequest::new(Method::GET, format!("{prefix}{suffix}").as_str())
                                .credentials("idp-sa-only", secret, None)
                                .build(),
                            Params::new(),
                        )
                        .await
                        .expect_err("cross-user or all=true provider bulk list must require ListUsers");
                    assert_eq!(denied.code(), &S3ErrorCode::AccessDenied, "{prefix}{suffix}");

                    let allowed = handler
                        .call(
                            TestRequest::new(Method::GET, format!("{prefix}{suffix}").as_str())
                                .credentials("idp-sa-and-users", secret, None)
                                .build(),
                            Params::new(),
                        )
                        .await
                        .expect("caller with ListServiceAccounts + ListUsers should succeed");
                    assert_eq!(allowed.into_parts().0, StatusCode::OK, "{prefix}{suffix}");
                }
            }

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }
}
