// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! OIDC changes use the same configuration transaction and restart boundary as v3.

pub(super) mod input;
#[cfg(test)]
mod tests;

use super::{
    AdminAction, AdminRequest, AdminResponse, Config, IdentityProvider, Operation, Params, ProviderType, Revision, S3Result,
    StatusCode, binding, load_oidc_config_snapshot, owned_json_response, parse_query, project_at,
    read_optional_admin_server_config, revision_key,
};
use crate::admin::handlers::mutation_v5::{DeleteQuery, UpdateQuery};
use crate::admin::{
    handlers::{
        admin_v5::{
            can_write_local_settings, etag_mismatch, read_json_body_with_validated_query, read_limited_json_body, valid_etag,
        },
        cluster_v5::authorize_with_credentials,
        groups_v5::standalone_write,
        iam_directory_v5::{confirm_iam_change, provider_target_id},
        mutation_receipt_v5::{Admission, Request},
        operation_claims_v5::credential_digest,
        service_account::request_user_name,
        supervise_admin_mutation,
    },
    runtime_sources::AppContext,
    service::{
        config::StorageClassMutationCheck,
        config_transaction::{ConfigConvergence, ConfigTransactionError, ServerConfigTransactionClient},
        oidc_config::{self, OidcAdminConfigError},
    },
};
use crate::app::express_usecase::revoke_express_principal_cluster_wide;
use input::{Create, CreateQuery, Revoke, Update};
use rustfs_config::oidc::IDENTITY_OPENID_SUB_SYS;
use rustfs_iam::oidc::{
    OidcConfigError, OidcProviderConfigInput, build_upsert_provider_config, delete_persisted_provider_config,
    upsert_persisted_provider_config, validate_mutable_provider_id,
};
use rustfs_s3_types::{S3Error, S3ErrorCode, s3_error};
use serde::Serialize;
use serde_json::{Value, json};
use std::sync::Arc;

pub(in crate::admin::handlers) enum IdentityProviderWriteV5Handler {
    Create,
    Update,
    Delete,
    Validate,
    RevokeTokens,
}

const MAX_BYTES: usize = 64 * 1024;

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn oidc_only(provider_type: ProviderType) -> S3Result<()> {
    if provider_type != ProviderType::Oidc {
        return Err(s3_error!(PreconditionFailed));
    }
    Ok(())
}

fn checked_id(id: &str) -> S3Result<()> {
    // "_" is the on-disk spelling of the public "default" provider.
    if id.is_empty() || id.len() > 255 || id == "_" || !id.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
    {
        return Err(invalid());
    }
    Ok(())
}

fn provider_id(path: &str, action: &str) -> S3Result<String> {
    let key = provider_target_id(path, action)?;
    oidc_only(ProviderType::from_key(&key)?)?;
    let id = key.strip_prefix("oidc:").ok_or_else(invalid)?;
    checked_id(id)?;
    Ok(id.to_owned())
}

#[derive(Serialize)]
enum Change {
    Create(Create),
    Update(Update),
    Delete(String),
    Revoke(Revoke),
}

struct Input {
    id: String,
    request_id: Option<String>,
    change: Change,
}

async fn create_request(req: &mut AdminRequest) -> S3Result<Input> {
    let query: CreateQuery = parse_query(req.uri().query())?;
    checked_id(&query.provider_id)?;
    let body: Create = read_json_body_with_validated_query(req, MAX_BYTES).await?;
    oidc_only(body.provider_type)?;
    Ok(Input {
        id: query.provider_id,
        request_id: query.request_id,
        change: Change::Create(body),
    })
}

async fn update_request(req: &mut AdminRequest) -> S3Result<Input> {
    let query: UpdateQuery = parse_query(req.uri().query())?;
    let id = provider_id(req.uri().path(), "")?;
    let body: Update = read_json_body_with_validated_query(req, MAX_BYTES).await?;
    body.validate(&id, &query.update_mask)?;
    Ok(Input {
        id,
        request_id: query.request_id,
        change: Change::Update(body),
    })
}

fn delete_request(req: &AdminRequest) -> S3Result<Input> {
    let query: DeleteQuery = parse_query(req.uri().query())?;
    if !req.body_is_known_empty() || !valid_etag(&query.etag) {
        return Err(invalid());
    }
    Ok(Input {
        id: provider_id(req.uri().path(), "")?,
        request_id: query.request_id,
        change: Change::Delete(query.etag),
    })
}

async fn revoke_request(req: &mut AdminRequest) -> S3Result<Input> {
    let id = provider_id(req.uri().path(), ":revokeTokens")?;
    let mut body: Revoke = read_limited_json_body(req, 1024).await?;
    Ok(Input {
        id,
        request_id: body.request_id.take(),
        change: Change::Revoke(body),
    })
}

async fn validate(req: &mut AdminRequest, action: AdminAction) -> S3Result<AdminResponse> {
    let (app, caller) = authorize_with_credentials(req, action).await?;
    let request: Create = read_limited_json_body(req, MAX_BYTES).await?;
    oidc_only(request.provider_type)?;
    let input = request.settings.merge(None, request.credentials, None)?;
    // Only return a finding, not discovery metadata, endpoint URLs, or raw network errors.
    let response = match oidc_config::validate_config(input).await {
        Ok(_) => json!({"valid":true,"issues":[]}),
        Err(OidcAdminConfigError::Config(_)) => {
            json!({"valid":false,"issues":[{"field":"settings","reason":"INVALID_CONFIGURATION"}]})
        }
        Err(OidcAdminConfigError::Validation(_)) => {
            json!({"valid":false,"issues":[{"field":"settings","reason":"DISCOVERY_FAILED"}]})
        }
        Err(_) => return Err(unavailable()),
    };
    let (current, signer) = authorize_with_credentials(req, action).await?;
    if !Arc::ptr_eq(&app, &current) || credential_digest(&caller) != credential_digest(&signer) {
        return Err(unavailable());
    }
    owned_json_response(StatusCode::OK, &response)
}

struct Actor {
    app: Arc<AppContext>,
    identity: [u8; 32],
    action: AdminAction,
    additional: Option<AdminAction>,
    target: Option<String>,
}

impl Actor {
    async fn resolve(req: &AdminRequest, action: AdminAction, input: &Input) -> S3Result<Self> {
        let (app, caller) = authorize_with_credentials(req, action).await?;
        let (additional, target) = if let Change::Revoke(body) = &input.change {
            let parent = request_user_name(&caller);
            let target = body.target(parent)?;
            ((target != parent).then_some(AdminAction::ListUsersAdminAction), Some(target.to_owned()))
        } else {
            (Some(AdminAction::ManageOpenIDConfigAdminAction), None)
        };
        let actor = Self {
            app,
            identity: credential_digest(&caller),
            action,
            additional,
            target,
        };
        if let Some(extra) = additional {
            actor.require(req, extra).await?;
        }
        Ok(actor)
    }

    async fn require(&self, req: &AdminRequest, action: AdminAction) -> S3Result<()> {
        let (app, caller) = authorize_with_credentials(req, action).await?;
        if !Arc::ptr_eq(&app, &self.app) || self.identity != credential_digest(&caller) {
            return Err(unavailable());
        }
        Ok(())
    }

    async fn confirm(&self, req: &AdminRequest) -> S3Result<()> {
        self.require(req, self.action).await?;
        if let Some(extra) = self.additional {
            self.require(req, extra).await?;
        }
        Ok(())
    }
}

fn configure(id: &str, change: Change, before: &Config) -> S3Result<Config> {
    validate_mutable_provider_id(id).map_err(|error| match error {
        OidcConfigError::EnvironmentManaged => s3_error!(PreconditionFailed),
        _ => invalid(),
    })?;
    let mut after = before.clone();
    let providers = load_oidc_config_snapshot(Some(before));
    let current = providers
        .providers()
        .iter()
        .find(|provider| provider.config.id == id)
        .map(|provider| &provider.config);
    let input = match change {
        Change::Create(body) => {
            if current.is_some() {
                let mut conflict = S3Error::new(S3ErrorCode::Custom("IdentityProviderAlreadyExists".into()));
                conflict.set_status_code(StatusCode::CONFLICT);
                return Err(conflict);
            }
            body.settings.merge(None, body.credentials, None)?
        }
        Change::Update(body) => {
            let provider = current.ok_or_else(|| s3_error!(NoSuchResource))?;
            body.settings
                .unwrap_or_default()
                .merge(Some(provider), body.credentials, body.enabled)?
        }
        Change::Delete(_) => {
            if current.ok_or_else(|| s3_error!(NoSuchResource))?.enabled {
                return Err(s3_error!(PreconditionFailed));
            }
            delete_persisted_provider_config(&mut after, id).map_err(|_| unavailable())?;
            return Ok(after);
        }
        Change::Revoke(_) => return Err(invalid()),
    };
    let (_, input): (String, OidcProviderConfigInput) = input.into();
    let next = build_upsert_provider_config(id, input, current.and_then(|config| config.client_secret.clone()))
        .map_err(|_| invalid())?;
    if current != Some(&next) {
        upsert_persisted_provider_config(&mut after, &next);
    }
    Ok(after)
}

fn validation_error(error: ConfigTransactionError) -> S3Error {
    match error.into_s3_error().code() {
        S3ErrorCode::InvalidArgument | S3ErrorCode::InvalidRequest => invalid(),
        S3ErrorCode::AccessDenied => s3_error!(AccessDenied),
        _ => unavailable(),
    }
}

fn current_provider(config: &Config, key: &str, revision: &Revision<'_>) -> S3Result<IdentityProvider> {
    project_at(Some(config), Some(ProviderType::Oidc), Some(revision))?
        .remove(key)
        .ok_or_else(|| s3_error!(NoSuchResource))
}

fn check_delete_dependencies(app: &AppContext, id: &str) -> S3Result<()> {
    // A persisted disable does not turn off an already running login adapter.
    if app
        .federated_identity()
        .handle()
        .is_some_and(|service| service.list_providers().iter().any(|provider| provider.provider_id == id))
    {
        return Err(s3_error!(PreconditionFailed));
    }
    if !app.iam().is_ready() {
        return Err(unavailable());
    }
    if app.iam().handle().has_oidc_provider_references(id) {
        return Err(s3_error!(PreconditionFailed));
    }
    Ok(())
}

async fn apply(req: &AdminRequest, actor: &Actor, input: Input, receipt: Request) -> S3Result<Value> {
    let store = actor.app.object_store();
    if !can_write_local_settings(&store) {
        return Err(unavailable());
    }
    let _guards = standalone_write(store.clone()).await?;
    actor.confirm(req).await?;
    if let Some(result) = receipt.lookup(&store).await? {
        return Ok(result);
    }
    let client = ServerConfigTransactionClient::new(store.clone(), Some(actor.app.clone()));
    let snapshot = client
        .begin_server_config_mutation(Some(IDENTITY_OPENID_SUB_SYS))
        .await
        .map_err(validation_error)?;
    actor.confirm(req).await?;
    // The same request may have finished while this one was waiting on v3 or v5.
    if let Some(result) = receipt.lookup(&store).await? {
        return Ok(result);
    }
    if snapshot.object_exists() != snapshot.generation().is_some() {
        return Err(unavailable());
    }
    let key = revision_key(&actor.app)?;
    let mut revision = Revision {
        deployment: store.id,
        generation: snapshot.generation(),
        key: &key,
    };
    let resource = ProviderType::Oidc.key(&input.id)?;
    let expected = match &input.change {
        Change::Create(_) => None,
        Change::Update(body) => Some(&body.etag),
        Change::Revoke(body) => Some(&body.etag),
        Change::Delete(etag) => Some(etag),
    };
    if let Some(expected) = expected {
        let current = current_provider(&snapshot.config, &resource, &revision)?;
        if current.etag.as_ref() != Some(expected) {
            return Err(etag_mismatch());
        }
    }
    let delete = matches!(input.change, Change::Delete(_));
    let config = if matches!(input.change, Change::Revoke(_)) {
        None
    } else {
        let next = configure(&input.id, input.change, &snapshot.config)?;
        if next != snapshot.config {
            client
                .prepare_mutation(
                    &next,
                    Some(IDENTITY_OPENID_SUB_SYS),
                    StorageClassMutationCheck::new(&snapshot.config, false, false),
                )
                .await
                .map_err(validation_error)?;
        }
        Some(next)
    };
    actor.confirm(req).await?;
    if delete {
        check_delete_dependencies(&actor.app, &input.id)?;
    }
    snapshot.ensure_lock_held().map_err(|_| unavailable())?;
    let permit = match receipt.begin(&store).await? {
        Admission::Replay(result) => return Ok(result),
        Admission::Fresh(permit) => permit,
    };
    let result = if let Some(config) = config {
        if config != snapshot.config {
            let saved = client
                .persist_mutation(config, snapshot, ConfigConvergence::PersistOnly)
                .await
                .map_err(|_| unavailable())?;
            if !saved.persisted || saved.committed_generation.is_none() {
                return Err(unavailable());
            }
            revision.generation = saved.committed_generation;
        }
        let stored = read_optional_admin_server_config(store)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        if stored.generation != revision.generation {
            return Err(unavailable());
        }
        let row = project_at(Some(&stored.config), Some(ProviderType::Oidc), Some(&revision))?.remove(&resource);
        match (delete, row) {
            (true, None) => json!({}),
            (false, Some(provider)) => serde_json::to_value(provider).map_err(|_| unavailable())?,
            _ => return Err(unavailable()),
        }
    } else {
        let parent = actor.target.as_deref().ok_or_else(unavailable)?;
        snapshot.ensure_lock_held().map_err(|_| unavailable())?;
        let mut revoked = Vec::new();
        let committed = actor
            .app
            .iam()
            .handle()
            .revoke_local_oidc_sessions_tracked(&input.id, parent, &mut revoked)
            .await
            .map_err(|_| unavailable());
        // Publish completed deletions even if a later one failed. The parent may use other providers.
        confirm_iam_change(
            committed,
            !revoked.is_empty(),
            revoke_express_principal_cluster_wide(Some(&actor.app), revoked.iter().map(String::as_str)),
        )
        .await?;
        snapshot.ensure_lock_held().map_err(|_| unavailable())?;
        json!({"accepted":true})
    };
    permit.finish(&result).await?;
    Ok(result)
}

#[async_trait::async_trait]
impl Operation for IdentityProviderWriteV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (method, action, input) = match self {
            Self::Create => (
                "CreateIdentityProvider",
                AdminAction::ConfigUpdateAdminAction,
                create_request(&mut req).await?,
            ),
            Self::Update => (
                "UpdateIdentityProvider",
                AdminAction::ConfigUpdateAdminAction,
                update_request(&mut req).await?,
            ),
            Self::Delete => ("DeleteIdentityProvider", AdminAction::ConfigUpdateAdminAction, delete_request(&req)?),
            Self::Validate => return validate(&mut req, AdminAction::ServerInfoAdminAction).await,
            Self::RevokeTokens => (
                "RevokeIdentityProviderTokens",
                AdminAction::RemoveServiceAccountAdminAction,
                revoke_request(&mut req).await?,
            ),
        };
        let actor = Actor::resolve(&req, action, &input).await?;
        let disabled = req.disabled_v5_methods.as_deref().unwrap_or_default();
        if disabled
            .iter()
            .any(|name| name == method || (name == "GetIdentityProvider" && !matches!(&input.change, Change::Create(_))))
        {
            return Err(unavailable());
        }
        let fingerprint = binding(&revision_key(&actor.app)?, b"rustfs.admin.v5.oidc-write.v1", &(&input.id, &input.change))?;
        let receipt = Request::for_owner(&req, method, input.request_id.as_deref(), &fingerprint, || Ok(actor.identity))?;
        supervise_admin_mutation("identity provider change", async move {
            let result = apply(&req, &actor, input, receipt).await?;
            // A successful self-revocation intentionally invalidates the signer.
            if actor.target.is_none() {
                actor.confirm(&req).await?;
            }
            owned_json_response(StatusCode::OK, &result)
        })
        .await
    }
}
