// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional, single-node section edits. Share the v3 configuration
//! transaction and history, but never construct or evaluate a KV command.
use super::{
    reads_v5::{Field, defaults, invalid, missing, schema, section, selector, unavailable},
    *,
};
use crate::admin::handlers::mutation_v5::UpdateQuery as PatchQuery;
use crate::admin::handlers::{
    admin_v5::{can_write_local_settings, etag_mismatch, read_json_body_with_validated_query, read_limited_json_body},
    cluster_v5::authorize_with_credentials,
    mutation_receipt_v5::{Admission, Request},
    operation_claims_v5::credential_digest,
    pagination_v5::parse_query,
    plugins_instances::reads_v5::revision_key,
};
use crate::admin::runtime_sources::AppContext;
use crate::admin::storage_api::config::read_optional_admin_server_config;
use crate::admin::utils::owned_json_response;
use request::{Patch, Reset};
use rustfs_s3_types::s3_error;
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};

pub(in crate::admin) mod configuration;
pub(in crate::admin) mod directives;
mod request;
#[cfg(test)]
mod tests;

pub(in crate::admin::handlers) struct UpdateConfigSectionV5Handler;
pub(in crate::admin::handlers) struct ResetConfigSectionV5Handler;

struct Edit {
    method: &'static str,
    id: String,
    etag: String,
    // None is only produced by an explicit reset of this key.
    changes: BTreeMap<String, Option<String>>,
}

struct Actor {
    app: Arc<AppContext>,
    identity: [u8; 32],
}

impl Actor {
    async fn authorize(req: &AdminRequest) -> S3Result<Self> {
        if req.credentials().is_none() {
            return Err(s3_error!(AccessDenied));
        }
        let (app, caller) = authorize_with_credentials(req, AdminAction::ConfigUpdateAdminAction).await?;
        if !can_write_local_settings(&app.object_store()) {
            return Err(unavailable());
        }
        Ok(Self {
            app,
            identity: credential_digest(&caller),
        })
    }

    async fn confirm(&self, req: &AdminRequest, federation: bool) -> S3Result<()> {
        let actor = Self::authorize(req).await?;
        if !Arc::ptr_eq(&actor.app, &self.app) || actor.identity != self.identity {
            return Err(unavailable());
        }
        if federation {
            let (app, caller) = authorize_with_credentials(req, AdminAction::ManageOpenIDConfigAdminAction).await?;
            if !Arc::ptr_eq(&self.app, &app) || self.identity != credential_digest(&caller) {
                return Err(unavailable());
            }
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Outcome {
    federation: bool,
    applied: bool,
    section: Value,
}

impl Outcome {
    fn respond(self) -> S3Result<AdminResponse> {
        let response = owned_json_response(StatusCode::OK, &self.section)?;
        if !self.applied {
            return Ok(response);
        }
        let (status, mut headers, body) = response.into_parts();
        headers.insert(CONFIG_APPLIED_HEADER, HeaderValue::from_static(CONFIG_APPLIED_TRUE));
        Ok(AdminResponse::with_headers(status, body, headers))
    }
}

impl Edit {
    fn kvs<'a>(&self, config: &'a ServerConfig) -> S3Result<&'a KVS> {
        let (subsystem, target) = selector(&self.id)?;
        config
            .0
            .get(subsystem)
            .and_then(|targets| targets.get(target))
            .ok_or_else(missing)
    }

    fn apply(&self, before: &ServerConfig) -> S3Result<ServerConfig> {
        let mut config = before.clone();
        self.apply_to(&mut config)?;
        Ok(config)
    }

    fn apply_to(&self, config: &mut ServerConfig) -> S3Result<()> {
        let (subsystem, target) = selector(&self.id)?;
        let registered = defaults()?.get(subsystem).ok_or_else(missing)?;
        let values = config
            .0
            .get_mut(subsystem)
            .and_then(|targets| targets.get_mut(target))
            .ok_or_else(missing)?;
        for (key, change) in &self.changes {
            if key == COMMENT_KEY || !registered.0.iter().any(|field| field.key == *key) {
                return Err(invalid());
            }
            let value = change.clone().unwrap_or_else(|| registered.get(key));
            if values.get(key) != value {
                set_kvs_value(values, key, value);
            }
        }
        Ok(())
    }

    fn validate_provider(&self, before: &ServerConfig, after: &ServerConfig) -> S3Result<()> {
        let old = self.kvs(before)?;
        let new = self.kvs(after)?;
        // The persistence codec omits providers without a discovery URL.
        // A one-field edit must never delete the rest of the provider.
        if new.get(OIDC_CONFIG_URL).trim().is_empty() {
            return Err(invalid());
        }
        // Do not forward an existing client secret to a new discovery
        // endpoint chosen without specifying the credential for it.
        if old.get(OIDC_CONFIG_URL) != new.get(OIDC_CONFIG_URL)
            && !old.get(OIDC_CLIENT_SECRET).is_empty()
            && !self.changes.contains_key(OIDC_CLIENT_SECRET)
        {
            return Err(s3_error!(PreconditionFailed));
        }
        Ok(())
    }

    fn storage_check<'a>(&self, before: &'a ServerConfig) -> StorageClassMutationCheck<'a> {
        StorageClassMutationCheck::new(before, self.changes.contains_key(CLASS_STANDARD), self.changes.contains_key(CLASS_RRS))
    }
}

fn validation_error(error: ConfigTransactionError) -> S3Error {
    match error.into_s3_error().code() {
        S3ErrorCode::InvalidArgument | S3ErrorCode::InvalidRequest => invalid(),
        S3ErrorCode::AccessDenied => s3_error!(AccessDenied),
        _ => unavailable(),
    }
}

async fn change(req: &AdminRequest, actor: &Actor, edit: &Edit, receipt: Request) -> S3Result<Outcome> {
    crate::pool_reload::wait_or_fence_s3_write_during_cutover(req.envelope().server_context())
        .await
        .map_err(|_| unavailable())?;
    let store = actor.app.object_store();
    let _pin = store.try_pin_topology().ok_or_else(unavailable)?;
    actor.confirm(req, false).await?;
    let (subsystem, _) = selector(&edit.id)?;
    if let Some(value) = receipt.lookup(&store).await? {
        return serde_json::from_value(value).map_err(|_| unavailable());
    }

    let client = ServerConfigTransactionClient::new(store.clone(), Some(actor.app.clone()));
    let snapshot = client
        .begin_server_config_mutation(Some(subsystem))
        .await
        .map_err(validation_error)?;
    // Another request with the same ID may have committed while this one
    // waited for the server configuration lock. Replay before checking etag.
    if let Some(value) = receipt.lookup(&store).await? {
        return serde_json::from_value(value).map_err(|_| unavailable());
    }
    if snapshot.object_exists() != snapshot.generation().is_some() {
        return Err(unavailable());
    }
    let key = revision_key(&actor.app)?;
    let shape = schema(subsystem)?;
    let current = section(&edit.id, edit.kvs(&snapshot.config)?, &shape, store.id, snapshot.generation(), &key)?;
    if current.etag != edit.etag {
        return Err(etag_mismatch());
    }
    let config = edit.apply(&snapshot.config)?;
    let changed = edit.kvs(&config)? != edit.kvs(&snapshot.config)?;
    let federation = changed && subsystem == IDENTITY_OPENID_SUB_SYS;
    actor.confirm(req, federation).await?;
    if federation {
        edit.validate_provider(&snapshot.config, &config)?;
    }
    if changed {
        client
            .prepare_mutation(&config, Some(subsystem), edit.storage_check(&snapshot.config))
            .await
            .map_err(validation_error)?;
        actor.confirm(req, federation).await?;
    }
    snapshot.ensure_lock_held().map_err(|_| unavailable())?;
    let permit = match receipt.begin(&store).await? {
        Admission::Replay(value) => return serde_json::from_value(value).map_err(|_| unavailable()),
        Admission::Fresh(permit) => permit,
    };
    let outcome = if changed {
        let desired = edit.kvs(&config)?.clone();
        let transaction = client
            .persist_mutation(config, snapshot, ConfigConvergence::Converge)
            .await
            .map_err(|_| unavailable())?;
        if !transaction.persisted || transaction.committed_generation.is_none() {
            return Err(unavailable());
        }
        // persist_mutation releases the transaction before worker reload.
        // Leave an uncertain receipt pending on partial publication, never
        // retry the mutation or report somebody else's revision as our own.
        let applied = client
            .reconcile_committed_config(Some(subsystem.to_owned()), true)
            .await
            .map_err(|_| unavailable())?;
        let stored = read_optional_admin_server_config(store.clone())
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        let actual = edit.kvs(&stored.config).map_err(|_| unavailable())?;
        if stored.generation != transaction.committed_generation || edit.changes.keys().any(|k| actual.get(k) != desired.get(k)) {
            return Err(unavailable());
        }
        let result = section(&edit.id, actual, &shape, store.id, stored.generation, &key)?;
        Outcome {
            federation,
            applied,
            section: serde_json::to_value(result).map_err(|_| unavailable())?,
        }
    } else {
        Outcome {
            federation,
            applied: false,
            section: serde_json::to_value(current).map_err(|_| unavailable())?,
        }
    };
    permit
        .finish(&serde_json::to_value(&outcome).map_err(|_| unavailable())?)
        .await?;
    Ok(outcome)
}

async fn execute(req: AdminRequest, actor: Actor, edit: Edit, id: Option<String>) -> S3Result<AdminResponse> {
    let binding = edit.binding(&revision_key(&actor.app)?)?;
    let receipt = Request::for_owner(&req, edit.method, id.as_deref(), &binding, || Ok(actor.identity))?;
    supervise_admin_mutation("configuration section update", async move {
        let outcome = change(&req, &actor, &edit, receipt).await?;
        // Recheck both permissions on the original actor, including replay.
        actor.confirm(&req, outcome.federation).await?;
        outcome.respond()
    })
    .await
}

#[async_trait::async_trait]
impl Operation for UpdateConfigSectionV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let actor = Actor::authorize(&req).await?;
        let query: PatchQuery = parse_query(req.uri().query())?;
        let body: Patch = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let edit = Edit::patch(req.uri().path(), &query.update_mask, body)?;
        execute(req, actor, edit, query.request_id).await
    }
}

#[async_trait::async_trait]
impl Operation for ResetConfigSectionV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let actor = Actor::authorize(&req).await?;
        let mut body: Reset = read_limited_json_body(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let id = body.request_id.take();
        let edit = Edit::reset(req.uri().path(), body)?;
        execute(req, actor, edit, id).await
    }
}
