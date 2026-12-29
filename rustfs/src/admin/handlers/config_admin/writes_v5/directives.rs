// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! V5 directive import/export uses the durable configuration and a single
//! revision for every selector. A partial read cannot hide concurrent edits.

use super::*;
use crate::admin::handlers::{
    bucket_settings_v5::present_request_id,
    cluster_v5,
    plugins_instances::{config_target_spec, reads_v5::public_value},
};
use crate::admin::storage_api::config::AdminServerConfigSnapshot;
use request::valid_section_etag;
use rustfs_s3_types::s3_error;
use rustfs_utils::crypto::{HmacSha256, KeyInit, Mac};
use serde_json::json;

pub(in crate::admin) struct GetConfigurationDirectivesHandler;
pub(in crate::admin) struct UpdateConfigurationDirectivesHandler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    key: Option<String>,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
enum Mode {
    Replace,
    Set,
    Delete,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Update {
    mode: Mode,
    directives: String,
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ResultView {
    federation: bool,
    restart_required: bool,
}

impl ResultView {
    fn saved(value: Value) -> S3Result<Self> {
        serde_json::from_value(value).map_err(|_| unavailable())
    }
}

fn revision(deployment: Uuid, generation: Option<Uuid>, key: &[u8]) -> S3Result<String> {
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| unavailable())?;
    mac.update(b"rustfs.admin.v5.config-directives.v1\0");
    mac.update(deployment.as_bytes());
    mac.update(generation.unwrap_or_default().as_bytes());
    Ok(format!("\"{}\"", faster_hex::hex_string(&mac.finalize().into_bytes())))
}

fn snapshot_etag(snapshot: &AdminServerConfigSnapshot, deployment: Uuid, key: &[u8]) -> S3Result<String> {
    snapshot.ensure_lock_held().map_err(|_| unavailable())?;
    if snapshot.object_exists() != snapshot.generation().is_some() {
        return Err(unavailable());
    }
    revision(deployment, snapshot.generation(), key)
}

fn sensitive(key: &str, value: &str) -> bool {
    let normalized = key.to_ascii_lowercase().replace(['-', '.'], "_");
    is_sensitive_key_name(&normalized)
        || normalized.contains("passphrase")
        || normalized
            .split('_')
            .any(|s| matches!(s, "credential" | "credentials" | "token"))
        || matches!(
            normalized.as_str(),
            "access_key"
                | "account_key"
                | "api_key"
                | "master_key"
                | "signing_key"
                | "encryption_key"
                | "session_key"
                | "connection_string"
                | "conn_string"
                | "authorization"
                | "auth_header"
                | "cookie"
        )
        || value.chars().any(char::is_control)
        || (value.contains("://") && value.contains(['@', '?', '#']))
        || !public_value(value)
}

fn render(mut config: ServerConfig, selector: Option<ConfigSelector>) -> S3Result<String> {
    if selector
        .as_ref()
        .is_some_and(|filter| !request::editable_subsystem(&filter.sub_system))
    {
        return Err(invalid());
    }
    let registered = defaults()?;
    config.0.retain(|name, _| request::editable_subsystem(name));
    if let Some(filter) = selector {
        config.0.retain(|name, _| name == &filter.sub_system);
        let targets = config.0.get_mut(&filter.sub_system).ok_or_else(missing)?;
        if let Some(target) = filter.target {
            targets.retain(|name, _| name == &target);
            if targets.is_empty() {
                return Err(missing());
            }
        }
    }
    for (subsystem, targets) in &mut config.0 {
        let spec = config_target_spec(subsystem);
        for kvs in targets.values_mut() {
            for entry in &mut kvs.0 {
                let key = &entry.key;
                let known = key == COMMENT_KEY
                    || registered
                        .get(subsystem)
                        .is_some_and(|kvs| kvs.0.iter().any(|kv| kv.key == *key));
                if !entry.value.is_empty()
                    && (!known
                        || entry.hidden_if_empty
                        || is_sensitive_config_key(subsystem, key)
                        || spec.is_some_and(|s| s.secret_fields.iter().any(|secret| secret.eq_ignore_ascii_case(key)))
                        || sensitive(key, &entry.value))
                {
                    entry.value = REDACTED_VALUE.into();
                }
            }
        }
    }
    String::from_utf8(render_config_export(&config)).map_err(|_| unavailable())
}

impl Update {
    fn parse(&self) -> S3Result<Vec<ConfigDirective>> {
        if !valid_section_etag(&self.etag) || self.directives.len() > MAX_ADMIN_REQUEST_BODY_SIZE {
            return Err(invalid());
        }
        let directives = parse_config_directives(&self.directives, self.mode == Mode::Delete).map_err(|_| invalid())?;
        if directives.is_empty()
            || directives
                .iter()
                .any(|d| d.entries.iter().any(|e| e.value.as_deref() == Some(REDACTED_VALUE)))
        {
            return Err(invalid());
        }
        validate_config_directives(&directives).map_err(|_| invalid())?;
        if directives.iter().any(|d| !request::editable_subsystem(&d.sub_system)) {
            return Err(invalid());
        }
        if self.mode != Mode::Replace {
            config_update_sub_system(&directives).map_err(|_| invalid())?;
        }
        Ok(directives)
    }

    fn binding(&self, key: &[u8]) -> S3Result<[u8; 32]> {
        let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| unavailable())?;
        mac.update(b"rustfs.admin.v5.config-directives.write.v1\0");
        mac.update(&[self.mode as u8]);
        mac.update(self.etag.as_bytes());
        mac.update(self.directives.as_bytes());
        Ok(mac.finalize().into_bytes().into())
    }

    fn candidate(&self, before: &ServerConfig, current: &str, directives: &[ConfigDirective]) -> S3Result<ServerConfig> {
        if self.etag != current {
            return Err(etag_mismatch());
        }
        let mut next = if self.mode == Mode::Replace {
            let mut preserved = before.clone();
            preserved.0.retain(|name, _| !request::editable_subsystem(name));
            preserved
        } else {
            before.clone()
        };
        if self.mode == Mode::Delete {
            apply_delete_directives(&mut next, directives);
        } else {
            apply_set_directives(&mut next, directives).map_err(|_| invalid())?;
        }
        verify_provider_change(before, &next, self.mode, directives)?;
        Ok(next)
    }
}

fn verify_provider_change(
    before: &ServerConfig,
    after: &ServerConfig,
    mode: Mode,
    directives: &[ConfigDirective],
) -> S3Result<()> {
    for directive in directives {
        if directive.sub_system != IDENTITY_OPENID_SUB_SYS {
            continue;
        }
        if mode == Mode::Delete && directive.entries.is_empty() {
            continue;
        }
        if let Some(new) = after
            .0
            .get(IDENTITY_OPENID_SUB_SYS)
            .and_then(|targets| targets.get(&directive.target))
            && new.get(OIDC_CONFIG_URL).trim().is_empty()
        {
            return Err(invalid());
        }
    }
    let Some(providers) = before.0.get(IDENTITY_OPENID_SUB_SYS) else { return Ok(()) };
    for (target, old) in providers {
        let Some(new) = after.0.get(IDENTITY_OPENID_SUB_SYS).and_then(|targets| targets.get(target)) else {
            continue;
        };
        if old.get(OIDC_CONFIG_URL) != new.get(OIDC_CONFIG_URL)
            && !old.get(OIDC_CLIENT_SECRET).is_empty()
            && old.get(OIDC_CLIENT_SECRET) == new.get(OIDC_CLIENT_SECRET)
        {
            return Err(s3_error!(PreconditionFailed));
        }
    }
    Ok(())
}

#[async_trait::async_trait]
impl Operation for GetConfigurationDirectivesHandler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(AccessDenied));
        }
        let app = cluster_v5::authorize(&req, AdminAction::ConfigUpdateAdminAction).await?;
        if req.method() != Method::GET || !req.body_is_known_empty() {
            return Err(invalid());
        }
        let query: Query = parse_query(req.uri().query())?;
        let filter = query
            .key
            .as_deref()
            .map(parse_config_selector)
            .transpose()
            .map_err(|_| invalid())?;
        if filter
            .as_ref()
            .is_some_and(|filter| !request::editable_subsystem(&filter.sub_system))
        {
            return Err(invalid());
        }
        let store = app.object_store();
        let snapshot = ServerConfigTransactionClient::new(store.clone(), Some(app.clone()))
            .load_snapshot()
            .await
            .map_err(validation_error)?;
        let etag = snapshot_etag(&snapshot, store.id, &revision_key(&app)?)?;
        let config = snapshot.config.clone();
        drop(snapshot);
        let directives = render(config, filter)?;
        owned_json_response(StatusCode::OK, &json!({"directives":directives,"etag":etag}))
    }
}

async fn change(
    req: &AdminRequest,
    actor: &Actor,
    body: Update,
    directives: Vec<ConfigDirective>,
    receipt: Request,
) -> S3Result<ResultView> {
    crate::pool_reload::wait_or_fence_s3_write_during_cutover(req.envelope().server_context())
        .await
        .map_err(|_| unavailable())?;
    let store = actor.app.object_store();
    let _pin = store.try_pin_topology().ok_or_else(unavailable)?;
    actor.confirm(req, false).await?;
    if let Some(saved) = receipt.lookup(&store).await? {
        return ResultView::saved(saved);
    }
    let subsystem = if body.mode == Mode::Replace {
        None
    } else {
        config_update_sub_system(&directives).map_err(|_| invalid())?
    };
    let client = ServerConfigTransactionClient::new(store.clone(), Some(actor.app.clone()));
    let snapshot = client
        .begin_server_config_mutation(subsystem)
        .await
        .map_err(validation_error)?;
    // A concurrent writer can have completed while this request waited for the lock.
    if let Some(saved) = receipt.lookup(&store).await? {
        return ResultView::saved(saved);
    }
    let current = snapshot_etag(&snapshot, store.id, &revision_key(&actor.app)?)?;
    let next = body.candidate(&snapshot.config, &current, &directives)?;
    let federation = next.0.get(IDENTITY_OPENID_SUB_SYS) != snapshot.config.0.get(IDENTITY_OPENID_SUB_SYS);
    actor.confirm(req, federation).await?;
    let changed = next != snapshot.config;
    if changed {
        let (standard, rrs) = storage_class_directive_explicit_keys(&directives);
        client
            .prepare_mutation(&next, subsystem, StorageClassMutationCheck::new(&snapshot.config, standard, rrs))
            .await
            .map_err(validation_error)?;
        actor.confirm(req, federation).await?;
    }
    snapshot.ensure_lock_held().map_err(|_| unavailable())?;
    let permit = match receipt.begin(&store).await? {
        Admission::Replay(value) => return ResultView::saved(value),
        Admission::Fresh(permit) => permit,
    };
    let restart_required = if changed {
        let applied = client
            .commit_mutation(next, snapshot, subsystem.map(str::to_owned), ConfigConvergence::Converge)
            .await
            .map_err(|_| unavailable())?;
        body.mode == Mode::Replace || !applied
    } else {
        false
    };
    let result = ResultView {
        federation,
        restart_required,
    };
    permit
        .finish(&serde_json::to_value(&result).map_err(|_| unavailable())?)
        .await?;
    Ok(result)
}

#[async_trait::async_trait]
impl Operation for UpdateConfigurationDirectivesHandler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let actor = Actor::authorize(&req).await?;
        let body: Update = read_limited_json_body(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let directives = body.parse()?;
        let binding = body.binding(&revision_key(&actor.app)?)?;
        let receipt = Request::for_owner(&req, "UpdateConfigurationDirectives", body.request_id.as_deref(), &binding, || {
            Ok(actor.identity)
        })?;
        supervise_admin_mutation("configuration directive update", async move {
            let result = change(&req, &actor, body, directives, receipt).await?;
            actor.confirm(&req, result.federation).await?;
            owned_json_response(StatusCode::OK, &json!({"restartRequired":result.restart_required}))
        })
        .await
    }
}

#[cfg(test)]
mod tests;
