// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Native pool maintenance is cluster-wide. Validate the exact inventory and
//! the observed window before submitting a conditional native transition.

mod config;
mod reload;
pub(super) use reload::{attach_recovery, get, list_ids, visible};
#[cfg(test)]
mod tests;

use super::admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body, valid_etag};
use super::bucket_settings_v5::present_value;
use super::operation_claims_v5::credential_digest;
use super::pool_inventory_v5::{Inventory, inventory};
use super::pool_operations_v5::maintenance_view;
use super::pools_v5::pool_id;
use super::upload_v5::{request_id, request_id_reused};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, object_store_from_envelope};
use crate::admin::utils::owned_json_response;
use crate::pool_reload::{self, EnterMaintenanceRequest, PoolReloadError, WindowCondition, WindowRequest, WindowResult};
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage_api::pool_reload::{ECStore, TopologyReloadMode};
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use rustfs_utils::MaskedAccessKey;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

const BODY_LIMIT: usize = 256 * 1024;

pub(super) struct ReloadPoolsV5Handler;
pub(super) struct CheckPoolConfigV5Handler;
pub(super) struct PreflightPoolReloadV5Handler;
pub(super) struct EnterPoolMaintenanceV5Handler;
pub(super) struct ExitPoolMaintenanceV5Handler;

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Mode {
    #[default]
    Expand,
    Decommission,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Enter {
    pools: Vec<String>,
    etag: String,
    reason: String,
    #[serde(default)]
    mode: Mode,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Exit {
    maintenance_id: String,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Serialize)]
enum Change {
    Enter(Enter),
    Exit(Exit),
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}
fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn native_error(error: PoolReloadError) -> S3Error {
    match error {
        PoolReloadError::InvalidArgument(_) => invalid(),
        PoolReloadError::Conflict(_) | PoolReloadError::PreconditionFailed(_) => s3_error!(OperationAborted),
        PoolReloadError::NotInitialized(_) | PoolReloadError::Internal(_) => unavailable(),
    }
}

struct Context {
    app: Arc<AppContext>,
    store: Arc<ECStore>,
    actor: String,
    caller: [u8; 32],
}

impl Context {
    async fn new(req: &AdminRequest) -> S3Result<Self> {
        if req.credentials().is_none() {
            return Err(s3_error!(AccessDenied));
        }
        let auth = authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::DecommissionAdminAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let store = app.object_store();
        Ok(Self {
            app,
            store,
            actor: MaskedAccessKey(&auth.access_key).to_string(),
            caller: credential_digest(&auth),
        })
    }
    async fn require_fleet(&self, req: &AdminRequest, method: &str) -> S3Result<()> {
        if !deployment_methods(req, &self.store).await.contains(&method) {
            return Err(unavailable());
        }
        Ok(())
    }

    async fn inventory(&self, req: &AdminRequest) -> S3Result<Inventory> {
        let snapshot = inventory(&self.app, false).await?;
        self.ensure_current(req, &snapshot)?;
        Ok(snapshot)
    }
    fn ensure_current(&self, req: &AdminRequest, snapshot: &Inventory) -> S3Result<()> {
        if !object_store_from_envelope(req.envelope()).is_some_and(|store| Arc::ptr_eq(&self.store, &store))
            || snapshot.generation != self.store.topology_generation()
        {
            return Err(etag_mismatch());
        }
        Ok(())
    }
    async fn replay(&self, key: Option<WindowRequest>) -> S3Result<Option<WindowResult>> {
        let Some(key) = key else { return Ok(None) };
        pool_reload::replay_window(self.store.clone(), key)
            .await
            .map_err(|error| match error {
                PoolReloadError::Conflict(_) => request_id_reused(),
                other => native_error(other),
            })
    }
}

impl Change {
    fn key(&mut self, caller: [u8; 32]) -> S3Result<Option<WindowRequest>> {
        let (id, etag) = match self {
            Self::Enter(input) => {
                if input.pools.is_empty()
                    || input.reason.trim().is_empty()
                    || input.reason.chars().any(char::is_control)
                    || input
                        .pools
                        .iter()
                        .any(|name| !name.strip_prefix("pools/").is_some_and(pool_id))
                {
                    return Err(invalid());
                }
                input.pools.sort_unstable();
                if input.pools.windows(2).any(|pair| pair[0] == pair[1]) {
                    return Err(invalid());
                }
                (input.request_id.as_deref(), input.etag.as_str())
            }
            Self::Exit(input) => {
                if !pool_id(&input.maintenance_id) {
                    return Err(invalid());
                }
                (input.request_id.as_deref(), input.etag.as_str())
            }
        };
        if !valid_etag(etag) {
            return Err(invalid());
        }
        let Some(id) = request_id(id)? else { return Ok(None) };
        let digest = Sha256::digest(serde_json::to_vec(self).map_err(|_| invalid())?).into();
        Ok(Some(WindowRequest { caller, id, digest }))
    }

    fn verify(&self, current: &Value, names: &[String]) -> S3Result<()> {
        match self {
            Self::Enter(input) => {
                if current["etag"] != input.etag || current["active"] != false {
                    return Err(etag_mismatch());
                }
                if input.pools.len() != names.len() || names.iter().any(|name| input.pools.binary_search(name).is_err()) {
                    return Err(s3_error!(InvalidArgument, "maintenance requires all current pool names"));
                }
            }
            Self::Exit(input) => {
                if current["etag"] != input.etag || current["maintenanceId"] != input.maintenance_id || current["active"] != true
                {
                    return Err(etag_mismatch());
                }
                if current["pendingCommit"] != false {
                    return Err(s3_error!(OperationAborted));
                }
            }
        }
        Ok(())
    }

    async fn apply(self, req: &AdminRequest, ctx: &Context, key: Option<WindowRequest>) -> S3Result<WindowResult> {
        let inventory = ctx.inventory(req).await?;
        let record = pool_reload::read_maintenance_snapshot(ctx.store.clone())
            .await
            .map_err(|_| unavailable())?;
        let current = maintenance_view(ctx.store.id, &inventory.names, record.as_ref());
        self.verify(&current, &inventory.names)?;
        let condition = WindowCondition {
            store: ctx.store.clone(),
            topology: inventory.generation,
            revision: record.map(|(_, revision)| revision),
            request: key,
            pools: inventory.names,
        };
        let slot = req.envelope().server_context();
        let result = match self {
            Self::Enter(input) => {
                let mode = match input.mode {
                    Mode::Expand => TopologyReloadMode::Expand,
                    Mode::Decommission => TopologyReloadMode::Decommission,
                };
                let request = EnterMaintenanceRequest {
                    mode,
                    reason: Some(input.reason),
                    config_file_path: None,
                };
                pool_reload::enter_window(slot, request, ctx.actor.clone(), Some(condition)).await
            }
            Self::Exit(_) => pool_reload::abort_window(slot, ctx.actor.clone(), false, Some(condition))
                .await
                .map(|(_, saved)| saved),
        };
        result.map_err(native_error)?.ok_or_else(unavailable)
    }
}

async fn commit(req: AdminRequest, mut change: Change) -> S3Result<AdminResponse> {
    let result = spawn_detached_mutation_owner(async move {
        let ctx = Context::new(&req).await?;
        let key = change.key(ctx.caller)?;
        let method = match &change {
            Change::Enter(_) => "EnterPoolMaintenance",
            Change::Exit(_) => "ExitPoolMaintenance",
        };
        ctx.require_fleet(&req, method).await?;
        let saved = if let Some(replay) = ctx.replay(key).await? {
            replay
        } else {
            match change.apply(&req, &ctx, key).await {
                Ok(saved) => saved,
                // A concurrent delivery can win between the read and the
                // conditional write. Only the same committed request may win.
                Err(error) => ctx.replay(key).await?.ok_or(error)?,
            }
        };
        Ok::<_, S3Error>(maintenance_view(ctx.store.id, &saved.pools, Some(&saved.record)))
    })
    .await
    .map_err(|_| unavailable())??;
    owned_json_response(StatusCode::OK, &result)
}

#[async_trait::async_trait]
impl Operation for EnterPoolMaintenanceV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        Context::new(&req).await?;
        let input: Enter = read_limited_json_body(&mut req, BODY_LIMIT).await?;
        commit(req, Change::Enter(input)).await
    }
}
#[async_trait::async_trait]
impl Operation for ExitPoolMaintenanceV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        Context::new(&req).await?;
        let input: Exit = read_limited_json_body(&mut req, BODY_LIMIT).await?;
        commit(req, Change::Exit(input)).await
    }
}
#[async_trait::async_trait]
impl Operation for CheckPoolConfigV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let ctx = Context::new(&req).await?;
        let input: config::Check = read_limited_json_body(&mut req, BODY_LIMIT).await?;
        config::check(&req, ctx, input).await
    }
}

#[async_trait::async_trait]
impl Operation for PreflightPoolReloadV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let ctx = Context::new(&req).await?;
        let input: config::Preflight = read_limited_json_body(&mut req, BODY_LIMIT).await?;
        config::preflight(&req, ctx, input).await
    }
}

#[async_trait::async_trait]
impl Operation for ReloadPoolsV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        Context::new(&req).await?;
        let input: reload::Submit = read_limited_json_body(&mut req, 512 * 1024).await?;
        reload::submit(req, input).await
    }
}
