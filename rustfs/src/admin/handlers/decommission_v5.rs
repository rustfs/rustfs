// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Local, multi-pool decommission commands. The historical peer RPC identifies
//! a pool by position only and cannot carry the operator's precondition.

#[cfg(test)]
mod tests;

use super::admin_v5::{
    deployment_methods, etag_mismatch, read_json_body, read_json_body_with_validated_query, single_node_deployment, valid_etag,
};
use super::bucket_settings_v5::present_request_id;
use super::cluster_v5::{authorize, authorize_with_credentials};
use super::mutation_receipt_v5::{Admission, Request};
use super::pagination_v5::parse_query;
use super::pool_inventory_v5::{Inventory, decommission_value, inventory};
use super::pools_v5::pool_id;
use super::recovery_identity;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::AppContext;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::app::storage_api::capacity::PoolStatus;
use crate::pool_reload::{PoolReloadError, run_local_decommission};
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage_api::error::StorageError;
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::sync::Arc;

pub(super) struct CreateDecommissionV5Handler;
pub(super) struct CancelDecommissionV5Handler;
pub(super) struct ClearDecommissionV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Start {
    pools: Vec<String>,
    etag: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Control {
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Serialize)]
enum Change {
    Start(Start),
    Cancel { name: String, etag: String },
    Clear { name: String, etag: String },
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn native_error(error: StorageError) -> S3Error {
    match error {
        StorageError::PreconditionFailed => etag_mismatch(),
        error if error.is_directory_decommission_conflict() => s3_error!(OperationAborted),
        StorageError::InvalidArgument(..)
        | StorageError::DecommissionAlreadyRunning
        | StorageError::RebalanceAlreadyRunning
        | StorageError::DecommissionCapacity(_)
        | StorageError::DecommissionCapacityBlocked { .. } => s3_error!(OperationAborted),
        _ => unavailable(),
    }
}

async fn admit(store: &Arc<ECStore>, request: Request, new_sources: Option<&[usize]>) -> S3Result<Admission> {
    // A pending receipt cannot be retried as a fresh mutation, even after
    // the operator unblocks the source. Reject known blockers before claiming it.
    if let Some(sources) = new_sources {
        store.preflight_directory_decommission(sources).await.map_err(native_error)?;
    }
    request.begin(store).await
}

impl Start {
    fn validate(&self) -> S3Result<()> {
        let mut seen = HashSet::new();
        if !valid_etag(&self.etag)
            || self.pools.is_empty()
            || self
                .pools
                .iter()
                .any(|name| !name.strip_prefix("pools/").is_some_and(pool_id) || !seen.insert(name))
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }

    fn sources(&self, snapshot: &Inventory) -> S3Result<Vec<usize>> {
        if self.etag != snapshot.etag {
            return Err(etag_mismatch());
        }
        let indices = self
            .pools
            .iter()
            .map(|pool| {
                snapshot
                    .names
                    .iter()
                    .position(|name| name == pool)
                    .ok_or_else(|| s3_error!(NoSuchResource))
            })
            .collect::<S3Result<Vec<_>>>()?;
        if !snapshot
            .pools
            .iter()
            .enumerate()
            .any(|(i, row)| !indices.contains(&i) && row.get("decommission").is_none())
            || indices
                .iter()
                .any(|&i| snapshot.pools[i]["decommission"]["progress"]["state"] == "COMPLETE")
        {
            return Err(s3_error!(OperationAborted));
        }
        Ok(indices)
    }
}

impl Change {
    fn method(&self) -> &'static str {
        match self {
            Self::Start(_) => "CreateDecommission",
            Self::Cancel { .. } => "CancelDecommission",
            Self::Clear { .. } => "ClearDecommission",
        }
    }

    fn target(&self, snapshot: &Inventory) -> S3Result<usize> {
        let (Self::Cancel { name, etag } | Self::Clear { name, etag }) = self else {
            return Err(s3_error!(InvalidArgument));
        };
        let mut matches = snapshot
            .pools
            .iter()
            .enumerate()
            .filter(|(_, row)| row["decommission"]["name"] == *name);
        let (index, pool) = matches.next().ok_or_else(|| s3_error!(NoSuchResource))?;
        let record = &pool["decommission"];
        if matches.next().is_some() || record["pools"][0] != snapshot.names[index] {
            return Err(unavailable());
        }
        if record["etag"] != *etag {
            return Err(etag_mismatch());
        }
        match (self, record["progress"]["state"].as_str()) {
            (Self::Cancel { .. }, Some("RUNNING" | "QUEUED")) | (Self::Clear { .. }, Some("CANCELLED" | "FAILED")) => Ok(index),
            _ => Err(s3_error!(OperationAborted)),
        }
    }

    async fn apply(
        self,
        req: &AdminRequest,
        app: &Arc<AppContext>,
        store: &Arc<ECStore>,
        request_id: Option<String>,
    ) -> S3Result<Value> {
        let (current, credential) = authorize_with_credentials(req, AdminAction::DecommissionAdminAction).await?;
        if !Arc::ptr_eq(&current, app) || !Arc::ptr_eq(&current.object_store(), store) || store.is_retired() {
            return Err(unavailable());
        }
        recovery_identity::require_active(req, app)?;
        let request = Request::for_owner(req, self.method(), request_id.as_deref(), &self, || {
            Ok(super::operation_claims_v5::credential_digest(&credential))
        })?;
        // An identical completed request is valid even after its record was cleared.
        if let Some(value) = request.lookup(store).await? {
            return Ok(value);
        }
        let snapshot = inventory(app, true).await?;
        if !snapshot.decommission_available || snapshot.generation != store.topology_generation() {
            return Err(unavailable());
        }
        let sources = if let Self::Start(input) = &self {
            let sources = input.sources(&snapshot)?;
            store
                .load_rebalance_meta_for_decommission_start()
                .await
                .map_err(native_error)?;
            if store.is_decommission_running().await || store.is_rebalance_started().await {
                return Err(s3_error!(OperationAborted));
            }
            sources
        } else {
            vec![self.target(&snapshot)?]
        };
        let new_sources = (request_id.is_some() && matches!(self, Self::Start(_))).then_some(sources.as_slice());
        let permit = match admit(store, request, new_sources).await? {
            Admission::Replay(value) => return Ok(value),
            Admission::Fresh(permit) => permit,
        };
        let index = sources[0];
        let pool = &snapshot.names[index];
        let deployment = store.id;
        let cancel = matches!(self, Self::Cancel { .. });
        let result = match self {
            Self::Start(_) => {
                let row = store.start_exclusive_decommission(sources).await.map_err(native_error)?;
                decommission_value(deployment, pool, &row)?
            }
            Self::Cancel { name, etag } | Self::Clear { name, etag } => {
                let expected_pool = pool.clone();
                let endpoint = store.pools[index].endpoints.cmd_line.clone();
                let matches = move |row: &PoolStatus| {
                    row.cmd_line == endpoint
                        && decommission_value(deployment, &expected_pool, row)
                            .is_ok_and(|record| record["name"] == name && record["etag"] == etag)
                };
                if cancel {
                    let row = store.decommission_cancel_if(index, matches).await.map_err(native_error)?;
                    decommission_value(deployment, pool, &row)?
                } else {
                    store.clear_decommission_if(index, matches).await.map_err(native_error)?;
                    json!({})
                }
            }
        };
        permit.finish(&result).await?;
        Ok(result)
    }

    async fn commit(self, req: AdminRequest, app: Arc<AppContext>, request_id: Option<String>) -> S3Result<AdminResponse> {
        let store = app.object_store();
        if store.single_pool() || !single_node_deployment(&store) {
            return Err(s3_error!(NotImplemented));
        }
        if !deployment_methods(&req, &store).await.contains(&self.method()) {
            return Err(unavailable());
        }
        recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
        let deployment = store.id;
        // Keep the orchestration guard, durable claim and native transaction
        // together if the caller disconnects during preflight or persistence.
        let value = spawn_detached_mutation_owner(async move {
            let starting = matches!(self, Self::Start(_));
            run_local_decommission(
                req.envelope().server_context(),
                &store,
                starting,
                self.apply(&req, &app, &store, request_id),
            )
            .await
            .map_err(|error| match error {
                PoolReloadError::Conflict(_) => s3_error!(OperationAborted),
                PoolReloadError::PreconditionFailed(_) => etag_mismatch(),
                _ => unavailable(),
            })?
        })
        .await
        .map_err(|_| unavailable())??;
        Ok(recovery_identity::attach(owned_json_response(StatusCode::OK, &value)?, deployment))
    }
}

#[async_trait::async_trait]
impl Operation for CreateDecommissionV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&req, AdminAction::DecommissionAdminAction).await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let input: Start = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        input.validate()?;
        Change::Start(input).commit(req, app, query.request_id).await
    }
}

async fn control(mut req: AdminRequest, params: Params<'_, '_>, app: Arc<AppContext>, cancel: bool) -> S3Result<AdminResponse> {
    let id = params
        .get("decommission")
        .filter(|id| pool_id(id))
        .ok_or_else(|| s3_error!(InvalidArgument))?;
    let Control { etag, request_id } = read_json_body(&mut req).await?;
    if !valid_etag(&etag) {
        return Err(s3_error!(InvalidArgument));
    }
    let name = format!("decommissions/{id}");
    let change = if cancel {
        Change::Cancel { name, etag }
    } else {
        Change::Clear { name, etag }
    };
    change.commit(req, app, request_id).await
}

#[async_trait::async_trait]
impl Operation for CancelDecommissionV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&req, AdminAction::DecommissionAdminAction).await?;
        control(req, params, app, true).await
    }
}

#[async_trait::async_trait]
impl Operation for ClearDecommissionV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&req, AdminAction::DecommissionAdminAction).await?;
        control(req, params, app, false).await
    }
}
