// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read the serving store's pool topology without starting or reconciling any operation.

use super::pagination_v5::{DirectoryPage, parse_query};
use super::pool_inventory_v5::{Inventory, inventory};
use super::pool_operations_v5::{maintenance, rebalance};
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, DefaultAdminUsecase, app_context_from_envelope};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(super) enum PoolRead {
    ListPools,
    GetPool,
    GetPoolMaintenance,
    ListDecommissions,
    GetRebalance,
}

fn enabled(req: &AdminRequest, method: &str) -> bool {
    !req.disabled_v5_methods
        .as_deref()
        .is_some_and(|items| items.iter().any(|item| item == method))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct PoolQuery {
    view: Option<String>,
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct DecommissionQuery {
    view: Option<String>,
    pool: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

pub(super) fn pool_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

fn list_query(raw: Option<&str>) -> S3Result<(DirectoryPage, bool)> {
    let q: PoolQuery = parse_query(raw)?;
    let operations = match q.view.as_deref() {
        None | Some("BASIC") => false,
        Some("OPERATIONS") => true,
        _ => return Err(s3_error!(InvalidArgument)),
    };
    let page = DirectoryPage::new("pools", q.filter.as_deref(), false, q.page_size.as_deref(), q.page_token)?;
    Ok((page, operations))
}

fn decommission_query(raw: Option<&str>) -> S3Result<(DirectoryPage, Option<String>)> {
    let q: DecommissionQuery = parse_query(raw)?;
    if q.view.as_deref().is_some_and(|view| view != "BASIC")
        || q.pool
            .as_deref()
            .is_some_and(|name| !name.strip_prefix("pools/").is_some_and(pool_id))
    {
        return Err(s3_error!(InvalidArgument));
    }
    let page = DirectoryPage::new("decommissions", None, false, q.page_size.as_deref(), q.page_token)?;
    Ok((page, q.pool))
}

// Page only by stable resource identities. Including byte counters or task state
// in the cursor would invalidate every page during a live migration.
fn pool_page(req: &AdminRequest, inventory: &mut Inventory, page: DirectoryPage, operations: bool) -> S3Result<Value> {
    let ids = inventory
        .names
        .iter()
        .enumerate()
        .map(|(index, name)| {
            let id = name.strip_prefix("pools/").ok_or_else(|| s3_error!(ServiceUnavailable))?;
            Ok((id.to_owned(), index))
        })
        .collect::<S3Result<BTreeMap<_, _>>>()?;
    let (selected, next) = page.select(req, "ListPools", &(&inventory.etag, operations), ids)?;
    let rows: Vec<_> = selected.into_iter().map(|i| inventory.pools[i].take()).collect();
    let mut out = json!({"pools":rows});
    if let Some(token) = next {
        out["nextPageToken"] = json!(token);
    }
    Ok(out)
}

fn decommissions(req: &AdminRequest, inventory: &mut Inventory, page: DirectoryPage, pool: Option<String>) -> S3Result<Value> {
    if !inventory.decommission_available {
        return Err(s3_error!(ServiceUnavailable));
    }
    let mut ids = BTreeMap::new();
    for (i, row) in inventory.pools.iter().enumerate() {
        if pool.as_ref().is_some_and(|name| name != &inventory.names[i]) {
            continue;
        }
        if let Some(record) = row.get("decommission") {
            let id = record["name"].as_str().ok_or_else(|| s3_error!(ServiceUnavailable))?;
            if ids.insert(id.to_owned(), i).is_some() {
                return Err(s3_error!(ServiceUnavailable));
            }
        }
    }
    // select() hashes values. Bind the record names too, since new runs can
    // occupy the same set of positions in the physical topology.
    let resources: Vec<_> = ids.keys().cloned().collect();
    let (selected, next) = page.select(req, "ListDecommissions", &(&inventory.etag, pool, resources), ids)?;
    let rows: Vec<_> = selected
        .into_iter()
        .map(|i| inventory.pools[i]["decommission"].take())
        .collect();
    let mut out = json!({"decommissions":rows});
    if let Some(token) = next {
        out["nextPageToken"] = json!(token);
    }
    Ok(out)
}

fn attach_progress(out: &mut Value, status: Value) {
    out["rebalanceStatus"] = json!({"state":"AVAILABLE"});
    out["rebalance"] = json!({"state":status["state"],"pendingTerminalReload":status["pendingTerminalReload"]});
    // A terminal record can outlive the original topology. Never use its
    // position, even if the current inventory has the same number of pools.
    if status["poolBinding"] == "CURRENT" {
        let by_pool: BTreeMap<_, _> = status["pools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|progress| Some((progress["pool"].as_str()?, progress)))
            .collect();
        for row in out["pools"].as_array_mut().into_iter().flatten() {
            if let Some(progress) = row["name"].as_str().and_then(|name| by_pool.get(name)) {
                row["rebalanceProgress"] = (*progress).clone();
            }
        }
    }
}

async fn operations(
    req: &AdminRequest,
    app: &AppContext,
    inventory: &Inventory,
    out: &mut Value,
    rebalance_access: Result<(), &'static str>,
) {
    out["snapshotEtag"] = json!(inventory.etag);
    let state = if !enabled(req, "ListDecommissions") {
        "UNSUPPORTED"
    } else if inventory.decommission_available {
        "AVAILABLE"
    } else {
        "UNAVAILABLE"
    };
    out["decommissionStatus"] = json!({"state":state});
    if enabled(req, "GetPoolMaintenance") {
        match maintenance(req, app, &inventory.names).await {
            Ok(window) => {
                out["maintenanceStatus"] = json!({"state":"AVAILABLE","etag":window["etag"]});
                out["maintenance"] = window;
            }
            Err(_) => out["maintenanceStatus"] = json!({"state":"UNAVAILABLE"}),
        }
    } else {
        out["maintenanceStatus"] = json!({"state":"UNSUPPORTED"});
    }
    if let Err(state) = rebalance_access {
        out["rebalanceStatus"] = json!({"state":state});
        return;
    }
    match rebalance(app, &inventory.names, false).await {
        Ok(status) => attach_progress(out, status),
        Err(_) => out["rebalanceStatus"] = json!({"state":"UNAVAILABLE"}),
    }
}

fn detail_rows(snapshot: &Inventory, mut rows: Vec<Value>) -> S3Result<Value> {
    if rows.len() != snapshot.names.len() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let mut seen = std::collections::HashSet::new();
    for row in &mut rows {
        let index = row["id"]
            .as_u64()
            .and_then(|id| usize::try_from(id).ok())
            .filter(|&id| id < snapshot.names.len() && seen.insert(id))
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        row["name"] = json!(snapshot.names[index]);
        // Keep the original counters and queue lengths without disclosing keys.
        if let Some(info) = row.get_mut("decommissionInfo").and_then(Value::as_object_mut) {
            info.remove("object");
            info.remove("prefix");
            if let Some(entries) = info.get_mut("unresolvedEntries").and_then(Value::as_array_mut) {
                for entry in entries {
                    *entry = json!({"poolIndex":entry["poolIndex"], "setIndex":entry["setIndex"],
                        "candidateCount":entry["candidateCount"], "diskErrorCount":entry["diskErrorCount"]});
                }
            }
        }
    }
    Ok(json!({"pools":rows, "snapshotEtag":snapshot.etag}))
}

impl PoolRead {
    async fn detail(&self, app: &Arc<AppContext>) -> S3Result<AdminResponse> {
        let snapshot = inventory(app, false).await?;
        let usecase = DefaultAdminUsecase::from_context(app.clone());
        let result = match self {
            Self::ListPools => {
                let rows = usecase
                    .execute_list_pools()
                    .await
                    .map_err(|_| s3_error!(ServiceUnavailable))?;
                detail_rows(&snapshot, rows.into_iter().map(|row| json!(row)).collect())?
            }
            Self::ListDecommissions => {
                let status = usecase
                    .execute_list_decommission_status()
                    .await
                    .map_err(rustfs_s3_types::S3Error::from)
                    .map_err(|error| {
                        if error.code() == &S3ErrorCode::NotImplemented {
                            s3_error!(NotImplemented)
                        } else {
                            s3_error!(ServiceUnavailable)
                        }
                    })?;
                detail_rows(&snapshot, status.pools.into_iter().map(|row| json!(row)).collect())?
            }
            Self::GetRebalance => rebalance(app, &snapshot.names, true).await?,
            _ => return Err(s3_error!(InvalidArgument)),
        };
        owned_json_response(StatusCode::OK, &result)
    }
}

#[async_trait::async_trait]
impl Operation for PoolRead {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let input = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let (caller, owner) = authenticate_envelope_credentials_with_context(input, req.envelope()).await?;
        let authorize = |actions| {
            authorize_authenticated_admin_envelope_with_context_and_scope(
                req.envelope(),
                &caller,
                owner && caller.session_token.is_empty() && !caller.is_service_account(),
                actions,
                AdminResourceScope::bucket_object("", ""),
            )
        };
        let allow_rebalance = || authorize(vec![Action::AdminAction(AdminAction::RebalanceAdminAction)]);
        if matches!(self, Self::GetRebalance) {
            allow_rebalance().await?;
        } else {
            authorize(vec![
                Action::AdminAction(AdminAction::ServerInfoAdminAction),
                Action::AdminAction(AdminAction::DecommissionAdminAction),
            ])
            .await?;
        }
        match self {
            Self::GetPoolMaintenance => {
                if super::cluster_v5::detail::requested(&req)? {
                    return super::cluster_v5::detail::running(&req, &app, async {
                        let names = inventory(&app, false).await?.names;
                        let value = super::pool_operations_v5::maintenance_detail(&req, &app, &names).await?;
                        owned_json_response(StatusCode::OK, &value)
                    })
                    .await;
                }
            }
            Self::ListPools | Self::ListDecommissions | Self::GetRebalance => {
                if super::cluster_v5::detail::requested(&req)? {
                    if matches!(self, Self::ListPools | Self::ListDecommissions) {
                        super::cluster_v5::detail::require_enabled(&req, &["ListDecommissions", "GetRebalance"])?;
                        authorize(vec![Action::AdminAction(AdminAction::DecommissionAdminAction)]).await?;
                        allow_rebalance().await?;
                    }
                    return super::cluster_v5::detail::running(&req, &app, self.detail(&app)).await;
                }
            }
            Self::GetPool => {}
        }
        let raw = req.uri().query();
        let accepts_query = matches!(self, Self::ListPools | Self::ListDecommissions)
            || (matches!(self, Self::GetRebalance) && raw == Some("view=BASIC"));
        if !accepts_query && raw.is_some_and(|q| !q.is_empty()) {
            return Err(s3_error!(InvalidArgument));
        }
        let generation = app.object_store().topology_generation();
        let output = match self {
            Self::ListPools => {
                let (page, detailed) = list_query(raw)?;
                let mut snapshot = inventory(&app, detailed && enabled(&req, "ListDecommissions")).await?;
                if snapshot.generation != generation {
                    return Err(s3_error!(ServiceUnavailable));
                }
                let mut out = pool_page(&req, &mut snapshot, page, detailed)?;
                if detailed {
                    let read = if enabled(&req, "GetRebalance") {
                        allow_rebalance().await.map_err(|error| {
                            if error.code() == &S3ErrorCode::AccessDenied {
                                "PERMISSION_DENIED"
                            } else {
                                "UNAVAILABLE"
                            }
                        })
                    } else {
                        Err("UNSUPPORTED")
                    };
                    operations(&req, &app, &snapshot, &mut out, read).await;
                }
                out
            }
            Self::GetPool => {
                let id = params
                    .get("pool")
                    .filter(|id| pool_id(id))
                    .ok_or_else(|| s3_error!(InvalidArgument))?;
                let name = format!("pools/{id}");
                let mut snapshot = inventory(&app, false).await?;
                let index = snapshot
                    .names
                    .iter()
                    .position(|current| current == &name)
                    .ok_or_else(|| s3_error!(NoSuchResource))?;
                snapshot.pools[index].take()
            }
            Self::GetPoolMaintenance => maintenance(&req, &app, &inventory(&app, false).await?.names).await?,
            Self::ListDecommissions => {
                let (page, pool) = decommission_query(raw)?;
                let mut snapshot = inventory(&app, true).await?;
                decommissions(&req, &mut snapshot, page, pool)?
            }
            Self::GetRebalance => rebalance(&app, &inventory(&app, false).await?.names, false).await?,
        };
        if generation != app.object_store().topology_generation()
            || !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &app))
        {
            return Err(s3_error!(ServiceUnavailable));
        }
        owned_json_response(StatusCode::OK, &output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use crate::storage::authorization::tests::fixture::server_context;
    use http::Method;
    use proptest::prelude::*;

    fn snapshot(tag: &str, bytes: u64) -> Inventory {
        let names: Vec<_> = [3, 1, 2].map(|id| format!("pools/{id:064x}")).into();
        let pools = names
            .iter()
            .map(|name| {
                json!({"name":name,"decommission":{
            "name":name.replace("pools/","decommissions/"),"progress":{"completed":bytes.to_string()}}})
            })
            .collect();
        Inventory {
            names,
            pools,
            etag: tag.to_string(),
            generation: 1,
            decommission_available: true,
        }
    }

    #[test]
    fn detail_requires_a_complete_inventory_and_omits_object_keys() {
        let inventory = snapshot("etag", 0);
        let row = |id: usize| {
            json!({"id":id, "decommissionInfo":{"object":"private","prefix":"private",
            "unresolvedEntries":[{"object":"private","poolIndex":id,"setIndex":0,"candidateCount":2,"diskErrorCount":1}]}})
        };
        let view = detail_rows(&inventory, vec![row(1), row(2), row(0)]).unwrap();
        assert_eq!(view["pools"][0]["name"], inventory.names[1]);
        assert_eq!(view["snapshotEtag"], "etag");
        assert_eq!(view["pools"][0]["decommissionInfo"]["unresolvedEntries"][0]["candidateCount"], 2);
        assert!(!view.to_string().contains("private"));
        for rows in [vec![row(0)], vec![row(0), row(0), row(2)], vec![row(0), row(1), row(3)]] {
            assert!(detail_rows(&inventory, rows).is_err());
        }
    }

    #[test]
    fn rebalance_joins_only_current_pool_identities_on_this_page() {
        let mut out = json!({"pools":[{"name":"pools/b"},{"name":"pools/a"}]});
        let mut run = json!({"poolBinding":"HISTORICAL","state":"STOPPING","pendingTerminalReload":true,
            "pools":[{"pool":"pools/a","state":"FAILED"},{"pool":"pools/c","state":"RUNNING"}]});
        attach_progress(&mut out, run.clone());
        assert!(
            out["pools"]
                .as_array()
                .unwrap()
                .iter()
                .all(|row| row.get("rebalanceProgress").is_none())
        );
        assert_eq!(out["rebalance"], json!({"state":"STOPPING","pendingTerminalReload":true}));
        run["poolBinding"] = json!("CURRENT");
        attach_progress(&mut out, run);
        assert!(out["pools"][0].get("rebalanceProgress").is_none());
        assert_eq!(out["pools"][1]["rebalanceProgress"], json!({"pool":"pools/a","state":"FAILED"}));
        assert!(!out.to_string().contains("pools/c"));
    }

    #[test]
    #[serial_test::serial]
    fn pool_cursors_allow_progress_changes_but_reject_other_view_identity_topology_or_run() {
        crate::app::gating_test_env::run_large_stack_test("pool-cursors", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let slot = server_context(store);
            assert!(
                slot.installed_app_context()
                    .unwrap()
                    .publish_action_credentials(rustfs_credentials::Credentials {
                        access_key: "pool-root".into(),
                        secret_key: "pool-fixture-secret".into(),
                        ..Default::default()
                    })
            );
            let request = |session: &str| {
                TestRequest::new(Method::GET, "/rustfs/admin/v5/pools")
                    .header("host", "localhost")
                    .extension(slot.clone())
                    .console_enabled(true)
                    .credentials_without_secret("viewer", Some(session))
                    .build()
            };
            let page = |size: &str, token: Option<&str>| {
                DirectoryPage::new("pools", None, false, Some(size), token.map(str::to_owned)).unwrap()
            };
            let primary = request("session-one");
            let first = pool_page(&primary, &mut snapshot("same", 0), page("1", None), true).unwrap();
            let token = first["nextPageToken"].as_str().unwrap();
            assert_eq!(first["pools"][0]["name"], format!("pools/{:064x}", 1));
            let next = || page("2", Some(token));
            let rest = pool_page(&primary, &mut snapshot("same", 1), next(), true).unwrap();
            assert_eq!(rest["pools"].as_array().unwrap().len(), 2);
            assert_eq!(rest["pools"][0]["decommission"]["progress"]["completed"], "1");
            assert!(rest.get("nextPageToken").is_none());
            assert!(pool_page(&primary, &mut snapshot("stale", 1), next(), true).is_err());
            assert!(pool_page(&primary, &mut snapshot("same", 1), next(), false).is_err());
            assert!(pool_page(&request("session-two"), &mut snapshot("same", 1), next(), true).is_err());
            assert!(decommissions(&primary, &mut snapshot("same", 1), next(), None).is_err());
            let first = decommissions(&primary, &mut snapshot("same", 0), page("1", None), None).unwrap();
            let token = first["nextPageToken"].as_str().unwrap();
            let next = || page("2", Some(token));
            let last = decommissions(&primary, &mut snapshot("same", 7), next(), None).unwrap();
            assert_eq!(last["decommissions"][1]["progress"]["completed"], "7");
            let mut changed = snapshot("same", 8);
            changed.pools[0]["decommission"]["name"] = json!(format!("decommissions/{:064x}", 4));
            assert!(decommissions(&primary, &mut changed, next(), None).is_err());
        });
    }

    proptest! {
        #[test]
        fn pool_selectors_require_full_opaque_ids_and_strict_queries(raw in ".{0,100}"){
            let valid=raw.len()==64 && raw.bytes().all(|ch|matches!(ch,b'0'..=b'9' | b'a'..=b'f'));
            prop_assert_eq!(pool_id(&raw),valid);
            let encoded=percent_encoding::utf8_percent_encode(&raw,percent_encoding::NON_ALPHANUMERIC);
            let input=format!("pool=pools%2F{encoded}");
            prop_assert_eq!(decommission_query(Some(&input)).is_ok(),valid);
            let extra=format!("view=OPERATIONS&view={encoded}");
            prop_assert!(list_query(Some(&extra)).is_err());
            prop_assert!(list_query(Some(&input)).is_err());
        }
    }
}
