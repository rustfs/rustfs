// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Open the caller-bound plan, then submit it to the same distributed cutover
//! as native reload. Both mutation and observation read the durable receipt.

use super::*;
use crate::admin::handlers::{operation_claims_v5::caller_digest, pagination_v5::PageScope, upload_v5::canonical_id};
use crate::pool_reload::{Approval, Recovery, ReloadReceipt, apply_reload, read_reloads};
use crate::storage_api::pool_reload::StorageError;
use rustfs_s3_types::s3_error;
use serde_json::json;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

const PREFIX: &str = "reload-pools-";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Submit {
    plan_id: String,
    etag: String,
    request_id: String,
    #[serde(default, deserialize_with = "present_value")]
    maintenance_id: Option<String>,
}

impl Submit {
    fn key(&self, caller: [u8; 32], plan: &config::Plan) -> S3Result<WindowRequest> {
        let id = canonical_id(&self.request_id).ok_or_else(invalid)?;
        if !valid_etag(&self.etag) || self.maintenance_id.as_deref().is_some_and(|id| !pool_id(id)) || plan.version != 1 {
            return Err(invalid());
        }
        if self.etag != plan.topology || self.maintenance_id.as_ref().is_some_and(|id| id != &plan.maintenance_id) {
            return Err(etag_mismatch());
        }
        // The authenticated plan includes the window and topology. Supplying
        // the same optional maintenanceId does not change request identity.
        Ok(WindowRequest {
            caller,
            id,
            digest: Sha256::digest(self.plan_id.as_bytes()).into(),
        })
    }
}

fn name(id: Uuid) -> String {
    format!("operations/{PREFIX}{id}")
}

fn render(row: &ReloadReceipt) -> S3Result<Value> {
    let pending = row.pending.is_some();
    let state = if pending {
        "RUNNING"
    } else if row.failed {
        "FAILED"
    } else {
        "SUCCEEDED"
    };
    let mut op = json!({
        "name":name(row.request.id),"done":!pending,
        "metadata":{
            "target":"storage","state":state,"cancelable":false,"resultsAvailable":false,
            "createTime":row.created.format(&Rfc3339).map_err(|_|unavailable())?,
            "updateTime":row.updated.format(&Rfc3339).map_err(|_|unavailable())?,
        },
    });
    if row.failed {
        op["error"] = json!({"code":10,"message":"The pool cutover was aborted before switching topology.","details":[]});
    } else if !pending {
        // Reload proves layout, not drive health or capacity. Only GetStorage
        // can supply those separately authorized measurements.
        let (sets, widths): (Vec<_>, Vec<_>) = row.layout.iter().copied().unzip();
        let count = row
            .layout
            .iter()
            .try_fold(0usize, |count, (sets, width)| count.checked_add(sets.checked_mul(*width)?))
            .ok_or_else(unavailable)?;
        op["response"] = json!({"name":"storage","backendType":"UNKNOWN",
            "onlineDisks":0,"offlineDisks":0,"unknownDisks":count,"totalSets":sets,"totalDrivesPerSet":widths,
            "totalCapacityStatus":"UNKNOWN","usedFreeCapacityStatus":"UNKNOWN"});
    }
    Ok(op)
}

pub(in crate::admin::handlers) async fn attach_recovery(req: &AdminRequest, view: &mut Value, row: ReloadReceipt) {
    let Some(recovery) = row.pending else { return };
    if req
        .disabled_v5_methods
        .as_deref()
        .is_some_and(|names| names.iter().any(|method| method == "ReloadPools"))
        || !Context::new(req).await.is_ok_and(|ctx| ctx.caller == row.request.caller)
    {
        return;
    }
    view["operation"] = json!(name(row.request.id));
    view["planId"] = json!(recovery.plan_id);
    view["planEtag"] = json!(recovery.topology);
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let caller = caller_digest(req)?;
    let Some(snap) = read_reloads(store.clone()).await.map_err(|_| unavailable())? else {
        return Ok(None);
    };
    let Some(row) = snap
        .receipts
        .iter()
        .find(|row| row.request.caller == caller && row.request.id == id)
    else {
        return Ok(None);
    };
    if admitted_by.is_some_and(|t| row.created > t) || !row.live(OffsetDateTime::now_utc()) {
        return Ok(None);
    }
    let ctx = Context::new(req).await?;
    if ctx.store.id != store.id || ctx.caller != caller {
        return Err(s3_error!(AccessDenied));
    }
    render(row).map(Some)
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix(PREFIX).and_then(canonical_id) else {
        return Ok(None);
    };
    visible(req, store, id, None).await
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    _continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let now = OffsetDateTime::now_utc();
    let mut ids: Vec<_> = read_reloads(store)
        .await?
        .into_iter()
        .flat_map(|snap| snap.receipts)
        .filter(|r| r.request.caller == *owner && r.live(now) && after.is_none_or(|id| r.request.id > id))
        .map(|r| r.request.id)
        .collect();
    ids.sort_unstable();
    Ok((ids, None))
}

async fn execute(req: &AdminRequest, input: Submit) -> S3Result<Value> {
    let ctx = Context::new(req).await?;
    ctx.require_fleet(req, "ReloadPools").await?;
    let scope = PageScope::new(req, "PreflightPoolReload", &())?;
    let plan: config::Plan = scope
        .decode_with_limit(&input.plan_id, config::MAX_PLAN_BYTES)
        .map_err(|_| invalid())?;
    let key = input.key(ctx.caller, &plan)?;
    let snapshot = read_reloads(ctx.store.clone())
        .await
        .map_err(|_| unavailable())?
        .ok_or_else(etag_mismatch)?;
    let existing = snapshot
        .receipts
        .iter()
        .find(|row| row.request.id == key.id && row.request.caller == key.caller && row.live(OffsetDateTime::now_utc()));
    if let Some(receipt) = existing {
        if receipt.request != key {
            return Err(request_id_reused());
        }
        if receipt.pending.is_none() {
            return render(receipt);
        }
    }
    let inventory = ctx.inventory(req).await?;
    let window = maintenance_view(ctx.store.id, &inventory.names, Some(&snapshot.window));
    let recovery = Recovery {
        plan_id: input.plan_id,
        topology: input.etag,
        maintenance_id: plan.maintenance_id,
    };
    if let Some(receipt) = existing {
        if !receipt.pending.as_ref().is_some_and(|saved| {
            saved.plan_id == recovery.plan_id
                && saved.topology == recovery.topology
                && saved.maintenance_id == recovery.maintenance_id
        }) || window["pendingCommit"] != true
        {
            return Err(etag_mismatch());
        }
    } else if plan.expires <= OffsetDateTime::now_utc().unix_timestamp()
        || inventory.etag != plan.topology
        || window["etag"] != plan.maintenance_etag
        || window["maintenanceId"] != recovery.maintenance_id
        || window["active"] != true
        || window["pendingCommit"] != false
    {
        return Err(etag_mismatch());
    }
    let proof = Approval {
        request: key,
        recovery,
        fingerprint: plan.fingerprint,
        expires: plan.expires,
        store: ctx.store.clone(),
        topology: inventory.generation,
        revision: snapshot.window.1,
        resume: existing.is_some(),
    };
    let result = apply_reload(req.envelope().server_context(), ctx.actor, proof, plan.inline_volumes).await;
    // A peer can win the claim between our read and taking the coordinator
    // lock. The durable row is authoritative even if that reply was lost.
    let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    if store.id != ctx.store.id {
        return Err(unavailable());
    }
    if let Some(row) = read_reloads(store).await.map_err(|_| unavailable())?.and_then(|snap| {
        snap.receipts
            .into_iter()
            .find(|row| row.request.id == key.id && row.request.caller == key.caller && row.live(OffsetDateTime::now_utc()))
    }) {
        if row.request != key {
            return Err(request_id_reused());
        }
        if existing.is_some() && row.pending.is_some() {
            result.map_err(native_error)?;
        }
        return render(&row);
    }
    result.map_err(native_error)?;
    Err(unavailable())
}

pub(super) async fn submit(req: AdminRequest, input: Submit) -> S3Result<AdminResponse> {
    let operation = spawn_detached_mutation_owner(async move { execute(&req, input).await })
        .await
        .map_err(|_| unavailable())??;
    let status = if operation["done"] == true {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    owned_json_response(status, &operation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn plan() -> config::Plan {
        config::Plan {
            version: 1,
            expires: OffsetDateTime::now_utc().unix_timestamp() + 900,
            topology: format!("\"{:064x}\"", 17),
            maintenance_id: format!("{:064x}", 1),
            maintenance_etag: format!("\"{:064x}\"", 9),
            fingerprint: [0; 32],
            inline_volumes: None,
        }
    }
    #[test]
    fn pool_reload_request_binds_current_identity_plan_and_window() {
        let plan = plan();
        let id = Uuid::new_v4();
        let base = json!({"etag":plan.topology,"planId":"sealed","requestId":id});
        let mut body: Submit = serde_json::from_value(base.clone()).unwrap();
        let key = body.key([1; 32], &plan).unwrap();
        assert_eq!(key.id, id);
        assert!(body.key([2; 32], &plan).unwrap() != key);
        body.maintenance_id = Some(plan.maintenance_id.clone());
        assert!(body.key([1; 32], &plan).unwrap() == key);
        body.plan_id = "other".into();
        assert!(body.key([1; 32], &plan).unwrap() != key);
        body.maintenance_id = Some(format!("{:064x}", 3));
        assert!(body.key([1; 32], &plan).is_err());
        body.maintenance_id = None;
        body.etag = format!("\"{:064x}\"", 23);
        assert!(body.key([1; 32], &plan).is_err());
        for field in ["apply", "force", "config", "volumes", "configFilePath", "maintenanceId"] {
            let mut value = base.clone();
            value[field] = Value::Null;
            assert!(serde_json::from_value::<Submit>(value).is_err());
        }
    }

    #[test]
    fn pool_reload_operations_do_not_disclose_plan_or_invent_disk_measurements() {
        let now = OffsetDateTime::now_utc();
        let mut row = ReloadReceipt {
            request: WindowRequest {
                caller: [7; 32],
                id: Uuid::new_v4(),
                digest: [8; 32],
            },
            created: now,
            updated: now,
            pending: Some(Recovery {
                plan_id: "sealed-private".into(),
                topology: "original".into(),
                maintenance_id: "window".into(),
            }),
            target: Some([9; 32]),
            failed: false,
            layout: vec![(3, 4), (1, 4)],
        };
        let active = render(&row).unwrap();
        assert_eq!(active["metadata"]["target"], "storage");
        assert_eq!(active["done"], false);
        assert!(active.get("error").is_none() && active.get("response").is_none());
        assert!(!active.to_string().contains("sealed-private"));
        row.pending = None;
        row.target = None;
        let completed = render(&row).unwrap();
        assert_eq!(completed["done"], true);
        let result = &completed["response"];
        assert_eq!(result["name"], "storage");
        assert_eq!(result["unknownDisks"], 16);
        assert_eq!(result["totalSets"], json!([3, 1]));
        assert_eq!(result["totalDrivesPerSet"], json!([4, 4]));
        assert!(result.get("totalBytes").is_none() && result.get("usedBytes").is_none());
        assert_eq!(result["totalCapacityStatus"], "UNKNOWN");
        assert!(completed.get("error").is_none());
        row.failed = true;
        let failed = render(&row).unwrap();
        assert_eq!(failed["metadata"]["state"], "FAILED");
        assert_eq!(failed["error"]["code"], 10);
        assert!(failed.get("response").is_none());
    }

    proptest! {
        #[test]
        fn pool_reload_request_id_requires_canonical_uuid(input in ".{0,80}"){
            let plan=plan();
            let body=Submit{request_id:input.clone(),plan_id:"sealed".into(),etag:plan.topology.clone(),maintenance_id:None};
            prop_assert_eq!(body.key([1;32],&plan).is_ok(),canonical_id(&input).is_some());
        }
    }
}
