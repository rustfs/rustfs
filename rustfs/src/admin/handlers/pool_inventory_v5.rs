// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read-only inventory in the serving store's physical topology order.

use crate::admin::runtime_sources::AppContext;
use crate::admin::storage_api::runtime::ECStore;
use crate::app::storage_api::capacity::{PoolDecommissionInfo, PoolStatus};
use crate::storage_api::pool_reload::{compute_heal_topology_fingerprint, storageclass};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::time::Duration;
use time::{UtcOffset, format_description::well_known::Rfc3339};
use tokio::time::timeout;
use uuid::Uuid;

pub(super) struct Inventory {
    pub(super) names: Vec<String>,
    pub(super) pools: Vec<Value>,
    pub(super) etag: String,
    pub(super) generation: u64,
    pub(super) decommission_available: bool,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn digest(fields: &impl Serialize) -> S3Result<String> {
    let bytes = serde_json::to_vec(fields).map_err(|_| unavailable())?;
    Ok(faster_hex::hex_string(&Sha256::digest(bytes)))
}

// The format ID is deployment-wide. The ordered, persistent slot UUIDs
// identify the pool even when a preceding retired pool has been removed.
fn pool_name(deployment: Uuid, sets: &[Vec<Uuid>], width: usize, seen: &mut HashSet<Uuid>) -> S3Result<String> {
    if deployment.is_nil() || sets.is_empty() || width == 0 || sets.iter().any(|set| set.len() != width) {
        return Err(unavailable());
    }
    for id in sets.iter().flatten() {
        if id.is_nil() || *id == Uuid::max() || !seen.insert(*id) {
            return Err(unavailable());
        }
    }
    Ok(format!("pools/{}", digest(&("rustfs.admin.v5.pool", deployment, sets))?))
}

fn topology_etag(
    deployment: Uuid,
    names: &[String],
    layout: &str,
    policy: &storageclass::ClusterErasurePolicyLock,
) -> S3Result<String> {
    let hash = digest(&("rustfs.admin.v5.pool-topology", deployment, names, layout, policy))?;
    Ok(format!("\"{hash}\""))
}

struct Decommission {
    pool_state: &'static str,
    value: Value,
}

fn progress_state(info: &PoolDecommissionInfo) -> S3Result<(&'static str, &'static str)> {
    // A queued pool can be cancelled before it acquires a start time. Terminal
    // flags take precedence over the historical queue or start fields.
    match (info.complete, info.failed, info.canceled) {
        (true, false, false) => Ok(("DECOMMISSIONED", "COMPLETE")),
        (false, true, false) => Ok(("BLOCKED", "FAILED")),
        (false, false, true) => Ok(("BLOCKED", "CANCELLED")),
        (false, false, false) if info.queued && info.start_time.is_none() => Ok(("DECOMMISSIONING", "QUEUED")),
        (false, false, false) if !info.queued && info.start_time.is_some() => Ok(("DECOMMISSIONING", "RUNNING")),
        _ => Err(unavailable()),
    }
}

fn decommission(deployment: Uuid, pool: &str, row: &PoolStatus) -> S3Result<Option<Decommission>> {
    let Some(info) = row.decommission.as_ref().filter(|info| info.has_decommission_state()) else {
        return Ok(None);
    };
    let reservation = info.capacity_reservation.as_ref().ok_or_else(unavailable)?;
    if reservation.source_pool_index != row.id
        || reservation.operation_id.is_nil()
        || reservation.generation == 0
        || reservation.released_at.is_some() != (info.complete || info.failed || info.canceled)
    {
        return Err(unavailable());
    }
    // A batch shares its reservation ID, but each source has independent
    // progress and terminal transitions. Never report one source as the batch.
    let id = digest(&(
        "rustfs.admin.v5.decommission",
        deployment,
        pool,
        reservation.operation_id,
        reservation.generation,
    ))?;
    let name = format!("decommissions/{id}");
    let (mut pool_state, state) = progress_state(info)?;
    let update = row
        .last_update
        .checked_to_offset(UtcOffset::UTC)
        .ok_or_else(unavailable)?
        .format(&Rfc3339)
        .map_err(|_| unavailable())?;
    // start_size is free space at admission, not total bytes to migrate.
    let mut progress = json!({"state": state, "completed": info.bytes_done.to_string(), "updateTime": update});
    let reason = if !info.terminal_reload_failures.is_empty() {
        Some("TERMINAL_RELOAD_FAILED")
    } else if info.capacity_blocked_reason.is_some() {
        Some("CAPACITY_BLOCKED")
    } else {
        None
    };
    if let Some(reason) = reason {
        pool_state = "BLOCKED";
        progress["lastError"] = json!({"field":"decommission", "reason": reason});
    }
    // Cancellation compares the durable and live rows under lock. Checkpoints
    // can advance independently on both while the same worker is still active.
    let revision = if reservation.released_at.is_none() {
        digest(&("rustfs.admin.v5.decommission-control", &name, reservation.owner_nonce, state, reason))?
    } else {
        // The record's ETag must not depend on serde_json's preserve_order feature.
        progress.sort_all_objects();
        digest(&("rustfs.admin.v5.decommission-record", &name, &progress))?
    };
    // These observations are not part of the cancellation precondition.
    progress["unresolvedEntryCount"] = json!(info.unresolved_entries.len().to_string());
    progress["objectsDecommissioned"] = json!(info.items_decommissioned.to_string());
    progress["objectsDecommissionedFailed"] = json!(info.items_decommission_failed.to_string());
    progress["bytesDecommissionedFailed"] = json!(info.bytes_failed.to_string());
    if let Some(started) = info.start_time {
        let start = started.checked_to_offset(UtcOffset::UTC).ok_or_else(unavailable)?;
        progress["startTime"] = json!(start.format(&Rfc3339).map_err(|_| unavailable())?);
    }
    Ok(Some(Decommission {
        pool_state,
        value: json!({"name": name, "pools": [pool], "progress": progress, "etag": format!("\"{revision}\"")}),
    }))
}

pub(super) fn decommission_value(deployment: Uuid, pool: &str, row: &PoolStatus) -> S3Result<Value> {
    decommission(deployment, pool, row)?
        .map(|record| record.value)
        .ok_or_else(unavailable)
}

async fn read_decommissions(store: &ECStore, names: &[String]) -> S3Result<Vec<Option<Decommission>>> {
    let snapshot = store.admin_pool_meta_read_snapshot().await.map_err(|_| unavailable())?;
    if snapshot.pools.len() != names.len() {
        return Err(unavailable());
    }
    let mut records = Vec::with_capacity(names.len());
    let mut identities = HashSet::new();
    for (i, row) in snapshot.pools.iter().enumerate() {
        // Positional metadata is safe to join only after proving the complete
        // membership still matches the store from which the names were taken.
        if row.id != i
            || row.cmd_line.is_empty()
            || !identities.insert(&row.cmd_line)
            || row.cmd_line != store.pools[i].endpoints.cmd_line
        {
            return Err(unavailable());
        }
        records.push(decommission(store.id, &names[i], row)?);
    }
    Ok(records)
}

fn pool_row(
    name: &str,
    etag: &str,
    set_count: usize,
    policy: &storageclass::ClusterErasurePolicyLock,
    state: &str,
    record: Option<Decommission>,
) -> S3Result<Value> {
    let revision = digest(&("rustfs.admin.v5.pool-record", etag, name))?;
    let mut row = json!({
        "name": name, "state": state, "erasureSets": set_count, "stripeWidth": policy.stripe_width,
        "standardParity": policy.standard_parity, "rrsParity": policy.rrs_parity,
        "etag": format!("\"{revision}\"")
    });
    if let Some(record) = record {
        row["state"] = json!(record.pool_state);
        row["decommission"] = record.value;
    }
    Ok(row)
}

pub(super) async fn inventory(app: &AppContext, with_decommission: bool) -> S3Result<Inventory> {
    let store = app.object_store();
    let generation = store.topology_generation();
    let policy = store.locked_erasure_policy().ok_or_else(unavailable)?;
    if store.pools.is_empty() || policy.version != storageclass::ClusterErasurePolicyLock::VERSION {
        return Err(unavailable());
    }
    storageclass::validate_parity_inner(policy.standard_parity, policy.rrs_parity, policy.stripe_width)
        .map_err(|_| unavailable())?;

    let mut names = Vec::with_capacity(store.pools.len());
    let mut seen = HashSet::new();
    let mut endpoints = Vec::with_capacity(store.pools.len());
    for (i, pool) in store.pools.iter().enumerate() {
        let sets = &pool.format.erasure.sets;
        if pool.pool_idx != i
            || pool.id != store.id
            || pool.format.id != store.id
            || pool.set_count != sets.len()
            || pool.set_drive_count != policy.stripe_width
            || pool.endpoints.set_count != sets.len()
            || pool.endpoints.drives_per_set != policy.stripe_width
            || pool.disk_set.len() != sets.len()
            || pool
                .disk_set
                .iter()
                .enumerate()
                .any(|(j, set)| set.pool_index != i || set.set_index != j || set.set_drive_count != policy.stripe_width)
        {
            return Err(unavailable());
        }
        names.push(pool_name(store.id, sets, policy.stripe_width, &mut seen)?);
        endpoints.push(pool.endpoints.clone());
    }
    // The shared layout digest binds endpoint positions but excludes peer-local
    // flags. The process reload counter is checked separately across the read.
    let layout = compute_heal_topology_fingerprint(endpoints.into())
        .await
        .map_err(|_| unavailable())?;
    let etag = topology_etag(store.id, &names, &layout, &policy)?;
    let records = if with_decommission {
        timeout(Duration::from_secs(5), read_decommissions(&store, &names))
            .await
            .ok()
            .and_then(Result::ok)
    } else {
        None
    };
    let decommission_available = records.is_some();
    let state = if with_decommission && !decommission_available {
        "UNKNOWN"
    } else {
        "CONFIGURED"
    };
    let mut records = records.into_iter().flatten();
    let mut pools = Vec::with_capacity(names.len());
    for (index, (name, pool)) in names.iter().zip(&store.pools).enumerate() {
        let mut row = pool_row(name, &etag, pool.set_count, &policy, state, records.next().flatten())?;
        // The ordinal is valid only for this topology. A controller must also
        // match the configured endpoint set before using the opaque pool name.
        row["poolIndex"] = json!(index);
        row["endpointSetHash"] = json!(format!(
            "sha256:{}",
            faster_hex::hex_string(&Sha256::digest(pool.endpoints.cmd_line.as_bytes()))
        ));
        pools.push(row);
    }
    if generation != store.topology_generation() || store.locked_erasure_policy() != Some(policy) {
        return Err(unavailable());
    }
    Ok(Inventory {
        names,
        pools,
        etag,
        generation,
        decommission_available,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::OffsetDateTime;

    #[test]
    fn pool_identity_is_independent_of_position_but_rejects_ambiguous_slots() {
        let deployment = Uuid::from_u128(10);
        let a = vec![vec![Uuid::from_u128(1), Uuid::from_u128(2)]];
        let b = vec![vec![Uuid::from_u128(3), Uuid::from_u128(4)]];
        let mut seen = HashSet::new();
        let first = pool_name(deployment, &a, 2, &mut seen).unwrap();
        let second = pool_name(deployment, &b, 2, &mut seen).unwrap();
        assert_eq!(pool_name(deployment, &b, 2, &mut HashSet::new()).unwrap(), second);
        assert_ne!(first, second);
        assert_ne!(pool_name(Uuid::from_u128(11), &b, 2, &mut HashSet::new()).unwrap(), second);
        assert!(pool_name(deployment, &b, 2, &mut seen).is_err());
        assert!(pool_name(deployment, &a, 4, &mut HashSet::new()).is_err());
        assert!(pool_name(Uuid::nil(), &a, 2, &mut HashSet::new()).is_err());
        for bad in [Uuid::nil(), Uuid::max(), a[0][0]] {
            let invalid = [vec![a[0][0], bad]];
            assert!(pool_name(deployment, &invalid, 2, &mut HashSet::new()).is_err());
        }
    }

    #[test]
    fn pool_revision_binds_order_endpoint_layout_and_both_erasure_classes() {
        let id = Uuid::from_u128(1);
        let names = ["pools/a".to_owned(), "pools/b".to_owned()];
        let lock = storageclass::ClusterErasurePolicyLock::new;
        let policy = lock(8, 3, 1);
        let current = topology_etag(id, &names, "endpoint-layout", &policy).unwrap();
        assert!(current.starts_with('"') && current.ends_with('"'));
        assert_ne!(current, topology_etag(id, &names, "changed", &policy).unwrap());
        for other in [lock(8, 4, 1), lock(8, 3, 2), lock(10, 3, 1)] {
            assert_ne!(current, topology_etag(id, &names, "endpoint-layout", &other).unwrap());
        }
        let mut reversed = names;
        reversed.reverse();
        assert_ne!(current, topology_etag(id, &reversed, "endpoint-layout", &policy).unwrap());
    }

    fn running_pool() -> PoolStatus {
        let time = "2026-10-01T08:00:00.123456789+08:00";
        let updated = OffsetDateTime::parse(time, &Rfc3339).unwrap();
        let reservation = serde_json::from_value(json!({
            "modelVersion":1, "operationId":Uuid::from_u128(12), "generation":3,
            "ownerNonce":Uuid::from_u128(13), "sourcePoolIndex":0, "sourceLayout":{"data":2,"parity":2},
            "sourcePhysicalTotalBytes":0, "sourcePhysicalBytes":0, "sourceDataEquivalentBytes":0,
            "predictedPhysicalBytes":0, "temporaryCopies":1, "temporaryPhysicalBytes":0,
            "peakPhysicalBytes":0, "committedDataBytes":0, "predictionErrorBytes":0, "targets":[],
            "createdAt":time, "renewedAt":time, "expiresAt":time, "releasedAt":null, "recoveredAt":null
        }))
        .unwrap();
        PoolStatus {
            id: 0,
            cmd_line: "private-volume".into(),
            last_update: updated,
            decommission: Some(PoolDecommissionInfo {
                start_time: Some(updated),
                start_size: 99,
                bucket: "private-bucket".into(),
                object: "private-object".into(),
                capacity_reservation: Some(reservation),
                ..Default::default()
            }),
        }
    }

    #[test]
    fn golden_v5_pool_status_drained() {
        let deployment = Uuid::from_u128(1);
        let policy = storageclass::ClusterErasurePolicyLock::new(4, 2, 1);
        let sets = vec![(2..=5).map(Uuid::from_u128).collect()];
        let name = pool_name(deployment, &sets, policy.stripe_width, &mut HashSet::new()).unwrap();
        let etag = topology_etag(deployment, std::slice::from_ref(&name), "endpoint-layout", &policy).unwrap();
        let mut source = running_pool();
        source.last_update = OffsetDateTime::parse("2026-01-15T12:00:00Z", &Rfc3339).unwrap();
        let info = source.decommission.as_mut().unwrap();
        info.start_time = Some(OffsetDateTime::parse("2026-01-15T10:00:00Z", &Rfc3339).unwrap());
        info.complete = true;
        info.bytes_done = 549_755_813_888;
        info.capacity_reservation.as_mut().unwrap().released_at = Some(source.last_update);
        let record = decommission(deployment, &name, &source).unwrap();
        let row = pool_row(&name, &etag, sets.len(), &policy, "CONFIGURED", record).unwrap();
        assert_eq!(row["state"], "DECOMMISSIONED");
        super::super::assert_v5_golden("pool_status_drained.json", &row);
    }

    #[test]
    fn pool_decommission_has_per_source_identity_and_does_not_expose_provider_data() {
        let id = Uuid::from_u128(1);
        let mut row = running_pool();
        let record = decommission(id, "pools/a", &row).unwrap().unwrap();
        assert_eq!(record.pool_state, "DECOMMISSIONING");
        assert_eq!(record.value["pools"], json!(["pools/a"]));
        assert_eq!(
            record.value["progress"],
            json!({
                "state":"RUNNING", "completed":"0", "updateTime":"2026-10-01T00:00:00.123456789Z",
                "startTime":"2026-10-01T00:00:00.123456789Z", "objectsDecommissioned":"0",
                "objectsDecommissionedFailed":"0", "bytesDecommissionedFailed":"0", "unresolvedEntryCount":"0"
            })
        );
        assert_ne!(record.value["name"], decommission(id, "pools/b", &row).unwrap().unwrap().value["name"]);
        let info = row.decommission.as_mut().unwrap();
        info.bytes_done = usize::MAX;
        info.capacity_blocked_reason = Some("private-error".into());
        let blocked = decommission(id, "pools/a", &row).unwrap().unwrap();
        assert_eq!(blocked.pool_state, "BLOCKED");
        assert_eq!(record.value["name"], blocked.value["name"]);
        assert_ne!(record.value["etag"], blocked.value["etag"]);
        assert_eq!(blocked.value["progress"]["completed"], usize::MAX.to_string());
        assert_eq!(blocked.value["progress"]["lastError"]["reason"], "CAPACITY_BLOCKED");
        assert!(!blocked.value.to_string().contains("private-"));
        row.decommission
            .as_mut()
            .unwrap()
            .capacity_reservation
            .as_mut()
            .unwrap()
            .generation += 1;
        assert_ne!(record.value["name"], decommission(id, "pools/a", &row).unwrap().unwrap().value["name"]);
    }

    #[test]
    fn pool_decommission_cancel_revision_tracks_the_owner_and_state_not_checkpoints() {
        let deployment = Uuid::from_u128(1);
        let current = |row: &PoolStatus| decommission_value(deployment, "pools/a", row).unwrap();
        let mut row = running_pool();
        let running = current(&row);
        row.last_update += time::Duration::seconds(1);
        row.decommission.as_mut().unwrap().bytes_done = 4096;
        let progressed = current(&row);
        assert_eq!(progressed["etag"], running["etag"]);
        assert_ne!(progressed["progress"]["updateTime"], running["progress"]["updateTime"]);
        assert_eq!(progressed["progress"]["completed"], "4096");

        let info = row.decommission.as_mut().unwrap();
        info.capacity_reservation.as_mut().unwrap().owner_nonce = Uuid::from_u128(14);
        let recovered = current(&row);
        assert_eq!(recovered["name"], running["name"]);
        assert_ne!(recovered["etag"], running["etag"]);

        let info = row.decommission.as_mut().unwrap();
        info.canceled = true;
        info.capacity_reservation.as_mut().unwrap().released_at = Some(row.last_update);
        let cancelled = current(&row);
        assert_eq!(cancelled["progress"]["state"], "CANCELLED");
        assert_ne!(cancelled["etag"], recovered["etag"]);
        row.last_update += time::Duration::seconds(1);
        assert_ne!(current(&row)["etag"], cancelled["etag"]);
    }

    #[test]
    fn pool_decommission_rejects_mismatched_or_unidentified_records() {
        let id = Uuid::from_u128(1);
        let mut row = running_pool();
        row.id = 1;
        assert!(decommission(id, "pools/a", &row).is_err());
        row.id = 0;
        let info = row.decommission.as_mut().unwrap();
        info.queued = true;
        assert!(progress_state(info).is_err());
        info.start_time = None;
        assert_eq!(progress_state(info).unwrap().1, "QUEUED");
        info.canceled = true;
        assert_eq!(progress_state(info).unwrap().1, "CANCELLED");
        info.failed = true;
        assert!(progress_state(info).is_err());
        info.failed = false;
        assert!(
            decommission(id, "pools/a", &row).is_err(),
            "a terminal record must release its reservation"
        );
        row.decommission
            .as_mut()
            .unwrap()
            .capacity_reservation
            .as_mut()
            .unwrap()
            .released_at = Some(row.last_update);
        assert_eq!(
            decommission(id, "pools/a", &row).unwrap().unwrap().value["progress"]["state"],
            "CANCELLED"
        );
        row.decommission.as_mut().unwrap().capacity_reservation = None;
        assert!(decommission(id, "pools/a", &row).is_err());
        row.decommission = None;
        assert!(decommission(id, "pools/a", &row).unwrap().is_none());
    }

    #[test]
    #[serial_test::serial]
    fn pool_inventory_keeps_the_same_identity_for_basic_and_operations() {
        use crate::app::gating_test_env::{isolated_multi_pool_ecstore, run_large_stack_test};
        use crate::storage::authorization::tests::fixture::server_context;
        run_large_stack_test("pool-inventory", || async {
            let (_dir, _paths, store) = isolated_multi_pool_ecstore().await;
            let context = server_context(store).installed_app_context().unwrap();
            let basic = inventory(&context, false).await.unwrap();
            let operations = inventory(&context, true).await.unwrap();
            assert_eq!(basic.names.len(), 2);
            for (index, pool) in context.object_store().pools.iter().enumerate() {
                let raw = &pool.endpoints.cmd_line;
                let expected = format!("sha256:{}", faster_hex::hex_string(&Sha256::digest(raw.as_bytes())));
                for sample in [&basic, &operations] {
                    assert_eq!(sample.pools[index]["poolIndex"], index);
                    assert_eq!(sample.pools[index]["endpointSetHash"], expected);
                    assert!(!sample.pools[index].to_string().contains(raw.as_str()));
                }
            }
            assert_ne!(basic.names[0], basic.names[1]);
            assert_eq!(basic.names, operations.names);
            assert_eq!(basic.etag, operations.etag);
            assert_eq!(basic.generation, operations.generation);
            assert!(!basic.decommission_available);
            for (index, pool) in basic.pools.iter().enumerate() {
                assert_eq!(pool["name"], basic.names[index]);
                assert_eq!(pool["state"], "CONFIGURED");
                assert_eq!(pool["stripeWidth"], 4);
                assert_eq!(pool["etag"], operations.pools[index]["etag"]);
                for omitted in ["cmdline", "decommission", "rebalanceProgress", "totalBytes", "usedBytes"] {
                    assert!(pool.get(omitted).is_none());
                }
            }
        });
    }
}
