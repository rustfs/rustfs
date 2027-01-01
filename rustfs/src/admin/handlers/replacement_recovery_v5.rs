// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read-only projection of the cluster's retained disk replacement generations.

use super::heal::{ReplacementRecoveryClusterStatus, collect_replacement_recovery_status};
use super::pagination_v5::parse_query;
use super::pool_inventory_v5::inventory;
use super::pools_v5::pool_id;
use super::recovery_identity;
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_heal::heal::utils::{format_set_disk_id, parse_set_disk_id};
use rustfs_heal::{ReplacementRecoveryRecord, ReplacementRecoveryState as State};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(super) struct GetReplacementRecoveryV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum View {
    Basic,
    Detail,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    pool: Option<String>,
    set: Option<String>,
    view: Option<View>,
}

fn query(raw: Option<&str>) -> S3Result<(Option<String>, Option<usize>, bool)> {
    let Query { pool, set, view } = parse_query(raw)?;
    if pool
        .as_deref()
        .is_some_and(|name| !name.strip_prefix("pools/").is_some_and(pool_id))
    {
        return Err(s3_error!(InvalidArgument));
    }
    let set = set
        .map(|raw| {
            if !raw.bytes().all(|b| b.is_ascii_digit()) {
                return Err(s3_error!(InvalidArgument));
            }
            raw.parse::<usize>().map_err(|_| s3_error!(InvalidArgument))
        })
        .transpose()?;
    Ok((pool, set, matches!(view, Some(View::Detail))))
}

#[derive(Debug, Default)]
struct Scope {
    pool: Option<usize>,
    set: Option<usize>,
}

impl Scope {
    fn resolve(pool: Option<&str>, set: Option<usize>, names: &[String], counts: &[usize]) -> S3Result<Self> {
        if counts.is_empty() || counts.contains(&0) || (pool.is_some() && names.len() != counts.len()) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let pool = pool
            .map(|name| {
                names
                    .iter()
                    .position(|current| current == name)
                    .ok_or_else(|| s3_error!(NoSuchResource))
            })
            .transpose()?;
        if let Some(set) = set {
            let exists = counts
                .iter()
                .enumerate()
                .any(|(i, &n)| pool.is_none_or(|p| p == i) && set < n);
            if !exists {
                return Err(s3_error!(InvalidArgument));
            }
        }
        Ok(Self { pool, set })
    }

    // A record with no trustworthy location could belong to the selected set.
    // Dropping it would let a corrupt snapshot appear idle or complete.
    fn includes(&self, record: &ReplacementRecoveryRecord, counts: &[usize]) -> Option<bool> {
        let raw = record.set_disk_id.as_deref()?;
        let (pool, set) = parse_set_disk_id(raw).ok()?;
        if set >= *counts.get(pool)? || format_set_disk_id(pool, set) != raw {
            return None;
        }
        Some(self.pool.is_none_or(|p| p == pool) && self.set.is_none_or(|s| s == set))
    }
}

fn unknown() -> Value {
    json!({"name":"replacementRecovery","progress":{
        "state":"UNKNOWN","lastError":{"field":"progress","reason":"REPLACEMENT_RECOVERY_UNKNOWN"}
    }})
}

fn verification_time(record: &ReplacementRecoveryRecord) -> Option<String> {
    let seconds = record.verified_at.filter(|&t| t != 0)?;
    OffsetDateTime::from_unix_timestamp(seconds.try_into().ok()?)
        .ok()?
        .format(&Rfc3339)
        .ok()
}

fn replacement_recovery(cluster: &ReplacementRecoveryClusterStatus, scope: &Scope, counts: &[usize], detail: bool) -> Value {
    if !cluster.definitive || (detail && cluster.reason.is_some()) {
        return unknown();
    }

    // The cluster merge reconciles duplicate proofs by task ID. No byte or
    // object total is available here, and a transfer is not a completion.
    let mut total = 0usize;
    let mut completed = 0usize;
    let mut state = None;
    let mut generation = None;
    let mut verified = None;
    let mut error = None;
    let mut records = Vec::new();
    for record in &cluster.records {
        match scope.includes(record, counts) {
            Some(true) => {}
            Some(false) => continue,
            None => return unknown(),
        }
        let Some(id) = record.generation.as_deref() else {
            return unknown();
        };
        if id != record.task_id || !Uuid::parse_str(id).is_ok_and(|uuid| !uuid.is_nil() && uuid.hyphenated().to_string() == id) {
            return unknown();
        }
        let current = match record.state {
            State::WaitingForReplacement => "WAITING_FOR_REPLACEMENT",
            State::Running => "RUNNING",
            State::Incomplete => {
                error.get_or_insert("REPLACEMENT_INCOMPLETE");
                "INCOMPLETE"
            }
            State::Unrecoverable => {
                error = Some("REPLACEMENT_UNRECOVERABLE");
                "UNRECOVERABLE"
            }
            State::Transferred => "TRANSFERRED",
            State::CleanupPending => "CLEANUP_PENDING",
            State::Completed => {
                let Some(time) = verification_time(record) else {
                    return unknown();
                };
                verified = Some(time);
                completed += 1;
                "COMPLETED"
            }
            State::Unknown => return unknown(),
        };
        if detail {
            if record.target_slots.is_empty()
                || record.target_slots.iter().any(String::is_empty)
                || (record.state != State::Completed && record.verified_at.is_some())
            {
                return unknown();
            }
            // A caller with a known target can check its identity without exposing
            // peer addresses, filesystem paths or free-form diagnostics.
            let slots: Vec<_> = record
                .target_slots
                .iter()
                .map(|slot| faster_hex::hex_string(&Sha256::digest(slot.as_bytes())))
                .collect();
            let mut row = json!({
                "generation": id, "setDiskId": record.set_disk_id, "targetSlotDigests": slots,
                "state": current, "hasReason": record.reason.is_some()
            });
            if record.state == State::Completed {
                row["verifiedAt"] = json!(verified);
            }
            records.push(row);
        }
        total += 1;
        generation = Some(id);
        state = Some(if state.is_some_and(|previous| previous != current) {
            "MIXED"
        } else {
            current
        });
    }

    let mut out = json!({"name":"replacementRecovery","progress":{"state":state.unwrap_or("IDLE")}});
    if detail {
        out["records"] = Value::Array(records);
    }
    if total > 0 {
        out["progress"]["completed"] = json!(completed.to_string());
        out["progress"]["total"] = json!(total.to_string());
    }
    if total == 1 {
        out["generation"] = json!(generation);
        if let Some(time) = verified {
            out["progress"]["updateTime"] = json!(time);
        }
    }
    if let Some(reason) = error {
        out["progress"]["lastError"] = json!({"field":"progress","reason":reason});
    }
    out
}

#[async_trait::async_trait]
impl Operation for GetReplacementRecoveryV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::GET {
            return Err(s3_error!(MethodNotAllowed));
        }
        if !req.body_is_known_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        let (pool, set, detail) = query(req.uri().query())?;
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::HealAdminAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        recovery_identity::require_active(&req, &app)?;
        let store = app.object_store();
        let generation = store.topology_generation();
        let counts: Vec<_> = store.pools.iter().map(|p| p.set_count).collect();
        let names = if pool.is_some() {
            inventory(&app, false).await?.names
        } else {
            Vec::new()
        };
        let scope = Scope::resolve(pool.as_deref(), set, &names, &counts)?;
        let (_, cluster) = collect_replacement_recovery_status(&app).await?;
        recovery_identity::require_active(&req, &app)?;
        if generation != app.object_store().topology_generation() {
            return Err(s3_error!(ServiceUnavailable));
        }
        owned_json_response(StatusCode::OK, &replacement_recovery(&cluster, &scope, &counts, detail))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use rustfs_s3_types::S3ErrorCode;

    fn record(id: u128, state: State, pool: usize, set: usize) -> ReplacementRecoveryRecord {
        let task_id = Uuid::from_u128(id).to_string();
        ReplacementRecoveryRecord {
            generation: Some(task_id.clone()),
            task_id,
            state,
            set_disk_id: Some(format_set_disk_id(pool, set)),
            target_slots: vec!["http://node.private/data".into()],
            reason: Some("sensitive diagnostic at /data".into()),
            successor_task_id: (state == State::Transferred).then(|| Uuid::from_u128(id + 1).to_string()),
            verified_at: (state == State::Completed).then_some(1_768_478_400),
        }
    }

    fn snapshot(records: Vec<ReplacementRecoveryRecord>) -> ReplacementRecoveryClusterStatus {
        ReplacementRecoveryClusterStatus {
            definitive: true,
            reason: None,
            records,
        }
    }

    #[test]
    fn golden_v5_replacement_recovery_completed() {
        let cluster = snapshot(vec![record(1, State::Completed, 0, 0)]);
        let out = replacement_recovery(&cluster, &Scope::default(), &[1], false);
        super::super::assert_v5_golden("replacement_recovery_completed.json", &out);
        let (_, _, detail) = query(Some("view=DETAIL")).unwrap();
        let projection =
            |snapshot: &ReplacementRecoveryClusterStatus| replacement_recovery(snapshot, &Scope::default(), &[1], detail);
        let mut cluster = cluster;
        let result = projection(&cluster);
        assert_eq!(
            result["records"][0],
            json!({
                "generation": Uuid::from_u128(1).to_string(), "setDiskId": "pool_0_set_0",
                "targetSlotDigests": [faster_hex::hex_string(&Sha256::digest(b"http://node.private/data"))],
                "state": "COMPLETED", "hasReason": true, "verifiedAt": out["progress"]["updateTime"]
            })
        );
        assert!(!result.to_string().contains("private"));
        assert!(!result.to_string().contains("sensitive"));
        cluster.records[0].target_slots.clear();
        assert_eq!(projection(&cluster), unknown());
        cluster.records.clear();
        assert_eq!(projection(&cluster)["records"], json!([]));
        cluster.definitive = false;
        assert_eq!(projection(&cluster), unknown());
    }

    #[test]
    fn filters_resolve_opaque_pool_names_and_zero_based_sets_without_guessing_an_index() {
        let names = [format!("pools/{:064x}", 9), format!("pools/{:064x}", 1)];
        let counts = [2, 1];
        let cluster = snapshot(vec![
            record(1, State::Completed, 0, 0),
            record(2, State::WaitingForReplacement, 0, 1),
            record(3, State::Running, 1, 0),
        ]);
        let select = |raw: &str| {
            let (pool, set, detail) = query(Some(raw))?;
            let scope = Scope::resolve(pool.as_deref(), set, &names, &counts)?;
            Ok::<_, rustfs_s3_types::S3Error>(replacement_recovery(&cluster, &scope, &counts, detail))
        };
        let out = select(&format!("pool=pools%2F{:064x}&set=0", 1)).unwrap();
        assert_eq!(
            out,
            json!({"name":"replacementRecovery","generation":Uuid::from_u128(3).to_string(),
            "progress":{"state":"RUNNING","completed":"0","total":"1"}})
        );
        assert_eq!(select("set=1").unwrap()["progress"]["state"], "WAITING_FOR_REPLACEMENT");
        let filtered = select("view=DETAIL&set=1").unwrap();
        assert_eq!(filtered["records"].as_array().unwrap().len(), 1);
        assert_eq!(filtered["records"][0]["generation"], Uuid::from_u128(2).to_string());
        assert!(filtered["records"][0].get("verifiedAt").is_none());
        for raw in ["set=0".to_owned(), format!("pool={}", names[0])] {
            assert_eq!(
                select(&raw).unwrap(),
                json!({"name":"replacementRecovery",
                "progress":{"state":"MIXED","completed":"1","total":"2"}})
            );
        }
        let missing = select(&format!("pool=pools/{:064x}", 5)).unwrap_err();
        assert_eq!(missing.code(), &S3ErrorCode::NoSuchResource);
        for invalid in ["set=2".to_owned(), format!("pool={}&set=1", names[1])] {
            assert_eq!(select(&invalid).unwrap_err().code(), &S3ErrorCode::InvalidArgument);
        }
        assert!(Scope::resolve(None, None, &[], &[]).is_err());
        assert!(Scope::resolve(None, None, &[], &[0]).is_err());
        assert!(Scope::resolve(Some(&names[0]), None, &names, &[1]).is_err());
    }

    #[test]
    fn only_definitive_empty_selections_are_idle_and_never_report_zero_work() {
        let idle = json!({"name":"replacementRecovery","progress":{"state":"IDLE"}});
        let scope = Scope {
            pool: None,
            set: Some(1),
        };
        for records in [vec![], vec![record(1, State::Completed, 0, 0)]] {
            let mut cluster = snapshot(records);
            assert_eq!(replacement_recovery(&cluster, &scope, &[2], false), idle);
            cluster.definitive = false;
            cluster.reason = Some("http://node.private/data".into());
            assert_eq!(
                replacement_recovery(&cluster, &scope, &[2], false),
                json!({
                    "name":"replacementRecovery","progress":{"state":"UNKNOWN",
                    "lastError":{"field":"progress","reason":"REPLACEMENT_RECOVERY_UNKNOWN"}}
                })
            );
        }
    }

    #[test]
    fn transfers_pending_cleanup_and_errors_are_not_completions() {
        for (state, label, reason) in [
            (State::Transferred, "TRANSFERRED", None),
            (State::CleanupPending, "CLEANUP_PENDING", None),
            (State::Incomplete, "INCOMPLETE", Some("REPLACEMENT_INCOMPLETE")),
            (State::Unrecoverable, "UNRECOVERABLE", Some("REPLACEMENT_UNRECOVERABLE")),
        ] {
            let cluster = snapshot(vec![record(1, state, 0, 0)]);
            let out = replacement_recovery(&cluster, &Scope::default(), &[1], false);
            let mut expected = json!({"name":"replacementRecovery","generation":Uuid::from_u128(1).to_string(),
                "progress":{"state":label,"completed":"0","total":"1"}});
            if let Some(reason) = reason {
                expected["progress"]["lastError"] = json!({"field":"progress","reason":reason});
            }
            assert_eq!(out, expected);
        }
    }

    #[test]
    fn retained_generations_do_not_imply_order_or_a_single_current_generation() {
        let mut cluster = snapshot(vec![record(1, State::Completed, 0, 0), record(2, State::Completed, 0, 0)]);
        let project = |status: &ReplacementRecoveryClusterStatus| replacement_recovery(status, &Scope::default(), &[1], false);
        assert_eq!(
            project(&cluster),
            json!({"name":"replacementRecovery",
            "progress":{"state":"COMPLETED","completed":"2","total":"2"}})
        );
        cluster.records.push(record(3, State::Unrecoverable, 0, 0));
        cluster.records.push(record(4, State::Incomplete, 0, 0));
        let expected = json!({"name":"replacementRecovery","progress":{"state":"MIXED",
            "completed":"2","total":"4","lastError":{"field":"progress","reason":"REPLACEMENT_UNRECOVERABLE"}}});
        assert_eq!(project(&cluster), expected);
        cluster.records.reverse();
        assert_eq!(project(&cluster), expected);
    }

    #[test]
    fn ambiguous_or_invalid_proofs_cannot_be_silently_excluded_or_report_success() {
        let base = record(1, State::Completed, 0, 0);
        let assert_unknown = |r| {
            let cluster = snapshot(vec![record(2, State::Completed, 0, 0), r]);
            assert_eq!(replacement_recovery(&cluster, &Scope::default(), &[1], false), unknown());
        };
        for raw in [
            None,
            Some("pool_1_set_0"),
            Some("pool_0_set_1"),
            Some("pool_0_set_+0"),
            Some("node.private/data"),
        ] {
            assert_unknown(ReplacementRecoveryRecord {
                set_disk_id: raw.map(str::to_owned),
                ..base.clone()
            });
        }
        for bad in [None, Some(0), Some(u64::MAX)] {
            assert_unknown(ReplacementRecoveryRecord {
                verified_at: bad,
                ..base.clone()
            });
        }
        for id in [None, Some("node.private/data"), Some("00000000-0000-0000-0000-000000000000")] {
            assert_unknown(ReplacementRecoveryRecord {
                generation: id.map(str::to_owned),
                task_id: id.unwrap_or_default().to_owned(),
                ..base.clone()
            });
        }
        assert_unknown(ReplacementRecoveryRecord {
            generation: Some(Uuid::from_u128(3).to_string()),
            ..base
        });
        assert_unknown(record(1, State::Unknown, 0, 0));
    }

    proptest::proptest! {
        #[test]
        fn set_selector_requires_unsigned_decimal_digits(raw in ".{0,35}|[0-9]{1,30}") {
            let encoded = percent_encoding::utf8_percent_encode(&raw,percent_encoding::NON_ALPHANUMERIC);
            let input = format!("set={encoded}");
            let valid = raw.bytes().all(|c| c.is_ascii_digit()) && raw.parse::<usize>().is_ok();
            proptest::prop_assert_eq!(query(Some(&input)).is_ok(), valid);
        }
    }

    #[tokio::test]
    async fn rejects_invalid_filters_non_reads_and_payloads() {
        let path = "/rustfs/admin/v5/replacementRecovery";
        for invalid in [
            "pool=0",
            "pool=pools/0",
            "pool=0&pool=1",
            "set=-1",
            "set=%2B1",
            "set=",
            "set=0&set=0",
            "set=%ff",
            "forceStart=true",
            "view=detail",
            "view=DETAIL&view=BASIC",
        ] {
            let request = TestRequest::new(Method::GET, format!("{path}?{invalid}")).build();
            let result = GetReplacementRecoveryV5Handler.call(request, Params::new()).await;
            assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::InvalidArgument));
        }
        let request = TestRequest::new(Method::GET, path).body(b"{}".to_vec()).build();
        let result = GetReplacementRecoveryV5Handler.call(request, Params::new()).await;
        assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::InvalidArgument));
        let request = TestRequest::new(Method::POST, path).build();
        let result = GetReplacementRecoveryV5Handler.call(request, Params::new()).await;
        assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::MethodNotAllowed));
    }
}
