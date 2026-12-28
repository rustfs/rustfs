// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use crate::pool_reload::PoolMaintenanceState;
use http::Method;
use proptest::prelude::*;
use serde_json::json;
use uuid::Uuid;

fn names() -> Vec<String> {
    vec![format!("pools/{:064x}", 1), format!("pools/{:064x}", 2)]
}

fn enter(input: Value) -> Change {
    Change::Enter(serde_json::from_value(input).unwrap())
}

#[test]
fn pool_enter_requires_complete_stable_names_and_binds_mode_reason_and_caller() {
    let pools = names();
    let current = maintenance_view(Uuid::new_v4(), &pools, None);
    assert!(current.get("maintenanceId").is_none());
    let mut payload = json!({"pools":pools,"etag":current["etag"],"reason":"new drives","requestId":Uuid::new_v4()});
    let mut candidate = enter(payload.clone());
    let expected = candidate.key([1; 32]).unwrap().unwrap();
    candidate.verify(&current, &pools).unwrap();
    assert!(candidate.verify(&current, &pools[..1]).is_err());
    payload["mode"] = json!("EXPAND");
    payload["pools"].as_array_mut().unwrap().reverse();
    let mut reordered = enter(payload.clone());
    assert_eq!(reordered.key([1; 32]).unwrap().unwrap().digest, expected.digest);
    reordered.verify(&current, &pools).unwrap();
    payload["mode"] = json!("DECOMMISSION");
    assert_ne!(enter(payload.clone()).key([1; 32]).unwrap().unwrap().digest, expected.digest);
    payload["mode"] = json!("EXPAND");
    payload["reason"] = json!("new operation");
    assert_ne!(enter(payload.clone()).key([1; 32]).unwrap().unwrap().digest, expected.digest);
    for mode in [json!("expand"), json!(""), json!("UNKNOWN"), Value::Null] {
        payload["mode"] = mode;
        assert!(serde_json::from_value::<Enter>(payload.clone()).is_err());
    }
    payload["mode"] = json!("EXPAND");
    for invalid in [json!([]), json!(["0"]), json!(["pools/0"]), json!([pools[0], pools[0]])] {
        payload["pools"] = invalid;
        assert!(enter(payload.clone()).key([1; 32]).is_err());
    }
    payload["pools"] = json!([pools[0]]);
    let mut subset = enter(payload.clone());
    subset.key([1; 32]).unwrap();
    assert!(subset.verify(&current, &pools).is_err());
    payload["pools"] = json!(pools);
    payload["reason"] = json!("  ");
    assert!(enter(payload.clone()).key([1; 32]).is_err());
    payload["reason"] = json!("maintenance");
    payload["requestId"] = Value::Null;
    assert!(serde_json::from_value::<Enter>(payload).is_err());
}

#[test]
fn pool_exit_cannot_apply_force_abandon_pending_or_target_another_window() {
    let deployment = Uuid::new_v4();
    let record = (
        PoolMaintenanceState {
            epoch: 4,
            window_id: Some(Uuid::new_v4()),
            active: true,
            mode: Some(TopologyReloadMode::Expand),
            entered_at: Some("2026-01-02T03:04:05Z".into()),
            ..Default::default()
        },
        Uuid::new_v4(),
    );
    let current = maintenance_view(deployment, &names(), Some(&record));
    let input = json!({"maintenanceId":current["maintenanceId"],"etag":current["etag"]});
    let mut change = Change::Exit(serde_json::from_value(input.clone()).unwrap());
    assert!(change.key([1; 32]).unwrap().is_none());
    change.verify(&current, &names()).unwrap();
    for field in ["apply", "force", "pools", "volumes", "configFilePath"] {
        let mut body = input.clone();
        body[field] = json!(true);
        assert!(serde_json::from_value::<Exit>(body).is_err());
    }
    for (field, value) in [
        ("maintenanceId", json!("other")),
        ("etag", json!("old")),
        ("active", json!(false)),
        ("pendingCommit", json!(true)),
    ] {
        let mut stale = current.clone();
        stale[field] = value;
        assert!(change.verify(&stale, &names()).is_err());
    }
    let refreshed = maintenance_view(deployment, &names(), Some(&(record.0, Uuid::new_v4())));
    assert_eq!(refreshed["maintenanceId"], current["maintenanceId"]);
    assert_ne!(refreshed["etag"], current["etag"]);
    assert!(change.verify(&refreshed, &names()).is_err());
}

#[tokio::test]
async fn pool_actions_require_authenticated_admin_context_before_reading_config() {
    let operations: [&dyn Operation; 5] = [
        &CheckPoolConfigV5Handler,
        &PreflightPoolReloadV5Handler,
        &ReloadPoolsV5Handler,
        &EnterPoolMaintenanceV5Handler,
        &ExitPoolMaintenanceV5Handler,
    ];
    for handler in operations {
        let req = TestRequest::new(Method::POST, "/rustfs/admin/v5/pools:checkConfig").build();
        let Err(error) = handler.call(req, Params::new()).await else {
            panic!("unauthenticated pool operation succeeded")
        };
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);
    }
}

proptest! {
    #[test]
    fn pool_maintenance_ids_cannot_be_row_numbers_or_paths(raw in ".{0,120}"){
        let payload=json!({"maintenanceId":raw,"etag":format!("\"{:064x}\"",9)});
        let mut change=Change::Exit(serde_json::from_value(payload).unwrap());
        prop_assert_eq!(change.key([1;32]).is_ok(),pool_id(&raw));
    }
}
