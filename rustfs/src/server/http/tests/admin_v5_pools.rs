// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::v5_json;
use super::*;
use serde_json::json;

const POOLS: &str = "/rustfs/admin/v5/pools";
const MAINTENANCE: &str = "/rustfs/admin/v5/poolMaintenance";
const REBALANCE: &str = "/rustfs/admin/v5/rebalance";
const RECORDS: &str = "/rustfs/admin/v5/decommissions";
const ADMIN: &str = "localhost:9001";

#[test]
#[serial_test::serial]
fn admin_v5_pools_authenticate_topology_and_rebalance_independently() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-pools", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let decommission = json!({"Effect":"Allow","Action":"admin:Decommission"});
        let rebalance = json!({"Effect":"Allow","Action":"admin:Rebalance"});
        let deny = json!({"Effect":"Deny","Action":"admin:Rebalance"});
        for (key, statements) in [
            ("info-unrelated", json!([decommission])),
            ("storage-allowed", json!([rebalance])),
            ("storage-denied", json!([decommission, rebalance, deny])),
        ] {
            let doc = json!({"Version":"2012-10-17","Statement":statements});
            iam.set_policy(key, Policy::parse_config(&serde_json::to_vec(&doc).unwrap()).unwrap())
                .await
                .unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, ADMIN, key, secret, Signed::Header))
        };
        let basic = v5_json(get(ROOT, POOLS, "").await, StatusCode::OK);
        assert_eq!(basic.as_object().unwrap().len(), 1);
        assert_eq!(basic["pools"].as_array().unwrap().len(), 1);
        let pool = &basic["pools"][0];
        let id = pool["name"].as_str().unwrap().strip_prefix("pools/").unwrap();
        assert_eq!(id.len(), 64);
        assert!(pool.get("cmdline").is_none() && pool.get("decommission").is_none() && pool.get("rebalanceProgress").is_none());
        let path = format!("{POOLS}/{id}");
        for target in [POOLS, MAINTENANCE, REBALANCE, RECORDS, path.as_str()] {
            let bad = signed(target, "", ADMIN, ROOT, "wrong-secret", Signed::Header);
            v5_json(answer(edge.clone(), bad).await, StatusCode::UNAUTHORIZED);
            v5_json(get("info-no-policy", target, "").await, StatusCode::FORBIDDEN);
            v5_json(get(ROOT, target, "unexpected=true").await, StatusCode::BAD_REQUEST);
        }
        for key in ["info-allowed", "info-unrelated", "storage-denied"] {
            assert_eq!(v5_json(get(key, POOLS, "view=BASIC").await, StatusCode::OK), basic);
            assert_eq!(&v5_json(get(key, &path, "").await, StatusCode::OK), pool);
            let value = v5_json(get(key, POOLS, "view=OPERATIONS").await, StatusCode::OK);
            assert!(value["snapshotEtag"].is_string());
            assert_eq!(value["pools"][0]["name"], pool["name"]);
            assert_eq!(value["pools"][0]["etag"], pool["etag"]);
            assert_eq!(value["maintenanceStatus"]["state"], "AVAILABLE");
            assert_eq!(value["maintenance"], v5_json(get(key, MAINTENANCE, "").await, StatusCode::OK));
            assert_eq!(value["rebalanceStatus"], json!({"state":"PERMISSION_DENIED"}));
            assert!(value.get("rebalance").is_none() && value["pools"][0].get("rebalanceProgress").is_none());
            v5_json(get(key, REBALANCE, "").await, StatusCode::FORBIDDEN);
        }
        for target in [POOLS, MAINTENANCE, RECORDS, path.as_str()] {
            v5_json(get("storage-allowed", target, "").await, StatusCode::FORBIDDEN);
        }
        let run = v5_json(get("storage-allowed", REBALANCE, "").await, StatusCode::OK);
        assert_eq!(
            run,
            json!({"name":"rebalance","pools":[],"state":"NOT_STARTED","pendingTerminalReload":false})
        );
        let full = v5_json(get(ROOT, POOLS, "view=OPERATIONS").await, StatusCode::OK);
        assert_eq!(full["rebalanceStatus"]["state"], "AVAILABLE");
        assert_eq!(full["rebalance"], json!({"state":"NOT_STARTED","pendingTerminalReload":false}));
        assert_eq!(full["maintenance"]["active"], false);
        assert_eq!(full["maintenance"]["pools"], json!([]));
        v5_json(get(ROOT, &format!("{POOLS}/0"), "").await, StatusCode::BAD_REQUEST);
        v5_json(get(ROOT, &format!("{POOLS}/{}", "0".repeat(64)), "").await, StatusCode::NOT_FOUND);
        for invalid in ["pageSize=-1", "pageToken=bad", "view=operations", "filter=state%3DIDLE"] {
            v5_json(get(ROOT, POOLS, invalid).await, StatusCode::BAD_REQUEST);
        }
        for invalid in ["pool=0", "pool=pools%2F1", "view=OPERATIONS"] {
            v5_json(get(ROOT, RECORDS, invalid).await, StatusCode::BAD_REQUEST);
        }
        for (path, query, duplicate) in [
            (POOLS, "view=BASIC", "view=OPERATIONS"),
            (RECORDS, "pageSize=1", "pageSize=2"),
        ] {
            let mut request = signed(path, query, ADMIN, ROOT, ROOT_SECRET, Signed::Header);
            *request.uri_mut() = format!("{path}?{query}&{duplicate}").parse().unwrap();
            v5_json(answer(edge.clone(), request).await, StatusCode::BAD_REQUEST);
        }
        config.admin_v5_disabled_methods = vec!["GetRebalance".into(), "GetPoolMaintenance".into(), "ListDecommissions".into()];
        let reduced = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let read =
            |path: &str, query: &str| answer(reduced.clone(), signed(path, query, ADMIN, ROOT, ROOT_SECRET, Signed::Header));
        let out = v5_json(read(POOLS, "view=OPERATIONS").await, StatusCode::OK);
        for (key, target) in [
            ("rebalance", REBALANCE),
            ("maintenance", MAINTENANCE),
            ("decommission", RECORDS),
        ] {
            assert_eq!(out[format!("{key}Status")], json!({"state":"UNSUPPORTED"}));
            assert!(out.get(key).is_none());
            let response = read(target, "").await;
            if target == RECORDS {
                // The write route still owns the collection when only its GET is disabled.
                assert_eq!(response.1[http::header::ALLOW], "POST");
                v5_json(response, StatusCode::METHOD_NOT_ALLOWED);
            } else {
                v5_json(response, StatusCode::NOT_FOUND);
            }
        }
        assert_eq!(out["pools"], basic["pools"]);
        config.admin_v5_disabled_methods.push("CreateDecommission".into());
        let removed = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let request = signed(RECORDS, "", ADMIN, ROOT, ROOT_SECRET, Signed::Header);
        v5_json(answer(removed, request).await, StatusCode::NOT_FOUND);
    });
}
