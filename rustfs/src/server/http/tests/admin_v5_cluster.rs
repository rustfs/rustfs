// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::v5_json;
use super::*;

const AUTHORITY: &str = "localhost:9001";
const CLUSTER: &str = "/rustfs/admin/v5/cluster";
const STORAGE: &str = "/rustfs/admin/v5/storage";
const SNAPSHOT: &str = "/rustfs/admin/v5/clusterSnapshot";
const ALL: &str = "sections=storage&sections=system&sections=usage";

#[test]
#[serial_test::serial]
fn admin_v5_cluster_snapshot_enforces_each_requested_section() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-cluster", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).expect("management stack");
        let get = |key, path, query| answer(edge.clone(), signed(path, query, AUTHORITY, key, USER_SECRET, Signed::Header));

        let cluster = v5_json(get("info-allowed", CLUSTER, "").await, StatusCode::OK);
        assert_eq!(cluster["name"], "cluster");
        assert_eq!(cluster["deploymentId"], env.ecstore.id.to_string());
        assert_eq!(cluster["nodes"].as_array().unwrap().len(), 1);
        assert!(cluster["nodes"][0]["name"].as_str().unwrap().starts_with("nodes/"));
        assert!(cluster["etag"].as_str().unwrap().starts_with('"'));
        let default = v5_json(get("info-allowed", SNAPSHOT, "").await, StatusCode::OK);
        assert_eq!(default["system"], cluster);
        assert_eq!(default["inventory"][0]["node"], cluster["nodes"][0]["name"]);
        assert_eq!(default["systemStatus"]["state"], "AVAILABLE");
        assert_eq!(default["systemStatus"]["etag"], cluster["etag"]);
        assert!(default.get("usageStatus").is_none() && default.get("storageStatus").is_none());
        assert!(!default.to_string().contains("totalBytes"));
        assert!(!default.to_string().contains("drive_path"));

        let storage = v5_json(get("storage-allowed", STORAGE, "").await, StatusCode::OK);
        assert_eq!(storage["name"], "storage");
        let count: u64 = ["onlineDisks", "offlineDisks", "unknownDisks"]
            .iter()
            .map(|key| storage[*key].as_u64().unwrap())
            .sum();
        assert_eq!(count, 1);
        for (key, path, query, status) in [
            ("info-allowed", STORAGE, "", StatusCode::FORBIDDEN),
            ("storage-allowed", CLUSTER, "", StatusCode::FORBIDDEN),
            ("storage-allowed", SNAPSHOT, "", StatusCode::FORBIDDEN),
            ("info-denied", CLUSTER, "", StatusCode::FORBIDDEN),
            ("storage-denied", STORAGE, "", StatusCode::FORBIDDEN),
            ("info-allowed", CLUSTER, "include=inventory", StatusCode::BAD_REQUEST),
            ("storage-allowed", STORAGE, "debug=1", StatusCode::BAD_REQUEST),
            ("info-allowed", SNAPSHOT, "sections=invalid", StatusCode::BAD_REQUEST),
            ("info-allowed", SNAPSHOT, "view=BASIC", StatusCode::BAD_REQUEST),
        ] {
            v5_json(get(key, path, query).await, status);
        }

        let limited = v5_json(get("storage-allowed", SNAPSHOT, ALL).await, StatusCode::OK);
        assert_eq!(limited["partial"], true);
        assert_eq!(limited["storageStatus"]["state"], "AVAILABLE");
        assert_eq!(limited["systemStatus"]["state"], "PERMISSION_DENIED");
        assert_eq!(limited["usageStatus"]["state"], "PERMISSION_DENIED");
        assert_eq!(limited["storage"]["onlineDisks"], storage["onlineDisks"]);
        for key in ["system", "inventory", "unreachable", "discovery", "usage"] {
            assert!(limited.get(key).is_none(), "unexpected {key}");
        }
        let body = limited.to_string();
        assert!(!body.contains(&env.ecstore.id.to_string()) && !body.contains("nodes/") && !body.contains(USER_SECRET));
        let system = v5_json(get("info-allowed", SNAPSHOT, ALL).await, StatusCode::OK);
        assert_eq!(system["system"], cluster);
        assert_eq!(system["storageStatus"]["state"], "PERMISSION_DENIED");
        assert_eq!(system["usageStatus"]["state"], "PERMISSION_DENIED");
        assert!(system.get("storage").is_none() && system.get("usage").is_none());
        assert!(!system.to_string().contains("usedBytes"));
        v5_json(get("info-no-policy", SNAPSHOT, ALL).await, StatusCode::FORBIDDEN);

        config.admin_v5_disabled_methods = vec!["GetCluster".into(), "GetDataUsage".into()];
        let restricted = assemble_s3_stack(&config, None, assembly(slot)).expect("restricted management stack");
        let request =
            |key, query| answer(restricted.clone(), signed(SNAPSHOT, query, AUTHORITY, key, USER_SECRET, Signed::Header));
        v5_json(request("info-allowed", "").await, StatusCode::NOT_FOUND);
        v5_json(request("info-allowed", ALL).await, StatusCode::FORBIDDEN);
        let selected = v5_json(request("storage-allowed", ALL).await, StatusCode::OK);
        assert_eq!(selected["storageStatus"]["state"], "AVAILABLE");
        assert_eq!(selected["systemStatus"]["state"], "UNSUPPORTED");
        assert_eq!(selected["usageStatus"]["state"], "UNSUPPORTED");
        assert!(selected.get("inventory").is_none() && selected.get("system").is_none() && selected.get("usage").is_none());
    });
}

#[test]
#[serial_test::serial]
fn ghsa_cq6h_v5_cache_flush_and_unlock_recheck_the_original_object_on_replay() {
    use super::admin_v5::signed_json;
    use serde_json::{Value, json};

    crate::app::gating_test_env::run_large_stack_test("admin-v5-scoped-controls", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let user = "info-no-policy";
        let actions = json!(["admin:ConfigUpdate", "admin:ForceUnlock"]);
        let resource = "arn:aws:s3:::photos/shared/*";
        let grant = json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":actions,"Resource":resource}
        ]});
        iam.set_policy(user, Policy::parse_config(&serde_json::to_vec(&grant).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let post = |path: &str, body: &Value| answer(edge.clone(), signed_json(path, user, &serde_json::to_vec(body).unwrap()));
        let flush = "/rustfs/admin/v5/objectDataCache:flush";
        for scope in ["ALL", "buckets/photos", "buckets/photos/objects/private%2Fitem"] {
            v5_json(post(flush, &json!({"scope":scope})).await, StatusCode::FORBIDDEN);
        }
        let request = json!({"scope":"buckets/photos/objects/shared%2Fitem", "requestId":uuid::Uuid::new_v4()});
        let operation = v5_json(post(flush, &request).await, StatusCode::OK);
        let get_operation = || {
            let path = format!("/rustfs/admin/v5/{}", operation["name"].as_str().unwrap());
            answer(edge.clone(), signed(&path, "", AUTHORITY, user, USER_SECRET, Signed::Header))
        };
        assert_eq!(v5_json(get_operation().await, StatusCode::OK), operation);

        let context = env.ecstore.weak_instance_ctx().upgrade().unwrap();
        let locks = context.lock_manager().as_fast_lock_manager().expect("local lock manager");
        let _guard = locks
            .acquire_write_lock(rustfs_lock::ObjectKey::new("photos", "shared/item"), "test-writer")
            .await
            .unwrap();
        let list = || {
            answer(
                edge.clone(),
                signed("/rustfs/admin/v5/locks", "", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header),
            )
        };
        let top = |key, secret, query| {
            answer(
                edge.clone(),
                signed("/rustfs/admin/v5/topLocks", query, AUTHORITY, key, secret, Signed::Header),
            )
        };
        v5_json(top(user, USER_SECRET, "count=1").await, StatusCode::FORBIDDEN);
        let observed = v5_json(top(ROOT, ROOT_SECRET, "count=100").await, StatusCode::OK);
        let cohort = observed["locks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["resource"] == "photos/shared/item")
            .unwrap();
        assert_eq!(cohort["holder_count"], 1);
        assert!(cohort.get("generation").is_none() && cohort.get("etag").is_none());

        let inventory = v5_json(list().await, StatusCode::OK);
        let row = inventory["locks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["target"] == "photos/shared/item")
            .unwrap();
        let path = format!("/rustfs/admin/v5/{}:forceUnlock", row["name"].as_str().unwrap());
        let unlock = json!({"etag":row["etag"], "reason":"repair", "requestId":uuid::Uuid::new_v4()});
        let released = v5_json(post(&path, &unlock).await, StatusCode::OK);
        assert_eq!(released, json!({"accepted":true,"state":"RELEASED"}));
        assert_eq!(v5_json(post(&path, &unlock).await, StatusCode::OK), released);

        let deny = json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":actions,"Resource":"*"},
            {"Effect":"Deny","Action":actions,"Resource":resource}
        ]});
        iam.set_policy(user, Policy::parse_config(&serde_json::to_vec(&deny).unwrap()).unwrap())
            .await
            .unwrap();
        v5_json(post(flush, &request).await, StatusCode::FORBIDDEN);
        v5_json(get_operation().await, StatusCode::FORBIDDEN);
        v5_json(post(&path, &unlock).await, StatusCode::FORBIDDEN);

        // A new holder at the same target must survive a denied request.
        let _next = locks
            .acquire_write_lock(rustfs_lock::ObjectKey::new("photos", "shared/item"), "test-writer")
            .await
            .unwrap();
        let current = v5_json(list().await, StatusCode::OK);
        let held = current["locks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|lock| lock["name"] == row["name"])
            .unwrap();
        assert_ne!(held["etag"], row["etag"]);
        let denied = json!({"etag":held["etag"], "reason":"repair", "requestId":uuid::Uuid::new_v4()});
        v5_json(post(&path, &denied).await, StatusCode::FORBIDDEN);
        let after = v5_json(list().await, StatusCode::OK);
        assert!(after["locks"].as_array().unwrap().contains(held));
    });
}
