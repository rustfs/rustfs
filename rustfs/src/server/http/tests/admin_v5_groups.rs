// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::v5_json;
use super::*;
use serde_json::json;

const GROUPS: &str = "/rustfs/admin/v5/groups";
const TEAM: &str = "/rustfs/admin/v5/groups/team-alpha";
const READER: &str = "info-no-policy";
const LISTER: &str = "info-unrelated";

#[test]
#[serial_test::serial]
fn admin_v5_groups_separate_directory_and_membership_permissions() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-group-access", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, action) in [(LISTER, "admin:ListGroups"), (READER, "admin:GetGroup")] {
            let doc = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":action}]});
            let policy = Policy::parse_config(&serde_json::to_vec(&doc).unwrap()).unwrap();
            iam.set_policy(key, policy).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
        }
        iam.add_users_to_group("team-alpha", vec!["quota-allowed".into(), "info-allowed".into()])
            .await
            .unwrap();
        iam.policy_db_set("team-alpha", UserType::Reg, true, "writeonly,readonly")
            .await
            .unwrap();
        iam.set_group_status("team-alpha", false).await.unwrap();
        for group in ["team-beta", "team +%组"] {
            iam.add_users_to_group(group, Vec::new()).await.unwrap();
        }

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, "localhost:9001", key, secret, Signed::Header))
        };
        for path in [TEAM, "/rustfs/admin/v5/groups/absent"] {
            let denied = v5_json(get(LISTER, path, "").await, StatusCode::FORBIDDEN);
            assert!(!denied.to_string().contains("team-alpha"));
        }
        v5_json(get(READER, GROUPS, "").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, "/rustfs/admin/v5/groups/absent", "").await, StatusCode::NOT_FOUND);
        v5_json(get(READER, TEAM, "view=FULL").await, StatusCode::BAD_REQUEST);
        let detail = v5_json(get(READER, TEAM, "").await, StatusCode::OK);
        assert_eq!(
            detail,
            json!({
                "name":"groups/team-alpha","status":"DISABLED","memberCount":"2",
                "members":["users/info-allowed","users/quota-allowed"],"policies":["policies/readonly","policies/writeonly"]
            })
        );
        let special = v5_json(get(READER, "/rustfs/admin/v5/groups/team%20%2B%25%E7%BB%84", "").await, StatusCode::OK);
        assert_eq!(
            special,
            json!({
                "name":"groups/team +%组","status":"ENABLED","members":[],"memberCount":"0","policies":[]
            })
        );

        let filter = "filter=name%20%3A%20%22TEAM-%22";
        let first = v5_json(get(LISTER, GROUPS, &format!("{filter}&pageSize=1")).await, StatusCode::OK);
        assert_eq!(first["groups"], json!([{"name":"groups/team-alpha","status":"DISABLED"}]));
        let token = first["nextPageToken"].as_str().unwrap();
        let next = format!("{filter}&pageSize=5&pageToken={token}");
        let second = v5_json(get(LISTER, GROUPS, &next).await, StatusCode::OK);
        assert_eq!(second, json!({"groups":[{"name":"groups/team-beta","status":"ENABLED"}]}));
        v5_json(get(ROOT, GROUPS, &next).await, StatusCode::BAD_REQUEST);
        v5_json(get(LISTER, GROUPS, &format!("pageToken={token}")).await, StatusCode::BAD_REQUEST);
        for query in ["pageSize=-1", "view=FULL", "filter=invalid", "orderBy=status"] {
            v5_json(get(LISTER, GROUPS, query).await, StatusCode::BAD_REQUEST);
        }
        let deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"admin:ListGroups"},{"Effect":"Deny","Action":"admin:ListGroups"}
        ]}"#,
        )
        .unwrap();
        iam.set_policy(LISTER, deny).await.unwrap();
        v5_json(get(LISTER, GROUPS, &next).await, StatusCode::FORBIDDEN);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_groups_read_only_the_serving_iam_index() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-group-tenants", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let (_other, _store, ambient) = isolated_admin_peer().await;
        let context = ambient.installed_app_context().unwrap();
        context
            .iam()
            .handle()
            .add_users_to_group("other-tenant", vec!["info-denied".into()])
            .await
            .unwrap();
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.add_users_to_group("team-alpha", vec!["info-allowed".into()])
            .await
            .unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        crate::runtime_sources::with_test_global_app_context(context, async {
            let get = |path| answer(edge.clone(), signed(path, "", "localhost:9001", ROOT, ROOT_SECRET, Signed::Header));
            let list = v5_json(get(GROUPS).await, StatusCode::OK);
            assert_eq!(list, json!({"groups":[{"name":"groups/team-alpha","status":"ENABLED"}]}));
            v5_json(get("/rustfs/admin/v5/groups/other-tenant").await, StatusCode::NOT_FOUND);
            let group = v5_json(get(TEAM).await, StatusCode::OK);
            assert_eq!(group["members"], json!(["users/info-allowed"]));
        })
        .await;
    });
}
