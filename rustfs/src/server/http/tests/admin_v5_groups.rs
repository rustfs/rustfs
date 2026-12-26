// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::v5_json;
use super::*;
use serde_json::json;

const GROUPS: &str = "/rustfs/admin/v5/groups";
const TEAM: &str = "/rustfs/admin/v5/groups/team-alpha";
const READER: &str = "info-no-policy";
const LISTER: &str = "info-unrelated";

fn create_group(key: &str, query: &str, body: &'static [u8]) -> HttpRequest<http_body_util::Full<Bytes>> {
    let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
    let mut request = crate::server::gateway_handlers::test_support::signed_body_request(
        Method::POST,
        GROUPS,
        query,
        key,
        secret,
        Bytes::from_static(body),
    );
    request
        .headers_mut()
        .insert(http::header::CONTENT_TYPE, "application/json".parse().unwrap());
    request
}

#[test]
#[serial_test::serial]
fn admin_v5_create_group_never_upserts_and_checks_write_permission_before_existence() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-create-group", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let doc = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:AddUserToGroup"}]});
        iam.set_policy(LISTER, Policy::parse_config(&serde_json::to_vec(&doc).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(LISTER, UserType::Reg, false, LISTER).await.unwrap();
        let config = config::Config::new("127.0.0.1:9001", Vec::new());
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let post = |key, query, body| answer(edge.clone(), create_group(key, query, body));
        let team = "groupId=team-alpha";
        v5_json(post(READER, team, b"{}").await, StatusCode::FORBIDDEN);
        for body in [
            br#"{"members":["users/valid","not-a-resource"]}"#.as_slice(),
            b"[]",
            br#"{"name":"second"}"#,
        ] {
            v5_json(post(LISTER, team, body).await, StatusCode::BAD_REQUEST);
        }
        v5_json(post(LISTER, "groupId=team-alpha&requestId=invalid", b"{}").await, StatusCode::BAD_REQUEST);
        v5_json(
            post(LISTER, team, br#"{"members":["users/info-allowed","users/absent"]}"#).await,
            StatusCode::NOT_FOUND,
        );
        assert!(iam.get_group_description("team-alpha").await.is_err());
        let created = v5_json(
            post(LISTER, team, br#"{"members":["users/info-allowed","users/info-allowed"]}"#).await,
            StatusCode::OK,
        );
        assert_eq!(created, json!({"name":"groups/team-alpha","status":"ENABLED"}));
        v5_json(
            answer(edge.clone(), signed(TEAM, "", "localhost:9001", LISTER, USER_SECRET, Signed::Header)).await,
            StatusCode::FORBIDDEN,
        );
        iam.set_group_status("team-alpha", false).await.unwrap();
        v5_json(post(READER, team, b"{}").await, StatusCode::FORBIDDEN);
        let conflict = v5_json(post(LISTER, team, br#"{"members":["users/quota-allowed"]}"#).await, StatusCode::CONFLICT);
        assert_eq!(conflict["error"]["status"], "ALREADY_EXISTS");
        assert_eq!(conflict["error"]["details"][0]["reason"], "GROUP_ALREADY_EXISTS");
        let prior = iam.get_group_description("team-alpha").await.unwrap();
        assert_eq!(prior.members, ["info-allowed"]);
        assert_eq!(prior.status, "disabled");
        v5_json(post(LISTER, "groupId=empty", b"{}").await, StatusCode::OK);
        assert!(iam.get_group_description("empty").await.unwrap().members.is_empty());
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_create_group_requires_a_confirmed_standalone_site() {
    use crate::storage_api::site_replication::save_config;
    use rustfs_madmin::PeerInfo;
    use rustfs_site_replication::{SITE_REPLICATION_STATE_PATH, SiteReplicationState};

    crate::app::gating_test_env::run_large_stack_test("admin-v5-group-topology", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let config = config::Config::new("127.0.0.1:9001", Vec::new());
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let mut state = SiteReplicationState::default();
        for id in ["west", "east"] {
            state.peers.insert(
                id.to_owned(),
                PeerInfo {
                    endpoint: format!("https://{id}.example.test"),
                    deployment_id: id.to_owned(),
                    ..Default::default()
                },
            );
        }
        let inactive = serde_json::to_vec(&SiteReplicationState::default()).unwrap();
        for (bytes, offered) in [
            (serde_json::to_vec(&state).unwrap(), false),
            (b"{".to_vec(), false),
            (Vec::new(), false),
            (inactive, true),
        ] {
            save_config(env.ecstore.clone(), SITE_REPLICATION_STATE_PATH, bytes)
                .await
                .unwrap();
            let discovery = signed(
                "/rustfs/admin/v5/apiCapabilities",
                "",
                "localhost:9001",
                ROOT,
                ROOT_SECRET,
                Signed::Header,
            );
            let caps = v5_json(answer(edge.clone(), discovery).await, StatusCode::OK);
            let methods = caps["methods"].as_array().unwrap();
            assert!(methods.iter().any(|method| method == "ListGroups"));
            assert_eq!(methods.iter().any(|method| method == "CreateGroup"), offered);
            let result = answer(edge.clone(), create_group(ROOT, "groupId=local", b"{}")).await;
            v5_json(
                result,
                if offered {
                    StatusCode::OK
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                },
            );
            assert_eq!(iam.get_group_description("local").await.is_ok(), offered);
        }
    });
}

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
