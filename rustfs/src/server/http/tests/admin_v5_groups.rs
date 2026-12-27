// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::{v5_json, v5_revision};
use super::*;
use serde_json::{Value, json};

const GROUPS: &str = "/rustfs/admin/v5/groups";
const TEAM: &str = "/rustfs/admin/v5/groups/team-alpha";
const READER: &str = "info-no-policy";
const LISTER: &str = "info-unrelated";
const GROUP_WRITES: [&str; 6] = [
    "CreateGroup",
    "BatchModifyGroupMembers",
    "AddGroupMembers",
    "RemoveGroupMembers",
    "EnableGroup",
    "DisableGroup",
];

fn create_group(key: &str, query: &str, body: &'static [u8]) -> HttpRequest<http_body_util::Full<Bytes>> {
    group_write(key, GROUPS, query, Bytes::from_static(body))
}

fn group_write(key: &str, path: &str, query: &str, body: Bytes) -> HttpRequest<http_body_util::Full<Bytes>> {
    let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
    let mut request =
        crate::server::gateway_handlers::test_support::signed_body_request(Method::POST, path, query, key, secret, body);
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
        iam.create_group("visible", vec![]).await.unwrap();
        let grants = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":[
            "admin:ListGroups","admin:RemoveUserFromGroup","admin:AttachUserOrGroupPolicy","admin:ListUserPolicies","admin:DeletePolicy"
        ]}]});
        iam.set_policy(LISTER, Policy::parse_config(&serde_json::to_vec(&grants).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(LISTER, UserType::Reg, false, LISTER).await.unwrap();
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
            for name in GROUP_WRITES {
                assert_eq!(methods.iter().any(|method| method == name), offered, "{name}");
            }
            let list = |path| answer(edge.clone(), signed(path, "", "localhost:9001", LISTER, USER_SECRET, Signed::Header));
            let groups = v5_json(list(GROUPS).await, StatusCode::OK);
            let visible = &groups["groups"][0];
            assert_eq!(visible["name"], "groups/visible");
            assert_eq!(visible["etag"].is_string(), offered);
            assert_eq!(visible["bindingEtag"].is_string(), offered);
            assert!(visible.get("memberCount").is_none());
            let policies = v5_json(list("/rustfs/admin/v5/policies").await, StatusCode::OK);
            let policy = policies["policies"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["name"] == format!("policies/{LISTER}"))
                .unwrap();
            assert_eq!(policy["etag"].is_string(), offered);
            assert!(policy.get("document").is_none());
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
fn admin_v5_group_writes_are_conditional_and_action_specific() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-group-writes", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, actions) in [
            (LISTER, ["admin:AddUserToGroup", "admin:DisableGroup"]),
            (READER, ["admin:RemoveUserFromGroup", "admin:EnableGroup"]),
        ] {
            let doc = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":actions}]});
            iam.set_policy(key, Policy::parse_config(&serde_json::to_vec(&doc).unwrap()).unwrap())
                .await
                .unwrap();
            iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
        }
        iam.add_users_to_group("team-alpha", Vec::new()).await.unwrap();
        let config = config::Config::new("127.0.0.1:9001", Vec::new());
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = || answer(edge.clone(), signed(TEAM, "", "localhost:9001", ROOT, ROOT_SECRET, Signed::Header));
        let edit = |key: &str, verb: &str, body: Value| {
            answer(
                edge.clone(),
                group_write(key, &format!("{TEAM}:{verb}"), "", Bytes::from(body.to_string())),
            )
        };
        let initial = v5_json(get().await, StatusCode::OK);
        let revision = json!({"etag":initial["etag"]});
        let oversized = format!("/rustfs/admin/v5/groups/{}", "a".repeat(256));
        let lookup = signed(&oversized, "", "localhost:9001", ROOT, ROOT_SECRET, Signed::Header);
        v5_json(answer(edge.clone(), lookup).await, StatusCode::BAD_REQUEST);
        for verb in ["addMembers", "removeMembers", "enable", "disable"] {
            let req = group_write(ROOT, &format!("{oversized}:{verb}"), "", Bytes::from(revision.to_string()));
            v5_json(answer(edge.clone(), req).await, StatusCode::BAD_REQUEST);
        }
        for (actor, action) in [
            (READER, "disable"),
            (LISTER, "enable"),
            (READER, "addMembers"),
            (LISTER, "removeMembers"),
        ] {
            v5_json(edit(actor, action, json!({})).await, StatusCode::FORBIDDEN);
        }
        for body in [json!({}), json!({"etag":"bad"}), json!({"etag":initial["etag"],"members":[]})] {
            v5_json(edit(LISTER, "disable", body).await, StatusCode::BAD_REQUEST);
        }
        assert_eq!(v5_json(get().await, StatusCode::OK), initial);
        let result = v5_json(edit(LISTER, "disable", revision.clone()).await, StatusCode::OK);
        assert_eq!(result, json!({"name":"groups/team-alpha","status":"DISABLED"}));
        let conflict = v5_json(edit(READER, "enable", revision).await, StatusCode::CONFLICT);
        assert_eq!(conflict["error"]["status"], "ABORTED");
        assert_eq!(conflict["error"]["details"][0]["reason"], "ETAG_MISMATCH");
        let disabled = v5_json(get().await, StatusCode::OK);
        assert_ne!(disabled["etag"], initial["etag"]);
        for (members, status) in [
            (json!([]), StatusCode::BAD_REQUEST),
            (json!(["users/info-allowed", "other"]), StatusCode::BAD_REQUEST),
            (json!(["users/info-allowed", "users/missing"]), StatusCode::NOT_FOUND),
        ] {
            v5_json(
                edit(LISTER, "addMembers", json!({"etag":disabled["etag"],"members":members})).await,
                status,
            );
        }
        assert_eq!(v5_json(get().await, StatusCode::OK), disabled);
        let add = json!({"etag":disabled["etag"],"members":["users/info-allowed","users/info-allowed"]});
        let result = v5_json(edit(LISTER, "addMembers", add).await, StatusCode::OK);
        assert_eq!(result, json!({"name":"groups/team-alpha","status":"DISABLED"}));
        let added = v5_json(get().await, StatusCode::OK);
        assert_eq!(added["members"], json!(["users/info-allowed"]));
        let remove = json!({"etag":added["etag"],"members":["users/info-allowed"]});
        v5_json(edit(READER, "removeMembers", remove).await, StatusCode::OK);
        let empty = v5_json(get().await, StatusCode::OK);
        assert_eq!(empty["members"], json!([]));
        assert_eq!(empty["status"], "DISABLED");
        v5_json(edit(READER, "enable", json!({"etag":empty["etag"]})).await, StatusCode::OK);
        let enabled = v5_json(get().await, StatusCode::OK);
        assert_eq!(enabled["status"], "ENABLED");
        // A legacy writer can restore the exact status without restoring the previous generation.
        iam.set_group_status("team-alpha", false).await.unwrap();
        iam.set_group_status("team-alpha", true).await.unwrap();
        v5_json(edit(LISTER, "disable", json!({"etag":enabled["etag"]})).await, StatusCode::CONFLICT);
        assert_eq!(v5_json(get().await, StatusCode::OK)["status"], "ENABLED");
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
        let mut detail = v5_json(get(READER, TEAM, "").await, StatusCode::OK);
        let tag = detail.as_object_mut().unwrap().remove("etag").unwrap();
        let binding = detail.as_object_mut().unwrap().remove("bindingEtag").unwrap();
        assert_ne!(v5_revision(&tag), v5_revision(&binding));
        assert_eq!(
            detail,
            json!({
                "name":"groups/team-alpha","status":"DISABLED","memberCount":"2",
                "members":["users/info-allowed","users/quota-allowed"],"policies":["policies/readonly","policies/writeonly"]
            })
        );
        let mut special = v5_json(get(READER, "/rustfs/admin/v5/groups/team%20%2B%25%E7%BB%84", "").await, StatusCode::OK);
        let other = special.as_object_mut().unwrap().remove("etag").unwrap();
        let other_binding = special.as_object_mut().unwrap().remove("bindingEtag").unwrap();
        assert_ne!(binding, v5_revision(&other_binding));
        assert_ne!(tag, v5_revision(&other));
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
            v5_json(get("/rustfs/admin/v5/groups/other-tenant").await, StatusCode::NOT_FOUND);
            let group = v5_json(get(TEAM).await, StatusCode::OK);
            assert_eq!(group["members"], json!(["users/info-allowed"]));
            assert_eq!(
                list,
                json!({"groups":[{
                    "name":"groups/team-alpha","status":"ENABLED","memberCount":"1",
                    "etag":v5_revision(&group["etag"]),"bindingEtag":v5_revision(&group["bindingEtag"])
                }]})
            );
        })
        .await;
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_group_batch_replays_the_receipt_and_checks_both_directions() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-group-batch", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let policy = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:AddUserToGroup"}]});
        iam.set_policy(LISTER, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(LISTER, UserType::Reg, false, LISTER).await.unwrap();
        iam.add_users_to_group("team-alpha", vec!["info-allowed".to_owned()])
            .await
            .unwrap();
        iam.set_group_status("team-alpha", false).await.unwrap();
        iam.add_users_to_group("team-beta", Vec::new()).await.unwrap();
        let config = config::Config::new("127.0.0.1:9001", Vec::new());
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let read = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, "localhost:9001", key, secret, Signed::Header))
        };
        let submit = |key: &str, body: &Value| {
            answer(
                edge.clone(),
                group_write(key, "/rustfs/admin/v5/groups:batchModifyMembers", "", Bytes::from(body.to_string())),
            )
        };
        let original = v5_json(read(ROOT, TEAM, "").await, StatusCode::OK);
        let id = uuid::Uuid::new_v4();
        let delta = json!({"name":"groups/team-alpha","etag":original["etag"],"add":["users/quota-allowed"],"remove":["users/info-allowed"]});
        let mut batch = json!({"requestId":id,"requests":[delta,delta]});
        v5_json(submit(ROOT, &batch).await, StatusCode::BAD_REQUEST);
        batch["requests"][1]["name"] = json!("groups/team-beta");
        // The second group uses the first group's etag. Its failure cannot undo the first.
        v5_json(submit(LISTER, &batch).await, StatusCode::FORBIDDEN);
        assert_eq!(v5_json(read(ROOT, TEAM, "").await, StatusCode::OK), original);
        let (first, concurrent) = tokio::join!(submit(ROOT, &batch), submit(ROOT, &batch));
        let operation = v5_json(first, StatusCode::OK);
        assert_eq!(v5_json(concurrent, StatusCode::OK)["name"], operation["name"]);
        let name = format!("operations/batch-modify-group-members-{id}");
        assert_eq!(operation["name"], name);
        let path = format!("/rustfs/admin/v5/{name}");
        v5_json(read(LISTER, &path, "").await, StatusCode::NOT_FOUND);
        let final_op = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let op = v5_json(read(ROOT, &path, "").await, StatusCode::OK);
                if op["done"] == true {
                    break op;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("batch completion");
        assert_eq!(final_op["metadata"]["state"], "PARTIAL");
        assert_eq!(final_op["metadata"]["succeededCount"], 1);
        assert_eq!(final_op["metadata"]["failedRequests"]["1"]["code"], 10);
        assert_eq!(final_op["response"], json!({}));
        let committed = v5_json(read(ROOT, TEAM, "").await, StatusCode::OK);
        assert_eq!(committed["members"], json!(["users/quota-allowed"]));
        assert_eq!(committed["status"], "DISABLED");
        assert!(iam.get_group_description("team-beta").await.unwrap().members.is_empty());
        let results = format!("{path}/results");
        let page = v5_json(read(ROOT, &results, "pageSize=1").await, StatusCode::OK);
        assert_eq!(page["results"][0]["inputIndex"], 0);
        let next = format!("pageToken={}", page["nextPageToken"].as_str().unwrap());
        let page = v5_json(read(ROOT, &results, &next).await, StatusCode::OK);
        assert_eq!(page["results"][0]["inputIndex"], 1);
        assert_eq!(page["results"][0]["state"], "FAILED");
        let filtered = v5_json(read(ROOT, &results, "filter=state%3D%22FAILED%22").await, StatusCode::OK);
        assert_eq!(filtered["results"], page["results"]);
        assert_eq!(filtered["results"][0]["sequence"], "2");
        let visible = v5_json(read(ROOT, "/rustfs/admin/v5/operations", "target=groups").await, StatusCode::OK);
        assert_eq!(visible["operations"], json!([final_op]));
        assert_eq!(v5_json(submit(ROOT, &batch).await, StatusCode::OK), final_op);
        batch["requests"][0]["etag"] = committed["etag"].clone();
        let conflict = v5_json(submit(ROOT, &batch).await, StatusCode::CONFLICT);
        assert_eq!(conflict["error"]["details"][0]["reason"], "REQUEST_ID_REUSED");
        assert_eq!(v5_json(read(ROOT, TEAM, "").await, StatusCode::OK), committed);
    });
}
