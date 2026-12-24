// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{signed_json, v5_json};
use super::admin_v5_users::{policy, request};
use super::*;
use rustfs_iam::sys::{NewServiceAccountOpts, with_scoped_root_credentials};
use serde_json::{Value, json};
use std::collections::HashMap;
use time::format_description::well_known::Rfc3339;

const OWNER: &str = "info-no-policy";
const READER: &str = "info-unrelated";
const OTHER: &str = "info-allowed";
const OWN_USER: &str = "/rustfs/admin/v5/accessKeys/info-no-policy";
const MANAGED: &str = "/rustfs/admin/v5/accessKeys/lookup-service-key";
const MISSING: &str = "/rustfs/admin/v5/accessKeys/not-present";
const COLLECTION: &str = "/rustfs/admin/v5/accessKeys";
const SEARCH: &str = "/rustfs/admin/v5/accessKeys:search";

#[test]
#[serial_test::serial]
fn admin_v5_access_key_read_preserves_owner_and_delegated_visibility() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-access-key", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let app = slot.installed_app_context().unwrap();
        let iam = app.iam().handle();
        let allow = json!({"Effect":"Allow","Action":"admin:ListServiceAccounts"});
        let deny = json!({"Effect":"Deny","Action":"admin:ListServiceAccounts"});
        iam.set_policy(READER, policy(json!([allow.clone()]))).await.unwrap();
        let embedded_policy = policy(json!([{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::private/*"}]));
        let (service, _) = with_scoped_root_credentials(
            app.action_credentials().get(),
            iam.new_service_account(
                OWNER,
                None,
                NewServiceAccountOpts {
                    access_key: "lookup-service-key".into(),
                    secret_key: "fixture-service-secret".into(),
                    session_policy: Some(embedded_policy),
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |caller: &str, path: &str, query: &str| answer(edge.clone(), request(caller, path, query));
        assert_eq!(
            v5_json(get(OWNER, OWN_USER, "").await, StatusCode::OK),
            json!({"name":"accessKeys/info-no-policy","parent":OWNER,"provider":"builtin","kind":"USER"})
        );
        let expected =
            json!({"name":"accessKeys/lookup-service-key","parent":OWNER,"provider":"builtin","kind":"SERVICE_ACCOUNT"});
        for caller in [OWNER, READER, ROOT] {
            assert_eq!(v5_json(get(caller, MANAGED, "").await, StatusCode::OK), expected);
        }
        v5_json(get(OTHER, MANAGED, "").await, StatusCode::FORBIDDEN);
        v5_json(get(OTHER, MISSING, "").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, MISSING, "").await, StatusCode::NOT_FOUND);
        let root_path = format!("/rustfs/admin/v5/accessKeys/{ROOT}");
        v5_json(get(READER, &root_path, "").await, StatusCode::NOT_FOUND);
        v5_json(get(READER, MANAGED, "view=BASIC").await, StatusCode::BAD_REQUEST);
        let delegated_request = signed(MANAGED, "", "localhost:9001", &service.access_key, &service.secret_key, Signed::Header);
        v5_json(answer(edge.clone(), delegated_request).await, StatusCode::FORBIDDEN);
        iam.set_policy(OWNER, policy(json!([allow, deny]))).await.unwrap();
        iam.policy_db_set(OWNER, UserType::Reg, false, OWNER).await.unwrap();
        v5_json(get(OWNER, MANAGED, "").await, StatusCode::FORBIDDEN);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_access_key_list_filters_source_and_rechecks_cross_parent_permission() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-access-key-list", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let app = slot.installed_app_context().unwrap();
        let iam = app.iam().handle();
        let list = json!({"Effect":"Allow","Action":"admin:ListServiceAccounts"});
        let users = json!({"Effect":"Allow","Action":"admin:ListUsers"});
        iam.set_policy(READER, policy(json!([list.clone()]))).await.unwrap();
        for access_key in ["list-service-a", "list-service-b"] {
            with_scoped_root_credentials(
                app.action_credentials().get(),
                iam.new_service_account(
                    OWNER,
                    None,
                    NewServiceAccountOpts {
                        access_key: access_key.into(),
                        secret_key: "fixture-service-secret".into(),
                        ..Default::default()
                    },
                ),
            )
            .await
            .unwrap();
        }
        let claims = HashMap::from([
            ("exp".to_owned(), json!(chrono::Utc::now().timestamp() + 900)),
            ("parent".to_owned(), json!(OWNER)),
            ("ldap:user".to_owned(), json!("uid=external,ou=people")),
        ]);
        let mut ldap = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, ROOT_SECRET).unwrap();
        ldap.parent_user = OWNER.to_owned();
        iam.set_temp_user(&ldap.access_key, &ldap, None).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |caller: &str, query: &str| answer(edge.clone(), request(caller, COLLECTION, query));
        let other_parent = format!("parent={OWNER}");
        v5_json(get(READER, &other_parent).await, StatusCode::FORBIDDEN);
        v5_json(get(OWNER, "provider=ldap").await, StatusCode::FORBIDDEN);
        iam.set_policy(READER, policy(json!([list.clone(), users]))).await.unwrap();

        let first = v5_json(get(OWNER, "pageSize=1").await, StatusCode::OK);
        let expected = |id: &str| json!({"name": format!("accessKeys/{id}"), "parent": OWNER, "provider": "builtin", "kind": "SERVICE_ACCOUNT"});
        assert_eq!(first["accessKeys"], json!([expected("list-service-a")]));
        let token = first["nextPageToken"].as_str().unwrap();
        assert_eq!(
            v5_json(get(OWNER, &format!("pageSize=2&pageToken={token}")).await, StatusCode::OK),
            json!({"accessKeys": [expected("list-service-b")]}),
        );
        v5_json(get(READER, &format!("{other_parent}&pageToken={token}")).await, StatusCode::BAD_REQUEST);
        let ldap_query = format!("{other_parent}&provider=ldap");
        assert_eq!(
            v5_json(get(READER, &ldap_query).await, StatusCode::OK),
            json!({"accessKeys": [{
                "name": format!("accessKeys/{}", ldap.access_key),
                "parent": OWNER,
                "provider": "ldap",
                "kind": "STS",
                "expireTime": ldap.expiration.unwrap().format(&Rfc3339).unwrap(),
            }]}),
        );
        let delegated = v5_json(get(READER, &format!("{other_parent}&pageSize=1")).await, StatusCode::OK);
        let delegated_token = delegated["nextPageToken"].as_str().unwrap();
        v5_json(
            get(READER, &format!("{ldap_query}&pageToken={delegated_token}")).await,
            StatusCode::BAD_REQUEST,
        );
        iam.set_policy(READER, policy(json!([list.clone()]))).await.unwrap();
        v5_json(
            get(READER, &format!("{other_parent}&pageToken={delegated_token}")).await,
            StatusCode::FORBIDDEN,
        );
        iam.set_policy(OWNER, policy(json!([list, {"Effect":"Deny","Action":"admin:ListServiceAccounts"}])))
            .await
            .unwrap();
        iam.policy_db_set(OWNER, UserType::Reg, false, OWNER).await.unwrap();
        v5_json(get(OWNER, "").await, StatusCode::FORBIDDEN);
        v5_json(get(ROOT, "provider=invalid").await, StatusCode::BAD_REQUEST);
        v5_json(get(ROOT, "parent=").await, StatusCode::BAD_REQUEST);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_access_key_search_authorizes_the_full_selection_on_each_page() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-access-key-search", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let app = slot.installed_app_context().unwrap();
        let iam = app.iam().handle();
        let list = json!({"Effect":"Allow","Action":"admin:ListServiceAccounts"});
        let users = json!({"Effect":"Allow","Action":"admin:ListUsers"});
        iam.set_policy(READER, policy(json!([list.clone()]))).await.unwrap();
        for (parent, access_key) in [(OWNER, "search-service-a"), (OTHER, "search-service-b")] {
            with_scoped_root_credentials(
                app.action_credentials().get(),
                iam.new_service_account(
                    parent,
                    None,
                    NewServiceAccountOpts {
                        access_key: access_key.into(),
                        secret_key: "fixture-service-secret".into(),
                        ..Default::default()
                    },
                ),
            )
            .await
            .unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let search =
            |caller: &str, query: Value| answer(edge.clone(), signed_json(SEARCH, caller, &serde_json::to_vec(&query).unwrap()));
        let own = json!({"provider":"builtin","principals":[OWNER]});
        let many = json!({"provider":"builtin","principals":[OWNER,OTHER],"pageSize":1});
        let all = json!({"provider":"builtin","principals":[]});
        let expected = |parent: &str, id: &str| json!({"name": format!("accessKeys/{id}"), "parent": parent, "provider":"builtin", "kind": "SERVICE_ACCOUNT"});
        assert_eq!(
            v5_json(search(OWNER, own.clone()).await, StatusCode::OK),
            json!({"accessKeys": [expected(OWNER, "search-service-a")]}),
        );
        for query in [own.clone(), many.clone(), all.clone()] {
            v5_json(search(READER, query).await, StatusCode::FORBIDDEN);
        }
        iam.set_policy(READER, policy(json!([list.clone(), users]))).await.unwrap();
        let first = v5_json(search(READER, many).await, StatusCode::OK);
        assert_eq!(first["accessKeys"], json!([expected(OWNER, "search-service-a")]));
        let token = first["nextPageToken"].as_str().unwrap();
        let resume = json!({"provider":"builtin","principals":[OTHER,OWNER],"pageToken":token});
        assert_eq!(
            v5_json(search(READER, resume.clone()).await, StatusCode::OK),
            json!({"accessKeys": [expected(OTHER, "search-service-b")]}),
        );
        let full = v5_json(search(READER, all).await, StatusCode::OK);
        assert_eq!(
            full["accessKeys"],
            json!([expected(OWNER, "search-service-a"), expected(OTHER, "search-service-b")]),
        );
        let mut filtered = resume.clone();
        filtered["kind"] = json!("SERVICE_ACCOUNT");
        v5_json(search(READER, filtered).await, StatusCode::BAD_REQUEST);
        let mut wrong_scope = own;
        wrong_scope["pageToken"] = json!(token);
        v5_json(search(READER, wrong_scope).await, StatusCode::BAD_REQUEST);
        let mut wrong_source = resume.clone();
        wrong_source["provider"] = json!("ldap");
        v5_json(search(READER, wrong_source).await, StatusCode::BAD_REQUEST);
        for query in [
            json!({"provider":"builtin"}),
            json!({"provider":"builtin","principals":[""]}),
            json!({"provider":"unknown","principals":[]}),
            json!({"provider":"builtin","principals":[],"kind":"USER"}),
        ] {
            v5_json(search(READER, query).await, StatusCode::BAD_REQUEST);
        }
        iam.set_policy(READER, policy(json!([list]))).await.unwrap();
        v5_json(search(READER, resume).await, StatusCode::FORBIDDEN);
    });
}
