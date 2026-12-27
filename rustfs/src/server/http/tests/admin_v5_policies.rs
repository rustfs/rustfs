// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::v5_json;
use super::*;
use crate::server::gateway_handlers::test_support::signed_session_request;
use serde_json::json;

const POLICIES: &str = "/rustfs/admin/v5/policies";
const CUSTOM: &str = "/rustfs/admin/v5/policies/team-alpha";
const BUILT_IN: &str = "/rustfs/admin/v5/policies/readonly";
const AUTHORITY: &str = "localhost:9001";
const READER: &str = "info-no-policy";
const LISTER: &str = "info-unrelated";

#[test]
#[serial_test::serial]
fn admin_v5_policies_keep_documents_behind_get_policy() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-policy-access", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, action) in [(LISTER, "admin:ListUserPolicies"), (READER, "admin:GetPolicy")] {
            let doc = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":action}]});
            let policy = Policy::parse_config(&serde_json::to_vec(&doc).unwrap()).unwrap();
            iam.set_policy(key, policy).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
        }
        let doc = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Action":["s3:GetBucketLifecycle"],"Resource":"arn:aws:s3:::private-bucket"
        }]}"#,
        )
        .unwrap();
        assert!(iam.set_policy("team +%组", doc.clone()).await.is_err());
        for name in ["team-alpha", "team-beta", "ReadOnly", "team+%组"] {
            iam.set_policy(name, doc.clone()).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, AUTHORITY, key, secret, Signed::Header))
        };
        for path in [CUSTOM, BUILT_IN, "/rustfs/admin/v5/policies/absent"] {
            let denied = v5_json(get(LISTER, path, "").await, StatusCode::FORBIDDEN);
            assert!(!denied.to_string().contains("private-bucket"));
        }
        v5_json(get(READER, POLICIES, "").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, "/rustfs/admin/v5/policies/absent", "").await, StatusCode::NOT_FOUND);
        v5_json(get(READER, CUSTOM, "view=FULL").await, StatusCode::BAD_REQUEST);
        v5_json(
            get(READER, "/rustfs/admin/v5/policies/team-alpha%2Cteam-beta", "").await,
            StatusCode::BAD_REQUEST,
        );
        let mut custom = v5_json(get(READER, CUSTOM, "").await, StatusCode::OK);
        let tag = custom.as_object_mut().unwrap().remove("etag").unwrap();
        assert_eq!(tag.as_str().unwrap().len(), 66);
        let same = v5_json(get(READER, CUSTOM, "").await, StatusCode::OK);
        assert_eq!(same["etag"], tag);
        assert_eq!(
            custom,
            json!({"name":"policies/team-alpha","builtIn":false,"document":doc.to_export_value().unwrap()})
        );
        assert_eq!(custom["document"]["Statement"][0]["Action"], json!(["s3:GetLifecycleConfiguration"]));
        let special = v5_json(get(READER, "/rustfs/admin/v5/policies/team%2B%25%E7%BB%84", "").await, StatusCode::OK);
        assert_eq!(special["name"], "policies/team+%组");
        assert_ne!(special["etag"], tag);
        let builtin = v5_json(get(READER, BUILT_IN, "").await, StatusCode::OK);
        assert_eq!(builtin["builtIn"], true);
        assert!(builtin["document"]["Statement"].is_array());
        assert!(builtin.get("etag").is_none());
        let list = v5_json(get(LISTER, POLICIES, "").await, StatusCode::OK);
        let policies = list["policies"].as_array().unwrap();
        assert!(policies.contains(&json!({"name":"policies/readonly","builtIn":true})));
        assert!(policies.contains(&json!({"name":"policies/ReadOnly","builtIn":false})));
        assert!(
            policies
                .iter()
                .all(|row| row.get("document").is_none() && row.get("etag").is_none())
        );
        assert!(!list.to_string().contains("private-bucket"));

        let filter = "filter=name%20%3A%20%22TEAM-%22";
        let first = v5_json(get(LISTER, POLICIES, &format!("{filter}&pageSize=1")).await, StatusCode::OK);
        assert_eq!(first["policies"], json!([{"name":"policies/team-alpha","builtIn":false}]));
        let token = first["nextPageToken"].as_str().unwrap();
        let next = format!("{filter}&pageSize=5&pageToken={token}");
        let second = v5_json(get(LISTER, POLICIES, &next).await, StatusCode::OK);
        assert_eq!(second, json!({"policies":[{"name":"policies/team-beta","builtIn":false}]}));
        v5_json(get(ROOT, POLICIES, &next).await, StatusCode::BAD_REQUEST);
        let exact = "filter=name%20%3D%20%22policies%2Freadonly%22";
        let exact = v5_json(get(LISTER, POLICIES, exact).await, StatusCode::OK);
        assert_eq!(exact, json!({"policies":[{"name":"policies/readonly","builtIn":true}]}));
        for query in ["bucket=private-bucket", "view=FULL", "orderBy=status", "pageSize=-1"] {
            v5_json(get(LISTER, POLICIES, query).await, StatusCode::BAD_REQUEST);
        }

        let delete_only = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":["admin:ListUserPolicies","admin:DeletePolicy"]},
                {"Effect":"Deny","Action":"admin:GetPolicy"}
            ]}"#,
        )
        .unwrap();
        iam.set_policy(LISTER, delete_only).await.unwrap();
        v5_json(get(LISTER, CUSTOM, "").await, StatusCode::FORBIDDEN);
        let writable = v5_json(get(LISTER, POLICIES, "").await, StatusCode::OK);
        let rows = writable["policies"].as_array().unwrap();
        assert!(rows.contains(&json!({"name":"policies/team-alpha","builtIn":false,"etag":tag})));
        assert!(rows.contains(&json!({"name":"policies/readonly","builtIn":true})));
        assert!(rows.iter().all(|row| row.get("document").is_none()));
        assert!(!writable.to_string().contains("private-bucket"));

        let deny = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"admin:ListUserPolicies"},{"Effect":"Deny","Action":"admin:ListUserPolicies"}
        ]}"#,
        )
        .unwrap();
        iam.set_policy(LISTER, deny).await.unwrap();
        v5_json(get(LISTER, POLICIES, &next).await, StatusCode::FORBIDDEN);

        // The session must not read a document by inheriting the unrestricted parent grant.
        let parent = iam.get_user(READER).await.unwrap().credentials;
        for restricted in [false, true] {
            let mut claims = std::collections::HashMap::from([
                ("exp".to_owned(), json!(chrono::Utc::now().timestamp() + 900)),
                ("parent".to_owned(), json!(READER)),
            ]);
            if restricted {
                let scope = rustfs_utils::base64_encode_url_safe_no_pad(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}"#,
                );
                claims.insert(rustfs_iam::sys::SESSION_POLICY_NAME.to_owned(), json!(scope));
            }
            let mut session = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, ROOT_SECRET).unwrap();
            session.parent_user = READER.to_owned();
            iam.set_temp_user_from_parent(&session, &parent).await.unwrap();
            let mut headers = HeaderMap::new();
            headers.insert(http::header::HOST, AUTHORITY.parse().unwrap());
            let request = signed_session_request(
                Signed::Header,
                Method::GET,
                CUSTOM,
                "",
                &session.access_key,
                &session.secret_key,
                Some(&session.session_token),
                headers,
            );
            let expected = if restricted { StatusCode::FORBIDDEN } else { StatusCode::OK };
            let result = v5_json(answer(edge.clone(), request).await, expected);
            assert_eq!(result.get("document").is_some(), !restricted);
        }
    });
}
