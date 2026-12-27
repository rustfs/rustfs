// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::v5_json;
use super::*;
use crate::server::gateway_handlers::test_support::signed_session_request;
use serde_json::{Value, json};

const AUTHORITY: &str = "localhost:9001";
const USERS: &str = "/rustfs/admin/v5/users";
const SELF: &str = "/rustfs/admin/v5/users/info-allowed";
const OTHER: &str = "/rustfs/admin/v5/users/info-disabled";
const MISSING: &str = "/rustfs/admin/v5/users/not-present";
const USER: &str = "info-allowed";
const READER: &str = "info-unrelated";

pub(super) fn policy(statements: Value) -> Policy {
    let doc = json!({"Version":"2012-10-17","Statement":statements});
    Policy::parse_config(&serde_json::to_vec(&doc).unwrap()).unwrap()
}

// Check the storage generation separately from the exact summary fields.
fn checked_user(mut value: Value) -> Value {
    let verify = |user: &mut Value| {
        let etag = user.as_object_mut().unwrap().remove("etag").unwrap();
        let tag = etag.as_str().unwrap();
        assert_eq!(tag.len(), 66);
        assert!(tag.starts_with('"') && tag.ends_with('"') && tag.as_bytes()[1..65].iter().all(u8::is_ascii_hexdigit));
    };
    if let Some(users) = value.get_mut("users") {
        users.as_array_mut().unwrap().iter_mut().for_each(verify);
    } else {
        verify(&mut value);
    }
    value
}

fn basic(id: &str, status: &str) -> Value {
    json!({"name":format!("users/{id}"),"accessKey":id,"status":status})
}

pub(super) fn request(key: &str, path: &str, query: &str) -> HttpRequest<Empty<Bytes>> {
    let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
    signed(path, query, AUTHORITY, key, secret, Signed::Header)
}

#[test]
#[serial_test::serial]
fn admin_v5_users_require_list_permission_and_bind_each_page() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-users-page", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.set_policy(READER, policy(json!([{"Effect":"Allow","Action":"admin:ListUsers"}])))
            .await
            .unwrap();
        iam.add_users_to_group("private-team", vec![USER.to_owned()]).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, query: &str| answer(edge.clone(), request(key, USERS, query));
        for key in [USER, "info-no-policy"] {
            v5_json(get(key, "").await, StatusCode::FORBIDDEN);
        }
        v5_json(answer(edge.clone(), request(READER, SELF, "")).await, StatusCode::FORBIDDEN);
        let bad = signed(USERS, "", AUTHORITY, READER, "wrong-secret", Signed::Header);
        v5_json(answer(edge.clone(), bad).await, StatusCode::UNAUTHORIZED);

        let exact = "filter=name%20%3D%20%22users%2Finfo-allowed%22";
        assert_eq!(
            checked_user(v5_json(get(READER, exact).await, StatusCode::OK)),
            json!({"users":[basic(USER, "ENABLED")]})
        );
        let selection = "filter=name%20%3A%20%22INFO-%22&orderBy=name%20desc";
        let first = checked_user(v5_json(get(READER, &format!("{selection}&pageSize=1")).await, StatusCode::OK));
        assert_eq!(first["users"], json!([basic(READER, "ENABLED")]));
        let token = first["nextPageToken"].as_str().unwrap();
        let next = format!("{selection}&pageToken={token}&pageSize=10");
        let rest = checked_user(v5_json(get(READER, &next).await, StatusCode::OK));
        assert_eq!(
            rest,
            json!({"users":[
                basic("info-proxy","ENABLED"),basic("info-no-policy","ENABLED"),basic("info-disabled","DISABLED"),
                basic("info-denied","ENABLED"),basic(USER,"ENABLED")
            ]})
        );
        for (key, changed) in [
            (ROOT, next.clone()),
            (READER, next.replacen("desc", "asc", 1)),
            (READER, next.replacen("INFO-", "missing", 1)),
        ] {
            let error = v5_json(get(key, &changed).await, StatusCode::BAD_REQUEST);
            assert_eq!(error["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        }
        for query in ["view=BASIC", "bucket=other", "orderBy=status", "pageSize=-1"] {
            v5_json(get(READER, query).await, StatusCode::BAD_REQUEST);
        }
        iam.set_user_status("info-disabled", AccountStatus::Enabled).await.unwrap();
        let stale = v5_json(get(READER, &next).await, StatusCode::BAD_REQUEST);
        assert_eq!(stale["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        iam.set_policy(
            READER,
            policy(json!([
                {"Effect":"Allow","Action":"admin:ListUsers"},
                {"Effect":"Deny","Action":"admin:ListUsers"}
            ])),
        )
        .await
        .unwrap();
        v5_json(get(READER, &next).await, StatusCode::FORBIDDEN);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_get_user_preserves_self_denials_and_scoped_admin_access() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-user-get", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.set_policy(READER, policy(json!([{"Effect":"Allow","Action":"admin:GetUser"}])))
            .await
            .unwrap();
        iam.add_users_to_group("private-team", vec![USER.to_owned()]).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| answer(edge.clone(), request(key, path, query));
        for query in ["", "view=BASIC"] {
            assert_eq!(
                checked_user(v5_json(get(USER, SELF, query).await, StatusCode::OK)),
                basic(USER, "ENABLED")
            );
            assert_eq!(
                checked_user(v5_json(get(READER, OTHER, query).await, StatusCode::OK)),
                basic("info-disabled", "DISABLED")
            );
        }
        for path in [USERS, OTHER, MISSING] {
            v5_json(get(USER, path, "").await, StatusCode::FORBIDDEN);
        }
        v5_json(get(READER, USERS, "").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, MISSING, "").await, StatusCode::NOT_FOUND);
        for query in ["view=UNKNOWN", "view=detail", "view=basic", "accessKey=other"] {
            v5_json(get(READER, SELF, query).await, StatusCode::BAD_REQUEST);
        }
        assert_eq!(
            checked_user(v5_json(get(READER, SELF, "view=ACCESS").await, StatusCode::OK)),
            json!({
                "name": "users/info-allowed",
                "accessKey": "info-allowed",
                "status": "ENABLED",
                "policyStatus": {"state": "PERMISSION_DENIED"}
            })
        );
        iam.set_policy(
            USER,
            policy(json!([
                {"Effect":"Allow","Action":"admin:GetUser"},
                {"Effect":"Deny","Action":"admin:GetUser"}
            ])),
        )
        .await
        .unwrap();
        v5_json(get(USER, SELF, "").await, StatusCode::FORBIDDEN);
        assert_eq!(
            get(USER, "/rustfs/admin/v3/user-info", "accessKey=info-allowed").await.0,
            StatusCode::FORBIDDEN
        );

        // Another embedded server becomes ambient. Identical keys have different permissions and status.
        iam.set_user_status("info-disabled", AccountStatus::Enabled).await.unwrap();
        let (_peer_dir, _peer_store, other_slot) = isolated_admin_peer().await;
        let peer = assemble_s3_stack(&config, None, assembly(other_slot)).unwrap();
        v5_json(answer(peer.clone(), request(READER, SELF, "")).await, StatusCode::FORBIDDEN);
        assert_eq!(
            checked_user(v5_json(answer(peer, request(ROOT, OTHER, "")).await, StatusCode::OK)),
            basic("info-disabled", "DISABLED")
        );
        assert_eq!(
            checked_user(v5_json(get(READER, OTHER, "").await, StatusCode::OK)),
            basic("info-disabled", "ENABLED")
        );
        assert_eq!(checked_user(v5_json(get(READER, SELF, "").await, StatusCode::OK)), basic(USER, "ENABLED"));
        v5_json(get(USER, SELF, "").await, StatusCode::FORBIDDEN);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_users_keep_delegated_identities_out_of_self_service() {
    use rustfs_iam::sys::{NewServiceAccountOpts, SESSION_POLICY_NAME};
    use rustfs_utils::base64_encode_url_safe_no_pad;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-user-delegation", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let (service, _) = iam
            .new_service_account(
                USER,
                None,
                NewServiceAccountOpts {
                    access_key: "w8-read-service".into(),
                    secret_key: USER_SECRET.into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        v5_json(answer(edge.clone(), request(&service.access_key, SELF, "")).await, StatusCode::FORBIDDEN);
        v5_json(
            answer(edge.clone(), request(&service.access_key, SELF, "view=DETAIL")).await,
            StatusCode::FORBIDDEN,
        );
        let service_path = format!("{USERS}/{}", service.access_key);
        v5_json(answer(edge.clone(), request(ROOT, &service_path, "")).await, StatusCode::NOT_FOUND);
        v5_json(
            answer(edge.clone(), request(ROOT, &format!("{service_path}/mfa"), "")).await,
            StatusCode::NOT_FOUND,
        );
        let restricted = base64_encode_url_safe_no_pad(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}"#,
        );
        let parent = iam.get_user(USER).await.unwrap().credentials;
        for restriction in [
            None,
            Some((SESSION_POLICY_NAME, &restricted[..])),
            Some(("rustfs:table-id", "table-a")),
        ] {
            if restriction.is_some() {
                iam.set_policy(USER, policy(json!([{"Effect":"Allow","Action":["admin:GetUser","admin:ListUsers"]}])))
                    .await
                    .unwrap();
            }
            let mut claims = std::collections::HashMap::from([
                ("exp".to_owned(), json!(chrono::Utc::now().timestamp() + 900)),
                ("parent".to_owned(), json!(USER)),
            ]);
            if let Some((key, value)) = restriction {
                claims.insert(key.to_owned(), json!(value));
            }
            let mut session = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, ROOT_SECRET).unwrap();
            session.parent_user = USER.into();
            iam.set_temp_user_from_parent(&session, &parent).await.unwrap();
            let get = |path: &str, query: &str| {
                let mut headers = HeaderMap::new();
                headers.insert(http::header::HOST, AUTHORITY.parse().unwrap());
                let request = signed_session_request(
                    Signed::Header,
                    Method::GET,
                    path,
                    query,
                    &session.access_key,
                    &session.secret_key,
                    Some(&session.session_token),
                    headers,
                );
                answer(edge.clone(), request)
            };
            let status = if restriction.is_none() {
                StatusCode::OK
            } else {
                StatusCode::FORBIDDEN
            };
            let body = v5_json(get(SELF, "").await, status);
            let detail = v5_json(get(SELF, "view=DETAIL").await, status);
            v5_json(get(&format!("{SELF}/mfa"), "").await, StatusCode::FORBIDDEN);
            if restriction.is_none() {
                assert_eq!(checked_user(body), basic(USER, "ENABLED"));
                // An STS request for its parent is cross-user for explicit service-account listing.
                assert_eq!(detail["keyStatus"]["state"], "PERMISSION_DENIED");
                assert!(detail.get("serviceAccountCount").is_none());
                assert_eq!(detail["mfaStatus"]["state"], "PERMISSION_DENIED");
                assert!(detail.get("mfa").is_none());
            }
            v5_json(get(OTHER, "").await, StatusCode::FORBIDDEN);
            v5_json(get(USERS, "").await, StatusCode::FORBIDDEN);
            let session_path = format!("{USERS}/{}", session.access_key);
            v5_json(answer(edge.clone(), request(ROOT, &session_path, "")).await, StatusCode::NOT_FOUND);
            let listing = checked_user(v5_json(answer(edge.clone(), request(ROOT, USERS, "")).await, StatusCode::OK));
            let text = listing.to_string();
            for value in [
                &service.access_key,
                &session.access_key,
                &session.session_token,
                &session.secret_key,
            ] {
                assert!(!text.contains(value));
            }
            assert!(!text.contains(USER_SECRET));
        }
    });
}
