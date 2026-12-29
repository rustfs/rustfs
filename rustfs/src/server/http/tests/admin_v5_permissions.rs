// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{signed_json, v5_json};
use super::*;
use crate::admin::storage_api::bucket::metadata::BUCKET_POLICY_CONFIG;
use crate::app::storage_api::bucket::metadata_sys;
use crate::server::gateway_handlers::test_support::signed_body_request;
use serde_json::{Value, json};

const PATH: &str = "/rustfs/admin/v5/account:checkPermissions";
const V4: &str = "/rustfs/admin/v4/account/permissions";
const BUCKET: &str = "permission-checks";
const CALLER: &str = "info-no-policy";

#[test]
#[serial_test::serial]
fn admin_v5_permissions_match_v4_with_per_check_context_and_explicit_denials() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-permissions-iam", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.make_bucket("source", false).await;
        let policy = json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::permission-checks/create",
             "Condition":{"StringEquals":{"s3:if-none-match":"*"}}},
            {"Effect":"Allow","Principal":"*","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::permission-checks/delete",
             "Condition":{"StringEquals":{"s3:if-match":"\"etag\""}}},
            {"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::permission-checks/copy",
             "Condition":{"StringEquals":{"s3:x-amz-copy-source":"source/document"}}},
            {"Effect":"Allow","Principal":"*","Action":"s3:PutObjectTagging","Resource":"arn:aws:s3:::permission-checks/tags",
             "Condition":{"StringEquals":{"s3:RequestObjectTag/env":"prod"}}},
            {"Effect":"Allow","Principal":"*","Action":"s3:PutObjectLegalHold","Resource":"arn:aws:s3:::permission-checks/hold",
             "Condition":{"StringEquals":{"s3:object-lock-legal-hold":"ON"}}},
            {"Effect":"Allow","Principal":"*","Action":"s3:PutObjectRetention","Resource":"arn:aws:s3:::permission-checks/retain",
             "Condition":{"StringEquals":{"s3:object-lock-mode":"GOVERNANCE"}}},
            {"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::permission-checks/denied"}
        ]});
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).unwrap())
            .await
            .unwrap();
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::permission-checks/denied"},
            {"Effect":"Allow","Action":"s3:GetObjectVersion","Resource":"arn:aws:s3:::permission-checks/history",
             "Condition":{"StringEquals":{"s3:versionid":"null"}}},
            {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::permission-checks",
             "Condition":{"StringEquals":{"s3:prefix":"literal +%/"}}},
            {"Effect":"Allow","Action":"kms:DisableKey","Resource":"arn:aws:kms:::key/one"}
        ]}"#,
        )
        .unwrap();
        iam.set_policy(CALLER, policy).await.unwrap();
        iam.policy_db_set(CALLER, UserType::Reg, false, CALLER).await.unwrap();

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let checks = [
            (
                "ALLOWED",
                json!({"id":"create","action":"s3:PutObject","object":"create","ifNoneMatch":"*"}),
            ),
            (
                "DENIED",
                json!({"id":"overwrite","action":"s3:PutObject","object":"create","ifNoneMatch":null}),
            ),
            ("UNKNOWN", json!({"id":"unspecified-create","action":"s3:PutObject","object":"create"})),
            (
                "ALLOWED",
                json!({"id":"delete","action":"s3:DeleteObject","object":"delete","ifMatch":"\"etag\""}),
            ),
            (
                "DENIED",
                json!({"id":"delete-any","action":"s3:DeleteObject","object":"delete","ifMatch":null}),
            ),
            ("UNKNOWN", json!({"id":"unspecified-delete","action":"s3:DeleteObject","object":"delete"})),
            (
                "ALLOWED",
                json!({"id":"copy","action":"s3:PutObject","object":"copy","operation":"CopyObject","copySource":{"bucket":"source","object":"document"}}),
            ),
            (
                "DENIED",
                json!({"id":"no-copy","action":"s3:PutObject","object":"copy","copySource":null}),
            ),
            (
                "DENIED",
                json!({"id":"source","action":"s3:GetObject","bucket":"source","object":"document"}),
            ),
            (
                "ALLOWED",
                json!({"id":"tags","action":"s3:PutObjectTagging","object":"tags","requestTags":{"env":"prod"}}),
            ),
            (
                "DENIED",
                json!({"id":"other-tags","action":"s3:PutObjectTagging","object":"tags","requestTags":{"env":"test"}}),
            ),
            (
                "ALLOWED",
                json!({"id":"hold","action":"s3:PutObjectLegalHold","object":"hold","legalHoldStatus":"ON"}),
            ),
            (
                "ALLOWED",
                json!({"id":"retention","action":"s3:PutObjectRetention","object":"retain","retentionMode":"GOVERNANCE","retainUntilDate":"2099-01-02T00:00:00Z"}),
            ),
            ("DENIED", json!({"id":"explicit-deny","action":"s3:GetObject","object":"denied"})),
            (
                "ALLOWED",
                json!({"id":"historical","action":"s3:GetObjectVersion","object":"history","versionId":"null"}),
            ),
            ("DENIED", json!({"id":"current","action":"s3:GetObject","object":"history"})),
            (
                "UNKNOWN",
                json!({"id":"version-unspecified","action":"s3:GetObjectVersion","object":"history"}),
            ),
            ("ALLOWED", json!({"id":"prefix","action":"s3:ListBucket","prefix":"literal +%/"})),
            ("DENIED", json!({"id":"outside","action":"s3:ListBucket","prefix":"other/"})),
            ("ALLOWED", json!({"id":"key1","action":"kms:DisableKey","keyId":"one"})),
            ("DENIED", json!({"id":"key2","action":"kms:DisableKey","keyId":"two"})),
            ("DENIED", json!({"id":"server","action":"admin:ServerInfo"})),
        ];
        let mut items = Vec::new();
        for (_, check) in &checks {
            let mut check = check.clone();
            if check["action"].as_str().unwrap().starts_with("s3:") && check.get("bucket").is_none() {
                check["bucket"] = json!(BUCKET);
            }
            items.push(check);
        }
        let body = serde_json::to_vec(&json!({"checks":items})).unwrap();
        let (status, _, bytes) = answer(edge.clone(), signed_json(V4, CALLER, &body)).await;
        assert_eq!(status, StatusCode::OK, "{bytes:?}");
        let mut legacy: Value = serde_json::from_slice(&bytes).unwrap();
        let v5 = v5_json(answer(edge.clone(), signed_json(PATH, CALLER, &body)).await, StatusCode::OK);
        let results = legacy["results"].as_array_mut().unwrap();
        assert_eq!(results.len(), checks.len());
        for (result, (decision, check)) in results.iter_mut().zip(checks) {
            assert_eq!(result["id"], check["id"]);
            assert_eq!(result["decision"], decision.to_ascii_lowercase(), "{}", result["id"]);
            if decision == "UNKNOWN" {
                assert!(result["potential"].is_boolean());
            } else {
                assert!(result.get("potential").is_none());
            }
            result["decision"] = json!(decision);
        }
        assert_eq!(v5, legacy);
        let admin = br#"{"checks":[{"id":"server","action":"admin:ServerInfo"}]}"#;
        for (client, peer, decision) in [
            ("10.1.2.3:4123", "203.0.113.1:1234", "ALLOWED"),
            ("203.0.113.1:1234", "10.1.2.3:4123", "DENIED"),
        ] {
            let mut request = signed_json(PATH, "info-proxy", admin);
            request.extensions_mut().insert(Some(RemoteAddr(peer.parse().unwrap())));
            request
                .extensions_mut()
                .insert(rustfs_trusted_proxies::ClientInfo::direct(client.parse().unwrap()));
            let result = v5_json(answer(edge.clone(), request).await, StatusCode::OK);
            assert_eq!(result, json!({"results":[{"id":"server","decision":decision}]}));
        }
        let group_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"admin:ServerInfo","Condition":{"StringEquals":{"aws:groups":"local-ops"}}}
            ]}"#,
        )
        .unwrap();
        iam.set_policy(CALLER, group_policy).await.unwrap();
        iam.add_users_to_group("local-ops", vec![CALLER.into()]).await.unwrap();
        for expected in ["ALLOWED", "DENIED"] {
            let mut request = signed_json(PATH, CALLER, admin);
            request.headers_mut().insert("groups", "local-ops".parse().unwrap());
            let result = v5_json(answer(edge.clone(), request).await, StatusCode::OK);
            assert_eq!(result["results"][0]["decision"], expected);
            if expected == "ALLOWED" {
                iam.remove_users_from_group("local-ops", vec![CALLER.into()]).await.unwrap();
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_permissions_distinguish_missing_and_empty_list_prefixes() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-permissions-prefix", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.make_bucket("unconditional", false).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::permission-checks",
                 "Condition":{"StringEquals":{"s3:prefix":"team/"}}},
                {"Effect":"Allow","Action":"s3:ListBucketVersions","Resource":"arn:aws:s3:::permission-checks"},
                {"Effect":"Deny","Action":"s3:ListBucketVersions","Resource":"arn:aws:s3:::permission-checks",
                 "Condition":{"StringEquals":{"s3:prefix":"team/"}}},
                {"Effect":"Allow","Action":["s3:ListBucket","s3:ListBucketVersions"],"Resource":"arn:aws:s3:::unconditional"}
            ]}"#,
        )
        .unwrap();
        iam.set_policy(CALLER, policy).await.unwrap();
        iam.policy_db_set(CALLER, UserType::Reg, false, CALLER).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();

        for (action, root, team) in [
            ("s3:ListBucket", "DENIED", "ALLOWED"),
            ("s3:ListBucketVersions", "ALLOWED", "DENIED"),
        ] {
            let body = serde_json::to_vec(&json!({"checks":[
                {"id":"missing","action":action,"bucket":BUCKET},
                {"id":"root","action":action,"bucket":BUCKET,"prefix":""},
                {"id":"team","action":action,"bucket":BUCKET,"prefix":"team/"},
                {"id":"unconditional","action":action,"bucket":"unconditional"}
            ]}))
            .unwrap();
            let mut request = signed_json(PATH, CALLER, &body);
            request.headers_mut().insert("prefix", "team/".parse().unwrap());
            let v5 = v5_json(answer(edge.clone(), request).await, StatusCode::OK);
            let (status, _, bytes) = answer(edge.clone(), signed_json(V4, CALLER, &body)).await;
            assert_eq!(status, StatusCode::OK);
            let v4: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(v5["results"][0]["decision"], "UNKNOWN", "{action}");
            assert!(v5["results"][0]["potential"].is_boolean());
            assert_eq!(v4["results"][0]["decision"], root.to_ascii_lowercase(), "{action}");
            for (index, expected) in [(1, root), (2, team), (3, "ALLOWED")] {
                assert_eq!(v5["results"][index]["decision"], expected, "{action}");
                assert_eq!(v4["results"][index]["decision"], expected.to_ascii_lowercase(), "{action}");
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_permissions_never_authorize_a_later_signed_write_or_change_the_signing_method() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-permissions-revoke", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::permission-checks/publish"},
            {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::permission-checks/publish",
             "Condition":{"StringEquals":{"s3:authType":"REST-QUERY-STRING"}}}
        ]}"#,
        )
        .unwrap();
        iam.set_policy(CALLER, policy).await.unwrap();
        iam.policy_db_set(CALLER, UserType::Reg, false, CALLER).await.unwrap();

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let admin = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        config.console_enable = false;
        let mut data_assembly = assembly(slot);
        data_assembly.server_domains.clear();
        let data = assemble_s3_stack(&config, None, data_assembly).unwrap();
        let path = "/permission-checks/publish";
        let put = |content: &'static [u8]| {
            answer(
                data.clone(),
                signed_body_request(Method::PUT, path, "", CALLER, USER_SECRET, Bytes::from_static(content)),
            )
        };
        let get = |form| answer(data.clone(), signed(path, "", "localhost", CALLER, USER_SECRET, form));
        let initial = put(b"original").await;
        assert_eq!(initial.0, StatusCode::OK, "{initial:?}");
        let body = br#"{"checks":[
            {"id":"write","action":"s3:PutObject","bucket":"permission-checks","object":"publish"},
            {"id":"download","action":"s3:GetObject","bucket":"permission-checks","object":"publish","authType":"REST-QUERY-STRING"},
            {"id":"header","action":"s3:GetObject","bucket":"permission-checks","object":"publish","authType":"REST-HEADER"}
        ]}"#;
        let check = || answer(admin.clone(), signed_json(PATH, CALLER, body));
        assert_eq!(
            v5_json(check().await, StatusCode::OK),
            json!({"results":[
                {"id":"write","decision":"ALLOWED"},{"id":"download","decision":"ALLOWED"},{"id":"header","decision":"DENIED"}
            ]})
        );
        assert_eq!(get(Signed::Header).await.0, StatusCode::FORBIDDEN);
        let presigned = get(Signed::Query).await;
        assert_eq!(presigned.0, StatusCode::OK, "{presigned:?}");
        assert_eq!(presigned.2.as_ref(), b"original");

        let revoked = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Deny","Action":"s3:PutObject","Resource":"*"}
        ]}"#,
        )
        .unwrap();
        iam.set_policy(CALLER, revoked).await.unwrap();
        let rejected = put(b"replacement").await;
        assert_eq!(rejected.0, StatusCode::FORBIDDEN, "{rejected:?}");
        assert_eq!(refusal(&rejected.2).0, "AccessDenied");
        let unchanged = answer(data, signed(path, "", "localhost", ROOT, ROOT_SECRET, Signed::Header)).await;
        assert_eq!(unchanged.0, StatusCode::OK);
        assert_eq!(unchanged.2.as_ref(), b"original");
        let again = v5_json(check().await, StatusCode::OK);
        assert!(
            again["results"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item["decision"] == "DENIED")
        );
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_permissions_reject_malformed_facts_and_enforce_item_and_payload_limits() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-permissions-limits", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let post = |bytes: &[u8]| answer(edge.clone(), signed_json(PATH, "info-allowed", bytes));
        let request = include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"), "/../contracts/golden/v5/permissions_request.json"));
        let success = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../contracts/golden/v5/permissions_success.json"));
        let invalid = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../contracts/golden/v5/permissions_invalid.json"));
        assert_eq!(
            v5_json(post(request).await, StatusCode::OK),
            serde_json::from_str::<Value>(success).unwrap()
        );
        let error = v5_json(post(br#"{"checks":[]}"#).await, StatusCode::BAD_REQUEST);
        assert_eq!(error, serde_json::from_str::<Value>(invalid).unwrap());
        assert!(error.get("results").is_none());
        let batch = |count| {
            let checks = (0..count)
                .map(|id| json!({"id":format!("check-{id}"),"action":"admin:ServerInfo"}))
                .collect::<Vec<_>>();
            serde_json::to_vec(&json!({"checks":checks})).unwrap()
        };
        let mut boundary = batch(128);
        boundary.resize(64 * 1024, b' ');
        let accepted = v5_json(post(&boundary).await, StatusCode::OK);
        let results = accepted["results"].as_array().unwrap();
        assert_eq!(results.len(), 128);
        for (index, result) in results.iter().enumerate() {
            assert_eq!(result, &json!({"id":format!("check-{index}"),"decision":"ALLOWED"}));
        }
        boundary.push(b' ');
        v5_json(post(&boundary).await, StatusCode::PAYLOAD_TOO_LARGE);
        v5_json(post(&batch(129)).await, StatusCode::BAD_REQUEST);
        for invalid in [
            r#"[[{"id":"x","action":"admin:ServerInfo"}]]"#,
            r#"{"checks":[["x","admin:ServerInfo"]]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject"}],"target":"another-user"}"#,
            r#"{"checks":[],"checks":[{"id":"x","action":"admin:ServerInfo"}]}"#,
            r#"{"checks":[{"id":"x","action":"admin:ServerInfo","action":"admin:StorageInfo"}]}"#,
            r#"{"checks":[{"id":"x","action":"admin:ServerInfo"},{"id":"x","action":"s3:GetObject"}]}"#,
            r#"{"checks":[{"id":"x","action":"admin:*"}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObj?ct"}]}"#,
            r#"{"checks":[{"id":"x","action":"sts:AssumeRole"}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject","versionId":"null"}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject","bucket":null}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject","authType":"ANONYMOUS"}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject","sourceIp":"10.0.0.1"}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject","absentFields":["ifMatch"]}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject","ifMatch":"a\r\nb"}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject","ifNoneMatch":false}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject","keyId":"key"}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:GetObject","prefix":"dir/"}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:PutObject","copySource":["source","object",null]}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:PutObject","copySource":{"bucket":"source","object":"a","object":"b"}}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:PutObject","copySource":{"bucket":"source","object":"a","owner":"root"}}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:PutObject","requestTags":{"a":"one","\u0061":"two"}}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:PutObject","requestTags":[]}]}"#,
            r#"{"checks":[{"id":"x","action":"s3:PutObjectRetention","retentionMode":"GOVERNANCE","retainUntilDate":"yesterday"}]}"#,
        ] {
            let error = v5_json(post(invalid.as_bytes()).await, StatusCode::BAD_REQUEST);
            assert!(error.get("results").is_none());
        }
        let body = batch(1);
        let mut query = signed_body_request(Method::POST, PATH, "target=other", ROOT, ROOT_SECRET, Bytes::copy_from_slice(&body));
        query
            .headers_mut()
            .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        v5_json(answer(edge.clone(), query).await, StatusCode::BAD_REQUEST);
        let unsigned = HttpRequest::builder()
            .method(Method::POST)
            .uri(PATH)
            .header(http::header::HOST, "localhost")
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(http_body_util::Full::new(Bytes::copy_from_slice(&body)))
            .unwrap();
        v5_json(answer(edge.clone(), unsigned).await, StatusCode::UNAUTHORIZED);
        let get = signed(PATH, "", "localhost", ROOT, ROOT_SECRET, Signed::Header);
        v5_json(answer(edge, get).await, StatusCode::METHOD_NOT_ALLOWED);
        config.admin_v5_disabled_methods = vec!["CheckAccountPermissions".into()];
        let disabled = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        v5_json(answer(disabled.clone(), signed_json(PATH, ROOT, &body)).await, StatusCode::NOT_FOUND);
        let legacy = answer(disabled, signed_json(V4, "info-allowed", &body)).await;
        assert_eq!(legacy.0, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&legacy.2).unwrap(),
            json!({"results":[{"id":"check-0","decision":"allowed"}]})
        );
    });
}
