// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{signed_json, v5_json};
use super::admin_v5_users::policy;
use super::*;
use crate::server::gateway_handlers::test_support::signed_body_request;
use http::header::{ALLOW, CONTENT_TYPE};
use http_body_util::Full;
use serde_json::json;

const PATH: &str = "/rustfs/admin/v5/vectorBuckets/vector-test/indexes/preview.v1/vectors:queryByKey";
const CHECK: &str = "/rustfs/admin/v5/vectorBuckets/vector-test/indexes/preview.v1/vectors:checkKeys";
const ARN: &str = "arn:aws:s3vectors:us-east-1::bucket/vector-test/index/preview.v1";
const CALLER: &str = "info-unrelated";
const BODY: &[u8] = br#"{"key":"private-source","topK":1}"#;
const KEYS: &[u8] = br#"{"keys":["private-source"]}"#;

#[test]
#[serial_test::serial]
fn admin_v5_vector_query_requires_both_actions_on_the_same_index_before_lookup() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-vector-query-iam", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let post = |caller: &str, path: &str, body: &[u8]| answer(edge.clone(), signed_json(path, caller, body));
        let denied = v5_json(post("info-no-policy", PATH, BODY).await, StatusCode::FORBIDDEN);
        assert_eq!(denied.as_object().unwrap().len(), 1);
        let error = denied.to_string();
        for private in [
            "private-source",
            "vector-test",
            "preview.v1",
            "GetVectors",
            "QueryVectors",
            "matches",
            "metadata",
        ] {
            assert!(!error.contains(private));
        }

        // Each index grants exactly one action. Even a plain query with metadata
        // omitted must authorize the source read on the very same index.
        let get = json!({"Effect":"Allow","Action":"s3vectors:GetVectors","Resource":ARN});
        let query = json!({"Effect":"Allow","Action":"s3vectors:QueryVectors","Resource":ARN});
        let other = PATH.replace("preview.v1", "preview.v2");
        let mut elsewhere = query.clone();
        elsewhere["Resource"] = json!(ARN.replace("preview.v1", "preview.v2"));
        iam.set_policy(CALLER, policy(json!([get, elsewhere]))).await.unwrap();
        v5_json(post(CALLER, CHECK, KEYS).await, StatusCode::NOT_FOUND);
        let rich = br#"{"key":"different","topK":5,"filter":{"kind":"internal"},"returnMetadata":true}"#;
        for path in [PATH, other.as_str()] {
            for body in [BODY, rich] {
                assert_eq!(v5_json(post(CALLER, path, body).await, StatusCode::FORBIDDEN), denied);
            }
        }

        for action in ["s3vectors:GetVectors", "s3vectors:QueryVectors"] {
            iam.set_policy(CALLER, policy(json!([get, query]))).await.unwrap();
            v5_json(post(CALLER, PATH, BODY).await, StatusCode::NOT_FOUND);
            let sibling = PATH.replace("vector-test", "vector-other");
            assert_eq!(v5_json(post(CALLER, &sibling, BODY).await, StatusCode::FORBIDDEN), denied);
            iam.set_policy(CALLER, policy(json!([get, query, {"Effect":"Deny","Action":action,"Resource":ARN}])))
                .await
                .unwrap();
            assert_eq!(v5_json(post(CALLER, PATH, BODY).await, StatusCode::FORBIDDEN), denied);
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_vector_query_checks_signed_body_limits_and_rejects_ambiguous_queries() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-vector-query-body", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let send = |request| answer(edge.clone(), request);
        let post = |body: &[u8]| send(signed_json(PATH, ROOT, body));
        for invalid in [
            r#"["source",1]"#,
            r#"{"keys":["source"]}"#,
            r#"{"key":"a","key":"b","topK":1}"#,
            r#"{"key":"","topK":1}"#,
            r#"{"key":"a","topK":0}"#,
            r#"{"key":"a","topK":10001}"#,
            r#"{"key":"a","topK":1,"queryVector":{"float32":[1]}}"#,
            r#"{"key":"a","topK":1,"returnData":true}"#,
            r#"{"key":"a","topK":1,"text":["title","hello"]}"#,
            r#"{"key":"a","topK":1,"text":{"metadataKey":"title","text":"hello","weight":2}}"#,
            r#"{"key":"a","topK":1,"filter":{}}"#,
            r#"{"key":"a","topK":1,"filter":{"$and":[{"kind":"a","\u006bind":"b"}]}}"#,
            r#"{"key":"a","topK":1,"pageSize":-1}"#,
            r#"{"key":"a","topK":1,"pageToken":null}"#,
        ] {
            v5_json(post(invalid.as_bytes()).await, StatusCode::BAD_REQUEST);
        }
        let bad_cursor = br#"{"key":"a","topK":1,"pageToken":"forged-token"}"#;
        for caller in [ROOT, "info-no-policy"] {
            let response = v5_json(send(signed_json(PATH, caller, bad_cursor)).await, StatusCode::BAD_REQUEST);
            assert_eq!(response["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
            assert!(!response.to_string().contains("forged-token"));
        }
        for path in [
            PATH.replace("vector-test", "vector.test"),
            PATH.replace("preview.v1", "preview%2Ev1"),
        ] {
            v5_json(send(signed_json(&path, ROOT, BODY)).await, StatusCode::BAD_REQUEST);
        }
        for (query, secret, status) in [
            ("pageSize=1", ROOT_SECRET, StatusCode::BAD_REQUEST),
            ("", "wrong-secret", StatusCode::UNAUTHORIZED),
        ] {
            let mut request = signed_body_request(Method::POST, PATH, query, ROOT, secret, Bytes::from_static(BODY));
            request
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            v5_json(send(request).await, status);
        }
        let mut changed = signed_json(PATH, ROOT, BODY);
        *changed.body_mut() = Full::new(Bytes::from_static(br#"{"key":"private-source","topK":2}"#));
        v5_json(send(changed).await, StatusCode::BAD_REQUEST);

        let mut boundary = serde_json::to_vec(&json!({
            "key":"界".repeat(1024), "topK":10000, "pageSize":501,
            "text":{"metadataKey":"title","text":"查询 +%"}
        }))
        .unwrap();
        boundary.resize(1024 * 1024, b' ');
        v5_json(post(&boundary).await, StatusCode::NOT_FOUND);
        boundary.push(b' ');
        v5_json(post(&boundary).await, StatusCode::PAYLOAD_TOO_LARGE);
        v5_json(send(signed_json(CHECK, ROOT, BODY)).await, StatusCode::BAD_REQUEST);
        let wrong = answer(edge, signed(PATH, "", "localhost", ROOT, ROOT_SECRET, Signed::Header)).await;
        assert_eq!(wrong.1[ALLOW], "POST");
        v5_json(wrong, StatusCode::METHOD_NOT_ALLOWED);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_vector_query_and_key_checks_can_be_disabled_independently() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-vector-query-rollout", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        for (engine, disabled) in [
            ("true", Some("QueryVectorsByKey")),
            ("true", Some("CheckVectorKeys")),
            ("false", None),
        ] {
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = true;
            if let Some(method) = disabled {
                config.admin_v5_disabled_methods = vec![method.into()];
            }
            let edge = temp_env::with_vars([(rustfs_config::ENV_S3VECTORS_ENABLE, Some(engine))], || {
                assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap()
            });
            let caps = signed("/rustfs/admin/v5/apiCapabilities", "", "localhost", ROOT, ROOT_SECRET, Signed::Header);
            let caps = v5_json(answer(edge.clone(), caps).await, StatusCode::OK);
            for (method, path, body) in [("QueryVectorsByKey", PATH, BODY), ("CheckVectorKeys", CHECK, KEYS)] {
                let active = engine == "true" && Some(method) != disabled;
                assert_eq!(caps["methods"].as_array().unwrap().iter().any(|name| name == method), active);
                let expected = if active {
                    StatusCode::FORBIDDEN
                } else {
                    StatusCode::NOT_FOUND
                };
                v5_json(answer(edge.clone(), signed_json(path, "info-no-policy", body)).await, expected);
            }
        }
    });
}
