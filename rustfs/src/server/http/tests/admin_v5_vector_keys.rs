// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{signed_json, v5_json};
use super::admin_v5_users::policy;
use super::*;
use crate::server::gateway_handlers::test_support::{signed_body_request, signed_streaming_trailer_request};
use http::header::{ALLOW, CONTENT_LENGTH, CONTENT_TYPE};
use http_body_util::Full;
use serde_json::{Value, json};

const CHECK: &str = "/rustfs/admin/v5/vectorBuckets/vector-test/indexes/preview.v1/vectors:checkKeys";
const ARN: &str = "arn:aws:s3vectors:us-east-1::bucket/vector-test/index/preview.v1";
const BODY: &[u8] = br#"{"keys":["private-key"]}"#;
const READER: &str = "info-unrelated";
const WRITER: &str = "info-allowed";

#[test]
#[serial_test::serial]
fn admin_v5_vector_keys_authorize_the_exact_native_index_before_disclosing_absence() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-vector-iam", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let read = json!({"Effect":"Allow","Action":"s3vectors:GetVectors","Resource":ARN,
            "Condition":{"StringEquals":{"aws:RequestedRegion":"us-east-1"}}});
        iam.set_policy(READER, policy(json!([read]))).await.unwrap();
        iam.set_policy(
            WRITER,
            policy(json!([
                {"Effect":"Allow","Action":"s3vectors:PutVectors","Resource":ARN},
                {"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::vector-test/*"}
            ])),
        )
        .await
        .unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let check = |caller: &str, path: &str| answer(edge.clone(), signed_json(path, caller, BODY));
        // No vectors need to be provisioned: only a caller with native read
        // permission on this index may distinguish absence from denial.
        let denied = v5_json(check(WRITER, CHECK).await, StatusCode::FORBIDDEN);
        assert_eq!(denied.as_object().unwrap().len(), 1);
        for private in [
            "private-key",
            "preview.v1",
            "vector-test",
            "present",
            "matchCount",
            "metadata",
            "GetVectors",
        ] {
            assert!(!denied.to_string().contains(private));
        }
        for path in [
            CHECK.replace("preview.v1", "preview.v2"),
            CHECK.replace("vector-test", "vector-other"),
        ] {
            assert_eq!(v5_json(check(READER, &path).await, StatusCode::FORBIDDEN), denied);
        }
        v5_json(check(READER, CHECK).await, StatusCode::NOT_FOUND);
        let (_peer_dir, _peer_store, peer_slot) = isolated_admin_peer().await;
        let peer = assemble_s3_stack(&config, None, assembly(peer_slot)).unwrap();
        assert_eq!(
            v5_json(answer(peer, signed_json(CHECK, READER, BODY)).await, StatusCode::FORBIDDEN),
            denied
        );
        v5_json(check(READER, CHECK).await, StatusCode::NOT_FOUND);
        iam.set_policy(
            READER,
            policy(json!([read, {"Effect":"Deny","Action":"s3vectors:GetVectors","Resource":ARN}])),
        )
        .await
        .unwrap();
        assert_eq!(v5_json(check(READER, CHECK).await, StatusCode::FORBIDDEN), denied);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_vector_keys_validate_the_signed_json_and_literal_path() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-vector-json", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let send = |request| answer(edge.clone(), request);
        for invalid in [
            r#"{}"#,
            r#"[["private-key"]]"#,
            r#"{"keys":[]}"#,
            r#"{"keys":[""]}"#,
            r#"{"keys":["abc","\u0061bc"]}"#,
            r#"{"keys":["one"],"keys":["two"]}"#,
            r#"{"keys":["one",null]}"#,
            r#"{"keys":["one"],"returnData":true}"#,
        ] {
            v5_json(send(signed_json(CHECK, ROOT, invalid.as_bytes())).await, StatusCode::BAD_REQUEST);
        }
        for path in [
            CHECK.replace("vector-test", "ve"),
            CHECK.replace("vector-test", "vector.test"),
            CHECK.replace("vector-test", "%76ector-test"),
            CHECK.replace("preview.v1", "Preview"),
            CHECK.replace("preview.v1", "preview%2Ev1"),
            CHECK.replace("preview.v1", &"i".repeat(64)),
        ] {
            v5_json(send(signed_json(&path, ROOT, BODY)).await, StatusCode::BAD_REQUEST);
        }
        let mut keys = vec![
            "界".repeat(1024),
            "A".into(),
            "a".into(),
            "+".into(),
            "%2B".into(),
            " ".into(),
        ];
        keys.extend((keys.len()..500).map(|n| format!("{}-{n}", "界".repeat(12))));
        let body = serde_json::to_vec(&json!({"keys":keys})).unwrap();
        assert!(body.len() > 16 * 1024);
        // The larger body budget and 500-key admission belong only to this
        // operation. All 500 literal keys pass validation before index lookup.
        v5_json(send(signed_json(CHECK, ROOT, &body)).await, StatusCode::NOT_FOUND);
        keys.push("extra".into());
        for invalid in [json!({"keys":keys}), json!({"keys":["界".repeat(1025)]})] {
            let bytes = serde_json::to_vec(&invalid).unwrap();
            v5_json(send(signed_json(CHECK, ROOT, &bytes)).await, StatusCode::BAD_REQUEST);
        }
        for (query, secret, expected) in [
            ("view=FULL", ROOT_SECRET, StatusCode::BAD_REQUEST),
            ("", "wrong-secret", StatusCode::UNAUTHORIZED),
        ] {
            let mut request = signed_body_request(Method::POST, CHECK, query, ROOT, secret, Bytes::from_static(BODY));
            request
                .headers_mut()
                .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            v5_json(send(request).await, expected);
        }
        let mut tampered = signed_json(CHECK, ROOT, BODY);
        *tampered.body_mut() = Full::new(Bytes::from_static(br#"{"keys":["private-kex"]}"#));
        v5_json(send(tampered).await, StatusCode::BAD_REQUEST);
        let mut text = signed_json(CHECK, ROOT, BODY);
        text.headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        v5_json(send(text).await, StatusCode::BAD_REQUEST);
        let unsigned = signed_request_with_headers(Signed::Header, Method::POST, CHECK, "", ROOT, ROOT_SECRET, HeaderMap::new());
        let mut unsigned = unsigned.map(|_| Full::new(Bytes::from_static(BODY)));
        unsigned
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        unsigned.headers_mut().insert(CONTENT_LENGTH, HeaderValue::from(BODY.len()));
        v5_json(send(unsigned).await, StatusCode::BAD_REQUEST);

        // This fixture signs the supplied canonical path verbatim. The wire
        // path still carries an unescaped action delimiter.
        let stream = signed_streaming_trailer_request(
            Method::POST,
            &CHECK.replace(':', "%3A"),
            "",
            ROOT,
            ROOT_SECRET,
            BODY.len() as u64,
            "x-amz-checksum-crc32",
        );
        let checksum = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, BODY)
            .unwrap()
            .encoded;
        let wire = format!(
            "{:x}\r\n{}\r\n0\r\nx-amz-checksum-crc32:{checksum}\r\n\r\n",
            BODY.len(),
            std::str::from_utf8(BODY).unwrap()
        );
        let len = wire.len();
        let mut stream = stream.map(|_| Full::new(Bytes::from(wire)));
        *stream.uri_mut() = CHECK.parse().unwrap();
        stream
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        stream.headers_mut().insert(CONTENT_LENGTH, HeaderValue::from(len));
        v5_json(send(stream).await, StatusCode::BAD_REQUEST);
        let wrong = answer(edge, signed(CHECK, "", "localhost", ROOT, ROOT_SECRET, Signed::Header)).await;
        assert_eq!(wrong.1[ALLOW], "POST");
        v5_json(wrong, StatusCode::METHOD_NOT_ALLOWED);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_vector_keys_follow_method_and_engine_rollbacks_without_changing_v4() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-vector-rollout", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        for (engine, disabled) in [("true", false), ("true", true), ("false", false)] {
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = true;
            if disabled {
                config.admin_v5_disabled_methods = vec!["CheckVectorKeys".into()];
            }
            let edge = temp_env::with_vars([(rustfs_config::ENV_S3VECTORS_ENABLE, Some(engine))], || {
                assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap()
            });
            let active = engine == "true" && !disabled;
            let caps = signed("/rustfs/admin/v5/apiCapabilities", "", "localhost", ROOT, ROOT_SECRET, Signed::Header);
            let caps = v5_json(answer(edge.clone(), caps).await, StatusCode::OK);
            assert_eq!(caps["methods"].as_array().unwrap().iter().any(|m| m == "CheckVectorKeys"), active);
            let expected = if active {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::NOT_FOUND
            };
            v5_json(answer(edge.clone(), signed_json(CHECK, "info-no-policy", BODY)).await, expected);
            let legacy = signed_json(
                "/rustfs/admin/v4/account/permissions",
                "info-allowed",
                br#"{"checks":[{"id":"server","action":"admin:ServerInfo"}]}"#,
            );
            let (status, _, bytes) = answer(edge, legacy).await;
            assert_eq!(status, StatusCode::OK);
            let legacy: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(legacy["results"][0]["decision"], "allowed");
        }
    });
}
