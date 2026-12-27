// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::{handlers::admin_v5::response, operation::test_support::TestRequest};
use http::{Method, header};
use proptest::prelude::*;
use serde_json::{Value, json};

#[tokio::test]
async fn checked_destroy_rejects_query_confirmation_and_replay_options() {
    let etag = format!("\"{}\"", "a".repeat(64));
    for (query, body, valid) in [
        ("", json!({"etag":etag,"confirmKeyId":"test"}), true),
        ("?confirmKeyId=test", json!({"etag":etag,"confirmKeyId":"test"}), false),
        ("", json!({"etag":etag}), false),
        ("", json!({"confirmKeyId":"test"}), false),
        ("", json!({"etag":etag,"confirmKeyId":true}), false),
        ("", json!({"etag":etag,"confirmKeyId":"test","forceImmediate":true}), false),
        ("", json!({"etag":etag,"confirmKeyId":"test","requestId":"replay"}), false),
    ] {
        let mut req = TestRequest::new(Method::POST, format!("/rustfs/admin/v5/kmsKeys/test:destroy{query}"))
            .header("content-type", "application/json")
            .body(body.to_string())
            .build();
        assert_eq!(read_limited_json_body::<Destroy>(&mut req, 16 * 1024).await.is_ok(), valid);
    }
}

#[tokio::test]
async fn generate_data_key_requires_one_explicit_spec_and_a_unique_string_map() {
    for spec in ["AES_128", "AES_256", "CHACHA20"] {
        let parsed: Generate =
            serde_json::from_value(json!({"keySpec":spec,"encryptionContext":{"purpose":"test"}})).expect("valid context");
        assert_eq!(parsed.encryption_context["purpose"], "test");
    }
    for body in [
        json!({}),
        json!({"keySpec":"Aes128"}),
        json!({"keySpec":"AES_256","encryptionContext":null}),
        json!({"keySpec":"AES_256","encryptionContext":{"x":12}}),
        json!({"keySpec":"AES_256","keyId":"another"}),
        json!({"keySpec":"AES_256","requestId":"replay"}),
    ] {
        assert!(serde_json::from_value::<Generate>(body).is_err());
    }
    let mut req = TestRequest::new(Method::POST, "/rustfs/admin/v5/kmsKeys/test:generateDataKey?requestId=replay")
        .header("content-type", "application/json")
        .body(r#"{"keySpec":"AES_256"}"#)
        .build();
    assert!(read_limited_json_body::<Generate>(&mut req, 16 * 1024).await.is_err());
}

#[tokio::test]
async fn generate_data_key_only_returns_one_uncached_response_and_checks_the_output_shape() {
    for length in [16, 32] {
        let generated = || GenerateDataKeyResponse {
            key_id: "unit".into(),
            plaintext_key: vec![0; length],
            ciphertext_blob: vec![1; 20],
        };
        assert!(data_key_response(generated(), length + 1).is_err());
        assert!(
            data_key_response(
                GenerateDataKeyResponse {
                    ciphertext_blob: Vec::new(),
                    ..generated()
                },
                length
            )
            .is_err()
        );
        let result = data_key_response(generated(), length).expect("well formed response");
        let (status, headers, mut body) = response(Ok(result)).into_parts();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        let wire = body.store_all_limited(4096).await.expect("small JSON");
        let value: Value = serde_json::from_slice(&wire).expect("JSON response");
        assert_eq!(value.as_object().expect("object").len(), 3);
        assert!(value["keyId"] == "unit");
        assert!(value["plaintextKey"] == STANDARD.encode_to_string(&vec![0; length]));
        assert!(value["ciphertextBlob"] == STANDARD.encode_to_string(&[1; 20]));
    }
}

proptest! {
    #[test]
    fn generate_data_key_rejects_repeated_context_or_spec_names(name in "[a-zA-Z0-9]{0,100}") {
        let duplicate=format!(r#"{{"keySpec":"AES_256","encryptionContext":{{"{name}":"first","{name}":"last"}}}}"#);
        prop_assert!(serde_json::from_str::<Generate>(&duplicate).is_err());
        let repeated=r#"{"keySpec":"AES_256","keySpec":"AES_128"}"#;
        prop_assert!(serde_json::from_str::<Generate>(repeated).is_err());
    }
}
