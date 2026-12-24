// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::{
    GATEWAY, ROOT_ACCESS_KEY, ROOT_SECRET_KEY, USER_SECRET_KEY, bucket_exists_in_the_store, create_user_allowed_on_one_bucket,
    create_user_without_a_policy, refusal, s3_client, with_stack,
};
use http::{Method, StatusCode, header::HOST};
use rustfs::embedded::RustFSServer;
use rustfs_bucket_engine::{CREATE_BUCKET_ENGINE_HEADER, ENGINE_OPERATION_QUERY};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;

const BUCKET: &str = "gateway-kv-cache";
const READER: &str = "gatewaykvreader";
const DENIED: &str = "gatewaykvdenied";

async fn engine_post(
    client: &reqwest::Client,
    endpoint: &str,
    user: &str,
    operation: &str,
    body: &'static [u8],
) -> reqwest::Response {
    let uri: http::Uri = format!("{endpoint}/{BUCKET}?{ENGINE_OPERATION_QUERY}={operation}")
        .parse()
        .expect("bucket operation URI");
    let request = http::Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .header(HOST, uri.authority().expect("endpoint host").as_str())
        .header(
            "x-amz-content-sha256",
            hex_simd::encode_to_string(Sha256::digest(body), hex_simd::AsciiCase::Lower),
        )
        .body(())
        .expect("bucket operation request");
    let signed = rustfs_signer::try_sign_v4(request, body.len() as i64, user, USER_SECRET_KEY, "", "us-east-1")
        .expect("sign bucket operation");
    client
        .post(uri.to_string())
        .headers(signed.into_parts().0.headers)
        .body(body)
        .send()
        .await
        .expect("bucket operation response")
}

#[test]
fn kv_cache_build_and_signed_bucket_operations() {
    with_stack(GATEWAY, kv_cache_round_trip);
}

async fn kv_cache_round_trip(server: RustFSServer) {
    let endpoint = server.endpoint();
    let root = s3_client(&endpoint, ROOT_ACCESS_KEY, ROOT_SECRET_KEY);
    let created = root
        .create_bucket()
        .bucket(BUCKET)
        .customize()
        .mutate_request(|request| {
            request.headers_mut().insert(CREATE_BUCKET_ENGINE_HEADER, "kv-cache");
        })
        .send()
        .await;
    // Keep the default and full builds in the positive branch even if the feature is accidentally removed.
    if !cfg!(any(feature = "default", feature = "full", feature = "bucket-engines")) {
        let error = created.expect_err("a build without KV support must refuse the binding");
        assert_eq!(refusal(&error), (Some("InvalidArgument".to_owned()), Some(400)));
        assert!(!bucket_exists_in_the_store(BUCKET).await);
        server.shutdown().await;
        return;
    }
    created.expect("create an explicitly bound KV cache bucket");
    create_user_allowed_on_one_bucket(READER, "s3:GetObject", BUCKET).await;
    create_user_without_a_policy(DENIED).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("bucket operation client");

    // Binding publication schedules a local attach. Only its transient unavailability is retryable.
    let placement = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let response = engine_post(&client, &endpoint, READER, "placement-view", b"").await;
            if response.status() != StatusCode::SERVICE_UNAVAILABLE {
                break response;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("KV engine attached");
    assert_eq!(placement.status(), StatusCode::OK);
    let placement: Value = placement.json().await.expect("placement document");
    assert_eq!(placement["replicas"], 1);
    assert!(placement["nodes"][0]["drives"].as_u64().is_some_and(|drives| drives > 0));

    let query = br#"{"keys":["absent"]}"#;
    let response = engine_post(&client, &endpoint, READER, "prefix-query", query).await;
    assert_eq!(response.status(), StatusCode::OK);
    let report: Value = response.json().await.expect("prefix query report");
    assert_eq!(report["hits"], 0);
    assert_eq!(report["present"], json!([false]));

    for (operation, body) in [("placement-view", b"".as_slice()), ("prefix-query", query.as_slice())] {
        let refused = engine_post(&client, &endpoint, DENIED, operation, body).await;
        assert_eq!(refused.status(), StatusCode::FORBIDDEN, "{operation}");
        assert!(refused.text().await.expect("S3 error").contains("<Code>AccessDenied</Code>"));
    }
    server.shutdown().await;
}
