// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::{
    GATEWAY, ROOT_ACCESS_KEY, ROOT_SECRET_KEY, USER_SECRET_KEY, bucket_exists_in_the_store, create_user_allowed_on_one_bucket,
    create_user_without_a_policy, get_global_app_context, refusal, s3_client, with_stack,
};
use http::{Method, StatusCode, header::HOST};
use rustfs::embedded::RustFSServer;
use rustfs_bucket_engine::{CREATE_BUCKET_ENGINE_HEADER, ENGINE_OPERATION_QUERY};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;

const BUCKET: &str = "gateway-kv-cache";
const READER: &str = "gatewaykvreader";
const BUCKET_ONLY: &str = "gatewaykvbucketonly";
const SCOPED: &str = "gatewaykvscoped";
const DENIED: &str = "gatewaykvdenied";

async fn create_user_with_policy_document(access_key: &str, document: Value) {
    create_user_without_a_policy(access_key).await;
    let bytes = serde_json::to_vec(&document).expect("serialize policy");
    let policy = rustfs_policy::policy::Policy::parse_config(&bytes).expect("parse policy");
    let iam = get_global_app_context().expect("embedded server context").iam().handle();
    iam.set_policy(access_key, policy).await.expect("store policy");
    iam.policy_db_set(access_key, rustfs_iam::store::UserType::Reg, false, access_key)
        .await
        .expect("attach policy");
}

fn batch_write_body(items: &[(&str, &[u8])]) -> Vec<u8> {
    let header = json!({
        "items": items
            .iter()
            .map(|(key, value)| json!({"key": key, "size": value.len()}))
            .collect::<Vec<_>>()
    });
    let header = serde_json::to_vec(&header).expect("serialize write header");
    let mut body = Vec::from((header.len() as u32).to_le_bytes());
    body.extend_from_slice(&header);
    for (_, value) in items {
        body.extend_from_slice(value);
    }
    body
}

async fn engine_post_with_secret(
    client: &reqwest::Client,
    endpoint: &str,
    user: &str,
    secret: &str,
    operation: &str,
    body: &[u8],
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
    let signed =
        rustfs_signer::try_sign_v4(request, body.len() as i64, user, secret, "", "us-east-1").expect("sign bucket operation");
    client
        .post(uri.to_string())
        .headers(signed.into_parts().0.headers)
        .body(body.to_vec())
        .send()
        .await
        .expect("bucket operation response")
}

async fn engine_post(client: &reqwest::Client, endpoint: &str, user: &str, operation: &str, body: &[u8]) -> reqwest::Response {
    engine_post_with_secret(client, endpoint, user, USER_SECRET_KEY, operation, body).await
}

#[test]
fn kv_cache_build_and_signed_bucket_operations() {
    with_stack(GATEWAY, kv_cache_round_trip);
}

async fn ghsa_mrjp_assert_kv_cache_custom_operations_enforce_object_denies(client: &reqwest::Client, endpoint: &str) {
    // Seed a protected secret entry as root.
    let seed = batch_write_body(&[("secret/page", b"classified")]);
    let seeded = engine_post_with_secret(client, endpoint, ROOT_ACCESS_KEY, ROOT_SECRET_KEY, "batch-write", &seed).await;
    assert_eq!(seeded.status(), StatusCode::OK);

    // Bucket-ARN-only grant permits bucket-scoped `placement-view` but not object-scoped `prefix-query`.
    let view = engine_post(client, endpoint, BUCKET_ONLY, "placement-view", b"").await;
    assert_eq!(view.status(), StatusCode::OK);
    let refused_object = engine_post(client, endpoint, BUCKET_ONLY, "prefix-query", br#"{"keys":["absent"]}"#).await;
    assert_eq!(refused_object.status(), StatusCode::FORBIDDEN);

    // Scoped caller has bucket-wide object Allow (`bucket/*`) and explicit object Deny (`bucket/secret/*`).
    let allowed_write = batch_write_body(&[("public/page", b"public-v1")]);
    let resp = engine_post(client, endpoint, SCOPED, "batch-write", &allowed_write).await;
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = engine_post(client, endpoint, SCOPED, "batch-read", br#"{"keys":["public/page"]}"#).await;
    assert_eq!(resp.status(), StatusCode::OK);

    for (op, body) in [
        ("prefix-query", br#"{"keys":["secret/page"]}"#.to_vec()),
        ("prefix-query", br#"{"keys":["public/page","secret/page"]}"#.to_vec()),
        ("batch-read", br#"{"keys":["secret/page"]}"#.to_vec()),
        ("batch-read", br#"{"keys":["public/page","secret/page"]}"#.to_vec()),
        ("batch-write", batch_write_body(&[("secret/page", b"tampered")])),
        (
            "batch-write",
            batch_write_body(&[("public/never-written", b"partial"), ("secret/page", b"tampered")]),
        ),
    ] {
        let refused = engine_post(client, endpoint, SCOPED, op, &body).await;
        assert_eq!(refused.status(), StatusCode::FORBIDDEN, "expected 403 for {op}");
        assert!(refused.text().await.expect("S3 error").contains("<Code>AccessDenied</Code>"));
    }

    for unsafe_key in ["", "/", "/secret/page", "secret/../public", "../other/public"] {
        let bad_query = serde_json::to_vec(&json!({"keys": [unsafe_key]})).expect("bad query");
        let refused = engine_post(client, endpoint, SCOPED, "prefix-query", &bad_query).await;
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST, "unsafe key {unsafe_key:?}");
    }

    // Confirm zero partial writes and intact secret bytes.
    let verify_query = engine_post_with_secret(
        client,
        endpoint,
        ROOT_ACCESS_KEY,
        ROOT_SECRET_KEY,
        "prefix-query",
        br#"{"keys":["secret/page","public/never-written"]}"#,
    )
    .await;
    assert_eq!(verify_query.status(), StatusCode::OK);
    let report: Value = verify_query.json().await.expect("verify prefix query");
    assert_eq!(report["present"], json!([true, false]));

    let verify_read = engine_post_with_secret(
        client,
        endpoint,
        ROOT_ACCESS_KEY,
        ROOT_SECRET_KEY,
        "batch-read",
        br#"{"keys":["secret/page"]}"#,
    )
    .await;
    assert_eq!(verify_read.status(), StatusCode::OK);
    let raw = verify_read.bytes().await.expect("batch-read bytes");
    let header_len = u32::from_le_bytes(raw[..4].try_into().expect("header len")) as usize;
    assert_eq!(&raw[4 + header_len..], b"classified");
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
    create_user_with_policy_document(
        READER,
        json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["s3:GetObject"],
                "Resource": [
                    format!("arn:aws:s3:::{BUCKET}"),
                    format!("arn:aws:s3:::{BUCKET}/*"),
                ],
            }],
        }),
    )
    .await;
    create_user_allowed_on_one_bucket(BUCKET_ONLY, "s3:GetObject", BUCKET).await;
    create_user_with_policy_document(
        SCOPED,
        json!({
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetObject", "s3:PutObject"],
                    "Resource": [
                        format!("arn:aws:s3:::{BUCKET}"),
                        format!("arn:aws:s3:::{BUCKET}/*"),
                    ],
                },
                {
                    "Effect": "Deny",
                    "Action": ["s3:GetObject", "s3:PutObject"],
                    "Resource": [format!("arn:aws:s3:::{BUCKET}/secret/*")],
                },
            ],
        }),
    )
    .await;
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

    ghsa_mrjp_assert_kv_cache_custom_operations_enforce_object_denies(&client, &endpoint).await;
    server.shutdown().await;
}
