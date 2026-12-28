// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::{
    ENV_S3_STACK, GATEWAY, USER_SECRET_KEY, common, create_bucket_in_the_store, create_user_allowed_on_one_bucket, s3_client,
    server_builder,
};
use aws_sdk_s3::types::{
    BucketLifecycleConfiguration, ExpirationStatus, LifecycleExpiration, LifecycleRule, LifecycleRuleFilter,
};
use http::header::{CONTENT_TYPE, ETAG, HOST, IF_MATCH};
use http::{Method, StatusCode};
use rustfs::app::context::get_global_app_context;
use rustfs::embedded::{RustFSServer, find_available_port};
use rustfs_ecstore::api::bucket::metadata_sys::HourlyLifecycleConfiguration;
use rustfs_ecstore::api::error::is_err_object_not_found;
use rustfs_ecstore::api::object::{ObjectOptions, PutObjReader};
use rustfs_storage_api::{ObjectIO, ObjectOperations};
use sha2::{Digest, Sha256};
use std::time::Duration;
use time::OffsetDateTime;

const BUCKET: &str = "runner-hourly-cache";
const READER: &str = "hourlyreader";
const WRITER: &str = "hourlywriter";
const RULES: &[u8] =
    br#"{"version":1,"rules":[{"id":"runner-cache","status":"Enabled","hours":6,"filter":{"prefix":"cache/"}}]}"#;

async fn request(
    client: &reqwest::Client,
    endpoint: &str,
    method: Method,
    bucket: &str,
    access_key: &str,
    revision: Option<&http::HeaderValue>,
) -> reqwest::Response {
    send_request(client, endpoint, method, bucket, access_key, revision, false).await
}

async fn send_request(
    client: &reqwest::Client,
    endpoint: &str,
    method: Method,
    bucket: &str,
    access_key: &str,
    revision: Option<&http::HeaderValue>,
    change_signed_payload: bool,
) -> reqwest::Response {
    let uri: http::Uri = format!("{endpoint}/rustfs/admin/v4/buckets/{bucket}/lifecycle/hourly")
        .parse()
        .expect("admin route URI");
    let body = if method == Method::PUT { RULES } else { &[] };
    let mut request = http::Request::builder()
        .method(method.clone())
        .uri(&uri)
        .header(HOST, uri.authority().expect("admin host").as_str())
        .header(
            "x-amz-content-sha256",
            hex_simd::encode_to_string(Sha256::digest(body), hex_simd::AsciiCase::Lower),
        );
    if let Some(revision) = revision {
        request = request.header(IF_MATCH, revision);
    }
    if !body.is_empty() {
        request = request.header(CONTENT_TYPE, "application/json");
    }
    let request = request.body(()).expect("admin request");
    let signed = rustfs_signer::try_sign_v4(request, body.len() as i64, access_key, USER_SECRET_KEY, "", "us-east-1")
        .expect("sign admin request");
    let mut body = body.to_vec();
    if change_signed_payload {
        let hours = body
            .iter_mut()
            .find(|byte| **byte == b'6')
            .expect("fixture has a six-hour duration");
        *hours = b'2';
    }
    client
        .request(method, uri.to_string())
        .headers(signed.into_parts().0.headers)
        .body(body)
        .send()
        .await
        .expect("hourly lifecycle HTTP response")
}

#[test]
fn hourly_lifecycle_gateway_configures_and_reclaims_existing_objects() {
    temp_env::with_var(ENV_S3_STACK, GATEWAY, || {
        common::run_embedded_test(|| async {
            let management_port = find_available_port().expect("a free management port");
            let server = server_builder()
                .management_address(format!("127.0.0.1:{management_port}"))
                .build()
                .await
                .expect("start embedded server with separate management listener");
            hourly_lifecycle_gateway_round_trip(&server).await;
            server.shutdown().await;
        });
    });
}

async fn hourly_lifecycle_gateway_round_trip(server: &RustFSServer) {
    create_bucket_in_the_store(BUCKET).await;
    create_bucket_in_the_store("other-hourly-cache").await;
    create_user_allowed_on_one_bucket(READER, "s3:GetLifecycleConfiguration", BUCKET).await;
    create_user_allowed_on_one_bucket(WRITER, "s3:PutLifecycleConfiguration", BUCKET).await;
    let endpoint = server.management_endpoint().expect("management listener");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("admin HTTP client");
    let store = get_global_app_context().expect("embedded app context").object_store();
    let old = ObjectOptions {
        mod_time: Some(OffsetDateTime::now_utc() - time::Duration::hours(7)),
        ..Default::default()
    };
    for key in ["cache/expired", "outside/old"] {
        let mut data = PutObjReader::from_vec(b"cache data".to_vec());
        store.put_object(BUCKET, key, &mut data, &old).await.expect("seed old object");
    }

    let empty = request(&client, &endpoint, Method::GET, BUCKET, READER, None).await;
    assert_eq!(empty.status(), StatusCode::OK);
    let revision = empty.headers()[ETAG].clone();
    assert!(
        empty
            .json::<HourlyLifecycleConfiguration>()
            .await
            .expect("empty policy")
            .rules
            .is_empty()
    );
    assert_eq!(
        request(&client, &endpoint, Method::GET, "other-hourly-cache", READER, None)
            .await
            .status(),
        StatusCode::FORBIDDEN,
    );
    assert_eq!(
        request(&client, &endpoint, Method::PUT, BUCKET, READER, Some(&revision))
            .await
            .status(),
        StatusCode::FORBIDDEN,
    );

    let updated = request(&client, &endpoint, Method::PUT, BUCKET, WRITER, Some(&revision)).await;
    let status = updated.status();
    let updated_revision = updated.headers().get(ETAG).cloned();
    let body = updated.bytes().await.expect("configuration response body");
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let updated_revision = updated_revision.expect("updated configuration revision");
    let config: HourlyLifecycleConfiguration = serde_json::from_slice(&body).expect("written policy");
    assert_eq!(config.rules[0].hours, 6);
    let tampered = send_request(&client, &endpoint, Method::PUT, BUCKET, WRITER, Some(&updated_revision), true).await;
    assert_eq!(tampered.status(), StatusCode::BAD_REQUEST);
    let rejection = tampered.text().await.expect("payload rejection response");
    assert!(rejection.contains("XAmzContentSHA256Mismatch"), "{rejection}");
    assert_eq!(
        request(&client, &endpoint, Method::PUT, BUCKET, WRITER, Some(&revision))
            .await
            .status(),
        StatusCode::PRECONDITION_FAILED,
    );

    let s3 = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
    let written = s3
        .put_object()
        .bucket(BUCKET)
        .key("cache/new")
        .body(b"new cache".to_vec().into())
        .send()
        .await
        .expect("write new object");
    let head = s3
        .head_object()
        .bucket(BUCKET)
        .key("cache/new")
        .send()
        .await
        .expect("read new object metadata");
    assert_eq!(written.expiration(), head.expiration());
    assert!(
        head.expiration()
            .is_some_and(|expiry| expiry.contains("rule-id=\"runner-cache\""))
    );

    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match store
                .get_object_info(BUCKET, "cache/expired", &ObjectOptions::default())
                .await
            {
                Err(error) if is_err_object_not_found(&error) => break,
                Err(error) => panic!("read expired object: {error}"),
                Ok(_) => tokio::time::sleep(Duration::from_millis(30)).await,
            }
        }
    })
    .await
    .expect("existing eligible object is removed from the store");
    store
        .get_object_info(BUCKET, "outside/old", &ObjectOptions::default())
        .await
        .expect("unmatched old object survives");

    let standard_rule = LifecycleRule::builder()
        .id("standard")
        .status(ExpirationStatus::Enabled)
        .filter(LifecycleRuleFilter::builder().prefix("daily/").build())
        .expiration(LifecycleExpiration::builder().days(1).build())
        .build()
        .expect("standard rule");
    let standard = BucketLifecycleConfiguration::builder()
        .rules(standard_rule)
        .build()
        .expect("standard policy");
    s3.put_bucket_lifecycle_configuration()
        .bucket(BUCKET)
        .lifecycle_configuration(standard)
        .send()
        .await
        .expect("write daily rules");
    s3.delete_bucket_lifecycle()
        .bucket(BUCKET)
        .send()
        .await
        .expect("delete daily rules");
    let read = request(&client, &endpoint, Method::GET, BUCKET, READER, None).await;
    assert_eq!(read.status(), StatusCode::OK);
    assert_eq!(read.json::<HourlyLifecycleConfiguration>().await.expect("read hourly policy"), config);
}
