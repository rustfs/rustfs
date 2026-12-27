// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Container CORS metadata posted through the Swift API must load from the
//! stripped `swift-meta-` custom metadata keys and drive OPTIONS/object
//! response headers.

#![cfg(feature = "swift")]

use std::collections::HashMap;
use std::time::SystemTime;

use axum::http::{HeaderMap, Method, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use rustfs_credentials::Credentials;
use rustfs_data_usage::{BucketUsageInfo, DataUsageInfo};
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::container::ContainerMapper;
use rustfs_protocols::swift::cors::CorsConfig;
use rustfs_protocols::swift::handler::SwiftService;
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
use tower::ServiceExt;

mod ecstore_test_compat;
use ecstore_test_compat::{invalidate_data_usage_snapshot_cache, store_data_usage_in_backend};

type TestHttpBody = UnsyncBoxBody<Bytes, std::io::Error>;

fn keystone_credentials(project_id: &str) -> Credentials {
    let mut claims = HashMap::new();
    claims.insert("keystone_project_id".to_string(), json!(project_id));
    claims.insert("keystone_roles".to_string(), json!(["member"]));

    Credentials {
        access_key: format!("keystone:{project_id}"),
        claims: Some(claims),
        ..Default::default()
    }
}

async fn send_swift_http(
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body_bytes: &[u8],
    creds: Credentials,
) -> (StatusCode, HeaderMap) {
    let fallback = tower::service_fn(|_req: Request<TestHttpBody>| async {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::IM_A_TEAPOT)
                .body(S3Body::empty())
                .expect("fallback response"),
        )
    });
    let service = SwiftService::new(true, None, fallback);

    let mut builder = Request::builder().method(method).uri(uri);
    for &(name, value) in headers {
        builder = builder.header(name, value);
    }
    let body: TestHttpBody = UnsyncBoxBody::new(
        Full::new(Bytes::copy_from_slice(body_bytes)).map_err(|never: std::convert::Infallible| match never {}),
    );
    let req = builder.body(body).expect("build test Swift HTTP request");

    let response = KEYSTONE_CREDENTIALS
        .scope(Some(creds), async move { service.oneshot(req).await.expect("SwiftService call") })
        .await;
    let status = response.status();
    let headers = response.headers().clone();
    let _ = response.into_body().collect().await.expect("collect response body");
    (status, headers)
}

#[test]
fn container_cors_metadata_drives_preflight_and_object_headers() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_cors").build().await;
        let project_id = "corsproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let container = "cors-web";
        let bucket = ContainerMapper::default().swift_to_s3_bucket(container, project_id);
        env.make_bucket(&bucket, false).await;
        let mut usage = DataUsageInfo {
            last_update: Some(SystemTime::now()),
            usage_snapshot_complete: true,
            buckets_count: 1,
            ..Default::default()
        };
        usage.buckets_usage.insert(bucket.clone(), BucketUsageInfo::default());
        usage.bucket_sizes.insert(bucket.clone(), 0);
        usage.calculate_totals();
        store_data_usage_in_backend(usage, env.ecstore.clone())
            .await
            .expect("seed data usage snapshot");
        invalidate_data_usage_snapshot_cache().await;

        let container_path = format!("/v1/{account}/{container}");
        let (status, _) = send_swift_http(
            Method::POST,
            &container_path,
            &[
                ("x-container-meta-access-control-allow-origin", "https://example.com"),
                ("x-container-meta-access-control-max-age", "600"),
                ("x-container-meta-access-control-expose-headers", "X-Custom-Header, ETag"),
                ("x-container-meta-access-control-allow-credentials", "true"),
            ],
            &[],
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "container CORS POST succeeds");

        let config = CorsConfig::load(&account, container, &creds).await.expect("load CORS config");
        assert!(config.is_enabled(), "stored CORS metadata enables CORS");
        assert_eq!(config.allow_origin.as_deref(), Some("https://example.com"));
        assert_eq!(config.max_age, Some(600));
        assert!(config.allow_credentials);

        let (status, headers) = send_swift_http(
            Method::OPTIONS,
            &container_path,
            &[
                ("origin", "https://example.com"),
                ("access-control-request-method", "GET"),
                ("access-control-request-headers", "X-Custom-Header"),
            ],
            &[],
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "configured CORS preflight succeeds");
        assert_eq!(
            headers.get("access-control-allow-origin").and_then(|v| v.to_str().ok()),
            Some("https://example.com")
        );
        assert_eq!(
            headers.get("access-control-allow-methods").and_then(|v| v.to_str().ok()),
            Some("GET, PUT, POST, DELETE, HEAD, OPTIONS")
        );
        assert_eq!(
            headers.get("access-control-allow-headers").and_then(|v| v.to_str().ok()),
            Some("X-Custom-Header")
        );
        assert_eq!(headers.get("access-control-max-age").and_then(|v| v.to_str().ok()), Some("600"));
        assert_eq!(
            headers.get("access-control-expose-headers").and_then(|v| v.to_str().ok()),
            Some("X-Custom-Header, ETag")
        );
        assert_eq!(
            headers.get("access-control-allow-credentials").and_then(|v| v.to_str().ok()),
            Some("true")
        );

        let (status, headers) = send_swift_http(
            Method::OPTIONS,
            &container_path,
            &[("origin", "https://other.example.com")],
            &[],
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            headers.get("access-control-allow-origin").is_none(),
            "a different origin must not receive an allow-origin header"
        );

        let object_path = format!("/v1/{account}/{container}/app.js");
        let (status, _) = send_swift_http(Method::PUT, &object_path, &[("content-length", "4")], b"app!", creds.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "seed CORS object");

        let (status, headers) =
            send_swift_http(Method::GET, &object_path, &[("origin", "https://example.com")], &[], creds.clone()).await;
        assert_eq!(status, StatusCode::OK, "object GET with CORS origin succeeds");
        assert_eq!(
            headers.get("access-control-allow-origin").and_then(|v| v.to_str().ok()),
            Some("https://example.com")
        );
        assert_eq!(
            headers.get("access-control-expose-headers").and_then(|v| v.to_str().ok()),
            Some("X-Custom-Header, ETag")
        );
        assert_eq!(
            headers.get("access-control-allow-credentials").and_then(|v| v.to_str().ok()),
            Some("true")
        );

        let (status, _) = send_swift_http(
            Method::POST,
            &container_path,
            &[
                ("x-container-meta-access-control-allow-origin", "*"),
                ("x-container-meta-access-control-allow-credentials", "true"),
            ],
            &[],
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "wildcard credential CORS metadata updates");

        let wildcard_origin = "https://wild.example.com";
        let (status, headers) = send_swift_http(
            Method::OPTIONS,
            &container_path,
            &[("origin", wildcard_origin), ("access-control-request-method", "GET")],
            &[],
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers.get("access-control-allow-origin").and_then(|v| v.to_str().ok()),
            Some(wildcard_origin)
        );
        assert_eq!(
            headers.get("access-control-allow-credentials").and_then(|v| v.to_str().ok()),
            Some("true")
        );
        assert!(
            headers
                .get_all("vary")
                .iter()
                .any(|value| value.to_str().is_ok_and(|value| value.eq_ignore_ascii_case("Origin"))),
            "wildcard credentialed preflight must vary on Origin"
        );

        let (status, headers) =
            send_swift_http(Method::GET, &object_path, &[("origin", wildcard_origin)], &[], creds.clone()).await;
        assert_eq!(status, StatusCode::OK, "object GET with wildcard credentialed CORS succeeds");
        assert_eq!(
            headers.get("access-control-allow-origin").and_then(|v| v.to_str().ok()),
            Some(wildcard_origin)
        );
        assert_eq!(
            headers.get("access-control-allow-credentials").and_then(|v| v.to_str().ok()),
            Some("true")
        );
    }));
    runtime.block_on(handle).expect("CORS integration task panicked");
}
