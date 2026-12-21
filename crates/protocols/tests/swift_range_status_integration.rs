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

//! Swift Range requests that cannot be satisfied must return 416 instead of
//! silently returning the full object, including SLO/DLO aggregate GETs.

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
use rustfs_protocols::swift::dlo::{handle_dlo_get, handle_dlo_register};
use rustfs_protocols::swift::handler::{SwiftRequestBody, SwiftService};
use rustfs_protocols::swift::slo::{handle_slo_get, handle_slo_put};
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
) -> (StatusCode, HeaderMap, Bytes) {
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
    let body = response
        .into_body()
        .collect()
        .await
        .expect("collect Swift response body")
        .to_bytes();
    (status, headers, body)
}

fn headers_with_len(len: usize) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("content-length", len.to_string().parse().expect("valid content-length"));
    headers
}

#[test]
fn unsatisfiable_ranges_return_416_for_regular_slo_and_dlo_objects() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_range_status").build().await;
        let project_id = "rangestatusproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let container = "range-container";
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

        let object_path = format!("/v1/{account}/{container}/data.txt");
        let (status, _, _) =
            send_swift_http(Method::PUT, &object_path, &[("content-length", "10")], b"0123456789", creds.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "seed range object");

        let get_with_range = |range: &'static str| {
            let path = object_path.clone();
            let creds = creds.clone();
            async move { send_swift_http(Method::GET, &path, &[("range", range)], &[], creds).await }
        };

        let (status, headers, _) = get_with_range("bytes=999999-").await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "start beyond EOF returns 416");
        assert_eq!(headers.get("content-range").and_then(|v| v.to_str().ok()), Some("bytes */10"));

        let (status, headers, _) = get_with_range("bytes=10-").await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "start at EOF returns 416");
        assert_eq!(headers.get("content-range").and_then(|v| v.to_str().ok()), Some("bytes */10"));

        let (status, headers, body) = get_with_range("bytes=5-").await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(headers.get("content-range").and_then(|v| v.to_str().ok()), Some("bytes 5-9/10"));
        assert_eq!(headers.get("content-length").and_then(|v| v.to_str().ok()), Some("5"));
        assert_eq!(body.as_ref(), b"56789");

        let (status, headers, body) = get_with_range("bytes=-4").await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(headers.get("content-range").and_then(|v| v.to_str().ok()), Some("bytes 6-9/10"));
        assert_eq!(headers.get("content-length").and_then(|v| v.to_str().ok()), Some("4"));
        assert_eq!(body.as_ref(), b"6789");

        let (status, headers, body) = get_with_range("bytes=0-999").await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(headers.get("content-range").and_then(|v| v.to_str().ok()), Some("bytes 0-9/10"));
        assert_eq!(body.as_ref(), b"0123456789");

        for ignored in [
            "items=0-5",
            "bytes=abc-def",
            "bytes=5-2",
            "bytes= 0-5",
            "bytes=0-1, 4-5",
            "bytes=100-200, 0-1",
        ] {
            let (status, headers, body) = get_with_range(ignored).await;
            assert_eq!(status, StatusCode::OK, "invalid/ignored Range must return 200: {ignored}");
            assert!(headers.get("content-range").is_none(), "{ignored}");
            assert_eq!(headers.get("content-length").and_then(|v| v.to_str().ok()), Some("10"));
            assert_eq!(body.as_ref(), b"0123456789");
        }

        for huge in ["bytes=0-18446744073709551615", "bytes=-18446744073709551615"] {
            let (status, headers, body) = get_with_range(huge).await;
            assert_eq!(status, StatusCode::PARTIAL_CONTENT, "u64 range must clamp: {huge}");
            assert_eq!(headers.get("content-range").and_then(|v| v.to_str().ok()), Some("bytes 0-9/10"));
            assert_eq!(headers.get("content-length").and_then(|v| v.to_str().ok()), Some("10"));
            assert_eq!(body.as_ref(), b"0123456789");
        }

        // SLO aggregate: an unsatisfiable Range must return 416 for the aggregate size.
        let (status, slo_object_headers, _) = send_swift_http(
            Method::PUT,
            &format!("/v1/{account}/{container}/slo-seg.txt"),
            &[("content-length", "10")],
            b"0123456789",
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let etag = slo_object_headers
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .expect("object ETag")
            .trim_matches('"')
            .to_string();
        let manifest_json = serde_json::to_vec(&json!({
            "segments": [{
                "path": format!("/{container}/slo-seg.txt"),
                "size_bytes": 10,
                "etag": etag,
            }]
        }))
        .expect("serialize SLO manifest");
        let slo_body: SwiftRequestBody = UnsyncBoxBody::new(
            Full::new(Bytes::from(manifest_json.clone())).map_err(|never: std::convert::Infallible| match never {}),
        );
        let slo_put = handle_slo_put(
            &account,
            container,
            "slo-object",
            slo_body,
            &headers_with_len(manifest_json.len()),
            &Some(creds.clone()),
        )
        .await
        .expect("SLO PUT");
        assert_eq!(slo_put.status(), StatusCode::CREATED);

        let mut range_headers = HeaderMap::new();
        range_headers.insert("range", "bytes=999999-".parse().expect("range header"));
        let slo_range = handle_slo_get(&account, container, "slo-object", &range_headers, &Some(creds.clone()))
            .await
            .expect("SLO GET with unsatisfiable range");
        assert_eq!(slo_range.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(slo_range.headers().get("content-range").and_then(|v| v.to_str().ok()), Some("bytes */10"));
        let mut ignored_range_headers = HeaderMap::new();
        ignored_range_headers.insert("range", "items=0-5".parse().expect("range header"));
        let slo_ignored = handle_slo_get(&account, container, "slo-object", &ignored_range_headers, &Some(creds.clone()))
            .await
            .expect("SLO GET with ignored range");
        assert_eq!(slo_ignored.status(), StatusCode::OK);
        assert_eq!(slo_ignored.headers().get("content-length").and_then(|v| v.to_str().ok()), Some("10"));

        // DLO aggregate: segments are discovered from the prefix and total 10 bytes.
        for (name, data) in [("dlo-segs/001", b"abcde".as_slice()), ("dlo-segs/002", b"fghij".as_slice())] {
            let (status, _, _) = send_swift_http(
                Method::PUT,
                &format!("/v1/{account}/{container}/{name}"),
                &[("content-length", "5")],
                data,
                creds.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "seed {name}");
        }
        let manifest_value = format!("{container}/dlo-segs/");
        let dlo_register = handle_dlo_register(
            &account,
            container,
            "dlo-object",
            &manifest_value,
            &HeaderMap::new(),
            &Some(creds.clone()),
        )
        .await
        .expect("DLO register");
        assert_eq!(dlo_register.status(), StatusCode::CREATED);

        let dlo_range = handle_dlo_get(
            &account,
            container,
            "dlo-object",
            &range_headers,
            &Some(creds.clone()),
            manifest_value.clone(),
        )
        .await
        .expect("DLO GET with unsatisfiable range");
        assert_eq!(dlo_range.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(dlo_range.headers().get("content-range").and_then(|v| v.to_str().ok()), Some("bytes */10"));

        let mut valid_headers = HeaderMap::new();
        valid_headers.insert("range", "bytes=5-".parse().expect("range header"));
        let dlo_valid = handle_dlo_get(&account, container, "dlo-object", &valid_headers, &Some(creds.clone()), manifest_value)
            .await
            .expect("DLO GET with valid range");
        assert_eq!(dlo_valid.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            dlo_valid.headers().get("content-range").and_then(|v| v.to_str().ok()),
            Some("bytes 5-9/10")
        );
        let dlo_body = dlo_valid.into_body().collect().await.expect("collect DLO range").to_bytes();
        assert_eq!(dlo_body.as_ref(), b"fghij");
    }));
    runtime.block_on(handle).expect("range status integration task panicked");
}
