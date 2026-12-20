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

//! TempURL-authenticated Swift object requests must work without a user token
//! and stay scoped to the signed method, path, expiry and optional IP range.

#![cfg(feature = "swift")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::{HeaderMap, Method, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use rustfs_credentials::Credentials;
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::container::ContainerMapper;
use rustfs_protocols::swift::handler::SwiftService;
use rustfs_protocols::swift::tempurl::TempURL;
use rustfs_protocols::swift::{MetadataUpdate, account};
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
use tower::ServiceExt;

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

async fn send_swift_request(
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body_bytes: &[u8],
    authenticated: Option<Credentials>,
    peer: Option<SocketAddr>,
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
    let mut req = builder.body(body).expect("build test Swift HTTP request");
    if let Some(peer) = peer {
        req.extensions_mut().insert(peer);
    }

    let response = match authenticated {
        Some(creds) => {
            KEYSTONE_CREDENTIALS
                .scope(Some(creds), async move { service.oneshot(req).await.expect("SwiftService call") })
                .await
        }
        None => service.oneshot(req).await.expect("SwiftService call"),
    };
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

fn signed_uri(path: &str, key: &str, method: &str, expires: u64) -> String {
    let signature = TempURL::new(key.to_string())
        .generate_signature(method, expires, path)
        .expect("generate TempURL signature");
    format!("{path}?temp_url_sig={signature}&temp_url_expires={expires}")
}

#[test]
fn tempurl_object_access_is_scoped_to_signed_request() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_tempurl").build().await;
        let project_id = "tempurlproj";
        let account_name = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let container = "tempurl";
        let object = "hello.txt";
        let bucket = ContainerMapper::default().swift_to_s3_bucket(container, project_id);
        env.make_bucket(&bucket, false).await;

        let key = "tempurl-secret";
        account::update_account_metadata(
            &account_name,
            &MetadataUpdate::default().set("temp-url-key", key),
            &Some(creds.clone()),
        )
        .await
        .expect("configure account TempURL key");

        let path = format!("/v1/{account_name}/{container}/{object}");
        let other_path = format!("/v1/{account_name}/{container}/other.txt");
        let future_expires = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
            + 300;

        let status = send_swift_request(
            Method::PUT,
            &path,
            &[("content-length", "13")],
            b"hello tempurl",
            Some(creds.clone()),
            None,
        )
        .await
        .0;
        assert_eq!(status, StatusCode::CREATED, "authenticated seed PUT");

        let (status, _, _) = send_swift_request(Method::GET, &path, &[], &[], None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "unsigned object GET requires auth");

        let get_uri = signed_uri(&path, key, "GET", future_expires);
        let (status, headers, body) = send_swift_request(Method::GET, &get_uri, &[], &[], None, None).await;
        assert_eq!(status, StatusCode::OK, "signed TempURL GET succeeds without a token");
        assert_eq!(body.as_ref(), b"hello tempurl");
        assert!(headers.contains_key("etag"), "TempURL GET returns object ETag");

        let head_uri = signed_uri(&path, key, "HEAD", future_expires);
        let (status, headers, body) = send_swift_request(Method::HEAD, &head_uri, &[], &[], None, None).await;
        assert_eq!(status, StatusCode::OK, "signed TempURL HEAD succeeds without a token");
        assert_eq!(headers.get("content-length").and_then(|v| v.to_str().ok()), Some("13"));
        assert!(body.is_empty());

        let (status, headers, body) = send_swift_request(Method::GET, &get_uri, &[("range", "bytes=2-")], &[], None, None).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT, "open-ended TempURL range");
        assert_eq!(headers.get("content-range").and_then(|v| v.to_str().ok()), Some("bytes 2-12/13"));
        assert_eq!(headers.get("content-length").and_then(|v| v.to_str().ok()), Some("11"));
        assert_eq!(body.as_ref(), b"llo tempurl");

        let (status, headers, body) = send_swift_request(Method::GET, &get_uri, &[("range", "bytes=-4")], &[], None, None).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT, "suffix TempURL range");
        assert_eq!(headers.get("content-range").and_then(|v| v.to_str().ok()), Some("bytes 9-12/13"));
        assert_eq!(headers.get("content-length").and_then(|v| v.to_str().ok()), Some("4"));
        assert_eq!(body.as_ref(), b"purl");

        let (status, _, _) = send_swift_request(Method::GET, &get_uri, &[("range", "bytes=99-")], &[], None, None).await;
        assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "out-of-bounds TempURL range");

        let put_uri = signed_uri(&path, key, "PUT", future_expires);
        let (status, headers, _) =
            send_swift_request(Method::PUT, &put_uri, &[("content-length", "15")], b"updated tempurl", None, None).await;
        assert_eq!(status, StatusCode::CREATED, "signed TempURL PUT succeeds without a token");
        assert!(headers.contains_key("etag"), "TempURL PUT returns object ETag");
        let (status, _, body) = send_swift_request(Method::GET, &get_uri, &[], &[], None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), b"updated tempurl");

        let (status, _, _) = send_swift_request(Method::PUT, &get_uri, &[("content-length", "4")], b"nope", None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "GET signature cannot authorize PUT");

        let wrong_path_uri = signed_uri(&other_path, key, "GET", future_expires);
        let (status, _, _) =
            send_swift_request(Method::GET, &wrong_path_uri.replace("/other.txt", "/hello.txt"), &[], &[], None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "signature cannot authorize another path");

        let expired_expires = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
            .saturating_sub(60);
        let expired_uri = signed_uri(&path, key, "GET", expired_expires);
        let (status, _, _) = send_swift_request(Method::GET, &expired_uri, &[], &[], None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "expired TempURL is rejected");

        let ip_range = "203.0.113.0/24";
        let ip_signature = TempURL::new(key.to_string())
            .generate_signature_with_ip_range("GET", future_expires, &path, Some(ip_range))
            .expect("generate IP-bound TempURL signature");
        let ip_uri =
            format!("{path}?temp_url_sig={ip_signature}&temp_url_expires={future_expires}&temp_url_ip_range=203.0.113.0%2F24");
        let (status, _, _) = send_swift_request(
            Method::GET,
            &ip_uri,
            &[],
            &[],
            None,
            Some("203.0.113.5:4000".parse().expect("allowed peer address")),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "IP-bound TempURL accepts a matching client IP");
        let (status, _, _) = send_swift_request(
            Method::GET,
            &ip_uri,
            &[],
            &[],
            None,
            Some("198.51.100.5:4000".parse().expect("disallowed peer address")),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "IP-bound TempURL rejects another client IP");
    }));
    runtime.block_on(handle).expect("TempURL integration task panicked");
}
