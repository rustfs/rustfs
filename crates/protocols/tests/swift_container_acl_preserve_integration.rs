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

//! Posting one Swift container ACL header must preserve the other stored grant.

#![cfg(feature = "swift")]

use std::collections::HashMap;

use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use rustfs_credentials::Credentials;
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::container::{ContainerMapper, get_container_acl};
use rustfs_protocols::swift::handler::SwiftService;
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

async fn post_container_with_headers(headers: HeaderMap, path: &str, creds: Credentials) -> StatusCode {
    let fallback = tower::service_fn(|_req: Request<TestHttpBody>| async {
        Ok::<_, std::convert::Infallible>(
            Response::builder()
                .status(StatusCode::IM_A_TEAPOT)
                .body(S3Body::empty())
                .expect("fallback response"),
        )
    });
    let service = SwiftService::new(true, None, fallback);

    let mut builder = Request::builder().method(Method::POST).uri(path);
    for (name, value) in headers.iter() {
        builder = builder.header(name, value);
    }
    let body: TestHttpBody =
        UnsyncBoxBody::new(Full::new(Bytes::new()).map_err(|never: std::convert::Infallible| match never {}));
    let req = builder.body(body).expect("build test Swift HTTP request");

    let response = KEYSTONE_CREDENTIALS
        .scope(Some(creds), async move { service.oneshot(req).await.expect("SwiftService call") })
        .await;
    let status = response.status();
    let _ = response.into_body().collect().await.expect("collect response body");
    status
}

async fn post_container(headers: &[(&str, &str)], path: &str, creds: Credentials) -> StatusCode {
    let header_map = headers
        .iter()
        .map(|&(name, value)| {
            (
                HeaderName::from_bytes(name.as_bytes()).expect("header name"),
                HeaderValue::from_str(value).expect("header value"),
            )
        })
        .collect::<HeaderMap>();
    post_container_with_headers(header_map, path, creds).await
}

#[test]
fn posting_one_container_acl_header_preserves_the_other_grant() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_acl_preserve").build().await;
        let project_id = "aclpreserveproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let container = "acl-preserve";
        let bucket = ContainerMapper::default().swift_to_s3_bucket(container, project_id);
        env.make_bucket(&bucket, false).await;
        let path = format!("/v1/{account}/{container}");

        let status = post_container(
            &[("x-container-read", ".r:*"), ("x-container-write", "AUTH_writerone")],
            &path,
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let acl = get_container_acl(&account, container, &creds).await.expect("initial ACL");
        assert_eq!(acl.read_to_header().as_deref(), Some(".r:*"));
        assert_eq!(acl.write_to_header().as_deref(), Some("AUTH_writerone"));

        let status = post_container(&[("x-container-read", ".r:*,AUTH_readerone")], &path, creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let acl = get_container_acl(&account, container, &creds)
            .await
            .expect("ACL after read-only update");
        assert_eq!(acl.read_to_header().as_deref(), Some(".r:*,AUTH_readerone"));
        assert_eq!(
            acl.write_to_header().as_deref(),
            Some("AUTH_writerone"),
            "a read-only POST must preserve the stored write grant"
        );

        let status = post_container(&[("x-container-write", "AUTH_writertwo")], &path, creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let acl = get_container_acl(&account, container, &creds)
            .await
            .expect("ACL after write-only update");
        assert_eq!(
            acl.read_to_header().as_deref(),
            Some(".r:*,AUTH_readerone"),
            "a write-only POST must preserve the stored read grant"
        );
        assert_eq!(acl.write_to_header().as_deref(), Some("AUTH_writertwo"));

        let status = post_container(&[("x-remove-container-write", "")], &path, creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let acl = get_container_acl(&account, container, &creds)
            .await
            .expect("ACL after explicit write removal");
        assert_eq!(acl.read_to_header().as_deref(), Some(".r:*,AUTH_readerone"));
        assert!(acl.write_to_header().is_none(), "explicit write removal clears the write grant");

        let status = post_container(&[("x-container-write", "AUTH_writertwo")], &path, creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let status = post_container(&[("x-container-read", "")], &path, creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let acl = get_container_acl(&account, container, &creds)
            .await
            .expect("ACL after empty-value read removal");
        assert!(acl.read_to_header().is_none(), "an empty read header clears the read grant");
        assert_eq!(
            acl.write_to_header().as_deref(),
            Some("AUTH_writertwo"),
            "clearing read must preserve the stored write grant"
        );

        // Explicit remove wins over a set header on the other side.
        let status = post_container(
            &[("x-container-read", ".r:*"), ("x-container-write", "AUTH_writerone")],
            &path,
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let status = post_container(
            &[("x-container-write", "AUTH_writertwo"), ("x-remove-container-read", "")],
            &path,
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let acl = get_container_acl(&account, container, &creds)
            .await
            .expect("ACL after combined set and remove");
        assert!(acl.read_to_header().is_none(), "explicit read removal must win over stored read");
        assert_eq!(acl.write_to_header().as_deref(), Some("AUTH_writertwo"));

        // Non-ASCII ACL header values must fail closed without clearing stored grants.
        let status = post_container(&[("x-container-read", ".r:*")], &path, creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let mut invalid_headers = HeaderMap::new();
        invalid_headers.insert(
            HeaderName::from_static("x-container-read"),
            HeaderValue::from_bytes(&[0x80]).expect("non-ASCII header value"),
        );
        invalid_headers.insert(HeaderName::from_static("x-container-write"), HeaderValue::from_static("AUTH_writertwo"));
        let status = post_container_with_headers(invalid_headers, &path, creds.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let acl = get_container_acl(&account, container, &creds)
            .await
            .expect("ACL after rejected non-ASCII header");
        assert_eq!(acl.read_to_header().as_deref(), Some(".r:*"));
        assert_eq!(acl.write_to_header().as_deref(), Some("AUTH_writertwo"));

        // Concurrent single-side updates must not lose either side's grant.
        let (read_status, write_status) = tokio::join!(
            post_container(&[("x-container-read", ".r:*,AUTH_racer")], &path, creds.clone()),
            post_container(&[("x-container-write", "AUTH_racewriter")], &path, creds.clone()),
        );
        assert_eq!(read_status, StatusCode::NO_CONTENT);
        assert_eq!(write_status, StatusCode::NO_CONTENT);
        let acl = get_container_acl(&account, container, &creds)
            .await
            .expect("ACL after concurrent single-side updates");
        assert_eq!(acl.read_to_header().as_deref(), Some(".r:*,AUTH_racer"));
        assert_eq!(acl.write_to_header().as_deref(), Some("AUTH_racewriter"));
    }));
    runtime.block_on(handle).expect("container ACL integration task panicked");
}
