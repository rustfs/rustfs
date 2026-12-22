// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! GHSA-4333-6p27-6qr6: container HEAD must enforce the same read ACL as
//! container GET instead of disclosing container metadata.

#![cfg(feature = "swift")]

use std::collections::HashMap;
use std::time::SystemTime;

use axum::http::{Method, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use rustfs_credentials::Credentials;
use rustfs_data_usage::{BucketUsageInfo, DataUsageInfo};
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::container::ContainerMapper;
use rustfs_protocols::swift::handler::SwiftService;
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
use tower::ServiceExt;

mod ecstore_test_compat;
use ecstore_test_compat::{invalidate_data_usage_snapshot_cache, store_data_usage_in_backend};

type TestHttpBody = UnsyncBoxBody<Bytes, std::io::Error>;

async fn seed_empty_usage_snapshot(env: &TestECStoreEnv, bucket: &str) {
    let mut info = DataUsageInfo {
        last_update: Some(SystemTime::now()),
        usage_snapshot_complete: true,
        buckets_count: 1,
        ..Default::default()
    };
    info.buckets_usage.insert(bucket.to_string(), BucketUsageInfo::default());
    info.bucket_sizes.insert(bucket.to_string(), 0);
    info.calculate_totals();
    store_data_usage_in_backend(info, env.ecstore.clone())
        .await
        .expect("seed data usage snapshot");
    invalidate_data_usage_snapshot_cache().await;
}

fn keystone_credentials(project_id: &str, role: &str) -> Credentials {
    let mut claims = HashMap::new();
    claims.insert("keystone_project_id".to_string(), json!(project_id));
    claims.insert("keystone_roles".to_string(), json!([role]));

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
    creds: Credentials,
) -> (StatusCode, axum::http::HeaderMap) {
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
    let body: TestHttpBody =
        UnsyncBoxBody::new(Full::new(Bytes::new()).map_err(|never: std::convert::Infallible| match never {}));
    let req = builder.body(body).expect("build test Swift HTTP request");

    let resp = KEYSTONE_CREDENTIALS
        .scope(Some(creds), async move { service.oneshot(req).await.expect("SwiftService call") })
        .await;
    (resp.status(), resp.headers().clone())
}

#[test]
fn ghsa_4333_6p27_6qr6_container_head_enforces_read_acl() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_container_head_acl").build().await;
        let project_id = "headaclproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id, "member");
        let admin = keystone_credentials(project_id, "admin");
        let mapper = ContainerMapper::default();
        let bucket = mapper.swift_to_s3_bucket("head-protected", project_id);
        env.make_bucket(&bucket, false).await;
        seed_empty_usage_snapshot(&env, &bucket).await;

        // A read ACL that excludes the owner denies container GET today; HEAD must
        // return the same denial instead of leaking metadata.
        let path = format!("/v1/{account}/head-protected");
        let (status, _) =
            send_swift_http(Method::POST, &path, &[("x-container-read", "AUTH_a_different_project")], admin.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "set restrictive read ACL");

        let (get_status, _) = send_swift_http(Method::GET, &path, &[], creds.clone()).await;
        assert_eq!(get_status, StatusCode::FORBIDDEN, "container GET honors the read ACL");
        let (head_status, headers) = send_swift_http(Method::HEAD, &path, &[], creds.clone()).await;
        assert_eq!(head_status, StatusCode::FORBIDDEN, "container HEAD must honor the same read ACL");
        assert!(
            headers.get("x-container-object-count").is_none(),
            "denied HEAD must not expose container metadata"
        );

        // Positive control: a read ACL covering the caller allows HEAD.
        let (status, _) = send_swift_http(Method::POST, &path, &[("x-container-read", &account)], admin).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "grant read ACL to the owner account");
        let (head_status, headers) = send_swift_http(Method::HEAD, &path, &[], creds).await;
        assert_eq!(head_status, StatusCode::NO_CONTENT, "allowed container HEAD succeeds");
        assert!(
            headers.get("x-container-object-count").is_some(),
            "allowed HEAD returns container metadata"
        );
    }));
    runtime
        .block_on(handle)
        .expect("container HEAD ACL integration task panicked");
}
