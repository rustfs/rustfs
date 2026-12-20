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

//! Versioned Swift DELETE restores the previous archived version instead of
//! archiving the current version and restoring it back unchanged.

#![cfg(feature = "swift")]

use std::collections::HashMap;

use axum::http::{Method, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use rustfs_credentials::Credentials;
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::container::ContainerMapper;
use rustfs_protocols::swift::handler::SwiftService;
use rustfs_protocols::swift::{object, versioning};
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
use tokio::io::AsyncReadExt;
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

async fn send_swift_http(
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body_bytes: Vec<u8>,
    creds: Credentials,
) -> StatusCode {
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
        UnsyncBoxBody::new(Full::new(Bytes::from(body_bytes)).map_err(|never: std::convert::Infallible| match never {}));
    let req = builder.body(body).expect("build test Swift HTTP request");

    let resp = KEYSTONE_CREDENTIALS
        .scope(Some(creds), async move { service.oneshot(req).await.expect("SwiftService call") })
        .await;
    resp.status()
}

async fn read_object(account: &str, container: &str, object: &str, creds: &Credentials) -> Vec<u8> {
    let mut reader = object::get_object(account, container, object, creds, None)
        .await
        .expect("read Swift object");
    let mut body = Vec::new();
    reader.stream.read_to_end(&mut body).await.expect("read object body");
    body
}

#[test]
fn versioned_delete_restores_the_previous_version() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_versioning_delete").build().await;
        let project_id = "versiondelproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let mapper = ContainerMapper::default();
        for container in ["ver-live", "ver-archive"] {
            env.make_bucket(&mapper.swift_to_s3_bucket(container, project_id), false)
                .await;
        }

        let live_path = format!("/v1/{account}/ver-live/obj.txt");
        let status = send_swift_http(
            Method::POST,
            &format!("/v1/{account}/ver-live"),
            &[("x-versions-location", "ver-archive")],
            Vec::new(),
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "enable container versioning");

        for value in [b"v1".as_slice(), b"v2".as_slice()] {
            let content_length = value.len().to_string();
            let status = send_swift_http(
                Method::PUT,
                &live_path,
                &[("content-length", content_length.as_str())],
                value.to_vec(),
                creds.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "seed versioned object");
        }
        assert_eq!(read_object(&account, "ver-live", "obj.txt", &creds).await, b"v2");
        assert_eq!(
            versioning::list_object_versions(&account, "ver-live", "obj.txt", "ver-archive", &creds)
                .await
                .expect("list archived versions")
                .len(),
            1,
            "overwrite archives one previous version"
        );

        let status = send_swift_http(Method::DELETE, &live_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "versioned DELETE succeeds");
        assert_eq!(
            read_object(&account, "ver-live", "obj.txt", &creds).await,
            b"v1",
            "versioned DELETE must restore the archived previous version"
        );
        assert!(
            versioning::list_object_versions(&account, "ver-live", "obj.txt", "ver-archive", &creds)
                .await
                .expect("list archived versions")
                .is_empty(),
            "restored version is removed from the archive"
        );

        let status = send_swift_http(Method::DELETE, &live_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "DELETE with no archived version succeeds");
        assert!(
            object::head_object(&account, "ver-live", "obj.txt", &creds).await.is_err(),
            "DELETE with no archived version removes the object"
        );

        // Idempotent versioned DELETE on an absent live object with no archived versions.
        let status = send_swift_http(Method::DELETE, &live_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "DELETE on absent versioned object is idempotent");

        // Seed a live object, then remove the empty archive container so the next
        // overwrite cannot archive. The typed archive NotFound must surface as 404
        // rather than being wrapped as 500, and the live object must stay intact.
        let status = send_swift_http(Method::PUT, &live_path, &[("content-length", "2")], b"v2".to_vec(), creds.clone()).await;
        assert_eq!(status, StatusCode::CREATED, "seed live object without archived version");
        assert_eq!(read_object(&account, "ver-live", "obj.txt", &creds).await, b"v2");

        let archive_path = format!("/v1/{account}/ver-archive");
        let status = send_swift_http(Method::DELETE, &archive_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "empty archive container delete succeeds");

        let status = send_swift_http(Method::PUT, &live_path, &[("content-length", "2")], b"v3".to_vec(), creds.clone()).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "archive destination NotFound must propagate as 404 instead of 500"
        );
        assert_eq!(
            read_object(&account, "ver-live", "obj.txt", &creds).await,
            b"v2",
            "failed archive must not overwrite the live object"
        );
    }));
    runtime.block_on(handle).expect("versioned DELETE integration task panicked");
}
