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
use rustfs_protocols::swift::{SwiftError, object, versioning};
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tower::ServiceExt;

type TestHttpBody = UnsyncBoxBody<Bytes, std::io::Error>;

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

async fn send_swift_http_response(
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body_bytes: Vec<u8>,
    creds: Credentials,
) -> (StatusCode, Vec<u8>) {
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
    let status = resp.status();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect Swift HTTP body")
        .to_bytes()
        .to_vec();
    (status, body)
}

async fn send_swift_http(
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body_bytes: Vec<u8>,
    creds: Credentials,
) -> StatusCode {
    send_swift_http_response(method, uri, headers, body_bytes, creds).await.0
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
        let creds = keystone_credentials(project_id, "member");
        let admin = keystone_credentials(project_id, "admin");
        let mapper = ContainerMapper::default();
        for container in [
            "ver-live",
            "ver-archive",
            "ver-acl-write-live",
            "ver-acl-write-archive",
            "ver-acl-read-live",
            "ver-acl-read-archive",
        ] {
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

        let archive_bucket = mapper.swift_to_s3_bucket("ver-archive", project_id);
        let list_error = versioning::list_object_versions(&account, "ver-live", "obj.txt", "ver-archive", &creds)
            .await
            .expect_err("missing archive container must fail listing");
        assert!(
            matches!(list_error, SwiftError::NotFound(_)),
            "missing archive must surface as typed NotFound, got {list_error:?}"
        );
        assert!(
            !list_error.to_string().contains(&archive_bucket),
            "missing archive error must not leak the internal bucket name: {list_error}"
        );

        let restore_error = versioning::restore_previous_version(&account, "ver-live", "obj.txt", "ver-archive", &creds)
            .await
            .expect_err("missing archive container must fail restore");
        assert!(
            matches!(restore_error, SwiftError::NotFound(_)),
            "missing archive restore must surface as typed NotFound, got {restore_error:?}"
        );
        assert!(!restore_error.to_string().contains(&archive_bucket));

        let archive_error = versioning::archive_current_version(&account, "ver-live", "obj.txt", "ver-archive", &creds)
            .await
            .expect_err("missing archive container must fail archive");
        assert!(
            matches!(archive_error, SwiftError::NotFound(_)),
            "missing archive destination must surface as typed NotFound, got {archive_error:?}"
        );
        assert!(!archive_error.to_string().contains(&archive_bucket));

        let (status, body) =
            send_swift_http_response(Method::PUT, &live_path, &[("content-length", "2")], b"v3".to_vec(), creds.clone()).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "archive destination NotFound must propagate as 404 instead of 500"
        );
        assert!(
            !String::from_utf8_lossy(&body).contains(&archive_bucket),
            "missing archive PUT response must not leak the internal bucket name"
        );
        assert_eq!(
            read_object(&account, "ver-live", "obj.txt", &creds).await,
            b"v2",
            "failed archive must not overwrite the live object"
        );

        let (status, body) = send_swift_http_response(Method::DELETE, &live_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "missing archive container must make versioned DELETE return 404"
        );
        assert!(
            !String::from_utf8_lossy(&body).contains(&archive_bucket),
            "missing archive DELETE response must not leak the internal bucket name"
        );
        assert_eq!(
            read_object(&account, "ver-live", "obj.txt", &creds).await,
            b"v2",
            "failed versioned DELETE must keep the live object"
        );

        // Archive container write ACL denial: versioned PUT archival and DELETE
        // cleanup both require write access on the archive container.
        let acl_write_live = format!("/v1/{account}/ver-acl-write-live");
        let acl_write_archive = format!("/v1/{account}/ver-acl-write-archive");
        let acl_write_path = format!("{acl_write_live}/obj.txt");
        let status = send_swift_http(
            Method::POST,
            &acl_write_live,
            &[("x-versions-location", "ver-acl-write-archive")],
            Vec::new(),
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        for value in [b"v1".as_slice(), b"v2".as_slice()] {
            let len = value.len().to_string();
            let status = send_swift_http(
                Method::PUT,
                &acl_write_path,
                &[("content-length", len.as_str())],
                value.to_vec(),
                creds.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED);
        }
        let status = send_swift_http(
            Method::POST,
            &acl_write_archive,
            &[("x-container-write", "AUTH_a_different_project")],
            Vec::new(),
            admin.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);

        let (status, _) =
            send_swift_http_response(Method::PUT, &acl_write_path, &[("content-length", "2")], b"v3".to_vec(), creds.clone())
                .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "archive write ACL must gate versioned PUT archival");
        assert_eq!(read_object(&account, "ver-acl-write-live", "obj.txt", &creds).await, b"v2");

        let (status, _) = send_swift_http_response(Method::DELETE, &acl_write_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "archive write ACL must gate versioned DELETE cleanup");
        assert_eq!(read_object(&account, "ver-acl-write-live", "obj.txt", &creds).await, b"v2");
        assert_eq!(
            versioning::list_object_versions(&account, "ver-acl-write-live", "obj.txt", "ver-acl-write-archive", &creds)
                .await
                .expect("list archived versions")
                .len(),
            1
        );

        let status = send_swift_http(
            Method::POST,
            &acl_write_archive,
            &[("x-container-write", account.as_str())],
            Vec::new(),
            admin.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "grant archive write access to the owner");
        let status = send_swift_http(Method::DELETE, &acl_write_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "versioned DELETE succeeds with archive write grant");
        assert_eq!(read_object(&account, "ver-acl-write-live", "obj.txt", &creds).await, b"v1");

        // Archive container read ACL denial: restore lists and reads archive
        // versions, while archival only needs archive write access.
        let acl_read_live = format!("/v1/{account}/ver-acl-read-live");
        let acl_read_archive = format!("/v1/{account}/ver-acl-read-archive");
        let acl_read_path = format!("{acl_read_live}/obj.txt");
        let status = send_swift_http(
            Method::POST,
            &acl_read_live,
            &[("x-versions-location", "ver-acl-read-archive")],
            Vec::new(),
            creds.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        for value in [b"v1".as_slice(), b"v2".as_slice()] {
            let len = value.len().to_string();
            let status = send_swift_http(
                Method::PUT,
                &acl_read_path,
                &[("content-length", len.as_str())],
                value.to_vec(),
                creds.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED);
        }
        let status = send_swift_http(
            Method::POST,
            &acl_read_archive,
            &[("x-container-read", "AUTH_a_different_project")],
            Vec::new(),
            admin.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);

        let (status, _) = send_swift_http_response(Method::DELETE, &acl_read_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "archive read ACL must gate versioned DELETE restore");
        assert_eq!(read_object(&account, "ver-acl-read-live", "obj.txt", &creds).await, b"v2");

        let (status, _) =
            send_swift_http_response(Method::PUT, &acl_read_path, &[("content-length", "2")], b"v3".to_vec(), creds.clone())
                .await;
        assert_eq!(status, StatusCode::CREATED, "versioned PUT only requires archive write access");
        assert_eq!(read_object(&account, "ver-acl-read-live", "obj.txt", &creds).await, b"v3");
        assert_eq!(
            versioning::list_object_versions(&account, "ver-acl-read-live", "obj.txt", "ver-acl-read-archive", &creds)
                .await
                .expect("list archived versions")
                .len(),
            2
        );

        let (status, _) = send_swift_http_response(Method::DELETE, &acl_read_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "archive read denial must still block restore");
        assert_eq!(read_object(&account, "ver-acl-read-live", "obj.txt", &creds).await, b"v3");

        let status = send_swift_http(
            Method::POST,
            &acl_read_archive,
            &[("x-container-read", account.as_str())],
            Vec::new(),
            admin,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "grant archive read access to the owner");
        let status = send_swift_http(Method::DELETE, &acl_read_path, &[], Vec::new(), creds.clone()).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "versioned DELETE succeeds with archive read grant");
        assert_eq!(read_object(&account, "ver-acl-read-live", "obj.txt", &creds).await, b"v2");
        assert_eq!(
            versioning::list_object_versions(&account, "ver-acl-read-live", "obj.txt", "ver-acl-read-archive", &creds)
                .await
                .expect("list archived versions")
                .len(),
            1
        );
    }));
    runtime.block_on(handle).expect("versioned DELETE integration task panicked");
}
