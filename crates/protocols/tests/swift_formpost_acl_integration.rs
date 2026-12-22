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

//! GHSA-vrhg-4w69-4j2p: Swift FormPost must work without a Keystone token,
//! enforce the destination container's write ACL, and archive overwritten
//! objects when `X-Versions-Location` is configured.

#![cfg(feature = "swift")]

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::{Method, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use rustfs_credentials::Credentials;
use rustfs_data_usage::DataUsageInfo;
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::container::{ContainerMapper, set_container_acl, update_container_metadata};
use rustfs_protocols::swift::formpost::{MAX_FORMPOST_BODY_SIZE, generate_signature, handle_formpost};
use rustfs_protocols::swift::handler::SwiftService;
use rustfs_protocols::swift::{MetadataUpdate, SwiftError, object, versioning};
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tower::ServiceExt;

mod ecstore_test_compat;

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

async fn send_swift_http(
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body_bytes: Vec<u8>,
    creds: Option<Credentials>,
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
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
        .scope(creds, async move { service.oneshot(req).await.expect("SwiftService call") })
        .await;
    let status = resp.status();
    let headers = resp.headers().clone();
    let payload = resp
        .into_body()
        .collect()
        .await
        .expect("collect Swift HTTP body")
        .to_bytes()
        .to_vec();
    (status, headers, payload)
}

fn build_formpost_multipart(boundary: &str, fields: &[(&str, &str)], files: &[(&str, &str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, value) in fields {
        out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        out.extend_from_slice(format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes());
        out.extend_from_slice(value.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    for (name, filename, data) in files {
        out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        out.extend_from_slice(
            format!(
                "Content-Disposition: form-data; name=\"{name}\"; filename=\"{filename}\"\r\n\
                 Content-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        out.extend_from_slice(data);
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    out
}

fn signed_form_body(
    path: &str,
    redirect: &str,
    key: &str,
    max_file_count: u64,
    files: &[(&str, &str, &[u8])],
) -> (String, Vec<u8>) {
    let boundary = "----FPBoundary";
    let expires = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock").as_secs() + 3600;
    let signature = generate_signature(path, redirect, 4096, max_file_count, expires, key).expect("sign FormPost");
    let body = build_formpost_multipart(
        boundary,
        &[
            ("redirect", redirect),
            ("redirect_error", "https://other.example.net/error"),
            ("max_file_size", "4096"),
            ("max_file_count", &max_file_count.to_string()),
            ("expires", &expires.to_string()),
            ("signature", &signature),
        ],
        files,
    );
    (format!("multipart/form-data; boundary={boundary}"), body)
}

fn run_formpost_test(test: impl Future<Output = ()> + Send + 'static) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(test));
    runtime.block_on(handle).expect("FormPost integration task panicked");
}

// Even post-signature validation errors need a real container ACL check before they can redirect.
#[test]
fn test_handle_formpost_post_auth_error_blocks_cross_origin_redirect_and_unsafe_signed_scheme() {
    run_formpost_test(async {
        let env = TestECStoreEnv::builder().prefix("swift_formpost_redirect").build().await;
        env.make_bucket(&ContainerMapper::default().swift_to_s3_bucket("c", "proj1"), false)
            .await;
        let creds = keystone_credentials("proj1", "member");
        let path = "/v1/AUTH_proj1/c";
        let key = "secret-key";
        let signed_redirect = "https://app.example.com/done";
        let (ct, body) = signed_form_body(path, signed_redirect, key, 1, &[("file1", "a.txt", b"1"), ("file2", "b.txt", b"2")]);
        let resp = handle_formpost("AUTH_proj1", "c", path, &ct, body, key, &creds)
            .await
            .expect("authenticated post-auth error returns 303 to signed origin");
        assert_eq!(resp.status(), StatusCode::SEE_OTHER);
        let location = resp
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .expect("redirect location");
        assert!(
            location.starts_with("https://app.example.com/done?status=400&"),
            "Location must target signed redirect origin, got {location}"
        );

        let (ct, unsafe_body) = signed_form_body(path, "javascript:alert(1)", key, 1, &[("file1", "a.txt", b"1")]);
        let err = handle_formpost("AUTH_proj1", "c", path, &ct, unsafe_body, key, &creds)
            .await
            .expect_err("unsafe redirect scheme must be rejected");
        assert!(matches!(err, SwiftError::BadRequest(_)));

        let (ct, empty_body) = signed_form_body(path, "", key, 0, &[("file1", "a.txt", b"1")]);
        let direct_resp = handle_formpost("AUTH_proj1", "c", path, &ct, empty_body, key, &creds)
            .await
            .expect("empty redirect should return direct status");
        assert_eq!(direct_resp.status(), StatusCode::BAD_REQUEST);
        assert!(direct_resp.headers().get("location").is_none());
    });
}

#[test]
fn ghsa_vrhg_4w69_4j2p_swift_formpost_enforces_acl_versioning_and_anonymous_uploads() {
    run_formpost_test(async {
        let env = TestECStoreEnv::builder().prefix("swift_formpost_acl").build().await;
        let project_id = "formpostproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id, "member");
        let admin = keystone_credentials(project_id, "admin");
        let mapper = ContainerMapper::default();
        // CORS and quota checks read container metadata from a complete usage snapshot.
        let containers = ["fp-open", "fp-protected", "fp-versioned", "fp-archive"];
        let mut usage = DataUsageInfo {
            last_update: Some(SystemTime::now()),
            usage_snapshot_complete: true,
            buckets_count: containers.len() as u64,
            ..Default::default()
        };
        for container in containers {
            let bucket = mapper.swift_to_s3_bucket(container, project_id);
            env.make_bucket(&bucket, false).await;
            usage.buckets_usage.insert(bucket.clone(), Default::default());
            usage.bucket_sizes.insert(bucket, 0);
        }
        usage.calculate_totals();
        ecstore_test_compat::store_data_usage_in_backend(usage, env.ecstore.clone())
            .await
            .expect("seed empty container usage");
        ecstore_test_compat::invalidate_data_usage_snapshot_cache().await;

        // No key exists yet. Reject a malformed boundary before key lookup or the body limit.
        let open_path = format!("/v1/{account}/fp-open");
        let oversized = (MAX_FORMPOST_BODY_SIZE + 1).to_string();
        let (status, _, _) = send_swift_http(
            Method::POST,
            &open_path,
            &[
                ("content-type", "multipart/form-data; boundary="),
                ("content-length", &oversized),
            ],
            Vec::new(),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let key = "formpost-signing-key";
        let (status, _, _) = send_swift_http(
            Method::POST,
            &format!("/v1/{account}"),
            &[("x-account-meta-temp-url-key", key)],
            Vec::new(),
            Some(admin.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "set account TempURL key");

        for (content_type, expected) in [
            ("multipart/form-data", StatusCode::BAD_REQUEST),
            ("multipart/form-data; boundary=abc", StatusCode::PAYLOAD_TOO_LARGE),
        ] {
            let (status, _, _) = send_swift_http(
                Method::POST,
                &open_path,
                &[("content-type", content_type), ("content-length", &oversized)],
                Vec::new(),
                None,
            )
            .await;
            assert_eq!(status, expected, "check the boundary before the body limit");
        }
        let (status, _, _) = send_swift_http(
            Method::POST,
            &open_path,
            &[("content-type", "multipart/form-data-extra; boundary=abc")],
            Vec::new(),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "other media types require authentication");

        // Signed FormPost works without a Keystone token and media types are case-insensitive.
        let redirect = "https://portal.example.com/result";
        let (content_type, body) = signed_form_body(&open_path, redirect, key, 4, &[("file", "anon.txt", b"anonymous")]);
        let content_type = content_type.replace("multipart/form-data", "Multipart/Form-Data");
        let (status, headers, _) =
            send_swift_http(Method::POST, &open_path, &[("content-type", &content_type)], body, None).await;
        assert_eq!(status, StatusCode::SEE_OTHER, "unauthenticated signed FormPost must be accepted");
        assert!(
            headers
                .get("location")
                .and_then(|value| value.to_str().ok())
                .is_some_and(|location| location.starts_with(&format!("{redirect}?status=201"))),
            "FormPost must redirect to the signed destination"
        );
        let mut reader = object::get_object(&account, "fp-open", "anon.txt", &creds, None)
            .await
            .expect("read FormPost object");
        let mut stored = Vec::new();
        reader.stream.read_to_end(&mut stored).await.expect("read object body");
        assert_eq!(stored, b"anonymous");

        // A restrictive X-Container-Write ACL denies both authenticated and signed
        // unauthenticated FormPost uploads.
        let protected_path = format!("/v1/{account}/fp-protected");
        update_container_metadata(
            &account,
            "fp-protected",
            &admin,
            MetadataUpdate::default().set("x-container-meta-access-control-allow-origin", "*"),
        )
        .await
        .expect("enable CORS on the protected container");
        let (status, headers, _) = send_swift_http(
            Method::POST,
            &protected_path,
            &[
                ("x-container-read", "AUTH_a_different_project"),
                ("x-container-write", "AUTH_a_different_project"),
            ],
            Vec::new(),
            Some(admin.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "restrict protected container");
        assert_eq!(headers["access-control-allow-origin"], "*", "CORS is enabled for successful responses");
        let other_project = keystone_credentials("different", "member");
        for (container, caller, limit) in [
            ("fp-protected", Some(creds.clone()), 4),
            ("fp-protected", None, 4),
            ("fp-protected", Some(creds.clone()), 0),
            ("fp-protected", None, 0),
            ("fp-open", Some(other_project), 0),
        ] {
            let path = format!("/v1/{account}/{container}");
            let (content_type, body) = signed_form_body(&path, redirect, key, limit, &[("file", "blocked.txt", b"blocked")]);
            let (status, headers, _) = send_swift_http(
                Method::POST,
                &path,
                &[("content-type", &content_type), ("origin", "https://portal.example.com")],
                body,
                caller,
            )
            .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "ACLs must precede file count errors");
            assert!(!headers.contains_key("location"));
            assert!(!headers.contains_key("access-control-allow-origin"));
            assert!(
                matches!(
                    object::head_object(&account, container, "blocked.txt", &creds).await,
                    Err(SwiftError::NotFound(_))
                ),
                "denied FormPost must not create an object"
            );
        }

        // FormPost overwrites archive the previous version under X-Versions-Location.
        let versioned_path = format!("/v1/{account}/fp-versioned");
        let (status, _, _) = send_swift_http(
            Method::POST,
            &versioned_path,
            &[("x-versions-location", "fp-archive")],
            Vec::new(),
            Some(admin.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "enable container versioning");
        let (content_type, body) = signed_form_body(&versioned_path, "", key, 1, &[("file", "same.txt", b"old")]);
        let (status, _, _) = send_swift_http(Method::POST, &versioned_path, &[("content-type", &content_type)], body, None).await;
        assert_eq!(status, StatusCode::CREATED, "missing objects need no archive");

        set_container_acl(&account, "fp-archive", None, Some("AUTH_a_different_project"), &admin)
            .await
            .expect("restrict archive writes");
        for caller in [None, Some(creds.clone())] {
            let (content_type, body) = signed_form_body(&versioned_path, redirect, key, 1, &[("file", "same.txt", b"denied")]);
            let (status, headers, _) =
                send_swift_http(Method::POST, &versioned_path, &[("content-type", &content_type)], body, caller).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "the archive has its own write ACL");
            assert!(!headers.contains_key("location"));
        }
        assert!(
            versioning::list_object_versions(&account, "fp-versioned", "same.txt", "fp-archive", &creds)
                .await
                .expect("list versions after archive ACL rejection")
                .is_empty()
        );
        set_container_acl(&account, "fp-archive", None, None, &admin)
            .await
            .expect("restore archive writes");

        // The live quota admits the existing three bytes plus one eleven-byte write.
        update_container_metadata(&account, "fp-versioned", &admin, MetadataUpdate::default().set("quota-bytes", "14"))
            .await
            .expect("set live quota");
        let (content_type, body) = signed_form_body(&versioned_path, "", key, 1, &[("file", "same.txt", b"too-large-for-quota")]);
        let (status, _, _) = send_swift_http(Method::POST, &versioned_path, &[("content-type", &content_type)], body, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "FormPost reports rejected files as upload errors");
        assert!(
            versioning::list_object_versions(&account, "fp-versioned", "same.txt", "fp-archive", &creds)
                .await
                .expect("list versions after quota rejection")
                .is_empty(),
            "quota rejection must not create an archive"
        );

        // A failed archive must preserve the live object and release the live reservation.
        update_container_metadata(&account, "fp-archive", &admin, MetadataUpdate::default().set("quota-bytes", "1"))
            .await
            .expect("restrict archive quota");
        let (content_type, body) = signed_form_body(&versioned_path, "", key, 1, &[("file", "same.txt", b"new-version")]);
        let (status, _, _) = send_swift_http(
            Method::POST,
            &versioned_path,
            &[("content-type", &content_type)],
            body,
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "archive failure must abort the overwrite");
        update_container_metadata(&account, "fp-archive", &admin, MetadataUpdate::default().set("quota-bytes", "3"))
            .await
            .expect("allow one archive");

        let (content_type, body) = signed_form_body(&versioned_path, redirect, key, 1, &[("file", "same.txt", b"new-version")]);
        let (status, headers, _) = send_swift_http(
            Method::POST,
            &versioned_path,
            &[("content-type", &content_type)],
            body,
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER, "authenticated FormPost overwrite succeeds");
        assert!(
            headers["location"]
                .to_str()
                .expect("redirect location")
                .starts_with(&format!("{redirect}?status=201"))
        );

        let mut reader = object::get_object(&account, "fp-versioned", "same.txt", &creds, None)
            .await
            .expect("read overwritten object");
        let mut live = Vec::new();
        reader.stream.read_to_end(&mut live).await.expect("read live body");
        assert_eq!(live, b"new-version");

        let versions = versioning::list_object_versions(&account, "fp-versioned", "same.txt", "fp-archive", &creds)
            .await
            .expect("list archived versions");
        assert_eq!(versions.len(), 1, "FormPost overwrite must archive the previous version");
        let mut archived_reader = object::get_object(&account, "fp-archive", &versions[0], &creds, None)
            .await
            .expect("read archived version");
        let mut archived = Vec::new();
        archived_reader
            .stream
            .read_to_end(&mut archived)
            .await
            .expect("read archived body");
        assert_eq!(archived, b"old");
    });
}
