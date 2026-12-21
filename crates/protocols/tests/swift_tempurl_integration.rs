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
use rustfs_data_usage::{BucketUsageInfo, DataUsageInfo};
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::container::ContainerMapper;
use rustfs_protocols::swift::handler::SwiftService;
use rustfs_protocols::swift::tempurl::TempURL;
use rustfs_protocols::swift::{MetadataUpdate, account, container, object, versioning};
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tower::ServiceExt;

mod ecstore_test_compat;
use ecstore_test_compat::{invalidate_data_usage_snapshot_cache, store_data_usage_in_backend};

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
        let creds = keystone_credentials(project_id, "member");
        let admin = keystone_credentials(project_id, "admin");
        let container = "tempurl";
        let object = "hello.txt";
        let scope_mapper = ContainerMapper::default();
        let mut scope_buckets = Vec::new();
        for scope_container in [
            "tempurl",
            "secret",
            "ver-live",
            "ver-archive",
            "ver-meta-live",
            "ver-meta-archive",
            "ver-quota-live",
            "ver-quota-archive",
            "ver-typed-live",
            "ver-typed-archive",
            "ver-restore-quota-live",
            "ver-restore-quota-archive",
            "ver-restore-over-limit-live",
            "ver-restore-over-limit-archive",
            "ver-restore-absent-live",
            "ver-restore-absent-archive",
            "ver-acl-live",
            "ver-acl-archive",
            "ver-missing-live",
            "ver-missing-archive",
        ] {
            let bucket = scope_mapper.swift_to_s3_bucket(scope_container, project_id);
            env.make_bucket(&bucket, false).await;
            scope_buckets.push(bucket);
        }
        let mut usage = DataUsageInfo {
            last_update: Some(SystemTime::now()),
            usage_snapshot_complete: true,
            buckets_count: scope_buckets.len() as u64,
            ..Default::default()
        };
        for bucket in &scope_buckets {
            usage.buckets_usage.insert(bucket.clone(), BucketUsageInfo::default());
            usage.bucket_sizes.insert(bucket.clone(), 0);
        }
        usage.calculate_totals();
        store_data_usage_in_backend(usage, env.ecstore.clone())
            .await
            .expect("seed empty data usage snapshot");
        invalidate_data_usage_snapshot_cache().await;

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

        // Seed a secret object in another container plus same-container objects.
        let secret_path = format!("/v1/{account_name}/secret/leak.txt");
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &secret_path,
            &[("content-length", "11")],
            b"secret-data",
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);

        let seed_path = format!("/v1/{account_name}/tempurl/hello.txt");
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &seed_path,
            &[("content-length", "13")],
            b"hello tempurl",
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);

        // Cross-container symlink, DLO and SLO manifests must not be followed by TempURL GET/HEAD.
        let link_path = format!("/v1/{account_name}/tempurl/link.txt");
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &link_path,
            &[("content-length", "0"), ("x-object-symlink-target", "secret/leak.txt")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "seed cross-container symlink");
        let local_link_path = format!("/v1/{account_name}/tempurl/local-link.txt");
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &local_link_path,
            &[("content-length", "0"), ("x-object-symlink-target", "hello.txt")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "seed same-container symlink");

        let dlo_path = format!("/v1/{account_name}/tempurl/dlo-marker");
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &dlo_path,
            &[("content-length", "0"), ("x-object-manifest", "secret/")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "seed cross-container DLO");

        let slo_path = format!("/v1/{account_name}/tempurl/slo-marker?multipart-manifest=put");
        use md5::Digest as _;
        let segment_etag = hex_simd::encode_to_string(md5::Md5::digest(b"secret-data"), hex_simd::AsciiCase::Lower);
        let manifest = serde_json::to_vec(&json!({
            "segments": [{
                "path": "/secret/leak.txt",
                "size_bytes": 11,
                "etag": segment_etag,
            }]
        }))
        .expect("serialize SLO manifest");
        let content_length = manifest.len().to_string();
        let (status, _, body) = send_swift_request(
            Method::PUT,
            &slo_path,
            &[("content-length", content_length.as_str())],
            &manifest,
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "seed cross-container SLO: {}",
            String::from_utf8_lossy(&body)
        );

        for object in ["link.txt", "dlo-marker", "slo-marker"] {
            let path = format!("/v1/{account_name}/tempurl/{object}");
            for method in [Method::GET, Method::HEAD] {
                let uri = signed_uri(&path, key, method.as_str(), future_expires);
                let (status, _, body) = send_swift_request(method.clone(), &uri, &[], &[], None, None).await;
                assert_eq!(
                    status,
                    StatusCode::FORBIDDEN,
                    "{method} TempURL must reject cross-container target in {object}: {}",
                    String::from_utf8_lossy(&body)
                );
            }
        }
        let local_link_uri = signed_uri(&local_link_path, key, "GET", future_expires);
        let (status, headers, body) = send_swift_request(Method::GET, &local_link_uri, &[], &[], None, None).await;
        assert_eq!(status, StatusCode::OK, "same-container symlink remains readable via TempURL");
        assert_eq!(body.as_ref(), b"hello tempurl");
        assert!(headers.contains_key("x-symlink-target"));

        // TempURL PUT rejects Swift control headers rather than letting the signed
        // URL create symlinks, manifests, or expiration metadata.
        let put_path = format!("/v1/{account_name}/tempurl/controlled.txt");
        let put_uri = signed_uri(&put_path, key, "PUT", future_expires);
        for (header, value) in [
            ("x-object-symlink-target", "secret/leak.txt"),
            ("x-object-manifest", "secret/"),
            ("x-delete-at", "9999999999"),
            ("x-delete-after", "60"),
        ] {
            let (status, _, body) =
                send_swift_request(Method::PUT, &put_uri, &[("content-length", "4"), (header, value)], b"nope", None, None).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "TempURL PUT must reject {header}: {}",
                String::from_utf8_lossy(&body)
            );
        }

        // X-Object-Meta-* cannot smuggle bare Swift control keys into metadata.
        let meta_path = format!("/v1/{account_name}/tempurl/meta.txt");
        let meta_uri = signed_uri(&meta_path, key, "PUT", future_expires);
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &meta_uri,
            &[
                ("content-length", "10"),
                ("x-object-meta-x-object-symlink-target", "secret/leak.txt"),
                ("x-object-meta-x-object-manifest", "secret/"),
            ],
            b"meta-safe!",
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let meta_get_uri = signed_uri(&meta_path, key, "GET", future_expires);
        let (status, headers, body) = send_swift_request(Method::GET, &meta_get_uri, &[], &[], None, None).await;
        assert_eq!(status, StatusCode::OK, "escaped metadata must not activate DLO/symlink behavior");
        assert_eq!(body.as_ref(), b"meta-safe!");
        assert!(!headers.contains_key("x-symlink-target"));

        // TempURL PUT on a versioned container archives the overwritten version.
        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-live"),
            &[("x-versions-location", "ver-archive")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "enable versioning");
        let versioned_path = format!("/v1/{account_name}/ver-live/obj.txt");
        let (status, _, _) =
            send_swift_request(Method::PUT, &versioned_path, &[("content-length", "2")], b"v1", Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::CREATED);
        let versioned_put_uri = signed_uri(&versioned_path, key, "PUT", future_expires);
        let (status, _, _) =
            send_swift_request(Method::PUT, &versioned_put_uri, &[("content-length", "2")], b"v2", None, None).await;
        assert_eq!(status, StatusCode::CREATED, "TempURL PUT overwrite succeeds");
        let versions = versioning::list_object_versions(&account_name, "ver-live", "obj.txt", "ver-archive", &creds)
            .await
            .expect("list archived versions");
        assert_eq!(versions.len(), 1, "TempURL PUT must archive the overwritten version");
        let mut reader = object::get_object(&account_name, "ver-archive", &versions[0], &creds, None)
            .await
            .expect("read archived version");
        let mut archived = Vec::new();
        reader.stream.read_to_end(&mut archived).await.expect("read archived body");
        assert_eq!(archived, b"v1");

        // A rejected TempURL PUT must not copy the existing object into the
        // version archive (invalid metadata or over-quota requests).
        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-meta-live"),
            &[("x-versions-location", "ver-meta-archive")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let meta_live_path = format!("/v1/{account_name}/ver-meta-live/obj.txt");
        let (status, _, _) =
            send_swift_request(Method::PUT, &meta_live_path, &[("content-length", "2")], b"v1", Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::CREATED);
        let big_metadata = "x".repeat(300);
        let meta_live_uri = signed_uri(&meta_live_path, key, "PUT", future_expires);
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &meta_live_uri,
            &[("content-length", "2"), ("x-object-meta-big", big_metadata.as_str())],
            b"v2",
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "oversize metadata must be rejected before archiving");
        assert!(
            versioning::list_object_versions(&account_name, "ver-meta-live", "obj.txt", "ver-meta-archive", &creds)
                .await
                .expect("list archived versions after rejected metadata PUT")
                .is_empty(),
            "rejected metadata PUT must not archive the current version"
        );

        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-quota-live"),
            &[("x-versions-location", "ver-quota-archive")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let quota_live_path = format!("/v1/{account_name}/ver-quota-live/obj.txt");
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &quota_live_path,
            &[("content-length", "2")],
            b"v1",
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        container::update_container_metadata(
            &account_name,
            "ver-quota-live",
            &creds,
            MetadataUpdate::default().set("quota-bytes", "2"),
        )
        .await
        .expect("set quota on versioned live container");
        let quota_meta = container::get_container_metadata(&account_name, "ver-quota-live", &creds)
            .await
            .expect("read quota container metadata");
        assert_eq!(quota_meta.custom_metadata.get("quota-bytes").map(String::as_str), Some("2"));
        assert_eq!(quota_meta.bytes_used, 2, "seeded object usage should be reflected");
        let quota_live_uri = signed_uri(&quota_live_path, key, "PUT", future_expires);
        let (status, _, _) =
            send_swift_request(Method::PUT, &quota_live_uri, &[("content-length", "2")], b"v2", None, None).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "over-quota TempURL PUT must be rejected");
        assert!(
            versioning::list_object_versions(&account_name, "ver-quota-live", "obj.txt", "ver-quota-archive", &creds)
                .await
                .expect("list archived versions after over-quota PUT")
                .is_empty(),
            "over-quota TempURL PUT must not archive the current version"
        );

        // Typed archive errors (e.g. archive quota 413) must propagate instead of 500.
        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-typed-live"),
            &[("x-versions-location", "ver-typed-archive")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let typed_live_path = format!("/v1/{account_name}/ver-typed-live/obj.txt");
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &typed_live_path,
            &[("content-length", "2")],
            b"v1",
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        container::update_container_metadata(
            &account_name,
            "ver-typed-archive",
            &creds,
            MetadataUpdate::default().set("quota-bytes", "1"),
        )
        .await
        .expect("set tight quota on archive container");
        let (status, _, body) = send_swift_request(
            Method::PUT,
            &typed_live_path,
            &[("content-length", "2")],
            b"v2",
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "archive quota rejection must remain typed 413: {}",
            String::from_utf8_lossy(&body)
        );
        let (status, _, body) = send_swift_request(Method::GET, &typed_live_path, &[], &[], Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), b"v1", "failed archive must leave the live object unchanged");

        // Versioned DELETE restore goes through the normal copy path: overwriting
        // an existing live object discounts its size/count, so restoring at the
        // same byte size and object count still fits the quota.
        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-restore-quota-live"),
            &[("x-versions-location", "ver-restore-quota-archive")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let restore_quota_path = format!("/v1/{account_name}/ver-restore-quota-live/obj.txt");
        for value in [b"v1".as_slice(), b"v2".as_slice()] {
            let (status, _, _) = send_swift_request(
                Method::PUT,
                &restore_quota_path,
                &[("content-length", "2")],
                value,
                Some(creds.clone()),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::CREATED);
        }
        container::update_container_metadata(
            &account_name,
            "ver-restore-quota-live",
            &creds,
            MetadataUpdate::default().set("quota-bytes", "2").set("quota-count", "1"),
        )
        .await
        .expect("set live container at byte and count quota limits");
        let restore_quota_meta = container::get_container_metadata(&account_name, "ver-restore-quota-live", &creds)
            .await
            .expect("read quota-limited live metadata");
        assert_eq!(restore_quota_meta.bytes_used, 2);
        assert_eq!(restore_quota_meta.custom_metadata.get("quota-count").map(String::as_str), Some("1"));

        let (status, _, body) =
            send_swift_request(Method::DELETE, &restore_quota_path, &[], &[], Some(creds.clone()), None).await;
        assert_eq!(
            status,
            StatusCode::NO_CONTENT,
            "versioned overwrite restore at equal size and count must fit quota: {}",
            String::from_utf8_lossy(&body)
        );
        let (status, _, body) = send_swift_request(Method::GET, &restore_quota_path, &[], &[], Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::OK, "versioned restore must not delete the live object");
        assert_eq!(body.as_ref(), b"v1", "versioned DELETE must restore the previous archived version");

        // A restore that grows a live object past quota-bytes must be rejected
        // instead of bypassing quota admission, and must leave both the live
        // object and its archived version intact.
        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-restore-over-limit-live"),
            &[("x-versions-location", "ver-restore-over-limit-archive")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let over_limit_path = format!("/v1/{account_name}/ver-restore-over-limit-live/obj.txt");
        let large_payload = vec![b'a'; 900];
        let (status, _, _) = send_swift_request(
            Method::PUT,
            &over_limit_path,
            &[("content-length", "900")],
            &large_payload,
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let (status, _, _) =
            send_swift_request(Method::PUT, &over_limit_path, &[("content-length", "1")], b"b", Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::CREATED);
        container::update_container_metadata(
            &account_name,
            "ver-restore-over-limit-live",
            &creds,
            MetadataUpdate::default().set("quota-bytes", "500"),
        )
        .await
        .expect("set quota on over-limit live container");
        let (status, _, body) = send_swift_request(Method::DELETE, &over_limit_path, &[], &[], Some(creds.clone()), None).await;
        assert_eq!(
            status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "restore exceeding quota-bytes must be rejected: {}",
            String::from_utf8_lossy(&body)
        );
        let (status, _, body) = send_swift_request(Method::GET, &over_limit_path, &[], &[], Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), b"b", "rejected restore must leave the small live object unchanged");
        assert_eq!(
            versioning::list_object_versions(
                &account_name,
                "ver-restore-over-limit-live",
                "obj.txt",
                "ver-restore-over-limit-archive",
                &creds,
            )
            .await
            .expect("list archived versions after rejected over-limit restore")
            .len(),
            1,
            "rejected over-limit restore must keep the archived version"
        );

        // Restoring an archive entry for an absent live key must also pass
        // quota-count and quota-bytes admission, not recreate the key past quota.
        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-restore-absent-live"),
            &[("x-versions-location", "ver-restore-absent-archive")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let absent_path = format!("/v1/{account_name}/ver-restore-absent-live/obj.txt");
        let (status, _, _) =
            send_swift_request(Method::PUT, &absent_path, &[("content-length", "2")], b"v1", Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::CREATED);
        versioning::archive_current_version(
            &account_name,
            "ver-restore-absent-live",
            "obj.txt",
            "ver-restore-absent-archive",
            &creds,
        )
        .await
        .expect("archive version for absent-live restore test");
        object::delete_object(&account_name, "ver-restore-absent-live", "obj.txt", &creds)
            .await
            .expect("remove live key while keeping archive entry");
        let occupied_path = format!("/v1/{account_name}/ver-restore-absent-live/occupied.txt");
        let (status, _, _) =
            send_swift_request(Method::PUT, &occupied_path, &[("content-length", "1")], b"x", Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::CREATED);
        container::update_container_metadata(
            &account_name,
            "ver-restore-absent-live",
            &creds,
            MetadataUpdate::default().set("quota-count", "1").set("quota-bytes", "100"),
        )
        .await
        .expect("set count quota on absent-live restore container");
        let (status, _, body) = send_swift_request(Method::DELETE, &absent_path, &[], &[], Some(creds.clone()), None).await;
        assert_eq!(
            status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "absent-key restore exceeding quota-count must be rejected: {}",
            String::from_utf8_lossy(&body)
        );
        assert!(
            object::head_object(&account_name, "ver-restore-absent-live", "obj.txt", &creds)
                .await
                .is_err(),
            "quota-count-rejected restore must not recreate the live key"
        );

        container::update_container_metadata(
            &account_name,
            "ver-restore-absent-live",
            &creds,
            MetadataUpdate::default().set("quota-count", "2").set("quota-bytes", "1"),
        )
        .await
        .expect("set byte quota on absent-live restore container");
        let (status, _, body) = send_swift_request(Method::DELETE, &absent_path, &[], &[], Some(creds.clone()), None).await;
        assert_eq!(
            status,
            StatusCode::PAYLOAD_TOO_LARGE,
            "absent-key restore exceeding quota-bytes must be rejected: {}",
            String::from_utf8_lossy(&body)
        );
        assert!(
            object::head_object(&account_name, "ver-restore-absent-live", "obj.txt", &creds)
                .await
                .is_err(),
            "quota-bytes-rejected restore must not recreate the live key"
        );
        assert_eq!(
            versioning::list_object_versions(
                &account_name,
                "ver-restore-absent-live",
                "obj.txt",
                "ver-restore-absent-archive",
                &creds,
            )
            .await
            .expect("list archived versions after rejected absent-live restores")
            .len(),
            1,
            "rejected absent-key restores must keep the archived version"
        );

        // TempURL PUT must enforce the archive container's write ACL before
        // archiving, matching authenticated PUT behavior.
        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-acl-live"),
            &[("x-versions-location", "ver-acl-archive")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let acl_live_path = format!("/v1/{account_name}/ver-acl-live/obj.txt");
        let (status, _, _) =
            send_swift_request(Method::PUT, &acl_live_path, &[("content-length", "2")], b"v1", Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::CREATED);
        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-acl-archive"),
            &[("x-container-write", "AUTH_a_different_project")],
            &[],
            Some(admin),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "restrict archive container write ACL");
        let (status, _, _) =
            send_swift_request(Method::PUT, &acl_live_path, &[("content-length", "2")], b"v2", Some(creds.clone()), None).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "authenticated PUT to a write-restricted archive must be denied"
        );
        let acl_put_uri = signed_uri(&acl_live_path, key, "PUT", future_expires);
        let (status, _, body) =
            send_swift_request(Method::PUT, &acl_put_uri, &[("content-length", "2")], b"v2", None, None).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "TempURL PUT must enforce archive container write ACLs: {}",
            String::from_utf8_lossy(&body)
        );
        let (status, _, body) = send_swift_request(Method::GET, &acl_live_path, &[], &[], Some(creds.clone()), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), b"v1", "ACL-denied TempURL PUT must leave the live object unchanged");
        assert!(
            versioning::list_object_versions(&account_name, "ver-acl-live", "obj.txt", "ver-acl-archive", &creds)
                .await
                .expect("list archive versions after ACL-denied TempURL PUT")
                .is_empty(),
            "ACL-denied TempURL PUT must not archive the current version"
        );

        // TempURL PUT must not mask a missing archive container when the live key is absent.
        let (status, _, _) = send_swift_request(
            Method::POST,
            &format!("/v1/{account_name}/ver-missing-live"),
            &[("x-versions-location", "ver-missing-archive")],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (status, _, _) = send_swift_request(
            Method::DELETE,
            &format!("/v1/{account_name}/ver-missing-archive"),
            &[],
            &[],
            Some(creds.clone()),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "delete archive container");
        let missing_live_path = format!("/v1/{account_name}/ver-missing-live/new.txt");
        let missing_put_uri = signed_uri(&missing_live_path, key, "PUT", future_expires);
        let (status, _, body) =
            send_swift_request(Method::PUT, &missing_put_uri, &[("content-length", "2")], b"v1", None, None).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "TempURL PUT with a missing archive container must fail: {}",
            String::from_utf8_lossy(&body)
        );
        assert!(
            matches!(
                object::head_object(&account_name, "ver-missing-live", "new.txt", &creds).await,
                Err(rustfs_protocols::swift::SwiftError::NotFound(_))
            ),
            "TempURL PUT with a missing archive container must not write the live object"
        );
    }));
    runtime.block_on(handle).expect("TempURL integration task panicked");
}
