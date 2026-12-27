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

//! End-to-end Swift protocol hardening integration tests.
//!
//! Covers:
//! - Unknown-length (`-1`) and lying `Content-Length` upload size bounds (`MAX_OBJECT_SIZE`).
//! - Container byte & object count quotas enforced across regular PUT, concurrent PUT races,
//!   bulk archive extraction, FormPost, SLO PUT, DLO registration, and server-side COPY.
//! - Bulk archive compression-bomb rejection and FormPost open-redirect / binary-safety guards.

#![recursion_limit = "256"]
#![cfg(feature = "swift")]

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::{HeaderMap, Method, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use rustfs_credentials::Credentials;
use rustfs_data_usage::{BucketUsageInfo, DataUsageInfo};
use rustfs_keystone::KEYSTONE_CREDENTIALS;
use rustfs_protocols::swift::bulk::{
    ArchiveFormat, BulkDeleteResponse, BulkExtractLimits, BulkExtractResponse, handle_bulk_delete, handle_bulk_extract,
    handle_bulk_extract_with_limits,
};
use rustfs_protocols::swift::container::{
    ContainerMapper, get_container_metadata, list_objects, set_container_acl, update_container_metadata,
};
use rustfs_protocols::swift::dlo::handle_dlo_register;
use rustfs_protocols::swift::formpost::{generate_signature, handle_formpost};
use rustfs_protocols::swift::handler::{SwiftRequestBody, SwiftService};
use rustfs_protocols::swift::object::{
    copy_object, delete_object, get_object, head_object, put_object, put_object_with_max_size, put_object_with_metadata,
};
use rustfs_protocols::swift::slo::handle_slo_put;
use rustfs_protocols::swift::{MetadataUpdate, SwiftError};
use rustfs_s3_types::Body as S3Body;
use rustfs_test_utils::TestECStoreEnv;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Barrier;
use tower::ServiceExt;

mod ecstore_test_compat;
use ecstore_test_compat::{ObjectOptions, PutObjReader, invalidate_data_usage_snapshot_cache, store_data_usage_in_backend};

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

fn keystone_user_credentials(project_id: &str, user_id: &str) -> Credentials {
    let mut claims = HashMap::new();
    claims.insert("keystone_project_id".to_string(), json!(project_id));
    claims.insert("keystone_user_id".to_string(), json!(user_id));
    claims.insert("keystone_roles".to_string(), json!(["member"]));

    Credentials {
        access_key: format!("keystone:{user_id}"),
        claims: Some(claims),
        ..Default::default()
    }
}

fn keystone_admin_credentials(project_id: &str) -> Credentials {
    let mut credentials = keystone_user_credentials(project_id, "project-admin");
    credentials
        .claims
        .as_mut()
        .expect("Keystone claims")
        .insert("keystone_roles".to_string(), json!(["admin"]));
    credentials
}

type TestHttpBody = UnsyncBoxBody<Bytes, std::io::Error>;

async fn send_swift_http(
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body_bytes: Vec<u8>,
    creds: Option<Credentials>,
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
        .scope(creds, async move { service.oneshot(req).await.expect("SwiftService call") })
        .await;
    let status = resp.status();
    let payload = resp
        .into_body()
        .collect()
        .await
        .expect("collect Swift HTTP body")
        .to_bytes()
        .to_vec();
    (status, payload)
}

async fn seed_empty_usage_snapshot(env: &TestECStoreEnv, buckets: &[String]) {
    let mut info = DataUsageInfo {
        last_update: Some(SystemTime::now()),
        usage_snapshot_complete: true,
        buckets_count: buckets.len() as u64,
        ..Default::default()
    };
    for bucket in buckets {
        info.buckets_usage.insert(bucket.clone(), BucketUsageInfo::default());
        info.bucket_sizes.insert(bucket.clone(), 0);
    }
    info.calculate_totals();
    store_data_usage_in_backend(info, env.ecstore.clone())
        .await
        .expect("seed data usage snapshot");
    invalidate_data_usage_snapshot_cache().await;
}

fn headers_with_len(len: usize) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("content-length", len.to_string().parse().expect("valid content-length"));
    headers
}

fn boxed_body(bytes: Vec<u8>) -> SwiftRequestBody {
    UnsyncBoxBody::new(Full::new(Bytes::from(bytes)).map_err(|never: std::convert::Infallible| match never {}))
}

async fn make_tar(files: &[(&str, &[u8])]) -> Vec<u8> {
    let buf = Cursor::new(Vec::new());
    let mut builder = tokio_tar::Builder::new(buf);
    for &(name, data) in files {
        let mut header = tokio_tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, name, Cursor::new(data))
            .await
            .expect("append tar entry");
    }
    builder.into_inner().await.expect("finish tar").into_inner()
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

/// All scenarios share ONE `TestECStoreEnv` because Swift resolves the ambient
/// process-wide object store handle. Spawns the async body onto a 16 MiB Tokio
/// worker thread so libtest's 2 MiB calling thread never polls the ECStore
/// state machine in unoptimized debug builds.
#[test]
fn swift_hardening_bounds_and_quotas_end_to_end() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(16 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build multi-thread test runtime");

    let handle = runtime.spawn(Box::pin(async {
        let env = TestECStoreEnv::builder().prefix("swift_hardening").build().await;
        let project_id = "swifthardenproj";
        let account = format!("AUTH_{project_id}");
        let creds = keystone_credentials(project_id);
        let mapper = ContainerMapper::default();

        let containers = [
            "size-limits",
            "quota-put",
            "quota-race",
            "quota-bulk",
            "quota-formpost",
            "quota-slo-tight",
            "quota-slo-ok",
            "quota-dlo",
            "quota-copy-src",
            "quota-copy-dst",
            "quota-copy-overwrite",
            "acl-settings",
            "copy-records",
            "acl-readonly",
            "acl-writable",
            "acl-user-scoped",
            "ghsa-owned",
            "ghsa-protected",
            "ghsa-3fmq",
        ];
        let mut buckets = Vec::with_capacity(containers.len());
        for c in containers {
            let bucket = mapper.swift_to_s3_bucket(c, project_id);
            env.make_bucket(&bucket, false).await;
            buckets.push(bucket);
        }
        seed_empty_usage_snapshot(&env, &buckets).await;

        Box::pin(scenario_unknown_length_and_negative_content_length(&account, &creds)).await;
        Box::pin(scenario_regular_put_and_delete_quotas(&account, &creds)).await;
        Box::pin(scenario_concurrent_put_quota_race(&account, &creds)).await;
        Box::pin(scenario_bulk_extract_quota_and_compression_bomb(&account, &creds)).await;
        Box::pin(scenario_bulk_delete_functional(&account, &creds)).await;
        Box::pin(scenario_formpost_quota_binary_and_redirect(&account, &creds)).await;
        Box::pin(scenario_slo_put_atomic_two_object_quota(&account, &creds)).await;
        Box::pin(scenario_dlo_register_quota(&account, &creds)).await;
        Box::pin(scenario_copy_object_destination_quota(&account, &creds)).await;
        Box::pin(scenario_copy_object_drops_source_replication_history(&env, project_id, &account, &creds)).await;
        Box::pin(ghsa_q8f2_container_and_account_mutations(project_id, &account)).await;
        Box::pin(ghsa_j5h3_bulk_delete_enforces_container_write_acls(project_id, &account, &creds)).await;
        Box::pin(ghsa_j5h3_bulk_extract_enforces_container_write_acls(project_id, &account, &creds)).await;
        Box::pin(ghsa_5vv7_swift_user_metadata_is_inert(&account, &creds)).await;
        Box::pin(ghsa_5vv7_r7jv_3rx3_swift_slo_dlo_enforce_segment_container_acls(
            project_id, &account, &creds,
        ))
        .await;
        Box::pin(ghsa_3fmq_swift_rejects_reserved_directory_markers_end_to_end(&account, &creds)).await;
    }));
    runtime.block_on(handle).expect("hardening integration task panicked");
}

async fn scenario_unknown_length_and_negative_content_length(account: &str, creds: &Credentials) {
    // Negative Content-Length header must be rejected with 400 BadRequest.
    let mut neg_headers = HeaderMap::new();
    neg_headers.insert("content-length", "-1".parse().expect("header"));
    let err = put_object(account, "size-limits", "neg.bin", creds, Cursor::new(b"abc".to_vec()), &neg_headers)
        .await
        .expect_err("negative Content-Length must fail");
    assert!(matches!(err, SwiftError::BadRequest(_)));

    // Unknown-length upload within max_object_size succeeds.
    let exact = vec![0x5Au8; 1024];
    put_object_with_max_size(
        account,
        "size-limits",
        "exact.bin",
        creds,
        Cursor::new(exact.clone()),
        &HeaderMap::new(),
        1024,
    )
    .await
    .expect("unknown-length upload at limit must succeed");

    let mut reader = get_object(account, "size-limits", "exact.bin", creds, None)
        .await
        .expect("read back exact.bin");
    let mut read_back = Vec::new();
    reader.stream.read_to_end(&mut read_back).await.expect("read stream");
    assert_eq!(read_back, exact);

    // Unknown-length upload exceeding max_object_size aborts with 413 and does NOT commit.
    let oversized = vec![0xA5u8; 2048];
    let err = put_object_with_max_size(
        account,
        "size-limits",
        "too-big-unknown.bin",
        creds,
        Cursor::new(oversized.clone()),
        &HeaderMap::new(),
        1024,
    )
    .await
    .expect_err("unknown-length upload exceeding max size must fail closed");
    assert!(
        matches!(err, SwiftError::RequestEntityTooLarge(_)),
        "expected RequestEntityTooLarge, got {err:?}"
    );
    assert!(
        matches!(
            head_object(account, "size-limits", "too-big-unknown.bin", creds).await,
            Err(SwiftError::NotFound(_))
        ),
        "aborted oversized upload must not commit an object"
    );

    // Lying declared Content-Length (512) with stream larger than max_object_size (1024) also aborts with 413.
    let err = put_object_with_max_size(
        account,
        "size-limits",
        "lying-len.bin",
        creds,
        Cursor::new(oversized),
        &headers_with_len(512),
        1024,
    )
    .await
    .expect_err("body exceeding max size despite smaller declared Content-Length must fail");
    assert!(matches!(err, SwiftError::RequestEntityTooLarge(_)));
    assert!(matches!(
        head_object(account, "size-limits", "lying-len.bin", creds).await,
        Err(SwiftError::NotFound(_))
    ));
}

async fn scenario_regular_put_and_delete_quotas(account: &str, creds: &Credentials) {
    update_container_metadata(
        account,
        "quota-put",
        creds,
        MetadataUpdate::default().set("quota-bytes", "1000").set("quota-count", "3"),
    )
    .await
    .expect("set quota-put metadata");

    // Byte quota rejects missing Content-Length with 411 LengthRequired.
    let err = put_object(account, "quota-put", "no-len.bin", creds, Cursor::new(vec![1u8; 10]), &HeaderMap::new())
        .await
        .expect_err("byte quota requires Content-Length");
    assert!(matches!(err, SwiftError::LengthRequired(_)));

    // 600B succeeds and updates in-memory usage overlay immediately.
    put_object(account, "quota-put", "o1.bin", creds, Cursor::new(vec![1u8; 600]), &headers_with_len(600))
        .await
        .expect("600B upload fits in 1000B quota");
    let meta = get_container_metadata(account, "quota-put", creds)
        .await
        .expect("container usage reflects commit immediately");
    assert_eq!(meta.bytes_used, 600);
    assert_eq!(meta.object_count, 1);

    // Second 600B exceeds 1000B byte quota.
    let err = put_object(
        account,
        "quota-put",
        "o2-big.bin",
        creds,
        Cursor::new(vec![2u8; 600]),
        &headers_with_len(600),
    )
    .await
    .expect_err("1200B total must exceed 1000B byte quota");
    assert!(matches!(err, SwiftError::RequestEntityTooLarge(_)));

    // Fill to 3 objects (600 + 200 + 100 = 900B).
    put_object(account, "quota-put", "o2.bin", creds, Cursor::new(vec![2u8; 200]), &headers_with_len(200))
        .await
        .expect("o2 fits");
    put_object(account, "quota-put", "o3.bin", creds, Cursor::new(vec![3u8; 100]), &headers_with_len(100))
        .await
        .expect("o3 fits");

    // 4th object exceeds quota-count=3 even though bytes (910) <= 1000.
    let err = put_object(account, "quota-put", "o4.bin", creds, Cursor::new(vec![4u8; 10]), &headers_with_len(10))
        .await
        .expect_err("4th object must exceed count quota 3");
    assert!(matches!(err, SwiftError::RequestEntityTooLarge(_)));

    // Deleting o3 frees count and bytes immediately so a new object can land.
    delete_object(account, "quota-put", "o3.bin", creds).await.expect("delete o3");
    put_object(account, "quota-put", "o4.bin", creds, Cursor::new(vec![4u8; 150]), &headers_with_len(150))
        .await
        .expect("upload after delete must succeed");
}

async fn scenario_concurrent_put_quota_race(account: &str, creds: &Credentials) {
    update_container_metadata(account, "quota-race", creds, MetadataUpdate::default().set("quota-bytes", "1000"))
        .await
        .expect("set quota-race metadata");

    let concurrency = 6usize;
    let barrier = Arc::new(Barrier::new(concurrency));
    let mut handles = Vec::with_capacity(concurrency);
    for idx in 0..concurrency {
        let barrier = Arc::clone(&barrier);
        let account = account.to_string();
        let creds = creds.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            put_object(
                &account,
                "quota-race",
                &format!("race-{idx}.bin"),
                &creds,
                Cursor::new(vec![idx as u8; 600]),
                &headers_with_len(600),
            )
            .await
        }));
    }

    let mut ok_count = 0usize;
    let mut quota_rejected = 0usize;
    for handle in handles {
        match handle.await.expect("worker task") {
            Ok(_) => ok_count += 1,
            Err(SwiftError::RequestEntityTooLarge(_)) => quota_rejected += 1,
            Err(other) => panic!("unexpected error in concurrent quota race: {other:?}"),
        }
    }

    assert_eq!(ok_count, 1, "at most one 600B upload may commit under a 1000B quota");
    assert_eq!(quota_rejected, concurrency - 1);

    let objects = list_objects(account, "quota-race", creds, None, None, None, None)
        .await
        .expect("list quota-race");
    assert_eq!(objects.len(), 1, "committed objects must match admitted count");
}

async fn scenario_bulk_extract_quota_and_compression_bomb(account: &str, creds: &Credentials) {
    update_container_metadata(account, "quota-bulk", creds, MetadataUpdate::default().set("quota-bytes", "500"))
        .await
        .expect("set quota-bulk metadata");

    let tar_bytes = make_tar(&[("first.bin", &[b'a'; 300]), ("second.bin", &[b'b'; 300])]).await;
    let resp = handle_bulk_extract(account, "quota-bulk", ArchiveFormat::Tar, tar_bytes, creds)
        .await
        .expect("bulk extract returns JSON summary");
    let body = resp.into_body().collect().await.expect("collect resp").to_bytes();
    let parsed: BulkExtractResponse = serde_json::from_slice(&body).expect("parse bulk extract json");
    assert_eq!(parsed.number_files_created, 1, "only the first 300B file fits in 500B quota");
    assert_eq!(parsed.errors.len(), 1, "second 300B file must be rejected by container quota");
    assert!(head_object(account, "quota-bulk", "first.bin", creds).await.is_ok());
    assert!(matches!(
        head_object(account, "quota-bulk", "second.bin", creds).await,
        Err(SwiftError::NotFound(_))
    ));

    // Gzip bomb fails closed with 413 at the streaming decompression cap.
    let bomb_tar = make_tar(&[("bomb.bin", &vec![0u8; 2 * 1024 * 1024])]).await;
    let mut encoder = async_compression::tokio::write::GzipEncoder::new(Cursor::new(Vec::new()));
    encoder.write_all(&bomb_tar).await.expect("write bomb");
    encoder.shutdown().await.expect("finish gzip");
    let gz_bomb = encoder.into_inner().into_inner();

    let err = handle_bulk_extract_with_limits(
        account,
        "quota-bulk",
        ArchiveFormat::TarGz,
        gz_bomb,
        creds,
        BulkExtractLimits {
            max_archive_bytes: 1024 * 1024,
            max_total_decompressed_bytes: 32 * 1024,
            max_entry_bytes: 32 * 1024,
            max_files: 10,
            max_total_entries: 20,
            max_errors: 10,
        },
    )
    .await
    .expect_err("gzip bomb must be rejected with 413");
    assert!(matches!(err, SwiftError::RequestEntityTooLarge(_)));
}

async fn scenario_bulk_delete_functional(account: &str, creds: &Credentials) {
    let resp = handle_bulk_delete(account, "/quota-bulk/first.bin\n/quota-bulk/missing.bin\n".to_string(), creds)
        .await
        .expect("bulk delete succeeds");
    let body = resp.into_body().collect().await.expect("collect resp").to_bytes();
    let parsed: BulkDeleteResponse = serde_json::from_slice(&body).expect("parse bulk delete json");
    assert_eq!(parsed.number_deleted, 2); // Swift delete_object is idempotent for missing objects
    assert!(parsed.errors.is_empty());
    assert!(matches!(
        head_object(account, "quota-bulk", "first.bin", creds).await,
        Err(SwiftError::NotFound(_))
    ));
}

async fn scenario_formpost_quota_binary_and_redirect(account: &str, creds: &Credentials) {
    update_container_metadata(account, "quota-formpost", creds, MetadataUpdate::default().set("quota-bytes", "500"))
        .await
        .expect("set quota-formpost metadata");

    let path = format!("/v1/{account}/quota-formpost");
    let signed_redirect = "https://portal.example.com/upload-result";
    let key = "formpost-signing-secret";
    let expires = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() + 3600;
    let sig = generate_signature(&path, signed_redirect, 2048, 2, expires, key).expect("sign formpost");
    let boundary = "----HardeningFormPost";
    let content_type = format!("multipart/form-data; boundary={boundary}");

    // Over-quota upload (600B > 500B) fails and redirects ONLY to signed origin, ignoring cross-origin redirect_error.
    let over_body = build_formpost_multipart(
        boundary,
        &[
            ("redirect", signed_redirect),
            ("redirect_error", "https://attacker.invalid/phish"),
            ("max_file_size", "2048"),
            ("max_file_count", "2"),
            ("expires", &expires.to_string()),
            ("signature", &sig),
        ],
        &[("file", "oversized.bin", &[0xEEu8; 600])],
    );
    let resp = handle_formpost(account, "quota-formpost", &path, &content_type, over_body, key, creds)
        .await
        .expect("authenticated FormPost returns 303 on upload error");
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let location = resp.headers().get("location").and_then(|v| v.to_str().ok()).unwrap();
    assert!(
        location.starts_with("https://portal.example.com/upload-result?status=400&"),
        "cross-origin redirect_error must be ignored, got {location}"
    );
    assert!(matches!(
        head_object(account, "quota-formpost", "oversized.bin", creds).await,
        Err(SwiftError::NotFound(_))
    ));

    // Within-quota binary payload (non-UTF-8 bytes) succeeds and round-trips losslessly.
    let binary_payload: Vec<u8> = vec![0xFF, 0xFE, 0x00, 0x80, b'\r', b'\n', 0x01, 0xAB, 0xCD, 0x99];
    let ok_body = build_formpost_multipart(
        boundary,
        &[
            ("redirect", signed_redirect),
            ("max_file_size", "2048"),
            ("max_file_count", "2"),
            ("expires", &expires.to_string()),
            ("signature", &sig),
        ],
        &[("file", "raw.bin", &binary_payload)],
    );
    let resp = handle_formpost(account, "quota-formpost", &path, &content_type, ok_body, key, creds)
        .await
        .expect("valid FormPost succeeds");
    assert_eq!(resp.status(), StatusCode::SEE_OTHER);
    let location = resp.headers().get("location").and_then(|v| v.to_str().ok()).unwrap();
    assert_eq!(location, "https://portal.example.com/upload-result?status=201&message=Created");

    let mut reader = get_object(account, "quota-formpost", "raw.bin", creds, None)
        .await
        .expect("read uploaded binary");
    let mut read_back = Vec::new();
    reader.stream.read_to_end(&mut read_back).await.expect("read stream");
    assert_eq!(read_back, binary_payload);
}

async fn scenario_slo_put_atomic_two_object_quota(account: &str, creds: &Credentials) {
    // Upload one valid segment in quota-copy-src.
    let seg_data = b"segment-payload-1".to_vec();
    let seg_etag = put_object(
        account,
        "quota-copy-src",
        "seg1",
        creds,
        Cursor::new(seg_data.clone()),
        &headers_with_len(seg_data.len()),
    )
    .await
    .expect("upload SLO segment");

    let manifest_json = serde_json::to_vec(&json!({
        "segments": [{
            "path": "/quota-copy-src/seg1",
            "size_bytes": seg_data.len(),
            "etag": seg_etag.trim_matches('"')
        }]
    }))
    .expect("serialize manifest");

    // Container with quota-count=1 must reject SLO PUT (which writes 2 objects: manifest + marker)
    // BEFORE creating either object.
    update_container_metadata(account, "quota-slo-tight", creds, MetadataUpdate::default().set("quota-count", "1"))
        .await
        .expect("set quota-slo-tight metadata");

    let err = handle_slo_put(
        account,
        "quota-slo-tight",
        "combo",
        boxed_body(manifest_json.clone()),
        &headers_with_len(manifest_json.len()),
        &Some(creds.clone()),
    )
    .await
    .expect_err("SLO PUT requiring 2 objects must fail under quota-count=1");
    assert!(matches!(err, SwiftError::RequestEntityTooLarge(_)));
    assert!(
        matches!(
            head_object(account, "quota-slo-tight", "combo.slo-manifest", creds).await,
            Err(SwiftError::NotFound(_))
        ),
        "rejected SLO PUT must not leave behind an orphan .slo-manifest"
    );

    // Container with quota-count=2 allows the SLO PUT (manifest + marker).
    update_container_metadata(
        account,
        "quota-slo-ok",
        creds,
        MetadataUpdate::default().set("quota-count", "2").set("quota-bytes", "10000"),
    )
    .await
    .expect("set quota-slo-ok metadata");

    let resp = handle_slo_put(
        account,
        "quota-slo-ok",
        "combo",
        boxed_body(manifest_json.clone()),
        &headers_with_len(manifest_json.len()),
        &Some(creds.clone()),
    )
    .await
    .expect("SLO PUT with room for 2 objects must succeed");
    assert_eq!(resp.status(), StatusCode::CREATED);
    assert!(
        head_object(account, "quota-slo-ok", "combo.slo-manifest", creds)
            .await
            .is_ok()
    );
    assert!(head_object(account, "quota-slo-ok", "combo", creds).await.is_ok());
}

async fn scenario_dlo_register_quota(account: &str, creds: &Credentials) {
    update_container_metadata(account, "quota-dlo", creds, MetadataUpdate::default().set("quota-count", "1"))
        .await
        .expect("set quota-dlo metadata");

    let resp = handle_dlo_register(
        account,
        "quota-dlo",
        "dlo-1",
        "quota-copy-src/seg",
        &HeaderMap::new(),
        &Some(creds.clone()),
    )
    .await
    .expect("first DLO registration fits count=1");
    assert_eq!(resp.status(), StatusCode::CREATED);

    let err = handle_dlo_register(
        account,
        "quota-dlo",
        "dlo-2",
        "quota-copy-src/seg",
        &HeaderMap::new(),
        &Some(creds.clone()),
    )
    .await
    .expect_err("second DLO registration must exceed count=1 quota");
    assert!(matches!(err, SwiftError::RequestEntityTooLarge(_)));
}

/// A Swift COPY writes a new object. The source's replication status and the
/// version ids a target assigned to it belong to the source's replica.
async fn scenario_copy_object_drops_source_replication_history(
    env: &TestECStoreEnv,
    project_id: &str,
    account: &str,
    creds: &Credentials,
) {
    use rustfs_storage_api::{ObjectIO as _, ObjectOperations as _};
    use rustfs_utils::http::{
        SUFFIX_REPLICATION_STATUS, SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX, contains_key_str, insert_str,
    };

    const ARN: &str = "arn:rustfs:replication::target-1:bucket";
    let bucket = ContainerMapper::default().swift_to_s3_bucket("copy-records", project_id);
    let target_version = format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{ARN}");
    let mut user_defined = HashMap::from([("x-amz-meta-owner".to_string(), "source".to_string())]);
    insert_str(&mut user_defined, SUFFIX_REPLICATION_STATUS, format!("{ARN}=COMPLETED;"));
    insert_str(&mut user_defined, &target_version, "assigned-by-target".to_string());
    env.ecstore
        .put_object(
            &bucket,
            "source.bin",
            &mut PutObjReader::from_vec(vec![0x33u8; 64]),
            &ObjectOptions {
                user_defined,
                ..Default::default()
            },
        )
        .await
        .expect("seed replicated source");

    for destination in ["copied.bin", "source.bin"] {
        copy_object(
            account,
            "copy-records",
            "source.bin",
            account,
            "copy-records",
            destination,
            creds,
            &HeaderMap::new(),
        )
        .await
        .expect("COPY replicated source");
        let copied = env
            .ecstore
            .get_object_info(&bucket, destination, &ObjectOptions::default())
            .await
            .expect("stat copied object");
        assert_eq!(copied.user_defined.get("x-amz-meta-owner").map(String::as_str), Some("source"));
        for suffix in [SUFFIX_REPLICATION_STATUS, target_version.as_str()] {
            assert!(!contains_key_str(&copied.user_defined, suffix), "{destination} inherited {suffix}");
        }
    }
}

async fn scenario_copy_object_destination_quota(account: &str, creds: &Credentials) {
    update_container_metadata(account, "quota-copy-dst", creds, MetadataUpdate::default().set("quota-bytes", "500"))
        .await
        .expect("set quota-copy-dst metadata");

    put_object(
        account,
        "quota-copy-src",
        "big.bin",
        creds,
        Cursor::new(vec![0x11u8; 600]),
        &headers_with_len(600),
    )
    .await
    .expect("put big source");
    put_object(
        account,
        "quota-copy-src",
        "small.bin",
        creds,
        Cursor::new(vec![0x22u8; 200]),
        &headers_with_len(200),
    )
    .await
    .expect("put small source");

    let err = copy_object(
        account,
        "quota-copy-src",
        "big.bin",
        account,
        "quota-copy-dst",
        "copied-big.bin",
        creds,
        &HeaderMap::new(),
    )
    .await
    .expect_err("COPY exceeding destination quota must fail");
    assert!(matches!(err, SwiftError::RequestEntityTooLarge(_)));
    assert!(matches!(
        head_object(account, "quota-copy-dst", "copied-big.bin", creds).await,
        Err(SwiftError::NotFound(_))
    ));

    copy_object(
        account,
        "quota-copy-src",
        "small.bin",
        account,
        "quota-copy-dst",
        "copied-small.bin",
        creds,
        &HeaderMap::new(),
    )
    .await
    .expect("COPY within destination quota must succeed");
    assert!(
        head_object(account, "quota-copy-dst", "copied-small.bin", creds)
            .await
            .is_ok()
    );

    // Same-object self-copy (metadata update in place) must complete without deadlocking
    // on ECStore object locks and must preserve exact payload bytes.
    let mut self_copy_headers = HeaderMap::new();
    self_copy_headers.insert("x-object-meta-revision", "2".parse().expect("valid header"));
    copy_object(
        account,
        "quota-copy-dst",
        "copied-small.bin",
        account,
        "quota-copy-dst",
        "copied-small.bin",
        creds,
        &self_copy_headers,
    )
    .await
    .expect("same-object self-copy must succeed without deadlocking");
    let updated_info = head_object(account, "quota-copy-dst", "copied-small.bin", creds)
        .await
        .expect("HEAD after self-copy");
    assert_eq!(updated_info.user_defined.get("revision").map(String::as_str), Some("2"));
    let mut reader = get_object(account, "quota-copy-dst", "copied-small.bin", creds, None)
        .await
        .expect("GET after self-copy");
    let mut read_back = Vec::new();
    reader.stream.read_to_end(&mut read_back).await.expect("read after self-copy");
    assert_eq!(read_back, vec![0x22u8; 200]);

    // Overwriting an existing destination under an active quota uses the byte
    // delta and the observed-ETag precondition. A 400B source copied over the
    // 200B destination adds only 200B; a full 400B reservation would exceed
    // the 500B quota (200 + 400 > 500).
    put_object(
        account,
        "quota-copy-src",
        "medium.bin",
        creds,
        Cursor::new(vec![0x33u8; 400]),
        &headers_with_len(400),
    )
    .await
    .expect("put medium source");
    copy_object(
        account,
        "quota-copy-src",
        "medium.bin",
        account,
        "quota-copy-dst",
        "copied-small.bin",
        creds,
        &HeaderMap::new(),
    )
    .await
    .expect("overwrite COPY within quota delta must succeed");
    let mut reader = get_object(account, "quota-copy-dst", "copied-small.bin", creds, None)
        .await
        .expect("GET after overwrite COPY");
    let mut read_back = Vec::new();
    reader
        .stream
        .read_to_end(&mut read_back)
        .await
        .expect("read after overwrite COPY");
    assert_eq!(read_back, vec![0x33u8; 400], "overwrite COPY content must replace destination");

    // Same-size overwrite reserves zero bytes and must still satisfy the
    // destination ETag precondition.
    put_object(
        account,
        "quota-copy-src",
        "same-size.bin",
        creds,
        Cursor::new(vec![0x44u8; 400]),
        &headers_with_len(400),
    )
    .await
    .expect("put same-size source");
    copy_object(
        account,
        "quota-copy-src",
        "same-size.bin",
        account,
        "quota-copy-dst",
        "copied-small.bin",
        creds,
        &HeaderMap::new(),
    )
    .await
    .expect("same-size overwrite COPY must succeed");
    let mut reader = get_object(account, "quota-copy-dst", "copied-small.bin", creds, None)
        .await
        .expect("GET after same-size overwrite COPY");
    let mut read_back = Vec::new();
    reader
        .stream
        .read_to_end(&mut read_back)
        .await
        .expect("read after same-size overwrite COPY");
    assert_eq!(read_back, vec![0x44u8; 400]);

    // Object-count quota: overwriting an existing object reserves no additional
    // object, while copying to a new key still fails at quota-count=1.
    update_container_metadata(account, "quota-copy-overwrite", creds, MetadataUpdate::default().set("quota-count", "1"))
        .await
        .expect("set quota-copy-overwrite metadata");
    copy_object(
        account,
        "quota-copy-src",
        "small.bin",
        account,
        "quota-copy-overwrite",
        "dst.bin",
        creds,
        &HeaderMap::new(),
    )
    .await
    .expect("first COPY fits count=1 quota");
    copy_object(
        account,
        "quota-copy-src",
        "same-size.bin",
        account,
        "quota-copy-overwrite",
        "dst.bin",
        creds,
        &HeaderMap::new(),
    )
    .await
    .expect("overwriting COPY must reserve no object count");
    assert_eq!(
        head_object(account, "quota-copy-overwrite", "dst.bin", creds)
            .await
            .expect("HEAD overwritten quota object")
            .size,
        400
    );
    let err = copy_object(
        account,
        "quota-copy-src",
        "small.bin",
        account,
        "quota-copy-overwrite",
        "other.bin",
        creds,
        &HeaderMap::new(),
    )
    .await
    .expect_err("new COPY object must exceed count=1 quota");
    assert!(matches!(err, SwiftError::RequestEntityTooLarge(_)));
    assert!(matches!(
        head_object(account, "quota-copy-overwrite", "other.bin", creds).await,
        Err(SwiftError::NotFound(_))
    ));

    // Credential-less DLO registration and put_object_with_metadata must fail closed
    // with 401 Unauthorized rather than bypassing container quotas.
    let err = handle_dlo_register(account, "quota-dlo", "unauth-dlo", "quota-copy-src/seg", &HeaderMap::new(), &None)
        .await
        .expect_err("credential-less DLO registration must be rejected");
    assert!(matches!(err, SwiftError::Unauthorized(_)));

    let err = put_object_with_metadata(
        account,
        "quota-put",
        "unauth-meta.bin",
        &None,
        Cursor::new(b"blocked".to_vec()),
        &HashMap::new(),
    )
    .await
    .expect_err("credential-less put_object_with_metadata must be rejected");
    assert!(matches!(err, SwiftError::Unauthorized(_)));
}

/// GHSA-5vv7-r7jv-3rx3: metadata on ordinary objects must not enable large object handling.
async fn ghsa_5vv7_swift_user_metadata_is_inert(account: &str, creds: &Credentials) {
    let container = "ghsa-owned";
    let source = format!("/v1/{account}/{container}/ordinary");
    let destination = format!("/{container}/ordinary-copy");
    let payload = b"ordinary data";
    for (method, prefix, key, expected) in [
        (Method::PUT, "parts/put", "ordinary", StatusCode::CREATED),
        (Method::POST, "parts/post", "ordinary", StatusCode::NO_CONTENT),
        (
            Method::from_bytes(b"COPY").expect("COPY method"),
            "parts/copy",
            "ordinary-copy",
            StatusCode::CREATED,
        ),
    ] {
        let mut headers = vec![
            ("x-object-meta-x-object-manifest", prefix),
            ("x-object-meta-x-swift-slo", "true"),
        ];
        let len = payload.len().to_string();
        let mut body = Vec::new();
        if method == Method::PUT {
            headers.push(("content-length", len.as_str()));
            body.extend_from_slice(payload);
        } else if method.as_str() == "COPY" {
            headers.push(("destination", destination.as_str()));
        }
        let (status, _) = send_swift_http(method, &source, &headers, body, Some(creds.clone())).await;
        assert_eq!(status, expected, "write ordinary metadata for {prefix}");
        let info = head_object(account, container, key, creds)
            .await
            .expect("read stored metadata");
        for (name, value) in [("x-object-manifest", prefix), ("x-swift-slo", "true")] {
            assert!(!info.user_defined.contains_key(name), "{prefix} stored a bare control field");
            assert_eq!(info.user_defined.get(&format!("x-amz-meta-{name}")).map(String::as_str), Some(value));
        }
        let uri = format!("/v1/{account}/{container}/{key}");
        let (status, bytes) = send_swift_http(Method::GET, &uri, &[], Vec::new(), Some(creds.clone())).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bytes, payload, "{prefix} must leave the ordinary body readable");
    }

    let (status, _) = send_swift_http(
        Method::DELETE,
        &format!("{source}?multipart-manifest=delete"),
        &[],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "ordinary objects are not SLO markers");
    head_object(account, container, "ordinary", creds)
        .await
        .expect("ordinary object must survive");
}

/// GHSA-5vv7-r7jv-3rx3: SLO and DLO segment access must enforce the segment
/// container's own ACL, not only the manifest container's ACL.
async fn ghsa_5vv7_r7jv_3rx3_swift_slo_dlo_enforce_segment_container_acls(project_id: &str, account: &str, creds: &Credentials) {
    let owned = "ghsa-owned";
    let protected = "ghsa-protected";
    let deny_acl = "AUTH_a_different_project";

    // Seed an SLO segment, a same-container control segment, and DLO segments before
    // restricting the protected container's ACLs.
    let secret = b"top-secret-segment".to_vec();
    let secret_etag = put_object(
        account,
        protected,
        "slo-secret",
        creds,
        Cursor::new(secret.clone()),
        &headers_with_len(secret.len()),
    )
    .await
    .expect("seed protected SLO segment");
    let control = b"public-control-segment".to_vec();
    let control_etag = put_object(
        account,
        owned,
        "slo-control",
        creds,
        Cursor::new(control.clone()),
        &headers_with_len(control.len()),
    )
    .await
    .expect("seed same-container SLO control segment");
    let dlo_one = b"dlo-secret-1".to_vec();
    let dlo_two = b"dlo-secret-2".to_vec();
    put_object(
        account,
        protected,
        "dlo/001",
        creds,
        Cursor::new(dlo_one.clone()),
        &headers_with_len(dlo_one.len()),
    )
    .await
    .expect("seed protected DLO segment 1");
    put_object(
        account,
        protected,
        "dlo/002",
        creds,
        Cursor::new(dlo_two.clone()),
        &headers_with_len(dlo_two.len()),
    )
    .await
    .expect("seed protected DLO segment 2");

    let manifest = serde_json::to_vec(&json!({
        "segments": [{
            "path": format!("/{protected}/slo-secret"),
            "size_bytes": secret.len(),
            "etag": secret_etag.trim_matches('"')
        }]
    }))
    .expect("serialize protected SLO manifest");
    let (status, _) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/{owned}/slo-manifest?multipart-manifest=put"),
        &[("content-length", &manifest.len().to_string())],
        manifest,
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "precondition: SLO manifest creation with open ACLs");

    let control_manifest = serde_json::to_vec(&json!({
        "segments": [{
            "path": format!("/{owned}/slo-control"),
            "size_bytes": control.len(),
            "etag": control_etag.trim_matches('"')
        }]
    }))
    .expect("serialize control SLO manifest");
    let (status, _) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/{owned}/slo-control-manifest?multipart-manifest=put"),
        &[("content-length", &control_manifest.len().to_string())],
        control_manifest,
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "precondition: same-container control manifest");

    let (status, _) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/{owned}/dlo-manifest"),
        &[("x-object-manifest", &format!("{protected}/dlo/")), ("content-length", "0")],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "precondition: DLO registration with open ACL");

    // Deny all access to the protected container for this project. The manifest
    // container stays writable/readable with its default empty ACL.
    let (status, _) = send_swift_http(
        Method::POST,
        &format!("/v1/{account}/{protected}"),
        &[("x-container-read", deny_acl), ("x-container-write", deny_acl)],
        Vec::new(),
        Some(keystone_admin_credentials(project_id)),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "restrict protected container ACLs");

    // Negative controls: direct reads/deletes on the protected container are denied.
    for method in [Method::GET, Method::DELETE] {
        let (status, _) = send_swift_http(
            method,
            &format!("/v1/{account}/{protected}/slo-secret"),
            &[],
            Vec::new(),
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "direct protected-container access must stay denied");
    }

    // SLO GET and DELETE reach segments in another container and must apply that
    // container's read/write ACL.
    let (status, _) = send_swift_http(
        Method::GET,
        &format!("/v1/{account}/{owned}/slo-manifest"),
        &[],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "SLO GET must not bypass segment-container read ACL");

    let (status, _) = send_swift_http(
        Method::DELETE,
        &format!("/v1/{account}/{owned}/slo-manifest?multipart-manifest=delete"),
        &[],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "SLO DELETE must not bypass segment-container write ACL");
    assert!(
        head_object(account, protected, "slo-secret", creds).await.is_ok(),
        "denied SLO segment delete must leave the protected segment intact"
    );

    // A new manifest referencing the restricted container must be rejected before
    // its segments are probed for size/ETag.
    let probe_manifest = serde_json::to_vec(&json!({
        "segments": [{
            "path": format!("/{protected}/slo-secret"),
            "size_bytes": secret.len(),
            "etag": "00000000000000000000000000000000"
        }]
    }))
    .expect("serialize probe manifest");
    let (status, _) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/{owned}/slo-probe?multipart-manifest=put"),
        &[("content-length", &probe_manifest.len().to_string())],
        probe_manifest,
        Some(creds.clone()),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "SLO manifest PUT must authorize segment containers before HEAD validation"
    );
    assert!(
        head_object(account, owned, "slo-probe.slo-manifest", creds).await.is_err(),
        "rejected SLO manifest PUT must not store the manifest"
    );

    // DLO GET must apply the referenced segment container's read ACL.
    let (status, _) = send_swift_http(
        Method::GET,
        &format!("/v1/{account}/{owned}/dlo-manifest"),
        &[],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "DLO GET must not bypass segment-container read ACL");

    // DLO registration is rejected up front once the segment container denies read.
    let (status, _) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/{owned}/dlo-denied"),
        &[("x-object-manifest", &format!("{protected}/dlo/")), ("content-length", "0")],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "DLO registration must require segment-container read ACL");
    assert!(
        head_object(account, owned, "dlo-denied", creds).await.is_err(),
        "rejected DLO registration must not store a marker object"
    );

    let copy_dlo = async || {
        send_swift_http(
            Method::from_bytes(b"COPY").expect("COPY method"),
            &format!("/v1/{account}/{owned}/dlo-manifest"),
            &[("destination", &format!("/{owned}/dlo-copy"))],
            Vec::new(),
            Some(creds.clone()),
        )
        .await
        .0
    };
    assert_eq!(copy_dlo().await, StatusCode::FORBIDDEN, "COPY must authorize the propagated DLO pointer");
    assert!(matches!(
        head_object(account, owned, "dlo-copy", creds).await,
        Err(SwiftError::NotFound(_))
    ));

    // The same-container control remains readable.
    let (status, body) = send_swift_http(
        Method::GET,
        &format!("/v1/{account}/{owned}/slo-control-manifest"),
        &[],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "same-container SLO GET must remain allowed");
    assert_eq!(body, control, "same-container SLO GET must return the control segment");

    // Grant only read access. A DELETE that mistakenly checks the read ACL would now succeed.
    set_container_acl(account, protected, Some(account), Some(deny_acl), creds)
        .await
        .expect("grant segment read only");
    assert_eq!(copy_dlo().await, StatusCode::CREATED);
    let request = async |method: Method, key: &str| {
        send_swift_http(method, &format!("/v1/{account}/{owned}/{key}"), &[], Vec::new(), Some(creds.clone())).await
    };
    let (status, body) = request(Method::GET, "dlo-copy").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, [dlo_one, dlo_two].concat());

    let mixed = serde_json::to_vec(&json!({
        "segments": [
            {"path": format!("/{owned}/slo-control"), "size_bytes": control.len(), "etag": control_etag.trim_matches('"')},
            {"path": format!("/{protected}/slo-secret"), "size_bytes": secret.len(), "etag": secret_etag.trim_matches('"')}
        ]
    }))
    .expect("serialize mixed SLO manifest");
    let (status, _) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/{owned}/slo-mixed?multipart-manifest=put"),
        &[("content-length", &mixed.len().to_string())],
        mixed,
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "segment read access permits registration");

    for (key, expected) in [
        ("slo-manifest", secret.clone()),
        ("slo-mixed", [control.as_slice(), secret.as_slice()].concat()),
    ] {
        let (status, body) = request(Method::GET, key).await;
        assert_eq!(status, StatusCode::OK, "{key} must allow segment reads");
        assert_eq!(body, expected);
        let (status, _) = request(Method::DELETE, &format!("{key}?multipart-manifest=delete")).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{key} requires write access to every segment");
        // Reassemble the entire object to verify that no segment or manifest was deleted,
        // including the writable first segment before the denied second segment.
        let (status, body) = request(Method::GET, key).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, expected, "denied delete changed {key}");
    }

    let delete_control = "slo-control-manifest?multipart-manifest=delete";
    set_container_acl(account, owned, Some(deny_acl), Some(account), creds)
        .await
        .expect("grant manifest write only");
    let (status, _) = request(Method::DELETE, delete_control).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "manifest reads require a separate grant");
    set_container_acl(account, owned, Some(account), Some(account), creds)
        .await
        .expect("restore manifest read access");
    let (status, body) = request(Method::GET, "slo-control-manifest").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, control);
    let (status, _) = request(Method::DELETE, delete_control).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "authorized SLO delete must succeed");
    for key in ["slo-control", "slo-control-manifest", "slo-control-manifest.slo-manifest"] {
        assert!(
            matches!(head_object(account, owned, key, creds).await, Err(SwiftError::NotFound(_))),
            "{key} must be deleted"
        );
    }
}

/// GHSA-j5h3-x9gm-6wg3 regression: Swift `?bulk-delete` (`DELETE` and `POST`) must
/// enforce `X-Container-Write` ACLs per target container before reaching storage,
/// including mixed authorized + unauthorized containers in one batch and user-scoped
/// (`AUTH_<project>:<user_id>`) write grants.
async fn ghsa_j5h3_bulk_delete_enforces_container_write_acls(project_id: &str, account: &str, creds: &Credentials) {
    let protected_payload = b"must-not-be-deleted".to_vec();

    // Seed protected object in `acl-readonly` and deletable objects in `acl-writable`.
    let (status, _) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/acl-readonly/protected.txt"),
        &[("content-length", &protected_payload.len().to_string())],
        protected_payload.clone(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    for name in ["allowed-1.txt", "allowed-2.txt"] {
        let (status, _) = send_swift_http(
            Method::PUT,
            &format!("/v1/{account}/acl-writable/{name}"),
            &[("content-length", "7")],
            b"allowed".to_vec(),
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
    }

    // Restrict `acl-readonly` write access to a different project while allowing public read.
    let (status, _) = send_swift_http(
        Method::POST,
        &format!("/v1/{account}/acl-readonly"),
        &[
            ("x-container-read", ".r:*"),
            ("x-container-write", "AUTH_a_different_project"),
        ],
        Vec::new(),
        Some(keystone_admin_credentials(project_id)),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Negative controls: ordinary PUT and ordinary DELETE on `acl-readonly` are denied with 403.
    let (status, _) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/acl-readonly/ordinary-write.txt"),
        &[("content-length", "7")],
        b"blocked".to_vec(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) = send_swift_http(
        Method::DELETE,
        &format!("/v1/{account}/acl-readonly/protected.txt"),
        &[],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 1. Single-container bulk delete via both DELETE and POST must deny `/acl-readonly/protected.txt`
    //    and leave the stored bytes untouched.
    for method in [Method::DELETE, Method::POST] {
        let (status, body) = send_swift_http(
            method.clone(),
            &format!("/v1/{account}?bulk-delete"),
            &[("content-type", "text/plain")],
            b"/acl-readonly/protected.txt\n".to_vec(),
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{method} ?bulk-delete returns JSON summary");
        let parsed: BulkDeleteResponse = serde_json::from_slice(&body).expect("parse bulk-delete JSON");
        assert_eq!(parsed.number_deleted, 0, "{method} ?bulk-delete must not delete protected object");
        assert_eq!(parsed.errors.len(), 1, "{method} ?bulk-delete must record per-path 403 error");
        assert_eq!(parsed.errors[0][0], "/acl-readonly/protected.txt");
        assert!(
            parsed.errors[0][1].contains("403 Forbidden"),
            "expected 403 Forbidden error entry, got {:?}",
            parsed.errors
        );
        assert_eq!(parsed.response_status, "400 Bad Request");
    }

    // 2. Mixed batch spanning writable + read-only containers deletes only authorized targets.
    let mixed_body = "/acl-writable/allowed-1.txt\n/acl-readonly/protected.txt\n/acl-writable/allowed-2.txt\n";
    let (status, body) = send_swift_http(
        Method::DELETE,
        &format!("/v1/{account}?bulk-delete"),
        &[("content-type", "text/plain")],
        mixed_body.as_bytes().to_vec(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mixed: BulkDeleteResponse = serde_json::from_slice(&body).expect("parse mixed bulk-delete JSON");
    assert_eq!(mixed.number_deleted, 2, "authorized writable objects must be deleted");
    assert_eq!(mixed.errors.len(), 1, "unauthorized readonly object must be rejected");
    assert_eq!(mixed.errors[0][0], "/acl-readonly/protected.txt");
    assert!(mixed.errors[0][1].contains("403 Forbidden"));

    assert!(matches!(
        head_object(account, "acl-writable", "allowed-1.txt", creds).await,
        Err(SwiftError::NotFound(_))
    ));
    assert!(matches!(
        head_object(account, "acl-writable", "allowed-2.txt", creds).await,
        Err(SwiftError::NotFound(_))
    ));

    let (get_status, remaining_bytes) = send_swift_http(
        Method::GET,
        &format!("/v1/{account}/acl-readonly/protected.txt"),
        &[],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(remaining_bytes, protected_payload, "protected object payload must survive bulk-delete");

    // 3. Same-project user-scoped `X-Container-Write: AUTH_<project>:alice`:
    //    `bob` is denied on `?bulk-delete`, while positive control `alice` succeeds.
    let alice = keystone_user_credentials(project_id, "alice");
    let bob = keystone_user_credentials(project_id, "bob");

    put_object(
        account,
        "acl-user-scoped",
        "team-doc.txt",
        &alice,
        Cursor::new(b"alice-owned".to_vec()),
        &headers_with_len(11),
    )
    .await
    .expect("seed user-scoped object");

    let user_write_acl = format!("{account}:alice");
    let (status, _) = send_swift_http(
        Method::POST,
        &format!("/v1/{account}/acl-user-scoped"),
        &[("x-container-write", &user_write_acl)],
        Vec::new(),
        Some(keystone_admin_credentials(project_id)),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Unauthorized project peer `bob` is denied on `?bulk-delete`.
    let (status, body) = send_swift_http(
        Method::DELETE,
        &format!("/v1/{account}?bulk-delete"),
        &[],
        b"/acl-user-scoped/team-doc.txt\n".to_vec(),
        Some(bob),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let bob_res: BulkDeleteResponse = serde_json::from_slice(&body).expect("parse bob bulk-delete JSON");
    assert_eq!(bob_res.number_deleted, 0);
    assert_eq!(bob_res.errors.len(), 1);
    assert!(bob_res.errors[0][1].contains("403 Forbidden"));
    assert!(head_object(account, "acl-user-scoped", "team-doc.txt", &alice).await.is_ok());

    // Positive control: `alice` is granted write access by `X-Container-Write` and deletes cleanly.
    let (status, body) = send_swift_http(
        Method::POST,
        &format!("/v1/{account}?bulk-delete"),
        &[],
        b"/acl-user-scoped/team-doc.txt\n".to_vec(),
        Some(alice.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let alice_res: BulkDeleteResponse = serde_json::from_slice(&body).expect("parse alice bulk-delete JSON");
    assert_eq!(alice_res.number_deleted, 1);
    assert!(alice_res.errors.is_empty());
    assert_eq!(alice_res.response_status, "200 OK");
    assert!(matches!(
        head_object(account, "acl-user-scoped", "team-doc.txt", &alice).await,
        Err(SwiftError::NotFound(_))
    ));
}

/// GHSA-j5h3-x9gm-6wg3 regression: Swift `PUT /v1/{account}/{container}?extract-archive={format}`
/// and direct `handle_bulk_extract` must enforce container write ACLs before extracting
/// or overwriting any archive entry, while succeeding when `X-Container-Write` grants access.
async fn ghsa_j5h3_bulk_extract_enforces_container_write_acls(project_id: &str, account: &str, creds: &Credentials) {
    let original_protected = b"must-not-be-deleted".to_vec();
    let attack_tar = make_tar(&[
        ("protected.txt", b"must-not-be-written"),
        ("injected.txt", b"unauthorized-new-file"),
    ])
    .await;

    // 1. HTTP `PUT ?extract-archive=tar` (and with extra query params) on `acl-readonly`
    //    must fail closed with 403 Forbidden without overwriting `protected.txt` or creating `injected.txt`.
    for uri in [
        format!("/v1/{account}/acl-readonly?extract-archive=tar"),
        format!("/v1/{account}/acl-readonly?extra=1&extract-archive=tar"),
    ] {
        let (status, _) = send_swift_http(
            Method::PUT,
            &uri,
            &[("content-type", "application/x-tar")],
            attack_tar.clone(),
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "bulk extract must return 403 on {uri}");
    }

    // Direct library entry point `handle_bulk_extract` must also enforce container write ACLs.
    let direct_err = handle_bulk_extract(account, "acl-readonly", ArchiveFormat::Tar, attack_tar.clone(), creds)
        .await
        .expect_err("direct handle_bulk_extract must reject read-only container");
    assert!(matches!(direct_err, SwiftError::Forbidden(_)), "expected Forbidden, got {direct_err:?}");

    // Verify neither overwrite nor creation occurred in `acl-readonly`.
    let (get_status, protected_bytes) = send_swift_http(
        Method::GET,
        &format!("/v1/{account}/acl-readonly/protected.txt"),
        &[],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(
        protected_bytes, original_protected,
        "protected.txt must not be overwritten by denied bulk archive extraction"
    );
    assert!(matches!(
        head_object(account, "acl-readonly", "injected.txt", creds).await,
        Err(SwiftError::NotFound(_))
    ));

    // 2. User-scoped `X-Container-Write: AUTH_<project>:alice` on `acl-user-scoped`:
    //    `bob` is denied with 403, while `alice` succeeds with 201 Created.
    let alice = keystone_user_credentials(project_id, "alice");
    let bob = keystone_user_credentials(project_id, "bob");
    let valid_tar = make_tar(&[("a.txt", b"alpha"), ("dir/b.txt", b"bravo")]).await;

    let (bob_status, _) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/acl-user-scoped?extract-archive=tar"),
        &[("content-type", "application/x-tar")],
        valid_tar.clone(),
        Some(bob),
    )
    .await;
    assert_eq!(bob_status, StatusCode::FORBIDDEN);
    assert!(matches!(
        head_object(account, "acl-user-scoped", "a.txt", &alice).await,
        Err(SwiftError::NotFound(_))
    ));

    // Positive control 1: `alice` matches `AUTH_<project>:alice` write ACL.
    let (alice_status, alice_body) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/acl-user-scoped?extract-archive=tar"),
        &[("content-type", "application/x-tar")],
        valid_tar.clone(),
        Some(alice.clone()),
    )
    .await;
    assert_eq!(alice_status, StatusCode::CREATED);
    let extracted: BulkExtractResponse = serde_json::from_slice(&alice_body).expect("parse alice bulk-extract JSON");
    assert_eq!(extracted.number_files_created, 2);
    assert!(extracted.errors.is_empty());

    let mut reader = get_object(account, "acl-user-scoped", "dir/b.txt", &alice, None)
        .await
        .expect("GET extracted dir/b.txt");
    let mut read_back = Vec::new();
    reader.stream.read_to_end(&mut read_back).await.expect("read dir/b.txt");
    assert_eq!(read_back, b"bravo");

    // Positive control 2: granting account-level `X-Container-Write: AUTH_<project>` on `acl-readonly`
    // re-enables `?extract-archive=tar`.
    let (post_status, _) = send_swift_http(
        Method::POST,
        &format!("/v1/{account}/acl-readonly"),
        &[("x-container-read", ".r:*"), ("x-container-write", account)],
        Vec::new(),
        Some(keystone_admin_credentials(project_id)),
    )
    .await;
    assert_eq!(post_status, StatusCode::NO_CONTENT);

    let (ok_status, ok_body) = send_swift_http(
        Method::PUT,
        &format!("/v1/{account}/acl-readonly?extract-archive=tar"),
        &[("content-type", "application/x-tar")],
        valid_tar,
        Some(creds.clone()),
    )
    .await;
    assert_eq!(ok_status, StatusCode::CREATED);
    let ok_parsed: BulkExtractResponse = serde_json::from_slice(&ok_body).expect("parse positive control bulk-extract JSON");
    assert_eq!(ok_parsed.number_files_created, 2);
    assert!(ok_parsed.errors.is_empty());
}

/// GHSA-q8f2-7ppv-q4gc: a container write grant does not confer project administration.
async fn ghsa_q8f2_container_and_account_mutations(project_id: &str, account: &str) {
    use rustfs_protocols::swift::{
        account::get_tempurl_key,
        container::{get_container_acl, get_versions_location},
    };

    let admin = keystone_admin_credentials(project_id);
    let writer = keystone_user_credentials(project_id, "writer");
    let member = keystone_user_credentials(project_id, "member");
    let other_admin = keystone_admin_credentials("other-project");
    let request = async |method, uri: &str, headers: &[(&str, &str)], actor: &Credentials| {
        send_swift_http(method, uri, headers, Vec::new(), Some(actor.clone())).await.0
    };

    let account_path = format!("/v1/{account}");
    let account_meta = [("x-account-meta-color", "blue")];
    assert_eq!(request(Method::POST, &account_path, &account_meta, &member).await, StatusCode::FORBIDDEN);
    let key = [("x-account-meta-temp-url-key", "fixture")];
    assert_eq!(request(Method::POST, &account_path, &key, &admin).await, StatusCode::NO_CONTENT);
    for actor in [&member, &other_admin] {
        let remove = [("x-remove-account-meta-temp-url-key", "1")];
        assert_eq!(request(Method::POST, &account_path, &remove, actor).await, StatusCode::FORBIDDEN);
    }
    assert_eq!(get_tempurl_key(account, &None).await.expect("stored key").as_deref(), Some("fixture"));

    let container = "acl-settings";
    let path = format!("{account_path}/{container}");
    let grant = format!("{account}:writer");
    let settings = [
        ("x-container-read", ".r:*"),
        ("x-container-write", grant.as_str()),
        ("x-container-meta-quota-count", "3"),
    ];
    assert_eq!(request(Method::POST, &path, &settings, &admin).await, StatusCode::NO_CONTENT);

    // Even a writer cannot combine a privileged edit with an otherwise legal versioning change.
    for (name, value) in [
        ("x-container-read", ""),
        ("x-container-write", account),
        ("x-remove-container-read", "1"),
        ("x-remove-container-write", "1"),
        ("x-container-meta-quota-bytes", "100"),
        ("x-container-meta-quota-count", ""),
        ("x-remove-container-meta-quota-count", "1"),
        ("x-container-meta-x-container-meta-quota-bytes", "100"),
        ("x-remove-container-meta-x-container-meta-quota-count", "1"),
    ] {
        let edits = [(name, value), ("x-versions-location", "acl-writable")];
        assert_eq!(request(Method::POST, &path, &edits, &writer).await, StatusCode::FORBIDDEN, "{name}");
    }
    let acl = get_container_acl(account, container, &admin).await.expect("protected ACL");
    assert_eq!(acl.read_to_header().as_deref(), Some(".r:*"));
    assert_eq!(acl.write_to_header().as_deref(), Some(grant.as_str()));
    let versioning = [("x-versions-location", "acl-writable")];
    let color = [("x-container-meta-color", "blue")];
    for actor in [&member, &other_admin] {
        assert_eq!(request(Method::PUT, &path, &versioning, actor).await, StatusCode::FORBIDDEN);
        assert_eq!(request(Method::POST, &path, &color, actor).await, StatusCode::FORBIDDEN);
        assert_eq!(request(Method::DELETE, &path, &[], actor).await, StatusCode::FORBIDDEN);
    }
    let metadata = get_container_metadata(account, container, &admin)
        .await
        .expect("protected quota");
    assert_eq!(metadata.custom_metadata, HashMap::from([("quota-count".to_string(), "3".to_string())]));

    assert_eq!(
        get_versions_location(account, container, &admin)
            .await
            .expect("no partial mutation"),
        None
    );
    assert_eq!(request(Method::PUT, &path, &versioning, &writer).await, StatusCode::ACCEPTED);
    let disable = [("x-remove-versions-location", "1")];
    assert_eq!(request(Method::POST, &path, &disable, &member).await, StatusCode::FORBIDDEN);
    assert_eq!(
        get_versions_location(account, container, &admin)
            .await
            .expect("versioning")
            .as_deref(),
        Some("acl-writable")
    );
    assert_eq!(request(Method::POST, &path, &disable, &writer).await, StatusCode::NO_CONTENT);
    assert_eq!(request(Method::POST, &path, &color, &writer).await, StatusCode::NO_CONTENT);
    let updated = get_container_metadata(account, container, &admin)
        .await
        .expect("updated metadata");
    assert_eq!(updated.custom_metadata.get("color").map(String::as_str), Some("blue"));
    assert_eq!(
        get_versions_location(account, container, &admin)
            .await
            .expect("versioning disabled"),
        None
    );
    assert_eq!(request(Method::DELETE, &path, &[], &writer).await, StatusCode::NO_CONTENT);
}

/// GHSA-3fmq-mfpx-57rj: Swift PUT, COPY, and `?extract-archive` must reject the
/// reserved `__XLDIR__` storage directory marker before writing to storage while
/// preserving normal object, pseudo-directory, copy, and listing operations.
async fn ghsa_3fmq_swift_rejects_reserved_directory_markers_end_to_end(account: &str, creds: &Credentials) {
    let container = "ghsa-3fmq";

    // Positive controls: ordinary objects and trailing-slash directory objects remain valid.
    for (key, payload) in [("seed.txt", &b"seed-payload"[..]), ("folder/", &b""[..])] {
        let (status, _) = send_swift_http(
            Method::PUT,
            &format!("/v1/{account}/{container}/{key}"),
            &[],
            payload.to_vec(),
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "ordinary Swift PUT for {key} must succeed");
    }

    // Swift PUT (plain and percent-encoded) must reject every `__XLDIR__` placement with 400.
    for uri_object in [
        "__XLDIR__",
        "__XLDIR__/",
        "%5F%5FXLDIR%5F%5F",
        "prefix/__XLDIR__",
        "prefix/%5f%5fXLDIR%5f%5f",
        "dir/__XLDIR__/child",
        "file__XLDIR__",
    ] {
        let (status, _) = send_swift_http(
            Method::PUT,
            &format!("/v1/{account}/{container}/{uri_object}"),
            &[],
            b"forbidden".to_vec(),
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "Swift PUT must reject {uri_object}");
    }

    // Swift COPY must reject reserved directory markers in `Destination` (plain and percent-encoded).
    let copy_method = Method::from_bytes(b"COPY").expect("COPY method");
    for dest_object in [
        "__XLDIR__",
        "%5F%5FXLDIR%5F%5F",
        "prefix/__XLDIR__",
        "dir/__XLDIR__/child",
        "file__XLDIR__",
    ] {
        let destination = format!("/{container}/{dest_object}");
        let (status, _) = send_swift_http(
            copy_method.clone(),
            &format!("/v1/{account}/{container}/seed.txt"),
            &[("destination", destination.as_str())],
            Vec::new(),
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "Swift COPY must reject Destination {destination}");
    }

    // Positive control: Swift COPY to a valid destination still succeeds.
    let valid_dest = format!("/{container}/copied.txt");
    let (copy_status, _) = send_swift_http(
        copy_method,
        &format!("/v1/{account}/{container}/seed.txt"),
        &[("destination", valid_dest.as_str())],
        Vec::new(),
        Some(creds.clone()),
    )
    .await;
    assert_eq!(copy_status, StatusCode::CREATED);

    // Swift `?extract-archive=tar` must reject archives containing `__XLDIR__` entries before writing them.
    for marker in ["__XLDIR__", "prefix/__XLDIR__", "dir/__XLDIR__/child", "file__XLDIR__"] {
        let tar_bytes = make_tar(&[(marker, b"archive-payload")]).await;
        let (status, _) = send_swift_http(
            Method::PUT,
            &format!("/v1/{account}/{container}?extract-archive=tar"),
            &[("content-type", "application/x-tar")],
            tar_bytes,
            Some(creds.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "bulk extract must reject {marker}");
    }

    // Verify zero `__XLDIR__` keys reached storage and container listing succeeds cleanly.
    let listed = list_objects(account, container, creds, None, None, None, None)
        .await
        .expect("list container after rejected directory-marker writes");
    let mut names: Vec<String> = listed.into_iter().map(|obj| obj.name).collect();
    names.sort();
    assert_eq!(names, vec!["copied.txt".to_string(), "folder/".to_string(), "seed.txt".to_string()]);
}
