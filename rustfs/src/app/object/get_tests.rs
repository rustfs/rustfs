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

use super::*;
use crate::app::test_seams::{
    get_envelope, get_http_body, get_object_gateway, get_object_input, head_envelope, head_object_input, read_get_body,
};
use http::{HeaderMap, HeaderValue, Method};
use http_body_util::BodyExt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, ReadBuf};

#[tokio::test]
async fn conditional_reader_scope_keeps_large_futures_off_the_request_stack() {
    let input = GetObjectFields::from(gateway_dto::GetObjectInput::default());
    for conditional in [false, true] {
        let mut headers = HeaderMap::new();
        if conditional {
            headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("\"etag\""));
        }
        let payload = [0u8; 64 * 1024];
        let read = async move {
            std::hint::black_box(payload);
            std::future::ready(()).await;
        };
        let envelope = get_envelope(headers, http::Extensions::new());
        let read = DefaultObjectUsecase::with_get_object_conditions(&envelope, &input, None, read);
        assert!(
            std::mem::size_of_val(&read) < 2048,
            "reader scope must not embed the concrete reader future"
        );
        read.await;
    }
}

#[tokio::test(start_paused = true)]
async fn cold_fill_disk_admission_preserves_slow_down() {
    let manager = Box::leak(Box::new(ConcurrencyManager::with_disk_read_caps_for_test(1, 1)));
    let primary = match manager.admit_disk_read(Duration::from_millis(1)).await.unwrap() {
        DiskReadAdmission::Primary(permit) => permit,
        other => panic!("expected primary admission, got {other:?}"),
    };
    let degraded = match manager.admit_disk_read(Duration::from_millis(1)).await.unwrap() {
        DiskReadAdmission::Degraded(permit) => permit,
        other => panic!("expected degraded admission, got {other:?}"),
    };

    let result = DefaultObjectUsecase::acquire_cold_fill_io_planning(manager, "bucket", "object").await;
    assert!(matches!(result, Err(ColdFillError::Storage(StorageError::SlowDown))));

    drop(degraded);
    drop(primary);
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn conditional_get_304_uses_metadata_without_decoding_damaged_data() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    let (store, ambient) = real_cold_fill_test_context().await;
    let context = temp_env::with_vars([(rustfs_config::ENV_OBJECT_DATA_CACHE_ENABLE, Some("false"))], || {
        Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()))
    });
    assert!(context.object_data_cache().is_disabled());
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let (disk_paths, _) = crate::app::gating_test_env::shared_gating_ecstore_and_disk_paths().await;
    let bucket = format!("conditional-metadata-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create test bucket");
    for (object, length) in [("inline.bin", 4096), ("shards.bin", 1_300_000)] {
        let payload = vec![b'c'; length];
        let info = put_real_cold_fill_object(&store, &bucket, object, &payload).await;
        let etag = info.etag.as_deref().expect("committed ETag");
        wait_for_object_on_every_disk(&disk_paths, &bucket, object).await;
        for disk in &disk_paths {
            let object_path = disk.join(&bucket).join(object);
            if length == 4096 {
                let meta_path = object_path.join("xl.meta");
                let mut metadata = tokio::fs::read(&meta_path).await.expect("read inline metadata");
                *metadata.last_mut().expect("inline data bytes") ^= 1;
                tokio::fs::write(&meta_path, metadata).await.expect("damage inline payload");
            } else {
                // Discover version data dirs by listing the object directory
                // (matching delete_object_part_shards) instead of constructing
                // the path from info.data_dir, whose UUID string form may not
                // match the on-disk directory name.
                let mut entries = tokio::fs::read_dir(&object_path).await.expect("read object dir");
                while let Some(entry) = entries.next_entry().await.expect("read object dir entry") {
                    if entry.file_type().await.expect("entry file type").is_dir() {
                        tokio::fs::remove_dir_all(entry.path())
                            .await
                            .expect("remove object data shards");
                    }
                }
            }
        }
        let resolved = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("metadata remains readable");
        assert_eq!(resolved.etag.as_deref(), Some(etag));
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::IF_NONE_MATCH,
            HeaderValue::from_str(&format!("W/\"{etag}\"")).expect("ETag header"),
        );
        let error = get_object_gateway(
            &usecase,
            get_envelope(headers, http::Extensions::new()),
            get_object_input(&bucket, object, None),
        )
        .await
        .expect_err("matching condition returns 304");
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::NotModified);
        assert_eq!(error.headers().expect("304 validators")["etag"], format!("\"{etag}\""));

        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::IF_NONE_MATCH,
            HeaderValue::from_str(&format!("\"{etag}\"")).expect("ETag header"),
        );
        let error = crate::app::test_seams::head_object_gateway(
            &usecase,
            head_envelope(headers, http::Extensions::new()),
            head_object_input(&bucket, object, None),
        )
        .await
        .expect_err("conditional HEAD returns 304");
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::NotModified);
        assert_eq!(error.headers().expect("HEAD validators")["etag"], format!("\"{etag}\""));

        let input = get_object_input(&bucket, object, None);
        if let Ok(response) = get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), input).await {
            let mut body = get_http_body(response.output.body.expect("body for damaged GET"));
            loop {
                match body.frame().await {
                    Some(Ok(frame)) => assert!(frame.is_data(), "unexpected GET response trailers"),
                    Some(Err(_)) => break,
                    None => panic!("ordinary GET must still reject damaged data"),
                }
            }
        }
    }
}

/// The storage layer ends a conditional read on the stored ETag before any
/// body is opened. A stored ETag in sealed form is not the one the client
/// holds, so a build that reads such ETags leaves the ETag conditions on
/// it to the request layer; ending the read there would answer a matching
/// `If-Match` with no body.
#[test]
fn storage_layer_leaves_etag_conditions_on_a_sealed_etag_to_the_request_layer() {
    const SEALED: &str = "20000f00ae1b28a996b85ecef920fb8da6843e2838328dbfef3a9a266201f27ee3f8c64555ea36a2196275c2261d745d";
    let terminal = |name: http::HeaderName, condition: &str, stored_etag: &str| {
        let mut headers = HeaderMap::new();
        headers.insert(name, HeaderValue::from_str(condition).expect("condition header"));
        ConditionalRead {
            bucket: "bucket".to_owned(),
            object: "object".to_owned(),
            headers,
            part_number: None,
        }
        .is_terminal(GetObjectReadMetadata {
            bucket: "bucket",
            object: "object",
            etag: Some(stored_etag),
            mod_time: None,
            parts: &[],
            delete_marker: false,
        })
    };

    assert!(terminal(http::header::IF_NONE_MATCH, "\"abc\"", "abc"));
    assert!(terminal(http::header::IF_MATCH, "\"other\"", "abc"));
    assert!(!terminal(http::header::IF_MATCH, "\"abc\"", "abc"));

    let decided_by_storage = !cfg!(feature = "m-compatible");
    let answered = format!("\"{}\"", &SEALED[SEALED.len() - 32..]);
    assert_eq!(terminal(http::header::IF_MATCH, &answered, SEALED), decided_by_storage);
    assert_eq!(
        terminal(http::header::IF_NONE_MATCH, &format!("\"{SEALED}\""), SEALED),
        decided_by_storage
    );
}

#[tokio::test]
async fn conditional_read_checks_encryption_before_not_modified() {
    let mut info = ObjectInfo {
        etag: Some("abc".to_owned()),
        ..Default::default()
    };
    info.user_defined =
        std::collections::HashMap::from([("x-amz-server-side-encryption-customer-algorithm".to_owned(), "AES256".to_owned())])
            .into();
    let mut headers = HeaderMap::new();
    headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("\"abc\""));
    let error = DefaultObjectUsecase::validate_get_object_before_body(
        &get_envelope(headers, http::Extensions::new()),
        &get_object_input("bucket", "key", None).into(),
        "bucket",
        "key",
        None,
        &info,
    )
    .await
    .expect_err("SSE-C key is mandatory before 304");
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
}

#[tokio::test]
async fn conditional_get_keeps_permanent_deletion_authoritative_without_marker_headers() {
    let version = Uuid::from_u128(7);
    let info = ObjectInfo {
        delete_marker: true,
        version_id: Some(version),
        version_purge_status: "PENDING".into(),
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert(http::header::IF_MATCH, HeaderValue::from_static("*"));
    let envelope = get_envelope(headers, http::Extensions::new());
    for (version_id, code) in [
        (Some(version.to_string()), S3ErrorCode::NoSuchVersion),
        (None, S3ErrorCode::NoSuchKey),
    ] {
        let input = get_object_input("bucket", "key", version_id).into();
        let error = DefaultObjectUsecase::validate_get_object_before_body(&envelope, &input, "bucket", "key", None, &info)
            .await
            .expect_err("a purged version must not be readable");
        assert_eq!(error.code(), &code);
        assert!(
            is_local_purge_read_error(&error),
            "the original snapshot must block a replication fallback"
        );
        assert!(
            !error
                .headers()
                .is_some_and(|headers| headers.contains_key("x-amz-delete-marker"))
        );
    }
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn conditional_get_miss_preserves_full_and_range_bodies() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    let (store, ambient) = real_cold_fill_test_context().await;
    let context = temp_env::with_vars([(rustfs_config::ENV_OBJECT_DATA_CACHE_ENABLE, Some("false"))], || {
        Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()))
    });
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let bucket = format!("conditional-miss-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    let payload: Vec<u8> = (0..1_300_000)
        .map(|index| u8::try_from(index % 251).expect("pattern byte"))
        .collect();
    put_real_cold_fill_object(&store, &bucket, "object", &payload).await;
    for ranged in [false, true] {
        let mut input = get_object_input(&bucket, "object", None);
        let mut headers = HeaderMap::new();
        headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("\"other\""));
        if ranged {
            input.range = Some(rustfs_gateway_types::RangeSpec::new("bytes=10-29"));
            headers.insert(http::header::RANGE, HeaderValue::from_static("bytes=10-29"));
        }
        let response = get_object_gateway(&usecase, get_envelope(headers, http::Extensions::new()), input)
            .await
            .expect("unmatched condition serves body");
        let expected = if ranged { &payload[10..30] } else { payload.as_slice() };
        assert_eq!(
            response.output.dto.content_length,
            Some(i64::try_from(expected.len()).expect("test body length"))
        );
        assert_eq!(response.output.dto.content_range.as_deref(), ranged.then_some("bytes 10-29/1300000"));
        let bytes = read_get_body(response.output.body.expect("GET body")).await;
        assert_eq!(bytes, expected);
    }
}

#[tokio::test]
async fn expired_get_disk_planning_returns_the_permit_and_preserves_admission_errors() {
    let manager = ConcurrencyManager::with_disk_read_caps_for_test(1, 1);
    let policy = GetObjectTimeoutPolicy {
        get_object_timeout: Duration::from_millis(1),
        enable_dynamic_timeout: false,
        ..Default::default()
    };
    let wrapper = RequestTimeoutWrapper::with_request_id(policy.clone(), "expired-get");
    tokio::time::sleep(policy.get_object_timeout).await;
    let timeout = Some(GetObjectRequestTimeout {
        wrapper: &wrapper,
        policy: &policy,
    });

    let error = DefaultObjectUsecase::acquire_get_object_io_planning(&manager, timeout, "bucket", "key")
        .await
        .err()
        .expect("the deadline expires after admission");
    assert_eq!(error.code(), &S3ErrorCode::InternalError);
    assert_eq!(error.message(), Some("Request timeout while waiting for disk permit"));
    assert_eq!(error.status_code(), Some(http::StatusCode::INTERNAL_SERVER_ERROR));
    assert!(error.headers().is_none());
    assert!(error.source().is_none());
    assert!(matches!(
        manager.admit_disk_read(Duration::from_millis(1)).await.unwrap(),
        DiskReadAdmission::Primary(_)
    ));

    manager.close_disk_read_admission_for_test();
    let error = DefaultObjectUsecase::acquire_get_object_io_planning(&manager, timeout, "bucket", "key")
        .await
        .err()
        .expect("closed admission precedes the deadline check");
    assert_eq!(error.code(), &S3ErrorCode::InternalError);
    assert_eq!(error.message(), Some("disk read semaphore closed"));
}

#[tokio::test]
async fn cold_fill_closed_disk_admission_is_not_slow_down() {
    let manager = Box::leak(Box::new(ConcurrencyManager::with_disk_read_caps_for_test(1, 1)));
    manager.close_disk_read_admission_for_test();

    let result = DefaultObjectUsecase::acquire_cold_fill_io_planning(manager, "bucket", "object").await;
    assert!(matches!(result, Err(ColdFillError::DiskAdmissionClosed)));
}

#[tokio::test]
async fn finalize_get_object_response_injects_accept_ranges_header() {
    let response = DefaultObjectUsecase::finalize_get_object_response(
        "bucket",
        &Method::GET,
        &HeaderMap::new(),
        Some(262_144),
        GetObjectOutputFacts::default(),
        Vec::new(),
    )
    .await
    .expect("finalize response");

    assert_eq!(response.headers.get(http::header::ACCEPT_RANGES).unwrap(), ACCEPT_RANGES_BYTES);
    assert_eq!(response.headers.get(EC_BLOCK_SIZE_RESPONSE_HEADER).unwrap(), "262144");
}

#[test]
fn should_buffer_get_object_in_memory_respects_hard_safety_cap() {
    let info = ObjectInfo::default();
    let configured_threshold = 20_i64 * 1024 * 1024 * 1024;
    let response_len = 80_i64 * 1024 * 1024;
    let should_buffer =
        should_buffer_get_object_in_memory_with_threshold(&info, response_len, None, false, configured_threshold, 1, true);

    assert!(
        !should_buffer,
        "64MiB hard cap must force streaming when response exceeds cap even if configured threshold is much higher"
    );
}

#[test]
fn should_buffer_get_object_in_memory_allows_small_non_range_requests() {
    let info = ObjectInfo::default();
    let configured_threshold = 10_i64 * 1024 * 1024;

    assert!(should_buffer_get_object_in_memory_with_threshold(
        &info,
        1024 * 1024,
        None,
        false,
        configured_threshold,
        1,
        true
    ));
    assert!(!should_buffer_get_object_in_memory_with_threshold(
        &info,
        1024 * 1024,
        Some(1),
        false,
        configured_threshold,
        1,
        true
    ));
    assert!(!should_buffer_get_object_in_memory_with_threshold(
        &info,
        1024 * 1024,
        None,
        true,
        configured_threshold,
        1,
        true
    ));
}

#[test]
fn should_buffer_get_object_in_memory_requires_seek_buffer_opt_in() {
    let info = ObjectInfo::default();
    let configured_threshold = 10_i64 * 1024 * 1024;

    assert!(!should_buffer_get_object_in_memory_with_threshold(
        &info,
        1024,
        None,
        false,
        configured_threshold,
        1,
        false
    ));
}

#[test]
fn should_buffer_get_object_in_memory_respects_configured_threshold_below_cap() {
    let info = ObjectInfo::default();
    let configured_threshold = 10_i64 * 1024 * 1024;

    assert!(should_buffer_get_object_in_memory_with_threshold(
        &info,
        configured_threshold,
        None,
        false,
        configured_threshold,
        1,
        true
    ));
    assert!(!should_buffer_get_object_in_memory_with_threshold(
        &info,
        configured_threshold + 1,
        None,
        false,
        configured_threshold,
        1,
        true
    ));
}

#[test]
fn should_buffer_get_object_in_memory_rejects_unknown_lengths_and_disabled_thresholds() {
    let info = ObjectInfo::default();
    let configured_threshold = 10_i64 * 1024 * 1024;

    assert!(!should_buffer_get_object_in_memory_with_threshold(
        &info,
        0,
        None,
        false,
        configured_threshold,
        1,
        true
    ));
    assert!(!should_buffer_get_object_in_memory_with_threshold(
        &info,
        -1,
        None,
        false,
        configured_threshold,
        1,
        true
    ));
    assert!(!should_buffer_get_object_in_memory_with_threshold(&info, 1024, None, false, 0, 1, true));
}

#[test]
fn should_buffer_get_object_in_memory_reduces_threshold_under_concurrency() {
    let info = ObjectInfo::default();
    let configured_threshold = 10_i64 * 1024 * 1024;

    assert!(should_buffer_get_object_in_memory_with_threshold(
        &info,
        configured_threshold,
        None,
        false,
        configured_threshold,
        1,
        true
    ));
    assert!(!should_buffer_get_object_in_memory_with_threshold(
        &info,
        configured_threshold,
        None,
        false,
        configured_threshold,
        32,
        true
    ));
    assert!(should_buffer_get_object_in_memory_with_threshold(
        &info,
        4_i64 * 1024 * 1024,
        None,
        false,
        configured_threshold,
        rustfs_config::DEFAULT_OBJECT_HIGH_CONCURRENCY_THRESHOLD,
        true
    ));
}

/// Polls the cache until the detached fill (ODC-15) populates the entry, so
/// a follow-up GET is a deterministic hit rather than racing the fill task.
async fn wait_for_cache_hit(
    adapter: &crate::app::object_data_cache::ObjectDataCacheAdapter,
    bucket: &str,
    object: &str,
    etag: &str,
    size: u64,
) {
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket,
        object,
        version_id: None,
        etag,
        size,
        data_dir_u128: None,
        mod_time_unix_nanos: 0,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    for _ in 0..400 {
        if matches!(adapter.lookup_body(&plan).await, rustfs_object_data_cache::ObjectDataCacheLookup::Hit(_)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("detached fill did not populate the cache within the timeout");
}

struct ReadProbeReader {
    reads: Arc<AtomicUsize>,
}

impl AsyncRead for ReadProbeReader {
    fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        self.reads.fetch_add(1, AtomicOrdering::Relaxed);
        if buf.remaining() > 0 {
            buf.put_slice(b"x");
        }
        Poll::Ready(Ok(()))
    }
}

struct DataProbeReader {
    reads: Arc<AtomicUsize>,
    data: std::io::Cursor<Vec<u8>>,
}

struct ColdFillMatrixReader {
    inner: tokio::io::DuplexStream,
    first_poll_recorded: bool,
    completion_recorded: bool,
    first_polls: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
    bytes_read: Arc<AtomicUsize>,
}

impl AsyncRead for ColdFillMatrixReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if !self.first_poll_recorded {
            self.first_poll_recorded = true;
            self.first_polls.fetch_add(1, AtomicOrdering::Relaxed);
        }
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                let read = buf.filled().len().saturating_sub(before);
                self.bytes_read.fetch_add(read, AtomicOrdering::Relaxed);
                if read == 0 && !self.completion_recorded {
                    self.completion_recorded = true;
                    self.completed.fetch_add(1, AtomicOrdering::Relaxed);
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl AsyncRead for DataProbeReader {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        self.reads.fetch_add(1, AtomicOrdering::Relaxed);

        let remaining = buf.remaining();
        if remaining == 0 {
            return Poll::Ready(Ok(()));
        }

        let position = usize::try_from(self.data.position()).unwrap_or(usize::MAX);
        let source = self.data.get_ref();
        if position >= source.len() {
            return Poll::Ready(Ok(()));
        }

        let end = position.saturating_add(remaining).min(source.len());
        buf.put_slice(&source[position..end]);
        self.data.set_position(u64::try_from(end).unwrap_or(u64::MAX));
        Poll::Ready(Ok(()))
    }
}

struct PendingReader;

impl AsyncRead for PendingReader {
    fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }
}

// Emits `fail_after` bytes from `data`, then returns a hard read error. Used
// to inject the "read K bytes then Err" partial-read case (#1324).
struct ErrAfterReader {
    data: std::io::Cursor<Vec<u8>>,
    fail_after: usize,
    emitted: usize,
}

impl AsyncRead for ErrAfterReader {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if self.emitted >= self.fail_after {
            return Poll::Ready(Err(std::io::Error::other("injected mid-stream read error")));
        }
        let remaining = buf.remaining();
        if remaining == 0 {
            return Poll::Ready(Ok(()));
        }
        let want = (self.fail_after - self.emitted).min(remaining);
        let position = usize::try_from(self.data.position()).unwrap_or(usize::MAX);
        let source = self.data.get_ref();
        let end = position.saturating_add(want).min(source.len());
        if end <= position {
            return Poll::Ready(Err(std::io::Error::other("injected mid-stream read error")));
        }
        let chunk_len = end - position;
        buf.put_slice(&source[position..end]);
        self.data.set_position(u64::try_from(end).unwrap_or(u64::MAX));
        self.emitted += chunk_len;
        Poll::Ready(Ok(()))
    }
}

fn cursor_reader(bytes: &[u8]) -> std::io::Cursor<Vec<u8>> {
    std::io::Cursor::new(bytes.to_vec())
}

// #1324: the strict materialization helper is the shared exact-length gate
// for the encrypted, seek, and cache memory branches. For a declared length N
// only an exact N-byte read succeeds; a short read (N-1), an over-long read
// (N+1), and a mid-stream read error all hard-fail. This is the reversal
// guard for every one of those sources at once: restoring WARN-and-serve or a
// partial fallback would flip the short/over-long/error assertions to Ok.
#[tokio::test]
async fn strict_materialize_object_body_requires_exact_length() {
    // Exact length: the only accepted outcome.
    let buf = strict_materialize_object_body(cursor_reader(b"hello"), 5, GET_OBJECT_STAGE_BODY_SEEK_BUFFER_READ)
        .await
        .expect("exact-length read must materialize");
    assert_eq!(buf, b"hello");
    assert_eq!(buf.capacity(), 5, "exact materialization must allocate only the declared body length");

    let exact_large = vec![7_u8; 64 * 1024];
    let buf = strict_materialize_object_body(
        std::io::Cursor::new(exact_large.clone()),
        exact_large.len(),
        GET_OBJECT_STAGE_BODY_SEEK_BUFFER_READ,
    )
    .await
    .expect("64 KiB exact-length read must materialize");
    assert_eq!(buf.capacity(), exact_large.len());

    let mut overlong_large = exact_large;
    overlong_large.push(9);
    let overlong =
        strict_materialize_object_body(std::io::Cursor::new(overlong_large), 64 * 1024, GET_OBJECT_STAGE_BODY_SEEK_BUFFER_READ)
            .await;
    assert!(matches!(
        overlong,
        Err(StrictMaterializeError::LengthMismatch {
            expected: 65_536,
            actual: 65_537
        })
    ));

    // Short read (actual = expected - 1): a clean EOF before the declared
    // length must be a hard error, never a truncated served body.
    let short = strict_materialize_object_body(cursor_reader(b"hell"), 5, GET_OBJECT_STAGE_BODY_SEEK_BUFFER_READ).await;
    assert!(
        matches!(
            short,
            Err(StrictMaterializeError::LengthMismatch {
                expected: 5,
                actual: 4,
                ..
            })
        ),
        "short read must fail with a length mismatch, got {short:?}",
        short = short.as_ref().map(|b| b.len())
    );

    // Over-long read (actual = expected + 1): must fail rather than silently
    // truncate to the committed Content-Length.
    let long = strict_materialize_object_body(cursor_reader(b"hello!"), 5, GET_OBJECT_STAGE_BODY_SEEK_BUFFER_READ).await;
    assert!(
        matches!(long, Err(StrictMaterializeError::LengthMismatch { expected: 5, actual: 6 })),
        "over-long read must fail with a length mismatch, got {long:?}",
        long = long.as_ref().map(|b| b.len())
    );

    // Read K bytes then Err: must surface the read error and never return the
    // partially consumed buffer (which the caller could otherwise re-stream).
    let reader = ErrAfterReader {
        data: cursor_reader(b"hello"),
        fail_after: 3,
        emitted: 0,
    };
    let errored = strict_materialize_object_body(reader, 5, GET_OBJECT_STAGE_BODY_SEEK_BUFFER_READ).await;
    assert!(
        matches!(errored, Err(StrictMaterializeError::Read { consumed: 3, .. })),
        "a mid-stream read error must be reported as a read failure"
    );
}

#[test]
fn cold_fill_zero_timeout_policy_disables_deadline() {
    let policy = GetObjectTimeoutPolicy {
        get_object_timeout: Duration::ZERO,
        ..GetObjectTimeoutPolicy::default()
    };
    let wrapper = RequestTimeoutWrapper::with_request_id(policy.clone(), "cold-fill-zero-timeout");
    assert!(cold_fill_deadline(&wrapper, &policy, 1).is_none());
}

#[tokio::test(start_paused = true)]
async fn cold_fill_producer_deadline_is_capped_at_ten_minutes() {
    let disabled = GetObjectTimeoutPolicy {
        get_object_timeout: Duration::ZERO,
        ..GetObjectTimeoutPolicy::default()
    };
    let now = tokio::time::Instant::now();
    assert_eq!(cold_fill_producer_deadline(&disabled, 1) - now, Duration::from_secs(600));

    let long = GetObjectTimeoutPolicy {
        get_object_timeout: Duration::from_secs(3600),
        enable_dynamic_timeout: false,
        ..GetObjectTimeoutPolicy::default()
    };
    let now = tokio::time::Instant::now();
    assert_eq!(cold_fill_producer_deadline(&long, 1) - now, Duration::from_secs(600));
}

#[tokio::test]
async fn cold_fill_startup_wait_stops_when_last_consumer_cancels() {
    let cancellation = tokio_util::sync::CancellationToken::new();
    let waiting = tokio::spawn({
        let cancellation = cancellation.clone();
        async move { await_cold_fill_startup(std::future::pending::<()>(), &cancellation, None).await }
    });
    tokio::task::yield_now().await;

    cancellation.cancel();

    let result = tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .expect("startup wait must observe cancellation")
        .expect("startup wait task must not panic");
    assert!(matches!(result, Err(ColdFillStartupWaitError::Cancelled)));
}

#[tokio::test(start_paused = true)]
async fn cold_fill_startup_wait_with_deadline_still_observes_cancellation() {
    let cancellation = tokio_util::sync::CancellationToken::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let waiting = tokio::spawn({
        let cancellation = cancellation.clone();
        async move { await_cold_fill_startup(std::future::pending::<()>(), &cancellation, Some(deadline)).await }
    });
    tokio::task::yield_now().await;

    cancellation.cancel();

    let result = waiting.await.expect("startup wait task must not panic");
    assert!(matches!(result, Err(ColdFillStartupWaitError::Cancelled)));
}

#[tokio::test(start_paused = true)]
async fn cold_fill_startup_wait_reports_deadline_exceeded() {
    let cancellation = tokio_util::sync::CancellationToken::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(1);

    let result = await_cold_fill_startup(std::future::pending::<()>(), &cancellation, Some(deadline)).await;

    assert!(matches!(result, Err(ColdFillStartupWaitError::DeadlineExceeded)));
}

#[tokio::test]
async fn cold_fill_late_miss_second_chance_hits_without_reader() {
    let adapter = ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
        max_bytes: 1024 * 1024,
        max_memory_percent: 0,
        max_entry_bytes: 1024,
        min_free_memory_percent: 0,
        fill_concurrency_max: 1,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("second-chance cache config must be valid");
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "late-bucket",
        object: "late-object",
        version_id: None,
        etag: "late-etag",
        size: 4,
        data_dir_u128: Some(1),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    assert!(matches!(
        adapter.lookup_body(&plan).await,
        rustfs_object_data_cache::ObjectDataCacheLookup::Miss
    ));
    let request_lookups = adapter.cache().stats().lookups;
    assert_eq!(request_lookups, 1, "the authoritative request lookup must be counted once");

    let reservation = adapter.reserve_body(&plan).expect("late producer must reserve");
    let reserved = reservation.wrap_bytes(Bytes::from_static(b"body"));
    let _ = adapter.fill_reserved_body(&plan, reserved).await;
    let coordinator = adapter.cold_fill_coordinator();
    let cache_key = plan.key().cloned().expect("late plan must be cacheable");
    let adapter = Arc::new(adapter);
    let readers = Arc::new(AtomicUsize::new(0));
    let outcome = coordinate_cold_fill(&coordinator, cache_key, None, None, {
        let adapter = Arc::clone(&adapter);
        let readers = Arc::clone(&readers);
        move |producer| {
            let adapter = Arc::clone(&adapter);
            let plan = plan.clone();
            let readers = Arc::clone(&readers);
            async move {
                if let Some(body) = lookup_cold_fill_second_chance(&adapter, &plan).await {
                    producer.finish_shared(Ok(body));
                    return;
                }
                readers.fetch_add(1, AtomicOrdering::Relaxed);
                producer.bypass();
            }
        }
    })
    .await;
    let ColdFillCoordinateOutcome::Ready(Ok(body)) = outcome else {
        panic!("late request must observe the completed fill, got {outcome:?}");
    };
    assert_eq!(body, Bytes::from_static(b"body"));
    assert_eq!(
        adapter.cache().stats().lookups,
        request_lookups,
        "the producer second chance must not count another request lookup"
    );
    assert_eq!(readers.load(AtomicOrdering::Relaxed), 0);
}

#[tokio::test]
async fn cold_fill_timeout_is_shared_and_releases_resources() {
    let adapter = Arc::new(
        ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
            mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 1024 * 1024,
            max_memory_percent: 0,
            max_entry_bytes: 1024,
            min_free_memory_percent: 0,
            fill_concurrency_max: 1,
            ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
        })
        .expect("timeout cache config must be valid"),
    );
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "timeout-bucket",
        object: "timeout-object",
        version_id: None,
        etag: "timeout-etag",
        size: 1,
        data_dir_u128: Some(1),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let key = plan.key().cloned().expect("timeout body must be cacheable");
    let coordinator = adapter.cold_fill_coordinator();
    let ColdFillRole::Produce(mut producer) = coordinator.join(key.clone()) else {
        panic!("first timeout request must produce");
    };
    let leader = producer.waiter();
    let reservation = adapter.reserve_body(&plan);
    let disk_permits = Arc::new(tokio::sync::Semaphore::new(1));
    let disk_gate = Arc::clone(&disk_permits);
    let readers = Arc::new(AtomicUsize::new(0));
    let reader_count = Arc::clone(&readers);
    let producer_task = tokio::spawn(start_cold_fill_producer(
        producer,
        reservation,
        move || async move {
            let permit = disk_gate
                .acquire_owned()
                .await
                .map_err(|_| ColdFillError::DiskAdmissionClosed)?;
            let mut io = DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager());
            io.disk_permit = Some(permit.into());
            Ok(io)
        },
        move || async move {
            reader_count.fetch_add(1, AtomicOrdering::Relaxed);
            Ok(GetObjectReader {
                stream: Box::new(PendingReader),
                object_info: ObjectInfo {
                    size: 1,
                    actual_size: 1,
                    ..Default::default()
                },
                buffered_body: None,
                body_source: GetObjectBodySource::HookMissed,
            })
        },
        ColdFillProducerExecution {
            expected: 1,
            deadline: Some(tokio::time::Instant::now() + Duration::from_millis(20)),
            adapter: Arc::clone(&adapter),
            engine_plan: plan.clone(),
        },
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        while readers.load(AtomicOrdering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("producer reader must open");
    let ColdFillRole::Wait(follower) = coordinator.join(key.clone()) else {
        panic!("second timeout request must follow");
    };

    let (leader_result, follower_result) =
        tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(leader.wait(), follower.wait()) })
            .await
            .expect("typed timeout must wake all waiters");
    assert!(matches!(
        leader_result,
        ColdFillWaitOutcome::Ready(Err(ColdFillError::Storage(StorageError::Timeout)))
    ));
    assert!(matches!(
        follower_result,
        ColdFillWaitOutcome::Ready(Err(ColdFillError::Storage(StorageError::Timeout)))
    ));
    assert_eq!(readers.load(AtomicOrdering::Relaxed), 1);
    assert_eq!(disk_permits.available_permits(), 1);
    assert_eq!(coordinator.global_waiter_count_for_test(), 0);
    assert_eq!(coordinator.active_session_count_for_test(), 0);
    assert!(matches!(
        adapter.lookup_body(&plan).await,
        rustfs_object_data_cache::ObjectDataCacheLookup::Miss
    ));
    producer_task.await.expect("producer task must join");
    assert!(adapter.reserve_body(&plan).is_some(), "timeout must release the body reservation");
    let ColdFillRole::Produce(successor) = coordinator.join(key) else {
        panic!("timeout must release the session for a successor");
    };
    drop(successor);
}

#[tokio::test(start_paused = true)]
async fn cold_fill_watchdog_timeout_releases_pending_read_admission() {
    let adapter = Arc::new(
        ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
            mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 2 * 1024 * 1024,
            max_memory_percent: 0,
            max_entry_bytes: 1024 * 1024,
            min_free_memory_percent: 0,
            fill_concurrency_max: 1,
            ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
        })
        .expect("timeout cache config must be valid"),
    );
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "timeout-bucket",
        object: "timeout-object",
        version_id: None,
        etag: "timeout-etag",
        size: 768 * 1024,
        data_dir_u128: Some(1),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let key = plan.key().cloned().expect("timeout body must be cacheable");
    let coordinator = adapter.cold_fill_coordinator();
    let ColdFillRole::Produce(mut producer) = coordinator.join(key.clone()) else {
        panic!("first timeout request must produce");
    };
    let leader = producer.waiter();
    let reservation = adapter.reserve_body(&plan);
    let disk_permits = Arc::new(tokio::sync::Semaphore::new(1));
    let disk_gate = Arc::clone(&disk_permits);
    let readers = Arc::new(AtomicUsize::new(0));
    let reader_count = Arc::clone(&readers);
    // Use the real asynchronous stream contract: the submitted read stays
    // pending until the peer is explicitly closed after the assertion.
    struct ObservedPendingRead {
        inner: tokio::io::DuplexStream,
        started: Option<tokio::sync::oneshot::Sender<()>>,
    }
    impl AsyncRead for ObservedPendingRead {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            if let Some(started) = self.started.take() {
                let _ = started.send(());
            }
            Pin::new(&mut self.inner).poll_read(cx, buffer)
        }
    }
    let (pending_stream, pending_peer) = tokio::io::duplex(64);
    let (first_poll, first_poll_ready) = tokio::sync::oneshot::channel();
    let pending_stream = ObservedPendingRead {
        inner: pending_stream,
        started: Some(first_poll),
    };
    let manager = get_concurrency_manager();
    let producer_task = tokio::spawn(start_cold_fill_producer(
        producer,
        reservation,
        move || async move {
            let permit = disk_gate
                .acquire_owned()
                .await
                .map_err(|_| ColdFillError::DiskAdmissionClosed)?;
            let mut io = DefaultObjectUsecase::get_object_io_planning_without_disk(manager);
            io.disk_permit = Some(permit.into());
            Ok(io)
        },
        move || async move {
            reader_count.fetch_add(1, AtomicOrdering::Relaxed);
            Ok(GetObjectReader {
                stream: Box::new(pending_stream),
                object_info: ObjectInfo {
                    size: 768 * 1024,
                    actual_size: 768 * 1024,
                    ..Default::default()
                },
                buffered_body: None,
                body_source: GetObjectBodySource::HookMissed,
            })
        },
        ColdFillProducerExecution {
            expected: 768 * 1024,
            deadline: None,
            adapter: Arc::clone(&adapter),
            engine_plan: plan.clone(),
        },
    ));
    first_poll_ready.await.expect("producer must submit its first read");
    let ColdFillRole::Wait(follower) = coordinator.join(key.clone()) else {
        panic!("second timeout request must follow");
    };

    tokio::time::advance(
        get_object_disk_read_timeout()
            .saturating_mul(2)
            .max(configured_get_disk_read_idle_timeout())
            + Duration::from_secs(1),
    )
    .await;
    let (leader_result, follower_result) =
        tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(leader.wait(), follower.wait()) })
            .await
            .expect("typed timeout must wake all waiters");
    assert!(matches!(
        leader_result,
        ColdFillWaitOutcome::Ready(Err(ColdFillError::Storage(StorageError::Timeout)))
    ));
    assert!(matches!(
        follower_result,
        ColdFillWaitOutcome::Ready(Err(ColdFillError::Storage(StorageError::Timeout)))
    ));
    assert_eq!(readers.load(AtomicOrdering::Relaxed), 1);
    producer_task.await.expect("producer task must join");
    let replacement = tokio::time::timeout(Duration::from_secs(1), disk_permits.clone().acquire_owned()).await;
    let released_before_pending_io = matches!(&replacement, Ok(Ok(_)));
    drop(replacement);
    drop(pending_peer);
    let replacement_after_io = tokio::time::timeout(Duration::from_secs(1), disk_permits.clone().acquire_owned())
        .await
        .expect("control: completing pending I/O releases admission")
        .expect("gate open");
    drop(replacement_after_io);
    assert!(
        released_before_pending_io,
        "a classified stalled read must return admission before pending I/O completes"
    );
    assert_eq!(coordinator.global_waiter_count_for_test(), 0);
    assert_eq!(coordinator.active_session_count_for_test(), 0);
    assert!(matches!(
        adapter.lookup_body(&plan).await,
        rustfs_object_data_cache::ObjectDataCacheLookup::Miss
    ));
    assert!(adapter.reserve_body(&plan).is_some(), "timeout must release the body reservation");
    let ColdFillRole::Produce(successor) = coordinator.join(key) else {
        panic!("timeout must release the session for a successor");
    };
    drop(successor);
}

#[tokio::test]
async fn cold_fill_survives_leader_request_cancellation_without_second_producer() {
    let adapter = Arc::new(
        ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
            mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 1024 * 1024,
            max_memory_percent: 0,
            max_entry_bytes: 1024,
            min_free_memory_percent: 0,
            fill_concurrency_max: 1,
            ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
        })
        .expect("cancellation cache config must be valid"),
    );
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "cancel-bucket",
        object: "cancel-object",
        version_id: None,
        etag: "cancel-etag",
        size: 4,
        data_dir_u128: Some(1),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let key = plan.key().cloned().expect("cancellation body must be cacheable");
    let coordinator = adapter.cold_fill_coordinator();
    let ColdFillRole::Produce(mut producer) = coordinator.join(key.clone()) else {
        panic!("first cancellation request must produce");
    };
    let leader = producer.waiter();
    let reservation = adapter.reserve_body(&plan);
    let readers = Arc::new(AtomicUsize::new(0));
    let reader_count = Arc::clone(&readers);
    let writer_slot = Arc::new(Mutex::new(None));
    let writer_output = Arc::clone(&writer_slot);
    let producer_task = tokio::spawn(start_cold_fill_producer(
        producer,
        reservation,
        || async { Ok(DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager())) },
        move || async move {
            reader_count.fetch_add(1, AtomicOrdering::Relaxed);
            let (writer, reader) = tokio::io::duplex(16);
            *writer_output.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(writer);
            Ok(GetObjectReader {
                stream: Box::new(reader),
                object_info: ObjectInfo {
                    size: 4,
                    actual_size: 4,
                    ..Default::default()
                },
                buffered_body: None,
                body_source: GetObjectBodySource::HookMissed,
            })
        },
        ColdFillProducerExecution {
            expected: 4,
            deadline: None,
            adapter: Arc::clone(&adapter),
            engine_plan: plan.clone(),
        },
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        while readers.load(AtomicOrdering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancellation producer reader must open");
    let ColdFillRole::Wait(follower) = coordinator.join(key.clone()) else {
        panic!("second cancellation request must follow");
    };
    drop(leader);
    assert_eq!(readers.load(AtomicOrdering::Relaxed), 1);
    let ColdFillRole::Wait(late) = coordinator.join(key) else {
        panic!("leader cancellation must not open a successor session");
    };
    drop(late);

    let mut writer = writer_slot
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take()
        .expect("reader factory must publish writer");
    tokio::io::AsyncWriteExt::write_all(&mut writer, b"body")
        .await
        .expect("body write must succeed");
    tokio::io::AsyncWriteExt::shutdown(&mut writer)
        .await
        .expect("body writer must close");
    let ColdFillWaitOutcome::Ready(result) = follower.wait().await else {
        panic!("follower must receive producer result");
    };
    assert_eq!(result.expect("surviving producer must succeed"), Bytes::from_static(b"body"));
    producer_task.await.expect("producer task must join");
    assert_eq!(readers.load(AtomicOrdering::Relaxed), 1);
}

#[tokio::test]
async fn cold_fill_reservation_rejection_streams_without_materializing() {
    let coordinator = Arc::new(crate::app::object_data_cache::ColdFillCoordinator::default());
    let plan = rustfs_object_data_cache::ObjectDataCacheGetPlan::Disabled;
    let ColdFillRole::Produce(mut producer) = coordinator.join(rustfs_object_data_cache::ObjectDataCacheKey::new(
        "bucket",
        "object",
        None,
        "etag",
        4,
        rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    )) else {
        panic!("first rejected reservation request must produce");
    };
    let leader = producer.waiter();
    let permits = Arc::new(AtomicUsize::new(0));
    let readers = Arc::new(AtomicUsize::new(0));
    let permit_count = Arc::clone(&permits);
    let reader_count = Arc::clone(&readers);
    start_cold_fill_producer(
        producer,
        None,
        move || async move {
            permit_count.fetch_add(1, AtomicOrdering::Relaxed);
            Ok(DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager()))
        },
        move || async move {
            reader_count.fetch_add(1, AtomicOrdering::Relaxed);
            Err(StorageError::other("reader must not open"))
        },
        ColdFillProducerExecution {
            expected: 4,
            deadline: None,
            adapter: Arc::new(ObjectDataCacheAdapter::disabled()),
            engine_plan: plan,
        },
    )
    .await;
    assert!(matches!(leader.wait().await, ColdFillWaitOutcome::Bypass));
    assert_eq!(permits.load(AtomicOrdering::Relaxed), 0);
    assert_eq!(readers.load(AtomicOrdering::Relaxed), 0);

    let fallback_reads = Arc::new(AtomicUsize::new(0));
    let fallback_reader = DataProbeReader {
        reads: Arc::clone(&fallback_reads),
        data: std::io::Cursor::new(b"body".to_vec()),
    };
    let info = ObjectInfo {
        size: 4,
        actual_size: 4,
        ..Default::default()
    };
    let fallback_body = DefaultObjectUsecase::build_get_object_body(
        fallback_reader,
        &info,
        4,
        "req-cold-fill",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        "bucket",
        "object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("reservation bypass must construct the normal streaming fallback");
    assert_eq!(read_get_body(fallback_body).await.as_ref(), b"body");
    assert!(fallback_reads.load(AtomicOrdering::Relaxed) > 0);
    assert_eq!(readers.load(AtomicOrdering::Relaxed), 0, "cold-fill materialization must remain unopened");
    assert_eq!(coordinator.active_session_count_for_test(), 0);
}

#[tokio::test]
async fn cold_fill_internal_movement_and_restore_reads_never_join_sessions() {
    let coordinator = Arc::new(crate::app::object_data_cache::ColdFillCoordinator::default());
    let info = ObjectInfo {
        size: 4,
        actual_size: 4,
        ..Default::default()
    };
    let mut restore = ObjectOptions::default();
    restore.transition.restore_request.days = Some(1);
    let cases = [
        ObjectOptions {
            raw_data_movement_read: true,
            ..Default::default()
        },
        ObjectOptions {
            data_movement: true,
            ..Default::default()
        },
        restore,
    ];

    for opts in &cases {
        assert!(matches!(
            lookup_get_object_body_cache_hook("bucket", "object", &None, opts, &info).await,
            GetObjectBodyCacheHookLookup::Ineligible
        ));
        assert_eq!(coordinator.active_session_count_for_test(), 0);
    }

    let delete_marker = ObjectInfo {
        delete_marker: true,
        etag: Some("delete-marker-etag".to_string()),
        ..Default::default()
    };
    let delete_marker_part = ObjectOptions {
        part_number: Some(2),
        ..Default::default()
    };
    assert!(matches!(
        lookup_get_object_body_cache_hook("bucket", "object", &None, &delete_marker_part, &delete_marker).await,
        GetObjectBodyCacheHookLookup::Ineligible
    ));
    assert_eq!(coordinator.active_session_count_for_test(), 0);
}

#[tokio::test]
async fn cold_fill_generation_change_bypasses_before_opening_body() {
    let adapter = Arc::new(
        ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
            mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 1024 * 1024,
            max_memory_percent: 0,
            max_entry_bytes: 1024,
            min_free_memory_percent: 0,
            fill_concurrency_max: 1,
            ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
        })
        .expect("generation retry cache config must be valid"),
    );
    let request = |data_dir_u128| rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "generation-bucket",
        object: "generation-object",
        version_id: None,
        etag: "generation-etag",
        size: 4,
        data_dir_u128: Some(data_dir_u128),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    };
    let initial_plan = adapter.plan_get(request(1));
    let changed_plan = GetObjectBodyCachePlan::Cacheable(adapter.plan_get(request(2)));
    let cache_key = initial_plan.key().cloned().expect("initial generation must be cacheable");
    let coordinator = adapter.cold_fill_coordinator();
    let body_opens = Arc::new(AtomicUsize::new(0));
    let producer_attempts = Arc::new(AtomicUsize::new(0));

    let outcome = coordinate_cold_fill(&coordinator, cache_key, None, None, {
        let body_opens = Arc::clone(&body_opens);
        let producer_attempts = Arc::clone(&producer_attempts);
        move |producer| {
            let body_opens = Arc::clone(&body_opens);
            let producer_attempts = Arc::clone(&producer_attempts);
            let changed_plan = changed_plan.clone();
            let initial_plan = initial_plan.clone();
            async move {
                producer_attempts.fetch_add(1, AtomicOrdering::Relaxed);
                let Some(producer) = retain_cold_fill_producer_for_matching_plan(producer, &changed_plan, &initial_plan) else {
                    return;
                };
                body_opens.fetch_add(1, AtomicOrdering::Relaxed);
                producer.bypass();
            }
        }
    })
    .await;

    assert!(matches!(outcome, ColdFillCoordinateOutcome::Bypass));
    assert_eq!(producer_attempts.load(AtomicOrdering::Relaxed), 1);
    assert_eq!(body_opens.load(AtomicOrdering::Relaxed), 0);
    assert_eq!(coordinator.active_session_count_for_test(), 0);
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn execute_get_object_rejects_conditions_before_joining_cold_fill() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_cold_fill_test_context().await;
    let bucket = format!("cold-condition-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("real cold-fill condition bucket must be created");
    let body = vec![b'a'; 1_300_000];
    let info = put_real_cold_fill_object(&store, &bucket, object, &body).await;
    let adapter = context.object_data_cache();
    let plan = real_cold_fill_plan(&adapter, &bucket, object, &info);
    let coordinator = adapter.cold_fill_coordinator();
    let ColdFillRole::Produce(producer) = coordinator.join(plan.key().cloned().expect("real cold-fill plan must expose its key"))
    else {
        panic!("test must reserve the initial cold-fill producer");
    };

    let mut headers = HeaderMap::new();
    let etag = info.etag.expect("real cold-fill test object must have an ETag");
    headers.insert(
        http::header::IF_NONE_MATCH,
        HeaderValue::from_str(&format!("\"{etag}\"")).expect("ETag header must be valid"),
    );
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        get_object_gateway(
            &usecase,
            get_envelope(headers, http::Extensions::new()),
            get_object_input(&bucket, object, None),
        ),
    )
    .await
    .expect("conditional GET must not wait for the reserved cold-fill session")
    .expect_err("matching If-None-Match must reject the GET");

    assert_eq!(result.code(), &rustfs_s3_types::S3ErrorCode::NotModified);
    assert_eq!(coordinator.global_waiter_count_for_test(), 0);
    drop(producer);
    assert_eq!(coordinator.active_session_count_for_test(), 0);
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn conditional_get_terminal_response_skips_cache_fill_calls_with_live_positive_control() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    struct ResetProbes;
    impl Drop for ResetProbes {
        fn drop(&mut self) {
            *BODY_CACHE_FILL_PROBE
                .get_or_init(|| Mutex::new(None))
                .lock()
                .expect("cache-fill probe") = None;
            *COLD_FILL_READER_OPEN_PROBE
                .get_or_init(|| Mutex::new(None))
                .lock()
                .expect("reader-open probe") = None;
        }
    }
    let (store, context) = real_cold_fill_test_context().await;
    let bucket = format!("conditional-fill-calls-{}", Uuid::new_v4());
    let object = "object.bin";
    let payload: Vec<_> = (0..1_300_000)
        .map(|index| u8::try_from(index % 251).expect("pattern byte"))
        .collect();
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    let info = put_real_cold_fill_object(&store, &bucket, object, &payload).await;
    let adapter = context.object_data_cache();
    let plan = real_cold_fill_plan(&adapter, &bucket, object, &info);
    let key = plan.key().expect("cacheable key").clone();
    let fills = Arc::new(BodyCacheFillCalls::default());
    let reader_opens = Arc::new(AtomicU64::new(0));
    let _reset = ResetProbes;
    *BODY_CACHE_FILL_PROBE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("cache-fill probe") = Some((key.clone(), Arc::clone(&fills)));
    *COLD_FILL_READER_OPEN_PROBE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("reader-open probe") = Some((key, Arc::clone(&reader_opens)));
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    for (header, value, expected, message) in [
        (
            http::header::IF_NONE_MATCH,
            format!("\"{}\"", info.etag.as_deref().expect("ETag")),
            S3ErrorCode::NotModified,
            "Not Modified",
        ),
        (
            http::header::IF_MATCH,
            "\"other-etag\"".to_owned(),
            S3ErrorCode::PreconditionFailed,
            "At least one of the preconditions you specified did not hold.",
        ),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(header, HeaderValue::from_str(&value).expect("condition"));
        let error = get_object_gateway(
            &usecase,
            get_envelope(headers, http::Extensions::new()),
            get_object_input(&bucket, object, None),
        )
        .await
        .expect_err("terminal condition");
        assert_eq!(error.code(), &expected);
        assert_eq!(error.message(), Some(message));
        assert_eq!(reader_opens.load(Ordering::Relaxed), 0, "no cold-fill body factory call");
        assert_eq!(fills.reservations.load(Ordering::Relaxed), 0, "no cache-fill reservation call");
        assert_eq!(fills.fills.load(Ordering::Relaxed), 0, "no cache-fill publish call");
        assert_eq!(adapter.cold_fill_coordinator().active_session_count_for_test(), 0);
    }

    let response = get_object_gateway(
        &usecase,
        get_envelope(HeaderMap::new(), http::Extensions::new()),
        get_object_input(&bucket, object, None),
    )
    .await
    .expect("positive-control GET");
    let actual = read_get_body(response.output.body.expect("body")).await;
    assert_eq!(actual, payload);
    assert!(
        reader_opens.load(Ordering::Relaxed) > 0,
        "the same factory probe observes the positive control"
    );
    assert!(
        fills.reservations.load(Ordering::Relaxed) > 0,
        "the same reservation probe observes the positive control"
    );
    assert!(
        fills.fills.load(Ordering::Relaxed) > 0,
        "the same fill probe observes the positive control"
    );
    assert!(
        matches!(adapter.lookup_body(&plan).await, rustfs_object_data_cache::ObjectDataCacheLookup::Hit(_)),
        "the positive control really populated the cache"
    );
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn execute_get_object_maps_cold_fill_session_rejection_to_slow_down_without_opening_reader() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_cold_fill_test_context().await;
    let bucket = format!("cold-rejected-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("real cold-fill rejection bucket must be created");
    let body = vec![b'a'; 1_300_000];
    let info = put_real_cold_fill_object(&store, &bucket, object, &body).await;
    let adapter = context.object_data_cache();
    let plan = real_cold_fill_plan(&adapter, &bucket, object, &info);
    let cache_key = plan.key().cloned().expect("real cold-fill plan must expose its key");
    let coordinator = adapter.cold_fill_coordinator();
    let mut held_producers = Vec::new();
    for index in 0..2048 {
        let saturation_key = rustfs_object_data_cache::ObjectDataCacheKey::new(
            "cold-fill-saturation",
            format!("object-{index}"),
            None,
            "etag",
            4,
            rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
        );
        match coordinator.join(saturation_key) {
            ColdFillRole::Produce(producer) => held_producers.push(producer),
            ColdFillRole::Rejected => break,
            ColdFillRole::Wait(_) | ColdFillRole::Bypass => panic!("unique saturation keys must produce or reject"),
        }
    }
    assert_eq!(coordinator.active_session_count_for_test(), held_producers.len());
    assert!(!held_producers.is_empty(), "saturation must reserve cold-fill sessions");

    let reader_opens = Arc::new(AtomicU64::new(0));
    *COLD_FILL_READER_OPEN_PROBE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((cache_key, Arc::clone(&reader_opens)));
    let input = get_object_input(&bucket, object, None);
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), input),
    )
    .await
    .expect("rejected real GET must not wait for a cold-fill session")
    .expect_err("rejected real GET must return an S3 error");
    *COLD_FILL_READER_OPEN_PROBE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;

    assert_eq!(result.code(), &rustfs_s3_types::S3ErrorCode::SlowDown);
    assert_eq!(reader_opens.load(Ordering::Relaxed), 0, "rejected GET must not open its body reader");
    assert_eq!(coordinator.active_session_count_for_test(), held_producers.len());
    drop(held_producers);
    assert_eq!(coordinator.active_session_count_for_test(), 0);
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn execute_get_object_generation_change_bypasses_old_cold_fill_plan() {
    run_conditional_generation_change(false).await;
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn conditional_get_rechecks_generation_before_fallback_body() {
    run_conditional_generation_change(true).await;
}

async fn run_conditional_generation_change(conditional: bool) {
    use crate::app::storage_api::object_usecase::WriteCompletion;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_cold_fill_test_context().await;
    let bucket = format!("cold-generation-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("real cold-fill generation bucket must be created");
    let initial_body = vec![b'a'; 1_300_000];
    let changed_body = vec![b'b'; initial_body.len()];
    let condition_etag = if conditional {
        Some(
            put_real_cold_fill_object(&store, &bucket, object, &changed_body)
                .await
                .etag
                .expect("replacement ETag"),
        )
    } else {
        None
    };
    let initial_info = put_real_cold_fill_object(&store, &bucket, object, &initial_body).await;
    let adapter = context.object_data_cache();
    let initial_plan = real_cold_fill_plan(&adapter, &bucket, object, &initial_info);
    let coordinator = adapter.cold_fill_coordinator();
    let ColdFillRole::Produce(producer) =
        coordinator.join(initial_plan.key().cloned().expect("real cold-fill plan must expose its key"))
    else {
        panic!("test must reserve the initial cold-fill producer");
    };

    // The request is intentionally held behind the first producer while a
    // 1.3 MiB replacement write changes its generation. Disable dynamic
    // sizing for this test so runner I/O load cannot consume the five-second
    // production minimum before the behavior under test is released.
    let usecase = DefaultObjectUsecase::with_context_and_get_object_timeout_policy(
        Some(context),
        GetObjectTimeoutPolicy {
            enable_dynamic_timeout: false,
            ..GetObjectTimeoutPolicy::default()
        },
    );
    let mut headers = HeaderMap::new();
    if let Some(etag) = &condition_etag {
        headers.insert(
            http::header::IF_NONE_MATCH,
            HeaderValue::from_str(&format!("\"{etag}\"")).expect("replacement condition"),
        );
    }
    let input = get_object_input(&bucket, object, None);
    let envelope = get_envelope(headers, http::Extensions::new());
    let mut request = tokio::spawn(async move { get_object_gateway(&usecase, envelope, input).await });
    tokio::select! {
        () = producer.wait_for_waiter_for_test() => {}
        _ = &mut request => panic!("real GET completed before joining the reserved cold-fill session"),
    }
    assert_eq!(coordinator.global_waiter_count_for_test(), 1);

    // The conditional case removes the new shards from every fixture disk.
    // A quorum acknowledgement can arrive before the final disk publishes them.
    let opts = ObjectOptions {
        write_completion: if conditional {
            WriteCompletion::TailDrained
        } else {
            WriteCompletion::Quorum
        },
        ..Default::default()
    };
    let changed_info = store
        .put_object(&bucket, object, &mut PutObjReader::from_vec(changed_body.clone()), &opts)
        .await
        .expect("write replacement cold-fill test object");
    assert_ne!(initial_info.etag, changed_info.etag);
    if conditional {
        let data_dir = changed_info.data_dir.expect("replacement data directory").to_string();
        let (paths, _) = crate::app::gating_test_env::shared_gating_ecstore_and_disk_paths().await;
        for disk in paths {
            let shard_dir = disk.join(&bucket).join(object).join(&data_dir);
            tokio::fs::remove_dir_all(&shard_dir)
                .await
                .unwrap_or_else(|err| panic!("remove replacement shards before fallback at {}: {err}", shard_dir.display()));
        }
    }
    producer.relinquish_or_finish(ColdFillError::Storage(StorageError::Timeout));

    let result = tokio::time::timeout(Duration::from_secs(10), request)
        .await
        .expect("generation-changing GET must complete")
        .expect("generation-changing GET task must join");
    if conditional {
        let error = result.expect_err("fallback must recheck the replacement ETag before body access");
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::NotModified);
        assert_eq!(coordinator.global_waiter_count_for_test(), 0);
        assert_eq!(coordinator.active_session_count_for_test(), 0);
        return;
    }
    let response = result.expect("generation-changing GET must fall back successfully");
    let actual = read_get_body(response.output.body.expect("GET response must include a body")).await;
    assert_eq!(actual, changed_body);
    assert!(matches!(
        adapter.lookup_body(&initial_plan).await,
        rustfs_object_data_cache::ObjectDataCacheLookup::Miss
    ));
    assert_eq!(coordinator.global_waiter_count_for_test(), 0);
    assert_eq!(coordinator.active_session_count_for_test(), 0);
}

#[tokio::test]
async fn cold_fill_open_error_retries_once_then_single_successor_succeeds() {
    let adapter = Arc::new(
        ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
            mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 1024 * 1024,
            max_memory_percent: 0,
            max_entry_bytes: 1024,
            min_free_memory_percent: 0,
            fill_concurrency_max: 1,
            ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
        })
        .expect("open retry cache config must be valid"),
    );
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "open-retry-bucket",
        object: "open-retry-object",
        version_id: None,
        etag: "open-retry-etag",
        size: 4,
        data_dir_u128: Some(1),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let cache_key = plan.key().cloned().expect("open retry plan must be cacheable");
    let coordinator = adapter.cold_fill_coordinator();
    let open_attempts = Arc::new(AtomicUsize::new(0));
    let open_attempts_for_start = Arc::clone(&open_attempts);

    let outcome = coordinate_cold_fill(&coordinator, cache_key, None, None, move |producer| {
        let reservation = adapter.reserve_body(&plan);
        let adapter = Arc::clone(&adapter);
        let plan = plan.clone();
        let open_attempts = Arc::clone(&open_attempts_for_start);
        async move {
            start_cold_fill_producer(
                producer,
                reservation,
                || async { Ok(DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager())) },
                move || async move {
                    let attempt = open_attempts.fetch_add(1, AtomicOrdering::Relaxed);
                    if attempt == 0 {
                        return Err(StorageError::other("first open fails"));
                    }
                    Ok(GetObjectReader {
                        stream: Box::new(std::io::Cursor::new(Vec::<u8>::new())),
                        object_info: ObjectInfo {
                            size: 4,
                            actual_size: 4,
                            ..Default::default()
                        },
                        buffered_body: Some(Bytes::from_static(b"body")),
                        body_source: GetObjectBodySource::HookMissed,
                    })
                },
                ColdFillProducerExecution {
                    expected: 4,
                    deadline: None,
                    adapter,
                    engine_plan: plan,
                },
            )
            .await
        }
    })
    .await;

    let ColdFillCoordinateOutcome::Ready(Ok(body)) = outcome else {
        panic!("the unique successor must publish the body");
    };
    assert_eq!(body, Bytes::from_static(b"body"));
    assert_eq!(open_attempts.load(AtomicOrdering::Relaxed), 2);
    assert_eq!(coordinator.active_session_count_for_test(), 0);
}

#[tokio::test]
async fn cold_fill_open_timeout_retries_once_then_is_terminal() {
    tokio::time::pause();
    let adapter = Arc::new(
        ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
            mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 1024 * 1024,
            max_memory_percent: 0,
            max_entry_bytes: 1024,
            min_free_memory_percent: 0,
            fill_concurrency_max: 1,
            ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
        })
        .expect("open timeout cache config must be valid"),
    );
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "open-timeout-bucket",
        object: "open-timeout-object",
        version_id: None,
        etag: "open-timeout-etag",
        size: 4,
        data_dir_u128: Some(1),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let cache_key = plan.key().cloned().expect("open timeout plan must be cacheable");
    let coordinator = adapter.cold_fill_coordinator();
    let open_attempts = Arc::new(AtomicUsize::new(0));

    let deadline = tokio::time::Instant::now() + Duration::from_millis(10);
    let task = tokio::spawn({
        let adapter = Arc::clone(&adapter);
        let coordinator = Arc::clone(&coordinator);
        let plan = plan.clone();
        let open_attempts = Arc::clone(&open_attempts);
        async move {
            coordinate_cold_fill(&coordinator, cache_key, None, Some(deadline), move |producer| {
                let adapter = Arc::clone(&adapter);
                let plan = plan.clone();
                let open_attempts = Arc::clone(&open_attempts);
                let reservation = adapter.reserve_body(&plan);
                let producer_deadline = producer.deadline();
                async move {
                    start_cold_fill_producer(
                        producer,
                        reservation,
                        || async { Ok(DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager())) },
                        move || async move {
                            open_attempts.fetch_add(1, AtomicOrdering::Relaxed);
                            std::future::pending::<Result<GetObjectReader, StorageError>>().await
                        },
                        ColdFillProducerExecution {
                            expected: 4,
                            deadline: producer_deadline,
                            adapter,
                            engine_plan: plan,
                        },
                    )
                    .await
                }
            })
            .await
        }
    });
    while open_attempts.load(AtomicOrdering::Relaxed) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_millis(11)).await;
    let outcome = task.await.expect("open timeout task must join");
    assert!(matches!(
        outcome,
        ColdFillCoordinateOutcome::Ready(Err(ColdFillError::Storage(StorageError::Timeout)))
    ));

    assert_eq!(open_attempts.load(AtomicOrdering::Relaxed), 2);
    assert_eq!(coordinator.active_session_count_for_test(), 0);
}

#[tokio::test]
async fn cold_fill_pre_reader_failure_promotes_one_of_two_thousand_waiters() {
    const REQUESTS: usize = 2000;
    let adapter = Arc::new(
        ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
            mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 1024 * 1024,
            max_memory_percent: 0,
            max_entry_bytes: 1024,
            min_free_memory_percent: 0,
            fill_concurrency_max: 1,
            ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
        })
        .expect("successor cache config must be valid"),
    );
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "successor-bucket",
        object: "successor-object",
        version_id: None,
        etag: "successor-etag",
        size: 4,
        data_dir_u128: Some(1),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let cache_key = plan.key().cloned().expect("successor plan must be cacheable");
    let coordinator = adapter.cold_fill_coordinator();
    let admission_attempts = Arc::new(AtomicUsize::new(0));
    let open_attempts = Arc::new(AtomicUsize::new(0));
    let first_open_release = Arc::new(tokio::sync::Semaphore::new(0));
    let mut tasks = tokio::task::JoinSet::new();

    for _ in 0..REQUESTS {
        let adapter = Arc::clone(&adapter);
        let coordinator = Arc::clone(&coordinator);
        let cache_key = cache_key.clone();
        let plan = plan.clone();
        let admission_attempts = Arc::clone(&admission_attempts);
        let open_attempts = Arc::clone(&open_attempts);
        let first_open_release = Arc::clone(&first_open_release);
        tasks.spawn(async move {
            coordinate_cold_fill(&coordinator, cache_key, None, None, move |producer| {
                let reservation = adapter.reserve_body(&plan);
                let adapter = Arc::clone(&adapter);
                let plan = plan.clone();
                let admission_attempts = Arc::clone(&admission_attempts);
                let open_attempts = Arc::clone(&open_attempts);
                let first_open_release = Arc::clone(&first_open_release);
                async move {
                    start_cold_fill_producer(
                        producer,
                        reservation,
                        move || async move {
                            admission_attempts.fetch_add(1, AtomicOrdering::Relaxed);
                            Ok(DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager()))
                        },
                        move || async move {
                            if open_attempts.fetch_add(1, AtomicOrdering::Relaxed) == 0 {
                                first_open_release
                                    .acquire()
                                    .await
                                    .expect("first open release gate must remain open")
                                    .forget();
                                return Err(StorageError::other("first open fails"));
                            }
                            Ok(GetObjectReader {
                                stream: Box::new(std::io::Cursor::new(Vec::<u8>::new())),
                                object_info: ObjectInfo {
                                    size: 4,
                                    actual_size: 4,
                                    ..Default::default()
                                },
                                buffered_body: Some(Bytes::from_static(b"body")),
                                body_source: GetObjectBodySource::HookMissed,
                            })
                        },
                        ColdFillProducerExecution {
                            expected: 4,
                            deadline: None,
                            adapter,
                            engine_plan: plan,
                        },
                    )
                    .await
                }
            })
            .await
        });
    }

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if coordinator.global_waiter_count_for_test() == REQUESTS - 1 && open_attempts.load(AtomicOrdering::Relaxed) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all followers must join before the first open fails");
    first_open_release.add_permits(1);

    while let Some(result) = tasks.join_next().await {
        let ColdFillCoordinateOutcome::Ready(Ok(body)) = result.expect("successor request task must join") else {
            panic!("all followers must receive the successor body");
        };
        assert_eq!(body, Bytes::from_static(b"body"));
    }
    assert_eq!(admission_attempts.load(AtomicOrdering::Relaxed), 2);
    assert_eq!(open_attempts.load(AtomicOrdering::Relaxed), 2);
    assert_eq!(coordinator.global_waiter_count_for_test(), 0);
    assert_eq!(coordinator.active_session_count_for_test(), 0);
}

fn install_cold_fill_publication_barrier(
    plan: &rustfs_object_data_cache::ObjectDataCacheGetPlan,
) -> Arc<ColdFillPublicationBarrier> {
    let barrier = Arc::new(ColdFillPublicationBarrier {
        reached: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let key = plan.key().cloned().expect("publication barrier plan must be cacheable");
    *COLD_FILL_PUBLICATION_BARRIER
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((key, Arc::clone(&barrier)));
    barrier
}

fn clear_cold_fill_publication_barrier() {
    *COLD_FILL_PUBLICATION_BARRIER
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
}

fn publication_test_adapter() -> Arc<ObjectDataCacheAdapter> {
    Arc::new(
        ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
            mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 1024 * 1024,
            max_memory_percent: 0,
            max_entry_bytes: 1024,
            min_free_memory_percent: 0,
            fill_concurrency_max: 1,
            ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
        })
        .expect("publication cache config must be valid"),
    )
}

fn publication_test_plan(adapter: &ObjectDataCacheAdapter, object: &str) -> rustfs_object_data_cache::ObjectDataCacheGetPlan {
    adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "publication-bucket",
        object,
        version_id: None,
        etag: "publication-etag",
        size: 4,
        data_dir_u128: Some(1),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    })
}

#[tokio::test]
#[serial_test::serial(cold_fill_publication_barrier)]
async fn cold_fill_last_consumer_cancel_releases_session_before_publication_barrier() {
    let adapter = publication_test_adapter();
    let plan = publication_test_plan(&adapter, "cancel");
    let barrier = install_cold_fill_publication_barrier(&plan);
    let coordinator = adapter.cold_fill_coordinator();
    let key = plan.key().cloned().expect("publication plan must be cacheable");
    let ColdFillRole::Produce(mut producer) = coordinator.join(key) else {
        panic!("publication request must produce");
    };
    let leader = producer.waiter();
    let reservation = adapter.reserve_body(&plan);
    let disk_permits = Arc::new(tokio::sync::Semaphore::new(1));
    let disk_gate = Arc::clone(&disk_permits);
    let producer_task = tokio::spawn(scope_cold_fill_disk_permit_owner_for_test(
        ColdFillDiskPermitOwner::Producer,
        start_cold_fill_producer(
            producer,
            reservation,
            move || async move {
                let permit = disk_gate
                    .acquire_owned()
                    .await
                    .map_err(|_| ColdFillError::DiskAdmissionClosed)?;
                let mut io = DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager());
                io.disk_permit = Some(permit.into());
                Ok(io)
            },
            || async {
                Ok(GetObjectReader {
                    stream: Box::new(std::io::Cursor::new(b"body".to_vec())),
                    object_info: ObjectInfo {
                        size: 4,
                        actual_size: 4,
                        ..Default::default()
                    },
                    buffered_body: None,
                    body_source: GetObjectBodySource::HookMissed,
                })
            },
            ColdFillProducerExecution {
                expected: 4,
                deadline: None,
                adapter: Arc::clone(&adapter),
                engine_plan: plan.clone(),
            },
        ),
    ));

    let reached = barrier.reached.acquire().await.expect("publication barrier must remain open");
    reached.forget();
    assert_eq!(
        disk_permits.available_permits(),
        1,
        "the producer disk permit and its gauge guard must end before publication"
    );
    let clear_adapter = Arc::clone(&adapter);
    let clear = tokio::spawn(async move {
        clear_adapter
            .clear(rustfs_object_data_cache::ObjectDataCacheInvalidationReason::Manual)
            .await
    });
    tokio::task::yield_now().await;
    assert!(!clear.is_finished(), "clear must wait while publication owns its reservation");
    drop(leader);
    tokio::time::timeout(Duration::from_secs(1), async {
        while coordinator.active_session_count_for_test() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("last-consumer cancellation must release the session immediately");
    tokio::time::timeout(Duration::from_secs(1), clear)
        .await
        .expect("clear must finish after publication cancellation")
        .expect("clear task must join");
    producer_task.await.expect("producer task must join");

    barrier.release.add_permits(1);
    clear_cold_fill_publication_barrier();
    drop(adapter.reserve_body(&plan).expect("publication reservation must be released"));
}

#[tokio::test(start_paused = true)]
#[serial_test::serial(cold_fill_publication_barrier)]
async fn cold_fill_hard_deadline_releases_session_at_publication_barrier() {
    let adapter = publication_test_adapter();
    let plan = publication_test_plan(&adapter, "deadline");
    let barrier = install_cold_fill_publication_barrier(&plan);
    let coordinator = adapter.cold_fill_coordinator();
    let key = plan.key().cloned().expect("publication plan must be cacheable");
    let ColdFillRole::Produce(mut producer) = coordinator.join(key) else {
        panic!("publication request must produce");
    };
    let leader = producer.waiter();
    let reservation = adapter.reserve_body(&plan);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(20);
    let producer_task = tokio::spawn(start_cold_fill_producer(
        producer,
        reservation,
        || async { Ok(DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager())) },
        || async {
            Ok(GetObjectReader {
                stream: Box::new(std::io::Cursor::new(Vec::<u8>::new())),
                object_info: ObjectInfo {
                    size: 4,
                    actual_size: 4,
                    ..Default::default()
                },
                buffered_body: Some(Bytes::from_static(b"body")),
                body_source: GetObjectBodySource::HookMissed,
            })
        },
        ColdFillProducerExecution {
            expected: 4,
            deadline: Some(deadline),
            adapter: Arc::clone(&adapter),
            engine_plan: plan.clone(),
        },
    ));

    let reached = barrier.reached.acquire().await.expect("publication barrier must remain open");
    reached.forget();
    tokio::time::advance(Duration::from_millis(20)).await;
    assert!(matches!(
        leader.wait().await,
        ColdFillWaitOutcome::Ready(Err(ColdFillError::Storage(StorageError::Timeout)))
    ));
    assert_eq!(coordinator.active_session_count_for_test(), 0);
    producer_task.await.expect("producer task must join");

    barrier.release.add_permits(1);
    clear_cold_fill_publication_barrier();
    drop(
        adapter
            .reserve_body(&plan)
            .expect("deadline must release the publication reservation"),
    );
    tokio::time::timeout(
        Duration::from_secs(1),
        adapter.clear(rustfs_object_data_cache::ObjectDataCacheInvalidationReason::Manual),
    )
    .await
    .expect("clear must complete after publication deadline");
}

#[tokio::test(start_paused = true)]
async fn cold_fill_without_request_timeout_stops_at_ten_minute_hard_cap() {
    let adapter = publication_test_adapter();
    let plan = publication_test_plan(&adapter, "hard-cap");
    let coordinator = adapter.cold_fill_coordinator();
    let key = plan.key().cloned().expect("hard-cap plan must be cacheable");
    let ColdFillRole::Produce(mut producer) = coordinator.join(key) else {
        panic!("hard-cap request must produce");
    };
    let leader = producer.waiter();
    let reservation = adapter.reserve_body(&plan);
    let producer_task = tokio::spawn(start_cold_fill_producer(
        producer,
        reservation,
        || async { Ok(DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager())) },
        || async {
            Ok(GetObjectReader {
                stream: Box::new(PendingReader),
                object_info: ObjectInfo {
                    size: 4,
                    actual_size: 4,
                    ..Default::default()
                },
                buffered_body: None,
                body_source: GetObjectBodySource::HookMissed,
            })
        },
        ColdFillProducerExecution {
            expected: 4,
            deadline: None,
            adapter: Arc::clone(&adapter),
            engine_plan: plan.clone(),
        },
    ));
    let wait = tokio::spawn(async move { leader.wait().await });

    tokio::time::advance(Duration::from_secs(599)).await;
    tokio::task::yield_now().await;
    assert!(!wait.is_finished(), "hard cap must not fire before 600 seconds");
    assert!(adapter.reserve_body(&plan).is_none(), "reservation must remain owned before the hard cap");

    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(matches!(
        wait.await.expect("hard-cap waiter must join"),
        ColdFillWaitOutcome::Ready(Err(ColdFillError::Storage(StorageError::Timeout)))
    ));
    producer_task.await.expect("producer task must join");
    assert_eq!(coordinator.active_session_count_for_test(), 0);
    drop(
        adapter
            .reserve_body(&plan)
            .expect("hard cap must release the body reservation"),
    );
}

#[tokio::test]
async fn build_get_object_body_with_cache_same_key_cold_fill_consumes_one_reader() {
    const REQUESTS: usize = 2000;
    const BODY_BYTES: usize = 64 * 1024;
    const BODY_BYTES_U64: u64 = 64 * 1024;
    const BODY_BYTES_I64: i64 = 64 * 1024;

    for key_count in [1_usize, 4, 32] {
        let adapter = Arc::new(
            ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
                mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
                max_bytes: 128 * 1024 * 1024,
                max_memory_percent: 0,
                max_entry_bytes: 1024 * 1024,
                min_free_memory_percent: 0,
                fill_concurrency_per_cpu: 64,
                fill_concurrency_max: 64,
                ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
            })
            .expect("matrix cache config must be valid"),
        );
        let coordinator = adapter.cold_fill_coordinator();
        let disk_permits = Arc::new(tokio::sync::Semaphore::new(key_count));
        let writers = Arc::new(tokio::sync::Mutex::new(Vec::with_capacity(key_count)));
        let permit_acquires = Arc::new(AtomicUsize::new(0));
        let reader_factories = Arc::new(AtomicUsize::new(0));
        let first_polls = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));
        let bytes_read = Arc::new(AtomicUsize::new(0));
        let mut tasks = tokio::task::JoinSet::new();

        for request in 0..REQUESTS {
            let key_index = request % key_count;
            let object = format!("matrix-object-{key_index}");
            let engine_plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
                bucket: "matrix-bucket",
                object: &object,
                version_id: None,
                etag: "matrix-etag",
                size: BODY_BYTES_U64,
                data_dir_u128: Some(u128::try_from(key_index).unwrap_or(u128::MAX) + 1),
                mod_time_unix_nanos: 1,
                body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
            });
            let cache_key = engine_plan.key().cloned().expect("matrix body must be cacheable");
            let adapter = Arc::clone(&adapter);
            let coordinator = Arc::clone(&coordinator);
            let disk_permits = Arc::clone(&disk_permits);
            let writers = Arc::clone(&writers);
            let permit_acquires = Arc::clone(&permit_acquires);
            let reader_factories = Arc::clone(&reader_factories);
            let first_polls = Arc::clone(&first_polls);
            let completed = Arc::clone(&completed);
            let bytes_read = Arc::clone(&bytes_read);
            tasks.spawn(async move {
                let outcome = coordinate_cold_fill(&coordinator, cache_key, None, None, move |producer| {
                    let reservation = adapter.reserve_body(&engine_plan);
                    let adapter = Arc::clone(&adapter);
                    let disk_permits = Arc::clone(&disk_permits);
                    let writers = Arc::clone(&writers);
                    let permit_acquires = Arc::clone(&permit_acquires);
                    let reader_factories = Arc::clone(&reader_factories);
                    let first_polls = Arc::clone(&first_polls);
                    let completed = Arc::clone(&completed);
                    let bytes_read = Arc::clone(&bytes_read);
                    let fill_plan = engine_plan.clone();
                    async move {
                        start_cold_fill_producer(
                            producer,
                            reservation,
                            || async move {
                                permit_acquires.fetch_add(1, AtomicOrdering::Relaxed);
                                let permit = disk_permits
                                    .acquire_owned()
                                    .await
                                    .map_err(|_| ColdFillError::DiskAdmissionClosed)?;
                                let mut io = DefaultObjectUsecase::get_object_io_planning_without_disk(get_concurrency_manager());
                                io.disk_permit = Some(permit.into());
                                Ok(io)
                            },
                            || async move {
                                reader_factories.fetch_add(1, AtomicOrdering::Relaxed);
                                let (writer, reader) = tokio::io::duplex(BODY_BYTES * 2);
                                writers.lock().await.push(writer);
                                Ok(GetObjectReader {
                                    stream: Box::new(ColdFillMatrixReader {
                                        inner: reader,
                                        first_poll_recorded: false,
                                        completion_recorded: false,
                                        first_polls,
                                        completed,
                                        bytes_read,
                                    }),
                                    object_info: ObjectInfo {
                                        size: BODY_BYTES_I64,
                                        actual_size: BODY_BYTES_I64,
                                        ..Default::default()
                                    },
                                    buffered_body: None,
                                    body_source: GetObjectBodySource::HookMissed,
                                })
                            },
                            ColdFillProducerExecution {
                                expected: BODY_BYTES,
                                deadline: None,
                                adapter,
                                engine_plan: fill_plan,
                            },
                        )
                        .await
                    }
                })
                .await;
                let ColdFillCoordinateOutcome::Ready(Ok(body)) = outcome else {
                    panic!("matrix request must receive the shared body, got {outcome:?}");
                };
                assert_eq!(body.len(), BODY_BYTES);
                assert!(body.iter().all(|byte| *byte == 7));
                (key_index, body.as_ptr() as usize)
            });
        }

        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if writers.lock().await.len() == key_count
                    && coordinator.global_waiter_count_for_test() == REQUESTS - key_count
                    && first_polls.load(AtomicOrdering::Relaxed) == key_count
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all matrix followers must join before releasing bodies");

        let mut body_writers = std::mem::take(&mut *writers.lock().await);
        let body = vec![7_u8; BODY_BYTES];
        for writer in &mut body_writers {
            tokio::io::AsyncWriteExt::write_all(writer, &body)
                .await
                .expect("matrix body write must succeed");
            tokio::io::AsyncWriteExt::shutdown(writer)
                .await
                .expect("matrix body writer must close");
        }
        let mut backing_pointers = std::collections::HashMap::<usize, std::collections::HashSet<usize>>::new();
        tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(result) = tasks.join_next().await {
                let (key_index, body_pointer) = result.expect("matrix GET task must complete");
                backing_pointers.entry(key_index).or_default().insert(body_pointer);
            }
        })
        .await
        .expect("matrix GET tasks must complete before the watchdog");

        assert_eq!(permit_acquires.load(AtomicOrdering::Relaxed), key_count);
        assert_eq!(reader_factories.load(AtomicOrdering::Relaxed), key_count);
        assert_eq!(first_polls.load(AtomicOrdering::Relaxed), key_count);
        assert_eq!(completed.load(AtomicOrdering::Relaxed), key_count);
        assert_eq!(bytes_read.load(AtomicOrdering::Relaxed), key_count * BODY_BYTES);
        assert_eq!(backing_pointers.len(), key_count);
        assert!(
            backing_pointers.values().all(|pointers| pointers.len() == 1),
            "all followers of one key must share one backing allocation"
        );
        assert_eq!(
            backing_pointers
                .values()
                .flatten()
                .copied()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            key_count
        );
        assert_eq!(coordinator.global_waiter_count_for_test(), 0);
        assert_eq!(coordinator.active_session_count_for_test(), 0);
        assert_eq!(disk_permits.available_permits(), key_count);

        for key_index in 0..key_count {
            let object = format!("matrix-object-{key_index}");
            let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
                bucket: "matrix-bucket",
                object: &object,
                version_id: None,
                etag: "matrix-etag",
                size: BODY_BYTES_U64,
                data_dir_u128: Some(u128::try_from(key_index).unwrap_or(u128::MAX) + 1),
                mod_time_unix_nanos: 1,
                body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
            });
            assert!(matches!(
                adapter.lookup_body(&plan).await,
                rustfs_object_data_cache::ObjectDataCacheLookup::Hit(_)
            ));
        }
    }
}

// #1324: the in-memory (buffered/cache) source is guarded by
// MemoryTrackedBytesStream. A buffer whose length disagrees with the declared
// content length must yield a stream error on first poll instead of a clean
// short body or an over-long body. Reverting to the old warn-and-serve
// behavior would make these assertions observe Ok chunks.
#[tokio::test]
#[serial_test::serial]
async fn memory_tracked_bytes_stream_fails_short_body() {
    let mut stream = MemoryTrackedBytesStream::new(
        Bytes::from_static(b"test"),
        5,
        GET_MEMORY_BODY_SOURCE_BUFFERED_BODY,
        None,
        GetObjectBodyLifecycle::disabled(),
    );
    let err = stream
        .next()
        .await
        .expect("mismatched memory body must yield an item")
        .expect_err("a short memory body must fail the stream instead of serving a truncated body");
    assert_eq!(
        err.downcast_ref::<std::io::Error>().map(std::io::Error::kind),
        Some(std::io::ErrorKind::InvalidData)
    );
    assert!(stream.next().await.is_none(), "stream must terminate after the error");
}

#[tokio::test]
#[serial_test::serial]
async fn memory_tracked_bytes_stream_fails_over_long_body() {
    let mut stream = MemoryTrackedBytesStream::new(
        Bytes::from_static(b"hello!"),
        5,
        GET_MEMORY_BODY_SOURCE_BUFFERED_BODY,
        None,
        GetObjectBodyLifecycle::disabled(),
    );
    let err = stream
        .next()
        .await
        .expect("mismatched memory body must yield an item")
        .expect_err("an over-long memory body must fail the stream instead of serving mismatched bytes");
    assert_eq!(
        err.downcast_ref::<std::io::Error>().map(std::io::Error::kind),
        Some(std::io::ErrorKind::InvalidData)
    );
}

#[test]
fn memory_blob_preserves_exact_remaining_length() {
    let blob = DefaultObjectUsecase::build_memory_bytes_blob(
        Bytes::from_static(b"hello"),
        5,
        GET_MEMORY_BODY_SOURCE_BUFFERED_BODY,
        GetObjectBodyLifecycle::disabled(),
    );

    assert_eq!(http_body::Body::size_hint(&get_http_body(blob)).exact(), Some(5));
}

#[test]
#[serial_test::serial]
fn memory_blob_once_fast_path_holds_guard_until_bytes_drop() {
    temp_env::with_var(ENV_RUSTFS_GET_SMALL_BODY_ONCE_ENABLE, Some("true"), || {
        let initial = GetObjectGuard::concurrent_count();
        let guard = GetObjectGuard::new();
        assert_eq!(GetObjectGuard::concurrent_count(), initial + 1);

        let blob = DefaultObjectUsecase::build_memory_bytes_blob(
            Bytes::from_static(b"hello"),
            5,
            GET_MEMORY_BODY_SOURCE_BUFFERED_BODY,
            GetObjectBodyLifecycle::tracked(guard),
        );
        let GetObjectBody::Bytes(bytes) = blob else {
            panic!("opt-in exact memory body should remain a once body");
        };

        assert_eq!(bytes, Bytes::from_static(b"hello"));
        assert_eq!(GetObjectGuard::concurrent_count(), initial + 1);
        drop(bytes);
        assert_eq!(GetObjectGuard::concurrent_count(), initial);
    });
}

#[test]
#[serial_test::serial]
fn memory_blob_once_fast_path_rejects_length_mismatch() {
    temp_env::with_var(ENV_RUSTFS_GET_SMALL_BODY_ONCE_ENABLE, Some("true"), || {
        let blob = DefaultObjectUsecase::build_memory_bytes_blob(
            Bytes::from_static(b"test"),
            5,
            GET_MEMORY_BODY_SOURCE_BUFFERED_BODY,
            GetObjectBodyLifecycle::disabled(),
        );
        assert!(
            matches!(blob, GetObjectBody::Stream(_)),
            "mismatched memory body must keep the guarded stream path"
        );
    });
}

#[tokio::test]
async fn get_object_streaming_reader_times_out_when_body_stalls() {
    let reader = GetObjectStreamingReader::new(
        PendingReader,
        "test-bucket",
        "stalled-object",
        "req-stalled-stream",
        None,
        1,
        Duration::from_millis(1),
        GetObjectBodyLifecycle::disabled(),
        None,
    );
    let mut stream = ReaderStream::with_capacity(reader, 1024);

    let err = stream
        .next()
        .await
        .expect("reader stream should yield timeout")
        .expect_err("stalled reader should return an error");

    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
}

#[tokio::test]
async fn get_object_streaming_reader_fails_closed_without_active_reader() {
    use tokio::io::AsyncReadExt;

    let mut reader = GetObjectStreamingReader::new(
        cursor_reader(b"x"),
        "test-bucket",
        "missing-reader-object",
        "req-missing-reader",
        None,
        1,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        None,
    );
    reader.inner.take();

    let err = reader
        .read_to_end(&mut Vec::new())
        .await
        .expect_err("an impossible missing active reader must fail closed");

    assert_eq!(err.kind(), std::io::ErrorKind::Other);
    assert_eq!(err.to_string(), "get object streaming reader lost its active read outside resume");
}

#[tokio::test]
#[serial_test::serial]
async fn get_object_streaming_reader_holds_request_guard_until_eof() {
    use tokio::io::AsyncReadExt;

    let initial = GetObjectGuard::concurrent_count();
    let guard = GetObjectGuard::new();
    assert_eq!(GetObjectGuard::concurrent_count(), initial + 1);

    let mut reader = GetObjectStreamingReader::new(
        std::io::Cursor::new(b"hello".to_vec()),
        "test-bucket",
        "complete-object",
        "req-complete-stream",
        None,
        5,
        Duration::ZERO,
        GetObjectBodyLifecycle::tracked(guard),
        None,
    );
    let mut out = Vec::new();

    reader
        .read_to_end(&mut out)
        .await
        .expect("complete streaming body should read successfully");

    assert_eq!(out, b"hello");
    assert_eq!(GetObjectGuard::concurrent_count(), initial);
}

#[tokio::test]
#[serial_test::serial]
async fn get_object_streaming_reader_errors_on_short_eof() {
    use tokio::io::AsyncReadExt;

    // The inner reader delivers 5 bytes then a clean EOF, but the advertised
    // Content-Length is 10. The reader must surface an error rather than a clean EOF, so
    // the client sees a failed transfer instead of silently persisting a truncated body
    // (the "incomplete data mirroring" of #2955).
    let initial = GetObjectGuard::concurrent_count();
    let guard = GetObjectGuard::new();
    assert_eq!(GetObjectGuard::concurrent_count(), initial + 1);

    let mut reader = GetObjectStreamingReader::new(
        std::io::Cursor::new(b"short".to_vec()),
        "test-bucket",
        "truncated-object",
        "req-short-eof",
        None,
        10,
        Duration::ZERO,
        GetObjectBodyLifecycle::tracked(guard),
        None,
    );
    let mut out = Vec::new();
    let err = reader
        .read_to_end(&mut out)
        .await
        .expect_err("short body under a larger Content-Length must fail the stream");
    assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
    let incomplete_body = err
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<rustfs_rio::IncompleteBody>())
        .expect("short eof should include remaining bytes as IncompleteBody");
    assert_eq!(incomplete_body.remaining, 5);
    assert_eq!(out, b"short", "bytes read before the short EOF are still delivered");

    drop(reader);
    assert_eq!(GetObjectGuard::concurrent_count(), initial);
}

#[test]
#[serial_test::serial]
fn get_object_streaming_reader_releases_request_guard_when_dropped_incomplete() {
    let initial = GetObjectGuard::concurrent_count();
    let guard = GetObjectGuard::new();
    assert_eq!(GetObjectGuard::concurrent_count(), initial + 1);

    let reader = GetObjectStreamingReader::new(
        std::io::Cursor::new(b"short".to_vec()),
        "test-bucket",
        "dropped-object",
        "req-dropped-stream",
        None,
        10,
        Duration::ZERO,
        GetObjectBodyLifecycle::tracked(guard),
        None,
    );
    drop(reader);

    assert_eq!(GetObjectGuard::concurrent_count(), initial);
}

// Emits all of `data`, then either the injected error or a clean EOF. Drives
// the mid-stream resume state machine through its typed-error and
// premature-EOF triggers without a store.
struct FailAtEndReader {
    data: std::io::Cursor<Vec<u8>>,
    error: Option<std::io::Error>,
}

impl FailAtEndReader {
    fn new(data: &[u8], error: Option<std::io::Error>) -> Self {
        Self {
            data: std::io::Cursor::new(data.to_vec()),
            error,
        }
    }
}

impl AsyncRead for FailAtEndReader {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let position = usize::try_from(self.data.position()).unwrap_or(usize::MAX);
        let source_len = self.data.get_ref().len();
        if position >= source_len {
            return match self.error.take() {
                Some(error) => Poll::Ready(Err(error)),
                None => Poll::Ready(Ok(())),
            };
        }
        let want = buf.remaining().min(source_len - position);
        if want == 0 {
            return Poll::Ready(Ok(()));
        }
        buf.put_slice(&self.data.get_ref()[position..position + want]);
        self.data.set_position(u64::try_from(position + want).unwrap_or(u64::MAX));
        Poll::Ready(Ok(()))
    }
}

struct PendingAfterReader {
    data: std::io::Cursor<Vec<u8>>,
    pending_after_data: bool,
}

impl PendingAfterReader {
    fn new(data: &[u8], pending_after_data: bool) -> Self {
        Self {
            data: std::io::Cursor::new(data.to_vec()),
            pending_after_data,
        }
    }
}

impl AsyncRead for PendingAfterReader {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let position = usize::try_from(self.data.position()).unwrap_or(usize::MAX);
        let source_len = self.data.get_ref().len();
        if position >= source_len {
            if self.pending_after_data {
                return Poll::Pending;
            }
            return Poll::Ready(Ok(()));
        }
        let want = buf.remaining().min(source_len - position);
        if want == 0 {
            return Poll::Ready(Ok(()));
        }
        buf.put_slice(&self.data.get_ref()[position..position + want]);
        self.data.set_position(u64::try_from(position + want).unwrap_or(u64::MAX));
        Poll::Ready(Ok(()))
    }
}

fn relocation_read_error() -> std::io::Error {
    std::io::Error::other(StorageError::FileNotFound)
}

fn counting_resume_control(
    reopen_count: Arc<AtomicUsize>,
    mut reopen: impl FnMut(usize) -> Result<FailAtEndReader, GetObjectResumeFailure> + Send + Sync + 'static,
) -> GetObjectResumeControl<FailAtEndReader> {
    let reopen: GetObjectReopen<FailAtEndReader> = Box::new(move |emitted| {
        reopen_count.fetch_add(1, Ordering::Relaxed);
        let outcome = reopen(emitted);
        Box::pin(async move { outcome })
    });
    GetObjectResumeControl::new(
        reopen,
        RetryTimer::new(
            GET_OBJECT_RESUME_MAX_ATTEMPTS,
            Duration::from_millis(1),
            Duration::from_millis(2),
            rustfs_utils::retry::NO_JITTER,
            0,
        ),
    )
}

#[tokio::test]
async fn build_reader_blob_rejects_quorum_failure_before_handoff() {
    let result = DefaultObjectUsecase::build_reader_blob(
        FailAtEndReader::new(
            b"",
            Some(std::io::Error::other(StorageError::InsufficientReadQuorum(
                "test-bucket".to_string(),
                "unavailable-object".to_string(),
            ))),
        ),
        5,
        "req-preheader-quorum",
        None,
        64,
        GetObjectStreamStrategy::Standard,
        "test-bucket",
        "unavailable-object",
        GetObjectBodyLifecycle::disabled(),
        None,
    )
    .await;

    let error = result.expect_err("a read quorum failure before the first byte must reject response construction");
    assert_eq!(error.code(), &S3ErrorCode::Custom("SlowDownRead".into()));
    assert_eq!(error.status_code(), Some(StatusCode::SERVICE_UNAVAILABLE));
    assert_eq!(error.message(), Some("The object could not be read from storage."));
}

#[tokio::test]
async fn build_reader_blob_preserves_primed_byte_for_full_and_range() {
    for (request_id, content_range) in [("req-preheader-full", None), ("req-preheader-range", Some("bytes 10-14/100"))] {
        let reads = Arc::new(AtomicUsize::new(0));
        let body = DefaultObjectUsecase::build_reader_blob(
            DataProbeReader {
                reads: Arc::clone(&reads),
                data: std::io::Cursor::new(b"hello".to_vec()),
            },
            5,
            request_id,
            content_range,
            64,
            GetObjectStreamStrategy::Standard,
            "test-bucket",
            "test-object",
            GetObjectBodyLifecycle::disabled(),
            None,
        )
        .await
        .expect("the first byte should be available before response handoff");
        let mut body = get_http_body(body);

        assert_eq!(reads.load(AtomicOrdering::Relaxed), 1, "response construction must prime one byte");
        let first = body
            .frame()
            .await
            .expect("the primed byte should be present")
            .expect("the first chunk should be readable")
            .into_data()
            .expect("object data frame");
        assert_eq!(&first[..], b"h");
        let first = first.try_into_mut().expect("the first chunk should own its buffer");
        assert!(first.capacity() < 5, "the preflight byte must not reserve the remaining body capacity");
        assert_eq!(
            reads.load(AtomicOrdering::Relaxed),
            1,
            "emitting the primed byte must not poll storage again"
        );
        let mut received = first.to_vec();
        while let Some(frame) = body.frame().await {
            received.extend_from_slice(
                &frame
                    .expect("the primed body should remain readable")
                    .into_data()
                    .expect("object data frame"),
            );
        }
        assert_eq!(received, b"hello", "the primed byte must be delivered exactly once");
    }
}

#[tokio::test]
async fn build_reader_blob_does_not_poll_empty_object() {
    let reads = Arc::new(AtomicUsize::new(0));
    let body = DefaultObjectUsecase::build_reader_blob(
        ReadProbeReader {
            reads: Arc::clone(&reads),
        },
        0,
        "req-empty-object",
        None,
        64,
        GetObjectStreamStrategy::Standard,
        "test-bucket",
        "empty-object",
        GetObjectBodyLifecycle::disabled(),
        None,
    )
    .await
    .expect("an empty response should not require a storage read");
    let mut body = get_http_body(body);

    assert_eq!(reads.load(AtomicOrdering::Relaxed), 0);
    assert!(body.frame().await.is_none());
    assert_eq!(reads.load(AtomicOrdering::Relaxed), 0);
}

#[tokio::test]
async fn build_reader_blob_leaves_later_failure_in_body_stream() {
    let body = DefaultObjectUsecase::build_reader_blob(
        FailAtEndReader::new(b"h", Some(std::io::Error::other("failure after handoff"))),
        5,
        "req-postheader-failure",
        None,
        64,
        GetObjectStreamStrategy::Standard,
        "test-bucket",
        "later-failure-object",
        GetObjectBodyLifecycle::disabled(),
        None,
    )
    .await
    .expect("the available first byte should allow response handoff");
    let mut body = get_http_body(body);

    let first = body
        .frame()
        .await
        .expect("the primed byte must be present")
        .expect("the primed byte must be successful")
        .into_data()
        .expect("object data frame");
    assert_eq!(first, Bytes::from_static(b"h"));
    let error = body
        .frame()
        .await
        .expect("the later read must produce a body result")
        .expect_err("a failure after the first byte must stay in the body stream");
    let rustfs_gateway_stream::StreamErrorKind::Upstream(source) = error.kind() else {
        panic!("expected the original reader error: {error:?}");
    };
    let io_error = source.downcast_ref::<std::io::Error>().expect("original I/O error");
    assert_eq!(io_error.kind(), std::io::ErrorKind::Other);
    assert!(io_error.to_string().contains("failure after handoff"));
    assert!(body.frame().await.is_none(), "the failed body must be terminal");
}

#[tokio::test]
async fn build_reader_blob_resume_offset_includes_primed_byte() {
    let reopen_count = Arc::new(AtomicUsize::new(0));
    let control = counting_resume_control(Arc::clone(&reopen_count), |emitted| {
        assert_eq!(emitted, 1, "resume must start after the byte consumed before response handoff");
        Ok(FailAtEndReader::new(b"ello", None))
    });
    let body = DefaultObjectUsecase::build_reader_blob(
        FailAtEndReader::new(b"h", Some(relocation_read_error())),
        5,
        "req-preheader-resume-offset",
        None,
        64,
        GetObjectStreamStrategy::Standard,
        "test-bucket",
        "relocated-object",
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    )
    .await
    .expect("the first byte should permit response handoff before relocation");

    assert_eq!(read_get_body(body).await.as_ref(), b"hello");
    assert_eq!(reopen_count.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn get_object_reader_stream_reuses_slab_across_pending_polls() {
    struct AlternatingPendingReader {
        data: &'static [u8],
        pos: usize,
        yield_pending: bool,
    }
    impl AsyncRead for AlternatingPendingReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if self.pos >= self.data.len() {
                return Poll::Ready(Ok(()));
            }
            if self.yield_pending {
                self.yield_pending = false;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.yield_pending = true;
            let take = 5usize.min(self.data.len() - self.pos).min(buf.remaining());
            buf.put_slice(&self.data[self.pos..self.pos + take]);
            self.pos += take;
            Poll::Ready(Ok(()))
        }
    }

    let payload = b"0123456789abcdef";
    let mut stream = GetObjectReaderStream::new(
        AlternatingPendingReader {
            data: &payload[1..],
            pos: 0,
            yield_pending: true,
        },
        64,
        payload.len(),
        "standard",
        "default",
    );
    stream.primed_byte = Some(payload[0]);

    let mut collected = Vec::new();
    let mut chunk_ptrs = Vec::new();
    while let Some(item) = futures::StreamExt::next(&mut stream).await {
        let chunk = item.expect("stream chunk");
        chunk_ptrs.push((chunk.as_ptr() as usize, chunk.len()));
        collected.extend_from_slice(&chunk);
    }
    assert_eq!(collected, payload);
    assert!(chunk_ptrs.len() >= 4);
    assert_eq!(
        chunk_ptrs[1].0 + chunk_ptrs[1].1,
        chunk_ptrs[2].0,
        "subsequent reads after Poll::Pending must slice contiguously from the retained BytesMut slab"
    );
    assert_eq!(stream.buf.capacity(), 0, "terminal completion must release retained slab capacity");
}

#[tokio::test]
async fn get_object_streaming_reader_resumes_after_relocation_error() {
    use tokio::io::AsyncReadExt;

    // Every typed relocation variant the codec read path can surface
    // mid-body must arm the resume flow.
    for variant in [
        StorageError::FileNotFound,
        StorageError::ObjectNotFound("test-bucket".to_string(), "relocated-object".to_string()),
        StorageError::InsufficientReadQuorum("test-bucket".to_string(), "relocated-object".to_string()),
        StorageError::ErasureReadQuorum,
        StorageError::Io(std::io::Error::new(std::io::ErrorKind::NotFound, "relocated shard disappeared")),
    ] {
        let reopen_count = Arc::new(AtomicUsize::new(0));
        let control = counting_resume_control(Arc::clone(&reopen_count), |emitted| {
            assert_eq!(emitted, 6, "resume must reopen at the emitted offset");
            Ok(FailAtEndReader::new(b"world", None))
        });
        let mut reader = GetObjectStreamingReader::new(
            FailAtEndReader::new(b"hello ", Some(std::io::Error::other(variant))),
            "test-bucket",
            "relocated-object",
            "req-resume-typed-error",
            None,
            11,
            Duration::ZERO,
            GetObjectBodyLifecycle::disabled(),
            Some(control),
        );
        let mut out = Vec::new();
        reader
            .read_to_end(&mut out)
            .await
            .expect("a resumed body must deliver the full committed content");

        assert_eq!(out, b"hello world");
        assert_eq!(reopen_count.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn get_object_streaming_reader_resumes_after_body_stall() {
    use tokio::io::AsyncReadExt;

    let reopen_count = Arc::new(AtomicUsize::new(0));
    let reopen: GetObjectReopen<PendingAfterReader> = Box::new({
        let reopen_count = Arc::clone(&reopen_count);
        move |emitted| {
            assert_eq!(emitted, 6, "resume must continue at the delivered byte offset");
            reopen_count.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(PendingAfterReader::new(b"world", false)) })
        }
    });
    let control = GetObjectResumeControl::new(
        reopen,
        RetryTimer::new(
            GET_OBJECT_RESUME_MAX_ATTEMPTS,
            Duration::from_millis(1),
            Duration::from_millis(2),
            rustfs_utils::retry::NO_JITTER,
            0,
        ),
    );
    let mut reader = GetObjectStreamingReader::new(
        PendingAfterReader::new(b"hello ", true),
        "test-bucket",
        "stalled-object",
        "req-resume-stall",
        None,
        11,
        Duration::from_secs(1),
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );

    let mut first = [0; 6];
    assert_eq!(reader.read(&mut first).await.expect("initial bytes must be readable"), 6);
    assert_eq!(&first, b"hello ");

    let mut tail = Vec::new();
    let read_to_end = reader.read_to_end(&mut tail);
    tokio::pin!(read_to_end);
    assert!(
        futures::poll!(&mut read_to_end).is_pending(),
        "the body should stall before the watchdog fires"
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(3)).await;

    read_to_end
        .await
        .expect("a timed-out source read must resume from the same object version");
    assert_eq!(tail, b"world");
    assert_eq!(reopen_count.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn get_object_streaming_reader_releases_failed_disk_permit_before_reopen() {
    use tokio::io::AsyncReadExt;

    let manager = Arc::new(ConcurrencyManager::with_disk_read_caps_for_test(1, 0));
    let initial_permit = match manager
        .admit_disk_read(Duration::ZERO)
        .await
        .expect("test disk admission must remain open")
    {
        DiskReadAdmission::Primary(permit) => permit,
        other => panic!("initial read must hold the only primary permit, got {other:?}"),
    };
    let reopen_count = Arc::new(AtomicUsize::new(0));
    let reopen: GetObjectReopen<DiskReadPermitReader<FailAtEndReader>> = Box::new({
        let manager = Arc::clone(&manager);
        let reopen_count = Arc::clone(&reopen_count);
        move |emitted| {
            assert_eq!(emitted, 6, "resume must reopen at the emitted offset");
            reopen_count.fetch_add(1, Ordering::Relaxed);
            let manager = Arc::clone(&manager);
            Box::pin(async move {
                match manager
                    .admit_disk_read(Duration::from_millis(1))
                    .await
                    .map_err(|_| GetObjectResumeFailure::Fatal)?
                {
                    DiskReadAdmission::Primary(permit) => {
                        Ok(DiskReadPermitReader::new(FailAtEndReader::new(b"world", None), permit.into()))
                    }
                    _ => Err(GetObjectResumeFailure::Retryable),
                }
            })
        }
    });
    let control = GetObjectResumeControl::new(
        reopen,
        RetryTimer::new(
            GET_OBJECT_RESUME_MAX_ATTEMPTS,
            Duration::from_millis(1),
            Duration::from_millis(2),
            rustfs_utils::retry::NO_JITTER,
            0,
        ),
    );
    let initial_reader =
        DiskReadPermitReader::new(FailAtEndReader::new(b"hello ", Some(relocation_read_error())), initial_permit.into());
    let mut reader = GetObjectStreamingReader::new(
        initial_reader,
        "test-bucket",
        "relocated-object",
        "req-resume-single-permit",
        None,
        11,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );
    let mut out = Vec::new();

    reader
        .read_to_end(&mut out)
        .await
        .expect("resume must not wait on the failed reader's permit");

    assert_eq!(out, b"hello world");
    assert_eq!(reopen_count.load(Ordering::Relaxed), 1);
    assert_eq!(
        manager.io_queue_status().permits_in_use,
        0,
        "the replacement reader must release its permit at EOF"
    );
}

#[tokio::test]
async fn get_object_streaming_reader_resumes_after_premature_eof() {
    use tokio::io::AsyncReadExt;

    // The legacy duplex read path surfaces vanished object data as a clean
    // EOF before the committed length; the resume flow must treat it like
    // the typed relocation error.
    let reopen_count = Arc::new(AtomicUsize::new(0));
    let control = counting_resume_control(Arc::clone(&reopen_count), |emitted| {
        assert_eq!(emitted, 6, "resume must reopen at the emitted offset");
        Ok(FailAtEndReader::new(b"world", None))
    });
    let mut reader = GetObjectStreamingReader::new(
        FailAtEndReader::new(b"hello ", None),
        "test-bucket",
        "truncated-object",
        "req-resume-short-eof",
        None,
        11,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );
    let mut out = Vec::new();
    reader
        .read_to_end(&mut out)
        .await
        .expect("a resumed body must deliver the full committed content");

    assert_eq!(out, b"hello world");
    assert_eq!(reopen_count.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn get_object_streaming_reader_resumes_after_short_eof_error() {
    use tokio::io::AsyncReadExt;

    // The remote-disk path can retire a peer stream with an UnexpectedEof
    // once its bounded fresh-open recovery is exhausted. The S3 body still
    // has enough identity to reopen the object and continue from the bytes
    // already sent to the client.
    let reopen_count = Arc::new(AtomicUsize::new(0));
    let control = counting_resume_control(Arc::clone(&reopen_count), |emitted| {
        assert_eq!(emitted, 6, "resume must reopen at the emitted offset");
        Ok(FailAtEndReader::new(b"world", None))
    });
    let mut reader = GetObjectStreamingReader::new(
        FailAtEndReader::new(
            b"hello ",
            Some(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "remote read ended before requested length",
            )),
        ),
        "test-bucket",
        "remote-eof-object",
        "req-resume-remote-eof",
        None,
        11,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );
    let mut out = Vec::new();
    reader
        .read_to_end(&mut out)
        .await
        .expect("a short EOF from a retired remote shard must resume the committed body");

    assert_eq!(out, b"hello world");
    assert_eq!(reopen_count.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn get_object_streaming_reader_clean_eof_does_not_resume() {
    use tokio::io::AsyncReadExt;

    let reopen_count = Arc::new(AtomicUsize::new(0));
    let control = counting_resume_control(Arc::clone(&reopen_count), |_| {
        panic!("a cleanly completed body must never reopen");
    });
    let mut reader = GetObjectStreamingReader::new(
        FailAtEndReader::new(b"hello world", None),
        "test-bucket",
        "complete-object",
        "req-resume-clean-eof",
        None,
        11,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );
    let mut out = Vec::new();
    reader.read_to_end(&mut out).await.expect("complete body must read");

    assert_eq!(out, b"hello world");
    assert_eq!(reopen_count.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn get_object_streaming_reader_fatal_resume_failure_returns_original_error() {
    use tokio::io::AsyncReadExt;

    // A fatal reopen failure (the reopened object is a different version)
    // must surface the original trigger error after exactly one attempt,
    // with only the originally emitted prefix delivered.
    let reopen_count = Arc::new(AtomicUsize::new(0));
    let control = counting_resume_control(Arc::clone(&reopen_count), |_| Err(GetObjectResumeFailure::Fatal));
    let mut reader = GetObjectStreamingReader::new(
        FailAtEndReader::new(b"hello ", Some(relocation_read_error())),
        "test-bucket",
        "replaced-object",
        "req-resume-fatal",
        None,
        11,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );
    let mut out = Vec::new();
    let err = reader
        .read_to_end(&mut out)
        .await
        .expect_err("a fatal resume failure must fail the body with the original error");

    assert!(
        err.get_ref().is_some_and(|inner| inner.is::<StorageError>()),
        "the surfaced error must be the original typed trigger, got: {err}"
    );
    assert_eq!(out, b"hello ");
    assert_eq!(
        reopen_count.load(Ordering::Relaxed),
        1,
        "a fatal failure must short-circuit the retry budget"
    );
}

#[tokio::test]
async fn get_object_streaming_reader_exhausts_resume_budget() {
    use tokio::io::AsyncReadExt;

    let reopen_count = Arc::new(AtomicUsize::new(0));
    let control = counting_resume_control(Arc::clone(&reopen_count), |_| Err(GetObjectResumeFailure::Retryable));
    let mut reader = GetObjectStreamingReader::new(
        FailAtEndReader::new(b"hello ", Some(relocation_read_error())),
        "test-bucket",
        "vanished-object",
        "req-resume-budget",
        None,
        11,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );
    let mut out = Vec::new();
    let err = reader
        .read_to_end(&mut out)
        .await
        .expect_err("an exhausted resume budget must fail the body with the original error");

    assert!(
        err.get_ref().is_some_and(|inner| inner.is::<StorageError>()),
        "the surfaced error must be the original typed trigger, got: {err}"
    );
    assert_eq!(out, b"hello ");
    assert_eq!(
        reopen_count.load(Ordering::Relaxed),
        usize::try_from(GET_OBJECT_RESUME_MAX_ATTEMPTS).expect("resume budget fits usize"),
        "resume must stop after its reopen budget"
    );
}

#[tokio::test]
async fn get_object_streaming_reader_rearms_resume_after_a_successful_resume() {
    use tokio::io::AsyncReadExt;

    // A successful resume restores the armed state: a second mid-stream
    // relocation error on the replacement stream must resume again.
    let reopen_count = Arc::new(AtomicUsize::new(0));
    let control = counting_resume_control(Arc::clone(&reopen_count), |emitted| match emitted {
        6 => Ok(FailAtEndReader::new(b"wo", Some(relocation_read_error()))),
        8 => Ok(FailAtEndReader::new(b"rld", None)),
        other => panic!("unexpected reopen offset {other}"),
    });
    let mut reader = GetObjectStreamingReader::new(
        FailAtEndReader::new(b"hello ", Some(relocation_read_error())),
        "test-bucket",
        "twice-relocated-object",
        "req-resume-rearm",
        None,
        11,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );
    let mut out = Vec::new();
    reader
        .read_to_end(&mut out)
        .await
        .expect("a re-armed resume must deliver the full committed content");

    assert_eq!(out, b"hello world");
    assert_eq!(reopen_count.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn get_object_streaming_reader_resume_budget_is_per_body() {
    use tokio::io::AsyncReadExt;

    // The retry budget is consumed across the whole body, not reset per
    // error: one successful resume plus two failed reopens exhausts it.
    let reopen_count = Arc::new(AtomicUsize::new(0));
    let control = counting_resume_control(Arc::clone(&reopen_count), |emitted| match emitted {
        6 => Ok(FailAtEndReader::new(b"wo", Some(relocation_read_error()))),
        _ => Err(GetObjectResumeFailure::Retryable),
    });
    let mut reader = GetObjectStreamingReader::new(
        FailAtEndReader::new(b"hello ", Some(relocation_read_error())),
        "test-bucket",
        "budget-shared-object",
        "req-resume-budget-per-body",
        None,
        11,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );
    let mut out = Vec::new();
    let err = reader
        .read_to_end(&mut out)
        .await
        .expect_err("the shared budget must exhaust and surface the latest trigger error");

    assert!(
        err.get_ref().is_some_and(|inner| inner.is::<StorageError>()),
        "the surfaced error must be the typed trigger, got: {err}"
    );
    assert_eq!(out, b"hello wo");
    assert_eq!(
        reopen_count.load(Ordering::Relaxed),
        usize::try_from(GET_OBJECT_RESUME_MAX_ATTEMPTS).expect("resume budget fits usize"),
        "the budget spans every resume of the same body"
    );
}

#[tokio::test]
async fn get_object_streaming_reader_non_relocation_error_passes_through() {
    use tokio::io::AsyncReadExt;

    for error in [
        std::io::Error::new(std::io::ErrorKind::InvalidData, "corrupt"),
        std::io::Error::other(StorageError::FileCorrupt),
        std::io::Error::other(StorageError::FileAccessDenied),
        std::io::Error::other(StorageError::ErasureWriteQuorum),
        std::io::Error::other("erasure read quorum"),
    ] {
        let kind = error.kind();
        let message = error.to_string();
        let reopen_count = Arc::new(AtomicUsize::new(0));
        let control = counting_resume_control(Arc::clone(&reopen_count), |_| {
            panic!("a non-relocation read error must not reopen");
        });
        let mut reader = GetObjectStreamingReader::new(
            FailAtEndReader::new(b"hello ", Some(error)),
            "test-bucket",
            "corrupt-object",
            "req-resume-passthrough",
            None,
            11,
            Duration::ZERO,
            GetObjectBodyLifecycle::disabled(),
            Some(control),
        );
        let mut out = Vec::new();
        let err = reader
            .read_to_end(&mut out)
            .await
            .expect_err("a non-relocation error must fail the body unchanged");

        assert_eq!(err.kind(), kind);
        assert_eq!(err.to_string(), message);
        assert_eq!(out, b"hello ");
        assert_eq!(reopen_count.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn get_object_streaming_reader_error_after_full_delivery_does_not_resume() {
    use tokio::io::AsyncReadExt;

    // The committed length is already delivered when the inner stream
    // errors, so the error must keep the existing fail-loud behavior
    // instead of arming a resume.
    let reopen_count = Arc::new(AtomicUsize::new(0));
    let control = counting_resume_control(Arc::clone(&reopen_count), |_| {
        panic!("an error after full delivery must not reopen");
    });
    let mut reader = GetObjectStreamingReader::new(
        FailAtEndReader::new(b"hello world", Some(relocation_read_error())),
        "test-bucket",
        "fully-delivered-object",
        "req-resume-after-full",
        None,
        11,
        Duration::ZERO,
        GetObjectBodyLifecycle::disabled(),
        Some(control),
    );
    let mut out = Vec::new();
    let err = reader
        .read_to_end(&mut out)
        .await
        .expect_err("a post-completion inner error still surfaces instead of being swallowed");

    assert!(
        err.get_ref().is_some_and(|inner| inner.is::<StorageError>()),
        "the surfaced error must be the inner typed error, got: {err}"
    );
    assert_eq!(out, b"hello world");
    assert_eq!(reopen_count.load(Ordering::Relaxed), 0);
}

#[test]
fn get_object_resume_only_attaches_for_recoverable_layouts() {
    let single_disk = ObjectInfo {
        data_blocks: 1,
        parity_blocks: 0,
        ..Default::default()
    };
    assert!(!should_attach_get_object_resume(&single_disk));

    let erasure = ObjectInfo {
        data_blocks: 2,
        parity_blocks: 1,
        ..Default::default()
    };
    assert!(should_attach_get_object_resume(&erasure));

    let transitioned = ObjectInfo {
        data_blocks: 1,
        parity_blocks: 0,
        transitioned_object: crate::storage_api::server::event::contract::lifecycle::TransitionedObject {
            tier: "remote-tier".to_string(),
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(should_attach_get_object_resume(&transitioned));
}

#[test]
fn get_object_resume_identity_requires_same_version() {
    let version_id = Uuid::from_u128(0x1234);
    let mod_time = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");
    let later_mod_time = OffsetDateTime::from_unix_timestamp(1_700_000_100).expect("valid timestamp");
    let identity = GetObjectResumeIdentity {
        version_id: Some(version_id),
        mod_time: Some(mod_time),
        size: 11,
        etag: Some("etag-a".to_string()),
        range_dependent_size: false,
    };
    let info = ObjectInfo {
        version_id: Some(version_id),
        mod_time: Some(mod_time),
        size: 11,
        etag: Some("etag-a".to_string()),
        ..Default::default()
    };
    assert!(identity.matches(&info, 0));
    assert!(identity.matches(&info, 6), "a plain read reports the range-invariant oi.size");
    // Rebalance regenerates data_dir for the same version: identity must
    // still match so a relocated read can resume.
    assert!(identity.matches(
        &ObjectInfo {
            data_dir: Some(Uuid::from_u128(0xbeef)),
            ..info.clone()
        },
        0
    ));
    assert!(!identity.matches(
        &ObjectInfo {
            version_id: Some(Uuid::from_u128(0x5678)),
            ..info.clone()
        },
        0
    ));
    assert!(!identity.matches(
        &ObjectInfo {
            version_id: None,
            ..info.clone()
        },
        0
    ));
    assert!(!identity.matches(
        &ObjectInfo {
            mod_time: Some(later_mod_time),
            ..info.clone()
        },
        0
    ));
    assert!(!identity.matches(
        &ObjectInfo {
            size: 12,
            ..info.clone()
        },
        0
    ));
    assert!(!identity.matches(
        &ObjectInfo {
            etag: Some("etag-b".to_string()),
            ..info.clone()
        },
        0
    ));
    assert!(!identity.matches(&ObjectInfo { etag: None, ..info }, 0));
}

#[test]
fn get_object_resume_identity_normalizes_range_dependent_size() {
    // Encrypted and compressed reads report the per-read delivered length
    // as object_info.size, so the reopened subrange reports size - emitted
    // for the same version.
    let version_id = Uuid::from_u128(0x1234);
    let mod_time = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");
    let identity = GetObjectResumeIdentity {
        version_id: Some(version_id),
        mod_time: Some(mod_time),
        size: 11,
        etag: Some("etag-a".to_string()),
        range_dependent_size: true,
    };
    let reopened = ObjectInfo {
        version_id: Some(version_id),
        mod_time: Some(mod_time),
        size: 5,
        etag: Some("etag-a".to_string()),
        ..Default::default()
    };
    assert!(identity.matches(&reopened, 6), "the reopened subrange reports size - emitted");
    assert!(identity.matches(
        &ObjectInfo {
            size: 11,
            ..reopened.clone()
        },
        0
    ));
    assert!(
        !identity.matches(
            &ObjectInfo {
                size: 11,
                ..reopened.clone()
            },
            6
        ),
        "an unshrunk range-dependent size after emitted bytes is a different object"
    );
    assert!(!identity.matches(&ObjectInfo { size: 4, ..reopened }, 6));
}

#[test]
fn get_object_resume_range_offsets() {
    // A full-object read that emitted nothing reopens range-free so the
    // replacement stream keeps the codec fast path.
    assert!(GetObjectResumeContext::resume_range(0, -1, 0).is_none());

    // Mid-stream full-object resume: open-ended from the emitted offset.
    let range = GetObjectResumeContext::resume_range(0, -1, 6).expect("a mid-stream resume must carry a range");
    assert!(!range.is_suffix_length);
    assert_eq!((range.start, range.end), (6, -1));

    // Ranged reads resume at absolute offsets with the committed end
    // preserved (suffix ranges and partNumber GETs are resolved to absolute
    // offsets before these values are captured).
    let range = GetObjectResumeContext::resume_range(10, 19, 0).expect("a ranged resume must carry a range");
    assert!(!range.is_suffix_length);
    assert_eq!((range.start, range.end), (10, 19));
    let range = GetObjectResumeContext::resume_range(10, 19, 5).expect("a ranged resume must carry a range");
    assert_eq!((range.start, range.end), (15, 19));
}

async fn real_get_resume_test_context() -> (Vec<std::path::PathBuf>, Arc<ECStore>, Arc<AppContext>) {
    let (disk_paths, store) = crate::app::gating_test_env::shared_gating_ecstore_and_disk_paths().await;
    if current_app_context().is_none() {
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
    }
    let ambient = current_app_context().expect("resume wiring tests require an ambient AppContext");
    let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
    (disk_paths, store, context)
}

// Uploads a real multipart object through the store and returns the
// concatenated body, so resume wiring tests can verify byte-exact delivery
// against on-disk part files.
async fn put_real_multipart_object(
    store: &Arc<ECStore>,
    bucket: &str,
    object: &str,
    part_size: usize,
    part_count: usize,
    fill: u8,
) -> Vec<u8> {
    use crate::app::storage_api::multipart_usecase::contract::multipart::{CompletePart, MultipartOperations as _};

    let upload = store
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("create multipart upload");
    let mut parts = Vec::new();
    let mut body = Vec::with_capacity(part_size * part_count);
    for part_id in 1..=part_count {
        let part_fill = fill.wrapping_add(u8::try_from(part_id - 1).expect("test part index must fit u8"));
        let part_body = vec![part_fill; part_size];
        body.extend_from_slice(&part_body);
        let mut reader = PutObjReader::from_vec(part_body);
        let part = store
            .put_object_part(bucket, object, &upload.upload_id, part_id, &mut reader, &ObjectOptions::default())
            .await
            .expect("upload multipart part");
        parts.push(CompletePart {
            part_num: part_id,
            etag: part.etag,
            ..Default::default()
        });
    }
    store
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, parts, &ObjectOptions::default())
        .await
        .expect("complete multipart upload");
    body
}

// A successful erasure write proves quorum. These fixtures need every
// replica before they deliberately damage or relocate the object.
async fn wait_for_object_on_every_disk(disk_paths: &[std::path::PathBuf], bucket: &str, object: &str) {
    let metadata_paths: Vec<_> = disk_paths
        .iter()
        .map(|disk| disk.join(bucket).join(object).join("xl.meta"))
        .collect();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let unready = unready_object_metadata(&metadata_paths);
        if unready.is_empty() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "object {bucket}/{object} must materialize xl.meta on every pool disk within the readiness window: {}",
            unready.join(", ")
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

fn unready_object_metadata(paths: &[std::path::PathBuf]) -> Vec<String> {
    paths
        .iter()
        .filter_map(|path| match std::fs::metadata(path) {
            Ok(metadata) if metadata.is_file() => None,
            Ok(_) => Some(format!("{} is not a regular file", path.display())),
            Err(error) => Some(format!("{}: {error}", path.display())),
        })
        .collect()
}

#[test]
fn object_metadata_readiness_identifies_each_unready_disk() {
    let root = tempfile::tempdir().unwrap();
    let ready = root.path().join("ready");
    let missing = root.path().join("missing");
    let directory = root.path().join("directory");
    std::fs::write(&ready, []).unwrap();
    std::fs::create_dir(&directory).unwrap();
    let missing_error = std::fs::metadata(&missing).unwrap_err();
    let expected = [
        format!("{}: {missing_error}", missing.display()),
        format!("{} is not a regular file", directory.display()),
    ];
    assert_eq!(unready_object_metadata(&[ready, missing, directory]), expected);
}

// Deletes the given part files from every version data dir present on the
// disks, simulating rebalance removing the object data while xl.meta stays
// readable. Returns the number of version dirs visited and files removed.
fn delete_object_part_shards(
    disk_paths: &[std::path::PathBuf],
    bucket: &str,
    object: &str,
    part_numbers: &[usize],
) -> (usize, usize) {
    let mut version_dirs = 0;
    let mut deleted = 0;
    for disk_path in disk_paths {
        let object_dir = disk_path.join(bucket).join(object);
        let entries = match std::fs::read_dir(&object_dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("object directory must be readable: {error}"),
        };
        for entry in entries {
            let entry = entry.expect("object directory entry must read");
            if !entry.file_type().expect("entry file type must read").is_dir() {
                continue;
            }
            version_dirs += 1;
            for part_number in part_numbers {
                let part_file = entry.path().join(format!("part.{part_number}"));
                if part_file.exists() {
                    std::fs::remove_file(&part_file).expect("part shard must be removable");
                    deleted += 1;
                }
            }
        }
    }
    (version_dirs, deleted)
}

// The surfaced mid-stream failure must be the original trigger: a typed
// relocation StorageError from the codec read path, or an IncompleteBody
// (UnexpectedEof) from the duplex path. The resume flow must never
// fabricate a different error.
fn assert_original_trigger_error(error: &(dyn std::error::Error + Send + Sync + 'static)) {
    let Some(io_error) = error.downcast_ref::<std::io::Error>() else {
        panic!("body error must be an io::Error, got: {error}");
    };
    let is_trigger = io_error.kind() == std::io::ErrorKind::UnexpectedEof || is_object_relocation_error(io_error);
    assert!(is_trigger, "body error must be the original relocation trigger, got: {error}");
}

#[tokio::test]
#[serial_test::serial]
// SAFETY: the test mutates one process env var before any use; nextest runs
// each test in its own process, so the mutation cannot race another test.
#[allow(unsafe_code)]
async fn execute_get_object_resume_exhausts_budget_when_object_data_vanishes() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    // The resume phase runs inside the body stall budget (default 10s),
    // and three real reopen attempts against missing shards approach it on
    // loaded CI disks; widen the budget so this test asserts the resume
    // outcome instead of racing the stall timer.
    unsafe { std::env::set_var(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, "120") };

    let (disk_paths, store, context) = real_get_resume_test_context().await;
    let bucket = format!("resume-vanish-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create resume failure-path bucket");
    let part_size = 6 * 1024 * 1024;
    let body = put_real_multipart_object(&store, &bucket, object, part_size, 3, 0xAA).await;

    // Remove the part.2/part.3 shards on every disk before the GET starts,
    // so no file descriptor for them can exist: the stream must fail at the
    // part-2 boundary, and every reopen resolves intact metadata whose data
    // is gone, so the whole resume budget burns down.
    let (version_dirs, deleted) = delete_object_part_shards(&disk_paths, &bucket, object, &[2, 3]);
    assert!(version_dirs > 0, "the multipart object must have at least one version data directory");
    assert_eq!(deleted, version_dirs * 2);

    let input = get_object_input(&bucket, object, None);
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let attempts_before = GET_OBJECT_RESUME_ATTEMPTS_FOR_TEST.load(Ordering::Relaxed);
    let response = get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), input)
        .await
        .expect("the GET commits a response; the body fails mid-stream");
    let mut response_body = get_http_body(response.output.body.expect("GET response must include a body"));
    let mut collected = Vec::new();
    let stream_error = loop {
        match response_body
            .frame()
            .await
            .expect("the body stream must fail at the missing part")
        {
            Ok(frame) => collected.extend_from_slice(&frame.into_data().expect("object data frame")),
            Err(error) => break error,
        }
    };
    assert!(response_body.frame().await.is_none(), "the failed body must be terminal");

    assert_eq!(
        collected,
        &body[..part_size],
        "only the first part can be delivered before the object data vanishes"
    );
    let rustfs_gateway_stream::StreamErrorKind::Upstream(source) = stream_error.kind() else {
        panic!("the gateway stream must preserve the original storage error: {stream_error:?}");
    };
    assert_original_trigger_error(source.as_ref());
    let attempts = GET_OBJECT_RESUME_ATTEMPTS_FOR_TEST.load(Ordering::Relaxed) - attempts_before;
    assert_eq!(
        attempts,
        usize::try_from(GET_OBJECT_RESUME_MAX_ATTEMPTS).expect("resume budget fits usize"),
        "resume must exhaust its reopen budget before failing"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn execute_get_object_resumes_from_relocated_pool_without_splicing_body() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (temp_dir, pool_disk_paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
    if current_app_context().is_none() {
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
    }
    let ambient = current_app_context().expect("multi-pool resume test requires an ambient AppContext");
    let context = Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
    let bucket = format!("resume-relocate-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create multi-pool resume bucket");
    let part_size = 24 * 1024 * 1024;
    let body = put_real_multipart_object(&store, &bucket, object, part_size, 3, 0xA5).await;
    let upload_pool = pool_disk_paths
        .iter()
        .position(|paths| {
            paths
                .iter()
                .any(|path| path.join(&bucket).join(object).join("xl.meta").is_file())
        })
        .expect("multipart object must be placed in one source pool");
    wait_for_object_on_every_disk(&pool_disk_paths[upload_pool], &bucket, object).await;
    if upload_pool != 0 {
        let mut normalized_disks = 0;
        for (source_disk, target_disk) in pool_disk_paths[upload_pool].iter().zip(&pool_disk_paths[0]) {
            let source_object = source_disk.join(&bucket).join(object);
            // The multipart commit succeeds on write quorum, so under suite
            // IO load a lagging disk of the erasure set can legitimately
            // hold no object directory (#6701). Normalize the disks that
            // do hold it; the reader tolerates the same minority gap.
            if !source_object.exists() {
                continue;
            }
            let target_bucket = target_disk.join(&bucket);
            std::fs::create_dir_all(&target_bucket).expect("create normalized target bucket directory");
            std::fs::rename(source_object, target_bucket.join(object)).expect("normalize the test object into the old pool");
            normalized_disks += 1;
        }
        assert!(
            normalized_disks > pool_disk_paths[upload_pool].len() / 2,
            "a write-quorum majority of the upload pool's disks must hold the multipart object to normalize"
        );
    }
    let source_pool = 0;
    let target_pool = 1;

    let input = get_object_input(&bucket, object, None);
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let response = get_object_gateway(&usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), input)
        .await
        .expect("multi-pool GET must commit its response");
    let mut response_body = get_http_body(response.output.body.expect("multi-pool GET response must include a body"));

    // Open the source reader before publishing the relocated object. Build
    // each replica outside the bucket and rename it into place atomically so
    // background maintenance never observes a metadata-less target object.
    let mut staged_targets = Vec::with_capacity(pool_disk_paths[target_pool].len());
    for (source_disk, target_disk) in pool_disk_paths[source_pool].iter().zip(&pool_disk_paths[target_pool]) {
        let source_dir = source_disk.join(&bucket).join(object);
        // The same write-quorum minority gap tolerated above (#6701) can
        // leave a lagging source-pool disk without the object; skip it and
        // stage the replicas that exist — the reader tolerates the gap.
        if !source_dir.join("xl.meta").is_file() {
            continue;
        }
        let target_dir = target_disk.join(&bucket).join(object);
        let staging_dir = temp_dir.path().join(format!("resume-relocate-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&staging_dir).expect("create relocated target staging directory");
        for entry in std::fs::read_dir(&source_dir).expect("read source object directory") {
            let entry = entry.expect("read source object entry");
            if !entry.file_type().expect("read source object entry type").is_dir() {
                continue;
            }
            let target_entry = staging_dir.join(entry.file_name());
            std::fs::create_dir_all(&target_entry).expect("create relocated target data directory");
            for child in std::fs::read_dir(entry.path()).expect("read source object data directory") {
                let child = child.expect("read source object data entry");
                std::fs::copy(child.path(), target_entry.join(child.file_name())).expect("copy relocated object data entry");
            }
        }
        std::fs::copy(source_dir.join("xl.meta"), staging_dir.join("xl.meta")).expect("stage relocated object metadata");
        staged_targets.push((staging_dir, target_dir, source_dir.join("xl.meta")));
    }
    assert!(
        staged_targets.len() > pool_disk_paths[source_pool].len() / 2,
        "a write-quorum majority of the source pool's disks must hold the object to stage the relocation"
    );
    let (version_dirs, deleted) = delete_object_part_shards(&pool_disk_paths[source_pool], &bucket, object, &[2, 3]);
    assert!(version_dirs > 0, "the source pool must have at least one version data directory");
    assert_eq!(deleted, version_dirs * 2);

    for (staging_dir, target_dir, source_meta) in staged_targets {
        std::fs::rename(staging_dir, target_dir).expect("publish relocated target object");
        std::fs::remove_file(source_meta).expect("remove relocated source object metadata");
    }
    store
        .get_object_info(&bucket, object, &ObjectOptions::default())
        .await
        .expect("the relocated object must resolve from the target pool");

    let attempts_before = GET_OBJECT_RESUME_ATTEMPTS_FOR_TEST.load(Ordering::Relaxed);
    let mut collected = Vec::new();
    while let Some(frame) = response_body.frame().await {
        match frame {
            Ok(frame) => collected.extend_from_slice(&frame.into_data().expect("object data frame")),
            Err(err) => panic!(
                "relocated GET from pool {source_pool} must resume from pool {target_pool} after {} attempts: {err:?}",
                GET_OBJECT_RESUME_ATTEMPTS_FOR_TEST.load(Ordering::Relaxed) - attempts_before
            ),
        }
    }

    assert_eq!(collected, body, "resumed production GET must preserve the complete body byte-for-byte");
    assert_eq!(
        GET_OBJECT_RESUME_ATTEMPTS_FOR_TEST.load(Ordering::Relaxed) - attempts_before,
        1,
        "the relocated body must reopen exactly once"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn get_object_resume_reopen_rejects_a_replaced_object_version() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use tokio::io::AsyncReadExt as _;

    let (_disk_paths, store, _context) = real_get_resume_test_context().await;
    let bucket = format!("resume-identity-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create resume identity bucket");
    let body = vec![0xAA; 1024 * 1024];
    put_real_cold_fill_object(&store, &bucket, object, &body).await;
    let info = store
        .get_object_info(&bucket, object, &ObjectOptions::default())
        .await
        .expect("read the committed object metadata");

    let ctx = GetObjectResumeContext::new(
        Arc::clone(&store),
        &bucket,
        object,
        ObjectOptions::default(),
        &HeaderMap::new(),
        &info,
        0,
        -1,
    );

    // Use the boxed callback that the streaming reader polls on its worker stack.
    let mut reopen = get_object_resume_control(ctx).reopen;

    // Positive control: the same version reopens and streams the body.
    let manager = get_concurrency_manager();
    let permits_before = manager.io_queue_status().permits_in_use;
    let mut reader = reopen(0).await.expect("reopening the same version must succeed");
    assert_eq!(
        manager.io_queue_status().permits_in_use,
        permits_before + 1,
        "the resumed stream must hold disk-read admission like the initial read"
    );
    let mut reopened_body = Vec::new();
    reader
        .read_to_end(&mut reopened_body)
        .await
        .expect("the reopened reader must stream the body");
    assert_eq!(reopened_body, body);
    // The reopened reader holds the object read lock; drop it before the
    // delete below requests the write lock.
    drop(reader);
    assert_eq!(
        manager.io_queue_status().permits_in_use,
        permits_before,
        "dropping the resumed stream must release its disk-read admission"
    );

    // A nonzero-offset reopen must splice the remaining bytes exactly.
    let mut reader = reopen(1024).await.expect("reopening at a nonzero offset must succeed");
    let mut tail = Vec::new();
    reader
        .read_to_end(&mut tail)
        .await
        .expect("the offset reader must stream the remaining body");
    assert_eq!(tail, body[1024..], "the resumed stream must continue from the emitted offset exactly");
    drop(reader);

    // Delete and re-PUT the key, then the stale context must refuse to
    // splice the replacement version into the committed response.
    store
        .delete_object(&bucket, object, ObjectOptions::default())
        .await
        .expect("delete the original object");
    let replacement_body = vec![0xBB; 2 * 1024 * 1024];
    put_real_cold_fill_object(&store, &bucket, object, &replacement_body).await;
    let result = reopen(0).await;
    assert!(
        matches!(result, Err(GetObjectResumeFailure::Fatal)),
        "reopening a replaced version must fail closed"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn get_object_resume_context_pins_latest_read_to_resolved_version() {
    let (_disk_paths, store, _context) = real_get_resume_test_context().await;
    let resolved_version = Uuid::new_v4();
    let info = ObjectInfo {
        version_id: Some(resolved_version),
        ..Default::default()
    };

    let ctx = GetObjectResumeContext::new(
        Arc::clone(&store),
        "bucket",
        "object.bin",
        ObjectOptions::default(),
        &HeaderMap::new(),
        &info,
        0,
        -1,
    );
    assert_eq!(
        ctx.opts.version_id,
        Some(resolved_version.to_string()),
        "latest GET resume must reopen the initially resolved version, not the moving latest"
    );

    let explicit_version = Uuid::new_v4().to_string();
    let explicit_opts = ObjectOptions {
        version_id: Some(explicit_version.clone()),
        ..Default::default()
    };
    let ctx =
        GetObjectResumeContext::new(Arc::clone(&store), "bucket", "object.bin", explicit_opts, &HeaderMap::new(), &info, 0, -1);
    assert_eq!(
        ctx.opts.version_id.as_deref(),
        Some(explicit_version.as_str()),
        "an explicit request version must stay authoritative"
    );

    let unversioned_info = ObjectInfo::default();
    let ctx = GetObjectResumeContext::new(
        Arc::clone(&store),
        "bucket",
        "object.bin",
        ObjectOptions::default(),
        &HeaderMap::new(),
        &unversioned_info,
        0,
        -1,
    );
    assert_eq!(ctx.opts.version_id, None, "unversioned reads have no version to pin");
}

#[tokio::test]
#[serial_test::serial]
async fn get_object_resume_context_redacts_ssec_headers_and_flags_range_dependent_size() {
    let (_disk_paths, store, _context) = real_get_resume_test_context().await;

    let mut request_headers = HeaderMap::new();
    request_headers.insert(SSEC_ALGORITHM_HEADER, HeaderValue::from_static("AES256"));
    request_headers.insert(SSEC_KEY_HEADER, HeaderValue::from_static("dGVzdC1rZXk="));
    request_headers.insert(SSEC_KEY_MD5_HEADER, HeaderValue::from_static("bWQ1"));
    request_headers.insert(http::header::AUTHORIZATION, HeaderValue::from_static("AWS4-HMAC-SHA256 Credential=test"));
    request_headers.insert("x-amz-security-token", HeaderValue::from_static("session-token"));
    let store_headers = project_ssec_transport_headers(&request_headers);
    assert_eq!(store_headers.len(), 3, "only store-consumed SSE-C headers are forwarded");
    assert!(store_headers.values().all(HeaderValue::is_sensitive));
    assert!(store_headers.get(http::header::AUTHORIZATION).is_none());
    assert!(store_headers.get("x-amz-security-token").is_none());
    assert!(!format!("{store_headers:?}").contains("dGVzdC1rZXk="));
    let plain_info = ObjectInfo {
        size: 11,
        ..Default::default()
    };
    let ctx = GetObjectResumeContext::new(
        Arc::clone(&store),
        "bucket",
        "object.bin",
        ObjectOptions::default(),
        &request_headers,
        &plain_info,
        0,
        -1,
    );
    for name in [SSEC_ALGORITHM_HEADER, SSEC_KEY_HEADER, SSEC_KEY_MD5_HEADER] {
        let value = ctx.ssec_headers.get(name).expect("the SSE-C trio is retained");
        assert!(value.is_sensitive(), "store spans record headers at debug; {name} must be redacted there");
    }
    assert_eq!(
        ctx.ssec_headers.len(),
        3,
        "only the SSE-C trio may be retained; credential headers must never be replayed into store spans"
    );
    assert!(!ctx.identity.range_dependent_size, "plain reads report the range-invariant oi.size");

    let encrypted_info = ObjectInfo {
        size: 11,
        user_defined: Arc::new(
            [("x-amz-server-side-encryption".to_string(), "aws:kms".to_string())]
                .into_iter()
                .collect(),
        ),
        ..Default::default()
    };
    let ctx = GetObjectResumeContext::new(
        Arc::clone(&store),
        "bucket",
        "object.bin",
        ObjectOptions::default(),
        &HeaderMap::new(),
        &encrypted_info,
        0,
        -1,
    );
    assert!(ctx.identity.range_dependent_size, "encrypted reads report the per-read delivered length");

    let compressed_info = ObjectInfo {
        size: 11,
        user_defined: Arc::new(
            [("x-rustfs-internal-compression".to_string(), "snappy".to_string())]
                .into_iter()
                .collect(),
        ),
        ..Default::default()
    };
    let ctx = GetObjectResumeContext::new(
        Arc::clone(&store),
        "bucket",
        "object.bin",
        ObjectOptions::default(),
        &HeaderMap::new(),
        &compressed_info,
        0,
        -1,
    );
    assert!(ctx.identity.range_dependent_size, "compressed reads report the per-read delivered length");
}

#[tokio::test]
#[serial_test::serial]
async fn memory_tracked_bytes_stream_releases_request_guard_after_emit() {
    let initial = GetObjectGuard::concurrent_count();
    let guard = GetObjectGuard::new();
    assert_eq!(GetObjectGuard::concurrent_count(), initial + 1);

    let mut stream = MemoryTrackedBytesStream::new(
        Bytes::from_static(b"hello"),
        5,
        GET_MEMORY_BODY_SOURCE_BUFFERED_BODY,
        None,
        GetObjectBodyLifecycle::tracked(guard),
    );
    let chunk = stream
        .next()
        .await
        .expect("memory body should emit one chunk")
        .expect("memory body chunk should be readable");

    assert_eq!(chunk.as_ref(), b"hello");
    assert_eq!(GetObjectGuard::concurrent_count(), initial);
}

#[test]
#[serial_test::serial]
fn memory_tracked_bytes_stream_releases_request_guard_for_zero_length_without_poll() {
    let initial = GetObjectGuard::concurrent_count();
    let guard = GetObjectGuard::new();
    assert_eq!(GetObjectGuard::concurrent_count(), initial + 1);

    let stream = MemoryTrackedBytesStream::new(
        Bytes::new(),
        0,
        GET_MEMORY_BODY_SOURCE_BUFFERED_BODY,
        None,
        GetObjectBodyLifecycle::tracked(guard),
    );
    drop(stream);

    assert_eq!(GetObjectGuard::concurrent_count(), initial);
}

struct AdmissionReadProbe {
    reads: Arc<AtomicUsize>,
}

impl AsyncRead for AdmissionReadProbe {
    fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        self.reads.fetch_add(1, AtomicOrdering::SeqCst);
        buffer.initialize_unfilled().fill(42);
        buffer.advance(buffer.remaining());
        Poll::Ready(Ok(()))
    }
}

struct PendingAdmissionRead {
    finish: tokio::sync::oneshot::Receiver<()>,
    started: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
    submitted: bool,
}

impl AsyncRead for PendingAdmissionRead {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if !self.submitted {
            self.submitted = true;
            self.started.fetch_add(1, AtomicOrdering::SeqCst);
        }
        match std::future::Future::poll(Pin::new(&mut self.finish), cx) {
            Poll::Ready(_) => {
                self.completed.fetch_add(1, AtomicOrdering::SeqCst);
                buffer.put_slice(b"x");
                Poll::Ready(Ok(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[tokio::test(start_paused = true)]
async fn disk_read_admission_expires_unpolled_and_cannot_resume_without_permit() {
    use tokio::io::AsyncReadExt;
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = semaphore.clone().acquire_owned().await.unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let mut reader = DiskReadPermitReader::with_idle_timeout(
        AdmissionReadProbe { reads: reads.clone() },
        permit.into(),
        GET_DISK_READ_IDLE_TIMEOUT,
    );
    tokio::time::advance(GET_DISK_READ_IDLE_TIMEOUT + Duration::from_secs(1)).await;
    let replacement = tokio::time::timeout(Duration::from_secs(1), semaphore.clone().acquire_owned())
        .await
        .expect("unpolled body must release admission independently")
        .unwrap();
    let mut buffer = [0_u8; 1];
    for _ in 0..2 {
        assert_eq!(reader.read(&mut buffer).await.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    }
    assert_eq!(reads.load(AtomicOrdering::SeqCst), 0, "expired readers must never touch disk");
    assert_eq!(semaphore.available_permits(), 0, "replacement still owns the only slot");
    let reopens = Arc::new(AtomicUsize::new(0));
    let count = reopens.clone();
    let reopen: GetObjectReopen<DiskReadPermitReader<AdmissionReadProbe>> = Box::new(move |_| {
        count.fetch_add(1, AtomicOrdering::SeqCst);
        Box::pin(async { Err(GetObjectResumeFailure::Fatal) })
    });
    let resume = GetObjectResumeControl::new(
        reopen,
        RetryTimer::new(
            GET_OBJECT_RESUME_MAX_ATTEMPTS,
            Duration::from_millis(1),
            Duration::from_millis(2),
            rustfs_utils::retry::NO_JITTER,
            0,
        ),
    );
    let mut streaming = GetObjectStreamingReader::new(
        reader,
        "bucket",
        "object",
        "expired-admission",
        None,
        1024,
        Duration::from_secs(1),
        GetObjectBodyLifecycle::disabled(),
        Some(resume),
    );
    assert_eq!(streaming.read(&mut buffer).await.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    assert_eq!(
        reopens.load(AtomicOrdering::SeqCst),
        0,
        "expired admission is terminal for mid-stream resume"
    );
    drop(streaming);
    drop(replacement);
    assert_eq!(semaphore.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn disk_read_admission_rejects_trickle_but_allows_long_progressing_downloads() {
    use tokio::io::AsyncReadExt;
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = semaphore.clone().acquire_owned().await.unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let mut reader = DiskReadPermitReader::with_idle_timeout(
        AdmissionReadProbe { reads: reads.clone() },
        permit.into(),
        GET_DISK_READ_IDLE_TIMEOUT,
    );
    let mut byte = [0_u8; 1];
    for _ in 0..6 {
        reader.read_exact(&mut byte).await.unwrap();
        tokio::time::advance(Duration::from_secs(10)).await;
    }
    let permit = tokio::time::timeout(Duration::from_secs(1), semaphore.clone().acquire_owned())
        .await
        .expect("small progress cannot renew admission forever")
        .unwrap();
    assert_eq!(reader.read(&mut byte).await.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    assert_eq!(reads.load(AtomicOrdering::SeqCst), 6);
    drop(reader);
    let mut reader = DiskReadPermitReader::with_idle_timeout(
        AdmissionReadProbe { reads: reads.clone() },
        permit.into(),
        GET_DISK_READ_IDLE_TIMEOUT,
    );
    let mut buffer = [0_u8; 16 * 1024];
    // More than 30 minutes is valid: deadlines constrain inactivity and
    // rolling progress, not the total size or lifetime of a download.
    for _ in 0..128 {
        reader.read_exact(&mut buffer).await.unwrap();
        tokio::time::advance(Duration::from_secs(15)).await;
    }
    assert_eq!(semaphore.available_permits(), 0);
    drop(reader);
    assert_eq!(semaphore.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn disk_read_admission_retains_pending_io_until_completion_after_expiry_or_drop() {
    use tokio::io::AsyncReadExt;
    for cancel in [false, true] {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = semaphore.clone().acquire_owned().await.unwrap();
        let (finish, receiver) = tokio::sync::oneshot::channel();
        let started = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));
        let mut reader = DiskReadPermitReader::with_idle_timeout(
            PendingAdmissionRead {
                finish: receiver,
                started: started.clone(),
                completed: completed.clone(),
                submitted: false,
            },
            permit.into(),
            GET_DISK_READ_IDLE_TIMEOUT,
        );
        let mut buffer = [0_u8; 1];
        let mut reading = Box::pin(reader.read(&mut buffer));
        assert!(futures::poll!(&mut reading).is_pending());
        drop(reading);
        assert_eq!(started.load(AtomicOrdering::SeqCst), 1);
        if cancel {
            drop(reader);
        } else {
            tokio::time::advance(GET_DISK_READ_IDLE_TIMEOUT + Duration::from_secs(1)).await;
            assert_eq!(reader.read(&mut buffer).await.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
            drop(reader);
        }
        tokio::task::yield_now().await;
        assert_eq!(semaphore.available_permits(), 0, "pending disk IO still consumes admission");
        assert_eq!(completed.load(AtomicOrdering::SeqCst), 0);
        finish.send(()).unwrap();
        let _replacement = tokio::time::timeout(Duration::from_secs(1), semaphore.clone().acquire_owned())
            .await
            .expect("the outstanding read finishes without the response being polled")
            .unwrap();
        assert_eq!(completed.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(started.load(AtomicOrdering::SeqCst), 1, "retirement must never submit a second read");
    }
}

#[tokio::test(start_paused = true)]
async fn disk_read_admission_preserves_configured_slow_io_window() {
    use tokio::io::AsyncReadExt;
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = semaphore.clone().acquire_owned().await.unwrap();
    let (finish, receiver) = tokio::sync::oneshot::channel();
    let completed = Arc::new(AtomicUsize::new(0));
    let mut reader = DiskReadPermitReader::with_idle_timeout(
        PendingAdmissionRead {
            finish: receiver,
            started: Arc::default(),
            completed: completed.clone(),
            submitted: false,
        },
        permit.into(),
        Duration::from_secs(120),
    );
    let mut buffer = [0_u8; 1];
    let mut reading = Box::pin(reader.read(&mut buffer));
    assert!(futures::poll!(&mut reading).is_pending());
    tokio::time::advance(Duration::from_secs(45)).await;
    assert!(
        futures::poll!(&mut reading).is_pending(),
        "a high-latency read must not inherit the default 30-second cutoff"
    );
    assert_eq!(semaphore.available_permits(), 0);
    finish.send(()).unwrap();
    assert_eq!(reading.await.unwrap(), 1);
    assert_eq!(completed.load(AtomicOrdering::SeqCst), 1);
    drop(reader);
    assert_eq!(semaphore.available_permits(), 1);
}

#[tokio::test]
async fn disk_read_admission_unread_file_bodies_cannot_exhaust_both_lanes() {
    use tokio::io::AsyncReadExt;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("download");
    let payload = vec![0x5a_u8; 256 * 1024];
    tokio::fs::write(&path, &payload).await.unwrap();
    let manager = ConcurrencyManager::with_disk_read_caps_for_test(1, 1);
    let mut bodies = Vec::new();
    for _ in 0..2 {
        let file = tokio::fs::File::open(&path).await.unwrap();
        let permit = match manager.admit_disk_read(Duration::from_millis(1)).await.unwrap() {
            DiskReadAdmission::Primary(permit) | DiskReadAdmission::Degraded(permit) => permit,
            other => panic!("expected an admitted read, got {other:?}"),
        };
        bodies.push(DiskReadPermitReader::with_idle_timeout(file, permit.into(), GET_DISK_READ_IDLE_TIMEOUT));
    }
    assert!(matches!(
        manager.admit_disk_read(Duration::from_millis(1)).await.unwrap(),
        DiskReadAdmission::Rejected
    ));
    tokio::time::pause();
    tokio::time::advance(GET_DISK_READ_IDLE_TIMEOUT + Duration::from_secs(1)).await;
    let permit = match manager.admit_disk_read(Duration::from_secs(1)).await.unwrap() {
        DiskReadAdmission::Primary(permit) => permit,
        other => panic!("unread bodies must return the primary slot, got {other:?}"),
    };
    tokio::time::resume();
    for body in &mut bodies {
        assert_eq!(body.read(&mut [0_u8; 1]).await.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
    }
    let file = tokio::fs::File::open(&path).await.unwrap();
    let mut reader = DiskReadPermitReader::with_idle_timeout(file, permit.into(), GET_DISK_READ_IDLE_TIMEOUT);
    let mut actual = Vec::new();
    reader.read_to_end(&mut actual).await.unwrap();
    assert_eq!(actual, payload, "a fresh reader must read the real file after recovery");
}

#[tokio::test(start_paused = true)]
async fn disk_read_watchdog_stale_slot_drop_does_not_cancel_replacement_reader() {
    use tokio::io::AsyncReadExt;
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit_a = semaphore.clone().acquire_owned().await.unwrap();
    let reader_a = DiskReadPermitReader::with_idle_timeout(
        AdmissionReadProbe { reads: Arc::default() },
        permit_a.into(),
        GET_DISK_READ_IDLE_TIMEOUT,
    );
    tokio::time::advance(GET_DISK_READ_IDLE_TIMEOUT + Duration::from_secs(1)).await;
    let permit_b = tokio::time::timeout(Duration::from_secs(1), semaphore.clone().acquire_owned())
        .await
        .expect("reader_a expiry must release permit")
        .unwrap();

    // Register replacement reader_b while expired reader_a is still alive, then drop reader_a.
    let mut reader_b = DiskReadPermitReader::with_idle_timeout(
        AdmissionReadProbe { reads: Arc::default() },
        permit_b.into(),
        GET_DISK_READ_IDLE_TIMEOUT,
    );
    drop(reader_a);

    tokio::time::advance(GET_DISK_READ_IDLE_TIMEOUT + Duration::from_secs(1)).await;
    let _permit_c = tokio::time::timeout(Duration::from_secs(1), semaphore.clone().acquire_owned())
        .await
        .expect("dropping expired reader_a must not cancel reader_b's timeout protection")
        .unwrap();
    assert_eq!(reader_b.read(&mut [0_u8; 1]).await.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
}

#[tokio::test]
async fn disk_read_permit_reader_holds_permit_until_reader_is_dropped() {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = semaphore
        .clone()
        .acquire_owned()
        .await
        .expect("test semaphore should grant owned permit");

    let reader = DiskReadPermitReader::new(std::io::Cursor::new(Vec::<u8>::new()), permit.into());
    assert_eq!(semaphore.available_permits(), 0);

    drop(reader);
    assert_eq!(semaphore.available_permits(), 1);
}

#[tokio::test]
async fn buffered_body_releases_disk_permit_before_output_planning() {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = semaphore
        .clone()
        .acquire_owned()
        .await
        .expect("test semaphore should grant owned permit");
    let mut disk_permit = Some(permit.into());
    release_disk_read_permit_if_buffered(&mut disk_permit, Some(&Bytes::from_static(b"body")));
    assert_eq!(semaphore.available_permits(), 1);
    assert!(disk_permit.is_none());
}

#[tokio::test]
async fn streaming_body_retains_disk_permit_for_output_planning() {
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = semaphore
        .clone()
        .acquire_owned()
        .await
        .expect("test semaphore should grant owned permit");
    let mut disk_permit = Some(permit.into());

    release_disk_read_permit_if_buffered(&mut disk_permit, None);
    assert_eq!(semaphore.available_permits(), 0);
    assert!(disk_permit.is_some());

    drop(disk_permit);
    assert_eq!(semaphore.available_permits(), 1);
}

#[tokio::test]
#[serial_test::serial(cold_fill_metrics_gate)]
async fn cold_fill_follower_disk_permit_metric_tracks_actual_permit_lifetime() {
    COLD_FILL_FOLLOWER_DISK_PERMITS_FOR_TEST.store(0, Ordering::Relaxed);
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    scope_cold_fill_disk_permit_owner_for_test(ColdFillDiskPermitOwner::Follower, async {
        let permit = semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("follower test semaphore must grant an owned permit");
        let tracked = GetObjectDiskPermit::new(permit);
        assert_eq!(semaphore.available_permits(), 0);
        assert_eq!(COLD_FILL_FOLLOWER_DISK_PERMITS_FOR_TEST.load(Ordering::Relaxed), 1);

        drop(tracked);
        assert_eq!(semaphore.available_permits(), 1);
        assert_eq!(COLD_FILL_FOLLOWER_DISK_PERMITS_FOR_TEST.load(Ordering::Relaxed), 0);
    })
    .await;
}

#[test]
#[serial_test::serial(cold_fill_metrics_gate)]
fn cold_fill_disk_permit_metrics_obey_gate_and_return_to_zero() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let metrics_was_enabled = rustfs_io_metrics::metrics_enabled();
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("metric test runtime must build");
    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            rustfs_io_metrics::set_metrics_enabled(false);
            let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
            scope_cold_fill_disk_permit_owner_for_test(ColdFillDiskPermitOwner::Follower, async {
                let permit = semaphore
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("metric test permit must be available");
                let tracked = GetObjectDiskPermit::new(permit);
                rustfs_io_metrics::set_metrics_enabled(true);
                drop(tracked);
            })
            .await;
            assert!(
                snapshotter
                    .snapshot()
                    .into_vec()
                    .into_iter()
                    .all(|(composite, _, _, _)| { !composite.key().name().starts_with("rustfs_object_data_cache_cold_fill_") }),
                "a permit acquired while metrics were disabled must not record an unmatched decrement"
            );

            scope_cold_fill_disk_permit_owner_for_test(ColdFillDiskPermitOwner::Producer, async {
                let permit = semaphore
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("metric test permit must be available");
                let tracked = GetObjectDiskPermit::new(permit);
                rustfs_io_metrics::set_metrics_enabled(false);
                drop(tracked);
            })
            .await;
            rustfs_io_metrics::set_metrics_enabled(true);
            scope_cold_fill_disk_permit_owner_for_test(ColdFillDiskPermitOwner::Follower, async {
                let permit = semaphore.acquire_owned().await.expect("metric test permit must be available");
                let tracked = GetObjectDiskPermit::new(permit);
                let _replacement = crate::app::object_data_cache::ColdFillCoordinator::default();
                drop(tracked);
            })
            .await;
        });
    });

    let values = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter_map(|(composite, _unit, _description, value)| {
            composite
                .key()
                .name()
                .starts_with("rustfs_object_data_cache_cold_fill_")
                .then_some((composite.key().name().to_string(), value))
        })
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(values.len(), 2);
    for name in [
        "rustfs_object_data_cache_cold_fill_producer_disk_permits",
        "rustfs_object_data_cache_cold_fill_follower_disk_permits",
    ] {
        let DebugValue::Gauge(value) = values.get(name).unwrap_or_else(|| panic!("missing {name} gauge")) else {
            panic!("{name} must be a gauge");
        };
        assert_eq!(value.into_inner(), 0.0, "{name} must return to zero after permit drop");
    }
    rustfs_io_metrics::set_metrics_enabled(metrics_was_enabled);
}

#[tokio::test]
async fn build_get_object_body_primes_large_stream_before_handoff() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 18_i64 * 1024 * 1024 * 1024,
        ..Default::default()
    };

    let _body = DefaultObjectUsecase::build_get_object_body(
        reader,
        &info,
        18_i64 * 1024 * 1024 * 1024,
        "req-large-object",
        None,
        128 * 1024,
        true,
        1,
        None,
        false,
        false,
        None,
        "test-bucket",
        "large-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("build_get_object_body should succeed for streaming path");

    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        1,
        "large-object response construction should prime exactly one byte"
    );
}

#[tokio::test]
async fn build_get_object_body_primes_large_encrypted_stream_before_handoff() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 18_i64 * 1024 * 1024 * 1024,
        ..Default::default()
    };

    let _body = DefaultObjectUsecase::build_get_object_body(
        reader,
        &info,
        18_i64 * 1024 * 1024 * 1024,
        "req-large-encrypted-object",
        None,
        128 * 1024,
        true,
        1,
        None,
        false,
        true,
        None,
        "test-bucket",
        "large-encrypted-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("build_get_object_body should succeed for encrypted streaming path");

    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        1,
        "large encrypted object response construction should prime exactly one byte"
    );
}

#[tokio::test]
async fn build_get_object_body_uses_buffered_body_without_reader_preread() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 4,
        ..Default::default()
    };

    let _body = DefaultObjectUsecase::build_get_object_body(
        reader,
        &info,
        4,
        "req-direct-memory-object",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        Some(Bytes::from_static(b"test")),
        "test-bucket",
        "direct-memory-object",
        GetObjectBodyLifecycle::disabled(),
        |_| panic!("a buffered body must not initialize streaming resume state"),
    )
    .await
    .expect("build_get_object_body should consume buffered body");

    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        0,
        "buffered GetObject body must not be read from the fallback reader"
    );
}

#[tokio::test]
async fn build_get_object_body_with_cache_uses_cached_body_without_reader_preread() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillBufferedOnly,
        max_bytes: 8_388_608,
        // Fill must not depend on the live memory reading (host vs container).
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("fill-enabled cache adapter should initialize");
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "test-bucket",
        object: "cached-object",
        version_id: None,
        etag: "etag",
        size: 5,
        data_dir_u128: None,
        mod_time_unix_nanos: 0,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let fill = adapter.cache().fill_body(&plan, Bytes::from_static(b"hello")).await;

    assert_eq!(fill, rustfs_object_data_cache::ObjectDataCacheFillResult::Inserted);

    let _body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        reader,
        &info,
        5,
        "req-cached-object",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        false,
        false,
        true,
        "test-bucket",
        "cached-object",
        GetObjectBodyLifecycle::disabled(),
        |_| panic!("a cache hit must not initialize streaming resume state"),
    )
    .await
    .expect("cache hit body handoff should succeed");

    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        0,
        "cache hit body handoff must not read from the fallback reader"
    );
}

#[tokio::test]
async fn build_get_object_body_with_cache_rejects_size_mismatch_fill() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillBufferedOnly,
        max_bytes: 8_388_608,
        // Fill must not depend on the live memory reading (host vs container).
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("fill-enabled cache adapter should initialize");
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "test-bucket",
        object: "cached-object",
        version_id: None,
        etag: "etag",
        size: 5,
        data_dir_u128: None,
        mod_time_unix_nanos: 0,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let fill = adapter.cache().fill_body(&plan, Bytes::from_static(b"oops")).await;

    let _body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        reader,
        &info,
        5,
        "req-rejects-size-mismatch-fill",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        false,
        false,
        true,
        "test-bucket",
        "cached-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("size-mismatched direct fill should not create a cache hit");
    let lookup_after_mismatch = adapter.lookup_body(&plan).await;

    assert_eq!(fill, rustfs_object_data_cache::ObjectDataCacheFillResult::SkippedSizeMismatch);
    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        1,
        "size-mismatched rejected fill should prime the fallback stream before handoff"
    );
    assert!(
        matches!(lookup_after_mismatch, rustfs_object_data_cache::ObjectDataCacheLookup::Miss),
        "size-mismatched fill must not leave a reusable cache entry"
    );
}

#[tokio::test]
async fn build_get_object_body_with_cache_fills_from_buffered_body_without_reader_preread() {
    let first_reads = Arc::new(AtomicUsize::new(0));
    let first_reader = ReadProbeReader {
        reads: Arc::clone(&first_reads),
    };
    let second_reads = Arc::new(AtomicUsize::new(0));
    let second_reader = ReadProbeReader {
        reads: Arc::clone(&second_reads),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillBufferedOnly,
        max_bytes: 8_388_608,
        // Fill must not depend on the live memory reading (host vs container).
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("fill-enabled cache adapter should initialize");

    let _first_body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        first_reader,
        &info,
        5,
        "req-cache-fill-first",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        Some(Bytes::from_static(b"hello")),
        false,
        false,
        true,
        "test-bucket",
        "cached-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("buffered-body handoff should succeed");

    // ODC-15: the fill is detached from the response path, so wait for it to
    // populate the cache before the follow-up GET to keep the hit deterministic.
    wait_for_cache_hit(&adapter, "test-bucket", "cached-object", "etag", 5).await;

    let _second_body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        second_reader,
        &info,
        5,
        "req-cache-fill-second",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        false,
        false,
        true,
        "test-bucket",
        "cached-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("follow-up cache hit should succeed");

    assert_eq!(
        first_reads.load(AtomicOrdering::Relaxed),
        0,
        "buffered-body fill path must not read from the fallback reader"
    );
    assert_eq!(
        second_reads.load(AtomicOrdering::Relaxed),
        0,
        "cache hit after buffered-body fill must not read from the fallback reader"
    );
}

#[tokio::test]
async fn build_get_object_body_with_cache_skips_buffered_fill_on_size_mismatch() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillBufferedOnly,
        max_bytes: 8_388_608,
        // Fill must not depend on the live memory reading (host vs container).
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("fill-enabled cache adapter should initialize");
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "test-bucket",
        object: "cached-object",
        version_id: None,
        etag: "etag",
        size: 5,
        data_dir_u128: None,
        mod_time_unix_nanos: 0,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });

    let _body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        reader,
        &info,
        5,
        "req-rejects-buffered-size-mismatch",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        Some(Bytes::from_static(b"oops")),
        false,
        false,
        true,
        "test-bucket",
        "cached-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("size-mismatched buffered-body handoff should still return a response body");
    let lookup = adapter.lookup_body(&plan).await;

    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        0,
        "buffered-body handoff must not read from the fallback reader"
    );
    assert!(
        matches!(lookup, rustfs_object_data_cache::ObjectDataCacheLookup::Miss),
        "size-mismatched buffered body must not be filled into cache"
    );
}

#[tokio::test]
async fn build_get_object_body_with_cache_hook_served_records_no_second_lookup() {
    // ODC-16 (backlog#1121): a hook-served GET must record exactly one
    // lookup — the ecstore hook's. The app layer, handed the cache body as
    // buffered_body with cache_hook_served=true, must serve it directly
    // without a second lookup (which would double the hits and hit_bytes).
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillBufferedOnly,
        max_bytes: 8_388_608,
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("fill-enabled cache adapter should initialize");
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "test-bucket",
        object: "hook-served",
        version_id: None,
        etag: "etag",
        size: 5,
        data_dir_u128: None,
        mod_time_unix_nanos: 0,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let hit_body = Bytes::from_static(b"hello");
    assert_eq!(
        adapter.cache().fill_body(&plan, hit_body.clone()).await,
        rustfs_object_data_cache::ObjectDataCacheFillResult::Inserted
    );

    // Simulate the ecstore hook: it performs exactly one lookup after fresh
    // metadata resolution, hits, and hands the body forward as buffered_body.
    assert!(matches!(
        adapter.lookup_body(&plan).await,
        rustfs_object_data_cache::ObjectDataCacheLookup::Hit(_)
    ));
    let lookups_after_hook = adapter.cache().stats().lookups;
    assert_eq!(lookups_after_hook, 1, "the hook performs exactly one lookup");

    let _body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        reader,
        &info,
        5,
        "req-hook-served",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        Some(hit_body),
        /* cache_hook_served */ true,
        /* cache_hook_probed */ true,
        /* cache_fill_allowed */ true,
        "test-bucket",
        "hook-served",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("hook-served body handoff should succeed");

    assert_eq!(
        adapter.cache().stats().lookups,
        lookups_after_hook,
        "a hook-served GET must not record a second lookup in the app layer"
    );
    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        0,
        "hook-served body handoff must not read from the fallback reader"
    );
}

#[tokio::test]
async fn build_get_object_body_with_cache_hook_miss_skips_app_lookup() {
    // ODC-16: when the hook probed and missed, its miss is authoritative
    // (it ran after fresh metadata resolution), so the app layer must not
    // run a second lookup — it only fills from the buffered body.
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillBufferedOnly,
        max_bytes: 8_388_608,
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("fill-enabled cache adapter should initialize");

    let lookups_before = adapter.cache().stats().lookups;
    let _body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        reader,
        &info,
        5,
        "req-hook-missed",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        Some(Bytes::from_static(b"hello")),
        /* cache_hook_served */ false,
        /* cache_hook_probed */ true,
        /* cache_fill_allowed */ true,
        "test-bucket",
        "hook-missed",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("hook-miss buffered-body handoff should succeed");

    assert_eq!(
        adapter.cache().stats().lookups,
        lookups_before,
        "a hook-probed miss must not trigger an app-layer lookup"
    );
    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        0,
        "buffered-body handoff must not read from the fallback reader"
    );
}

#[tokio::test]
async fn build_get_object_body_with_cache_materializes_once_and_hits_later() {
    let first_reads = Arc::new(AtomicUsize::new(0));
    let first_reader = DataProbeReader {
        reads: Arc::clone(&first_reads),
        data: std::io::Cursor::new(b"hello".to_vec()),
    };
    let second_reads = Arc::new(AtomicUsize::new(0));
    let second_reader = ReadProbeReader {
        reads: Arc::clone(&second_reads),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
        max_bytes: 8_388_608,
        // Fill must not depend on the live memory reading (host vs container).
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("materialize-fill cache adapter should initialize");

    let _first_body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        first_reader,
        &info,
        5,
        "req-materialize-first",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        false,
        false,
        true,
        "test-bucket",
        "materialized-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("materialize-fill handoff should succeed");

    // ODC-15: the fill is detached from the response path, so wait for it to
    // populate the cache before the follow-up GET to keep the hit deterministic.
    wait_for_cache_hit(&adapter, "test-bucket", "materialized-object", "etag", 5).await;

    let _second_body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        second_reader,
        &info,
        5,
        "req-materialize-second",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        false,
        false,
        true,
        "test-bucket",
        "materialized-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("follow-up cache hit should succeed");

    assert_eq!(
        first_reads.load(AtomicOrdering::Relaxed),
        2,
        "materialize-fill path should read the source stream once to data and once for EOF"
    );
    assert_eq!(
        second_reads.load(AtomicOrdering::Relaxed),
        0,
        "cache hit after materialize-fill must not read from the fallback reader"
    );
}

// ODC-07: a materialize read that yields more than the declared content
// length must be a hard error, not a warn-and-serve, matching the
// direct-memory GET path. The bounded `take` reads one byte past capacity so
// the over-long stream is detected without buffering it unbounded.
#[tokio::test]
async fn build_get_object_body_with_cache_materialize_rejects_length_mismatch() {
    let reads = Arc::new(AtomicUsize::new(0));
    // Declared content length is 5, but the stream yields 6 bytes.
    let reader = DataProbeReader {
        reads: Arc::clone(&reads),
        data: std::io::Cursor::new(b"hello!".to_vec()),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
        max_bytes: 8_388_608,
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("materialize-fill cache adapter should initialize");

    let result = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        reader,
        &info,
        5,
        "req-materialize-mismatch",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        false,
        false,
        true,
        "test-bucket",
        "mismatch-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await;

    assert!(
        result.is_err(),
        "an over-long materialize read must be a hard error, not a truncated served body"
    );
}

// #1324: a materialize-fill read that ends short of the declared content
// length (clean EOF at N-1 for a declared N) must hard-fail, matching the
// over-long case above. Reverting to warn-and-serve would return Ok with a
// truncated body.
#[tokio::test]
async fn build_get_object_body_with_cache_materialize_rejects_short_read() {
    let reads = Arc::new(AtomicUsize::new(0));
    // Declared content length is 5, but the stream only yields 4 bytes.
    let reader = DataProbeReader {
        reads: Arc::clone(&reads),
        data: std::io::Cursor::new(b"hell".to_vec()),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
        max_bytes: 8_388_608,
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("materialize-fill cache adapter should initialize");

    let result = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        reader,
        &info,
        5,
        "req-materialize-short",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        false,
        false,
        true,
        "test-bucket",
        "short-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await;

    assert!(
        result.is_err(),
        "a short materialize read must be a hard error, not a truncated served body"
    );
}

// #1324: a materialize-fill read that fails after draining K bytes must
// propagate the read error and must NOT fall back to streaming the same
// (partially consumed) reader, which would ship a prefix-misaligned body.
#[tokio::test]
async fn build_get_object_body_with_cache_materialize_rejects_partial_read_error() {
    let reader = ErrAfterReader {
        data: std::io::Cursor::new(b"hello".to_vec()),
        fail_after: 3,
        emitted: 0,
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
        max_bytes: 8_388_608,
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("materialize-fill cache adapter should initialize");

    let result = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        reader,
        &info,
        5,
        "req-materialize-partial",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        false,
        false,
        true,
        "test-bucket",
        "partial-read-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await;

    assert!(
        result.is_err(),
        "a partial-read error during materialization must fail the request, not stream a prefix-misaligned body"
    );
}

// #1324: the buffered-body (direct-memory / cache-served) source must also
// enforce the exact-length contract. A buffered body shorter than the
// declared content length is a hard error before headers.
#[tokio::test]
async fn build_get_object_body_rejects_short_buffered_body() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 5,
        ..Default::default()
    };

    let result = DefaultObjectUsecase::build_get_object_body(
        reader,
        &info,
        5,
        "req-short-buffered-object",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        // Declared length 5 but only 4 buffered bytes.
        Some(Bytes::from_static(b"hell")),
        "test-bucket",
        "short-buffered-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await;

    assert!(result.is_err(), "a buffered body shorter than the declared content length must hard-fail");
    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        0,
        "the mismatch must be caught without touching the fallback reader"
    );
}

// #1324 compatibility boundary: a legacy/backfilled object whose decoded
// bytes exactly equal its declared content length must still serve cleanly.
// The strict contract keys off actual-vs-declared equality only, so it never
// flips a legitimate exact-length object into a hard failure — it only
// rejects genuine short/over-long/errored reads.
#[tokio::test]
async fn build_get_object_body_serves_exact_length_buffered_body() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 5,
        ..Default::default()
    };

    let _body = DefaultObjectUsecase::build_get_object_body(
        reader,
        &info,
        5,
        "req-exact-buffered-object",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        Some(Bytes::from_static(b"hello")),
        "test-bucket",
        "exact-buffered-object",
        GetObjectBodyLifecycle::disabled(),
        |_| panic!("an exact-length buffered body must not initialize streaming resume state"),
    )
    .await
    .expect("an exact-length buffered body must serve without error");

    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        0,
        "an exact-length buffered body must not read from the fallback reader"
    );
}

#[tokio::test]
async fn build_get_object_body_with_cache_skips_materialize_when_too_large_for_cache() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = DataProbeReader {
        reads: Arc::clone(&reads),
        data: std::io::Cursor::new(b"hello".to_vec()),
    };
    let info = ObjectInfo {
        size: 5,
        etag: Some("etag".to_string()),
        ..Default::default()
    };
    let adapter = crate::app::object_data_cache::ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
        mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
        max_bytes: 8_388_608,
        max_entry_bytes: 4,
        // Fill must not depend on the live memory reading (host vs container).
        min_free_memory_percent: 0,
        ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
    })
    .expect("materialize-fill cache adapter should initialize");

    let _body = DefaultObjectUsecase::build_get_object_body_with_cache(
        &adapter,
        reader,
        &info,
        5,
        "req-materialize-too-large",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        false,
        false,
        true,
        "test-bucket",
        "too-large-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("too-large cache candidate should use streaming fallback");

    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        1,
        "too-large materialize-fill candidate must prime the streaming fallback"
    );
}

#[tokio::test]
async fn build_get_object_body_keeps_small_plain_objects_on_streaming_path_by_default() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = ReadProbeReader {
        reads: Arc::clone(&reads),
    };
    let info = ObjectInfo {
        size: 4,
        ..Default::default()
    };

    let _body = DefaultObjectUsecase::build_get_object_body(
        reader,
        &info,
        4,
        "req-small-plain-object",
        None,
        128 * 1024,
        false,
        1,
        None,
        false,
        false,
        None,
        "test-bucket",
        "small-plain-object",
        GetObjectBodyLifecycle::disabled(),
        |_| None,
    )
    .await
    .expect("build_get_object_body should keep small plain object on streaming path");

    assert_eq!(
        reads.load(AtomicOrdering::Relaxed),
        1,
        "default GetObject response construction should prime exactly one byte"
    );
}

#[test]
fn select_stream_buffer_strategy_expands_large_sequential_gets() {
    let (buffer_size, strategy) =
        DefaultObjectUsecase::select_stream_buffer_strategy(2_i64 * 1024 * 1024 * 1024, 2 * MI_B, true, false);

    assert_eq!(strategy, GetObjectStreamStrategy::LargeSequentialReadahead);
    assert_eq!(buffer_size, 4 * MI_B);
}

#[test]
fn select_stream_buffer_strategy_keeps_ranges_and_small_gets_standard() {
    let (range_buffer_size, range_strategy) =
        DefaultObjectUsecase::select_stream_buffer_strategy(2_i64 * 1024 * 1024 * 1024, 2 * MI_B, true, true);
    assert_eq!(range_strategy, GetObjectStreamStrategy::Standard);
    assert_eq!(range_buffer_size, 2 * MI_B);

    let (small_buffer_size, small_strategy) =
        DefaultObjectUsecase::select_stream_buffer_strategy(64 * 1024 * 1024, 512 * 1024, true, false);
    assert_eq!(small_strategy, GetObjectStreamStrategy::Standard);
    assert_eq!(small_buffer_size, 512 * 1024);
}

#[test]
fn tune_reader_stream_buffer_size_raises_large_standard_streams_only() {
    assert_eq!(
        tune_reader_stream_buffer_size(128 * 1024, 10 * MI_B as i64, GetObjectStreamStrategy::Standard),
        LARGE_BODY_READER_STREAM_BUFFER_FLOOR_BYTES
    );
    assert_eq!(
        tune_reader_stream_buffer_size(512 * 1024, 10 * MI_B as i64, GetObjectStreamStrategy::Standard),
        LARGE_BODY_READER_STREAM_BUFFER_FLOOR_BYTES
    );
    assert_eq!(
        tune_reader_stream_buffer_size(2 * MI_B, 10 * MI_B as i64, GetObjectStreamStrategy::Standard),
        2 * MI_B
    );
    assert_eq!(
        tune_reader_stream_buffer_size(128 * 1024, MI_B as i64, GetObjectStreamStrategy::Standard),
        MID_BODY_READER_STREAM_BUFFER_FLOOR_BYTES
    );
    assert_eq!(
        tune_reader_stream_buffer_size(256 * 1024, 2 * MI_B as i64, GetObjectStreamStrategy::Standard),
        MID_BODY_READER_STREAM_BUFFER_FLOOR_BYTES
    );
    assert_eq!(
        tune_reader_stream_buffer_size(128 * 1024, 10 * MI_B as i64, GetObjectStreamStrategy::LargeSequentialReadahead),
        128 * 1024
    );
}

#[test]
fn resolve_reader_stream_buffer_size_keeps_selected_default() {
    let (buffer_size, source) = resolve_reader_stream_buffer_size(128 * 1024, None);

    assert_eq!(buffer_size, 128 * 1024);
    assert_eq!(source, GET_READER_STREAM_BUFFER_SOURCE_SELECTED);
}

#[test]
fn resolve_reader_stream_buffer_size_applies_positive_override() {
    let (buffer_size, source) = resolve_reader_stream_buffer_size(128 * 1024, Some(MI_B));

    assert_eq!(buffer_size, MI_B);
    assert_eq!(source, GET_READER_STREAM_BUFFER_SOURCE_ENV_OVERRIDE);
}

#[test]
fn resolve_reader_stream_buffer_size_ignores_zero_override() {
    let (buffer_size, source) = resolve_reader_stream_buffer_size(128 * 1024, Some(0));

    assert_eq!(buffer_size, 128 * 1024);
    assert_eq!(source, GET_READER_STREAM_BUFFER_SOURCE_SELECTED);
}

#[tokio::test]
async fn get_object_reader_stream_tracks_remaining_length() {
    let mut stream = GetObjectReaderStream::new(
        std::io::Cursor::new(b"hello".to_vec()),
        2,
        5,
        GetObjectStreamStrategy::Standard.as_str(),
        GET_READER_STREAM_BUFFER_SOURCE_SELECTED,
    );

    assert_eq!(rustfs_gateway_stream::PayloadStream::len_hint(&stream), Some(5));

    let first = stream
        .next()
        .await
        .expect("reader stream should emit first chunk")
        .expect("first chunk should read");

    assert_eq!(first.as_ref(), b"he");
    assert_eq!(rustfs_gateway_stream::PayloadStream::len_hint(&stream), Some(3));
}

#[tokio::test]
async fn get_object_reader_stream_truncates_to_expected_length() {
    let stream = GetObjectReaderStream::new(
        std::io::Cursor::new(b"hello!".to_vec()),
        64,
        5,
        GetObjectStreamStrategy::Standard.as_str(),
        GET_READER_STREAM_BUFFER_SOURCE_SELECTED,
    );

    let chunks = stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("reader stream should read");
    let body = chunks.into_iter().fold(Vec::new(), |mut acc, chunk| {
        acc.extend_from_slice(&chunk);
        acc
    });

    assert_eq!(body, b"hello");
}

#[tokio::test]
async fn get_object_reader_stream_bounds_read_buffer_to_remaining() {
    struct RecordingReader {
        data: &'static [u8],
        pos: usize,
        observed_remaining: Arc<Mutex<Vec<usize>>>,
    }

    impl AsyncRead for RecordingReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            let requested = buf.remaining();
            self.observed_remaining
                .lock()
                .expect("observed buffer sizes should not poison")
                .push(requested);
            let available = self.data.len().saturating_sub(self.pos);
            let to_copy = requested.min(available);
            if to_copy > 0 {
                let end = self.pos + to_copy;
                buf.put_slice(&self.data[self.pos..end]);
                self.pos = end;
            }
            Poll::Ready(Ok(()))
        }
    }

    let observed_remaining = Arc::new(Mutex::new(Vec::new()));
    let stream = GetObjectReaderStream::new(
        RecordingReader {
            data: b"hello",
            pos: 0,
            observed_remaining: Arc::clone(&observed_remaining),
        },
        64,
        5,
        GetObjectStreamStrategy::Standard.as_str(),
        GET_READER_STREAM_BUFFER_SOURCE_SELECTED,
    );

    let chunks = stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("reader stream should read exact payload");
    assert_eq!(chunks, vec![Bytes::from_static(b"hello")]);
    assert_eq!(
        *observed_remaining.lock().expect("observed buffer sizes should not poison"),
        vec![5],
        "stream should not ask the reader for more bytes than the response has left"
    );
}

#[tokio::test]
async fn get_object_reader_stream_bounds_multi_chunk_final_read() {
    let stream = GetObjectReaderStream::new(
        std::io::Cursor::new(vec![b'a'; 66]),
        64,
        65,
        GetObjectStreamStrategy::Standard.as_str(),
        GET_READER_STREAM_BUFFER_SOURCE_SELECTED,
    );

    let chunks = stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("reader stream should ignore bytes past declared length");
    let chunk_lengths = chunks.iter().map(Bytes::len).collect::<Vec<_>>();
    let body = chunks.into_iter().fold(Vec::new(), |mut acc, chunk| {
        acc.extend_from_slice(&chunk);
        acc
    });

    assert_eq!(chunk_lengths, vec![64, 1]);
    assert_eq!(body, vec![b'a'; 65]);
}

#[test]
fn pooled_get_stream_read_buf_never_returns_split_tails_and_recycles_full_windows() {
    use std::sync::LazyLock;

    static TEST_POOL: LazyLock<rustfs_rio::buffer_pool::ShardedBufferPool<bytes::BytesMut>> =
        LazyLock::new(|| rustfs_rio::buffer_pool::ShardedBufferPool::new(4096, 1024 * 1024, 2, 2 * 1024 * 1024));

    let mut read_buf = PooledGetStreamReadBuf::with_pool(&TEST_POOL);
    read_buf.ensure_capacity(16_384);
    let orig_ptr = read_buf.inner.as_ptr();
    let orig_cap = read_buf.capacity();
    read_buf.inner.extend_from_slice(&[0xABu8; 16_384]);

    // Full-window read detaches the unsplit buffer and returns it once `chunk` drops.
    let chunk = read_buf.take_chunk(16_384, 32_768);
    assert_eq!(TEST_POOL.retained_bytes(), 0);
    drop(chunk);
    assert_eq!(TEST_POOL.retained_bytes(), orig_cap);

    // Partial read splits the slab (`offset > 0`): dropping `read_buf` and `partial`
    // must NOT park the split tail in `TEST_POOL`.
    read_buf.ensure_capacity(16_384);
    assert_eq!(read_buf.inner.as_ptr(), orig_ptr);
    read_buf.inner.extend_from_slice(&[0xCDu8; 4096]);
    let partial = read_buf.take_chunk(16_384, 32_768);
    assert_eq!(partial.len(), 4096);
    drop(partial);
    drop(read_buf);
    assert_eq!(TEST_POOL.retained_bytes(), 0, "split tail must never be checked back into the pool");

    // Terminal `clear_and_release` on an unsplit buffer returns it to the pool.
    let mut eof_buf = PooledGetStreamReadBuf::with_pool(&TEST_POOL);
    eof_buf.ensure_capacity(8192);
    let eof_cap = eof_buf.capacity();
    eof_buf.clear_and_release();
    assert_eq!(TEST_POOL.retained_bytes(), eof_cap);
}

// Serial with the capture test below: both drive the same short-EOF log
// callsite, and `tracing` caches callsite interest process-wide. Running
// this one concurrently on a thread with no subscriber re-caches that
// callsite as "never interested" and blinds the capture.
#[tokio::test]
#[serial_test::serial]
async fn get_object_reader_stream_errors_on_short_eof() {
    let stream = GetObjectReaderStream::new(
        std::io::Cursor::new(b"he".to_vec()),
        64,
        5,
        GetObjectStreamStrategy::Standard.as_str(),
        GET_READER_STREAM_BUFFER_SOURCE_SELECTED,
    );

    let err = stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect_err("short reader should fail the streaming body");

    assert_eq!(
        err.downcast_ref::<std::io::Error>().map(std::io::Error::kind),
        Some(std::io::ErrorKind::UnexpectedEof)
    );
}

/// Collects the structured fields of every event emitted while installed,
/// so a test can assert what an operator would actually read in the log
/// rather than only that an error value was returned.
type CapturedFieldMap = std::collections::HashMap<String, String>;

type CapturedEventLog = Arc<Mutex<Vec<CapturedFieldMap>>>;

struct CapturedEvents(CapturedEventLog);

struct CapturedFields(CapturedFieldMap);

impl tracing::field::Visit for CapturedFields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_string(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CapturedEvents {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        let mut fields = CapturedFields(CapturedFieldMap::new());
        event.record(&mut fields);
        self.0.lock().expect("captured events should not poison").push(fields.0);
    }
}

fn capture_events() -> (CapturedEventLog, tracing::subscriber::DefaultGuard) {
    use tracing_subscriber::{Registry, prelude::*};

    let captured = Arc::new(Mutex::new(Vec::new()));
    let subscriber = Registry::default().with(CapturedEvents(Arc::clone(&captured)));
    let guard = tracing::subscriber::set_default(subscriber);
    // `tracing` caches per-callsite interest process-wide, so a subscriber
    // installed by a test running in parallel can leave the log sites below
    // cached as "never interested" and this capture would silently see
    // nothing. Force the callsites to re-ask the subscriber we just
    // installed.
    tracing::callsite::rebuild_interest_cache();
    (captured, guard)
}

fn find_stream_body_event(captured: &CapturedEventLog, state: &str) -> CapturedFieldMap {
    let events = captured.lock().expect("captured events should not poison");
    events
        .iter()
        .find(|fields| fields.get("state").is_some_and(|value| value == state))
        .unwrap_or_else(|| {
            panic!(
                "a `{state}` streaming body failure must be logged, not only counted in a metric. \
                 Captured {} event(s): {:?}",
                events.len(),
                events
            )
        })
        .clone()
}

/// rustfs#4784: a GET body that ends short of its committed Content-Length
/// is the fault that breaks every downstream copier (replication, site
/// replication, `rclone sync`), yet this layer only fed a metric counter —
/// its log line was compiled out unless the `tracing-chunk-debug` feature
/// was on, so operators saw nothing on the source side.
#[tokio::test]
#[serial_test::serial]
async fn get_object_reader_stream_short_eof_names_the_object() {
    let (captured, _guard) = capture_events();

    let stream = GetObjectReaderStream::new(
        std::io::Cursor::new(b"he".to_vec()),
        64,
        5,
        GetObjectStreamStrategy::Standard.as_str(),
        GET_READER_STREAM_BUFFER_SOURCE_SELECTED,
    )
    .with_diagnostics("restic-paperless", "index/41b5a4c2344edb90", "req-reader-stream-short-eof");

    stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect_err("short reader should fail the streaming body");

    let event = find_stream_body_event(&captured, "reader_stream_short_eof");
    assert_eq!(event.get("bucket").map(String::as_str), Some("restic-paperless"));
    assert_eq!(event.get("object").map(String::as_str), Some("index/41b5a4c2344edb90"));
    assert_eq!(event.get("request_id").map(String::as_str), Some("req-reader-stream-short-eof"));
    assert_eq!(event.get("expected").map(String::as_str), Some("5"));
    assert_eq!(event.get("emitted").map(String::as_str), Some("2"));
    assert_eq!(event.get("remaining").map(String::as_str), Some("3"));
}

/// The inner reader already logged mid-stream failures, but only under a
/// request_id — which cannot be resolved back to an object once the request
/// is gone. Without the identity the report in #4784 was unactionable.
#[tokio::test]
#[serial_test::serial]
async fn get_object_streaming_reader_short_eof_names_the_object() {
    use tokio::io::AsyncReadExt;

    let (captured, _guard) = capture_events();

    let mut reader = GetObjectStreamingReader::new(
        std::io::Cursor::new(b"short".to_vec()),
        "restic-paperless",
        "index/41b5a4c2344edb90",
        "req-streaming-short-eof",
        None,
        10,
        Duration::ZERO,
        GetObjectBodyLifecycle::tracked(GetObjectGuard::new()),
        None,
    );

    let mut out = Vec::new();
    reader
        .read_to_end(&mut out)
        .await
        .expect_err("short body under a larger Content-Length must fail the stream");

    let event = find_stream_body_event(&captured, "short_eof");
    assert_eq!(event.get("bucket").map(String::as_str), Some("restic-paperless"));
    assert_eq!(event.get("object").map(String::as_str), Some("index/41b5a4c2344edb90"));
    assert_eq!(event.get("request_id").map(String::as_str), Some("req-streaming-short-eof"));
}

#[test]
fn get_object_stream_failure_labels_are_low_cardinality() {
    assert_eq!(get_object_stream_failure_reason("short_eof"), GET_STREAMING_BODY_FAILURE_REASON_SHORT_EOF);
    assert_eq!(
        get_object_stream_failure_reason("timeout"),
        GET_STREAMING_BODY_FAILURE_REASON_READER_ERROR
    );
    assert_eq!(
        get_object_stream_size_bucket(4 * 1024 * 1024),
        rustfs_io_metrics::GET_OBJECT_SIZE_BUCKET_GT_1_MIB
    );
}

#[tokio::test]
async fn disk_read_permit_reader_does_not_retain_ready_read_waker() {
    struct ReadyReadWaker(AtomicUsize);

    impl std::task::Wake for ReadyReadWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, AtomicOrdering::Relaxed);
        }
    }

    let waker_owner = Arc::new(ReadyReadWaker(AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&waker_owner));
    let mut context = Context::from_waker(&waker);
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = Arc::clone(&semaphore).try_acquire_owned().expect("disk permit");
    let mut reader = DiskReadPermitReader::new(std::io::Cursor::new(b"data"), permit.into());
    let mut byte = [0_u8; 1];
    let mut read_buf = ReadBuf::new(&mut byte);

    assert!(matches!(
        Pin::new(&mut reader).poll_read(&mut context, &mut read_buf),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(read_buf.filled(), b"d");
    assert_eq!(Arc::strong_count(&waker_owner), 2, "a synchronous read has nobody to wake");
    assert_eq!(semaphore.available_permits(), 0, "more data remains");

    reader.lease_control().abandon();
    assert_eq!(waker_owner.0.load(AtomicOrdering::Relaxed), 0, "no read was pending");
    assert_eq!(semaphore.available_permits(), 1, "abandonment returns the permit");
}

#[tokio::test]
async fn disk_read_permit_reader_releases_permit_at_eof() {
    use tokio::io::AsyncReadExt;

    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = semaphore.clone().acquire_owned().await.expect("acquire permit");
    assert_eq!(semaphore.available_permits(), 0);

    let mut reader = DiskReadPermitReader::new(std::io::Cursor::new(b"hello".to_vec()), permit.into());
    let mut body = Vec::new();
    reader.read_to_end(&mut body).await.expect("read body");
    assert_eq!(body, b"hello");

    // The reader is still alive (client hasn't dropped the body), but EOF
    // was observed, so the permit must already be back in the semaphore.
    assert_eq!(semaphore.available_permits(), 1);
    drop(reader);
    assert_eq!(semaphore.available_permits(), 1);
}

#[tokio::test]
async fn build_get_object_output_context_returns_standard_headers() {
    let stored_expires = time::macros::datetime!(2030-01-01 0:00 UTC);
    for (content_language, user_language, expires) in [
        (Some("zh-CN"), None, Some(stored_expires)),
        (None, None, None),
        (Some(""), None, None),
        (Some("zh-CN"), Some("fr-FR"), None),
        (None, Some("fr-FR"), None),
    ] {
        let mut metadata = HashMap::new();
        metadata.insert("cache-control".to_string(), "public, max-age=259200".to_string());
        metadata.insert("content-disposition".to_string(), "attachment; filename=\"demo.png\"".to_string());
        if let Some(language) = content_language {
            metadata.insert("content-language".to_string(), language.to_string());
        }
        if let Some(language) = user_language {
            metadata.insert("x-amz-meta-content-language".to_string(), language.to_string());
        }

        let info = ObjectInfo {
            bucket: "test-bucket".to_string(),
            name: "path/raw".to_string(),
            user_defined: Arc::new(metadata),
            expires,
            ..Default::default()
        };

        let envelope = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::GET,
                uri: http::Uri::from_static("/"),
                headers: HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            http::Extensions::new(),
        );
        let usecase = DefaultObjectUsecase::without_context();
        let queue_status = concurrency::IoQueueStatus::default();

        let context = usecase
            .build_get_object_output_context(
                &envelope,
                #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
                None,
                get_concurrency_manager(),
                "test-bucket",
                "path/raw",
                false,
                info,
                wrap_reader(tokio::io::empty()),
                Some(Bytes::new()),
                false,
                false,
                true,
                None,
                None,
                None,
                0,
                None,
                "req-output-content-disposition",
                None,
                None,
                None,
                None,
                false,
                Duration::ZERO,
                0.0,
                &queue_status,
                1,
                None,
                GetObjectBodyLifecycle::disabled(),
                |_| panic!("a buffered output must not initialize streaming resume state"),
            )
            .await
            .expect("get object output context");

        let output = context.output.dto;
        assert_eq!(output.cache_control.as_deref(), Some("public, max-age=259200"));
        assert_eq!(output.content_disposition.as_deref(), Some("attachment; filename=\"demo.png\""));
        assert_eq!(output.content_language.as_deref(), content_language);
        assert_eq!(
            output.expires.as_ref().map(|value| value.as_str()),
            expires.map(|_| "Tue, 01 Jan 2030 00:00:00 GMT")
        );
        assert_eq!(output.metadata.get("content-language").map(String::as_str), user_language,);
        assert!(!output.metadata.contains_key("cache-control"));
        assert!(!output.metadata.contains_key("content-disposition"));
    }
}

#[tokio::test]
async fn execute_get_object_rejects_zero_part_number() {
    let mut input = get_object_input("test-bucket", "test-key", None);
    input.part_number = Some(0);

    let usecase = DefaultObjectUsecase::without_context();

    let err = Box::pin(get_object_gateway(
        &usecase,
        get_envelope(HeaderMap::new(), http::Extensions::new()),
        input,
    ))
    .await
    .unwrap_err();
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
    assert_eq!(err.message(), Some("GET: partNumber must be between 1 and 10000"));
    assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));
}

#[test]
fn parse_get_object_part_number_rejects_above_s3_max() {
    let err = parse_part_number_i32_to_usize(Some(10001), "GET").expect_err("partNumber above S3 max must fail");

    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
    assert_eq!(err.message(), Some("GET: partNumber must be between 1 and 10000"));
}

#[test]
fn validate_get_object_part_number_rejects_missing_part() {
    let info = ObjectInfo {
        parts: Arc::new(vec![rustfs_filemeta::ObjectPartInfo {
            number: 1,
            ..Default::default()
        }]),
        ..Default::default()
    };

    let err =
        DefaultObjectUsecase::validate_get_object_part_number(Some(2), &info).expect_err("missing requested part must fail");

    assert_eq!(err.code(), &S3ErrorCode::InvalidPart);
    assert_eq!(
        err.message(),
        Some(
            "One or more of the specified parts could not be found. The part might not have been uploaded, or the specified entity tag might not have matched the part's entity tag."
        )
    );
    assert!(DefaultObjectUsecase::validate_get_object_part_number(Some(1), &info).is_ok());
}

#[test]
fn get_object_reports_parts_count_for_multipart_objects() {
    fn info_with_parts(count: usize, etag: &str) -> ObjectInfo {
        ObjectInfo {
            parts: Arc::new(
                (1..=count)
                    .map(|number| rustfs_filemeta::ObjectPartInfo {
                        number,
                        ..Default::default()
                    })
                    .collect(),
            ),
            etag: Some(etag.to_string()),
            ..Default::default()
        }
    }

    // A multipart object, asked for by part: the count is what lets the
    // client know three more parts follow.
    let multipart = info_with_parts(4, "d41d8cd98f00b204e9800998ecf8427e-4");
    assert!(multipart.is_multipart());
    assert_eq!(DefaultObjectUsecase::get_object_parts_count(Some(1), &multipart), Some(4));

    // Not asked for by part: s3 omits the header entirely.
    assert_eq!(DefaultObjectUsecase::get_object_parts_count(None, &multipart), None);

    // A plain PutObject is stored as one part and carries a bare 32-char
    // etag, so it is not multipart and is owed no count.
    let single = info_with_parts(1, "d41d8cd98f00b204e9800998ecf8427e");
    assert!(!single.is_multipart());
    assert_eq!(DefaultObjectUsecase::get_object_parts_count(Some(1), &single), None);

    // A multipart upload that happened to have one part still carries the
    // `-1` etag suffix, so it is multipart and reports a count of 1.
    let single_part_multipart = info_with_parts(1, "d41d8cd98f00b204e9800998ecf8427e-1");
    assert!(single_part_multipart.is_multipart());
    assert_eq!(DefaultObjectUsecase::get_object_parts_count(Some(1), &single_part_multipart), Some(1));
}

#[tokio::test]
async fn execute_get_object_rejects_range_with_part_number() {
    let mut input = get_object_input("test-bucket", "test-key", None);
    input.part_number = Some(1);
    input.range = Some(rustfs_gateway_types::RangeSpec::new("bytes=0-1"));

    let usecase = DefaultObjectUsecase::without_context();

    let err = Box::pin(get_object_gateway(
        &usecase,
        get_envelope(HeaderMap::new(), http::Extensions::new()),
        input,
    ))
    .await
    .unwrap_err();
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
    assert_eq!(err.message(), Some("range and part_number invalid"));
    assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));
}

#[test]
#[serial_test::serial]
fn get_object_denies_unauthorized_sse_kms_before_dek_unwrap() {
    crate::app::gating_test_env::run_large_stack_test(
        "get-object-kms-authorization",
        verify_get_object_kms_authorization_before_dek_unwrap,
    );
}

async fn verify_get_object_kms_authorization_before_dek_unwrap() {
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
    use crate::app::storage_api::test::sse::{
        RecordingKmsKeyAuthorizer, SseDekProvider, SseError, TestAuthorizationHooks, reset_sse_dek_provider,
        set_sse_dek_provider_for_test,
    };
    use rustfs_kms::DataKey;
    use rustfs_kms::types::ObjectEncryptionContext;
    use rustfs_policy::policy::action::KmsAction;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ProviderResetGuard;
    impl Drop for ProviderResetGuard {
        fn drop(&mut self) {
            reset_sse_dek_provider();
        }
    }

    #[derive(Clone, Copy)]
    enum DecryptOutcome {
        Ok,
        KeyNotFound,
        ServiceUnavailable,
    }

    struct CountingKmsProvider {
        decrypt_calls: Arc<AtomicUsize>,
        outcome: Arc<std::sync::Mutex<DecryptOutcome>>,
        plaintext_dek: [u8; 32],
    }

    #[async_trait::async_trait]
    impl SseDekProvider for CountingKmsProvider {
        async fn generate_sse_dek(
            &self,
            context: &ObjectEncryptionContext,
            kms_key_id: &str,
        ) -> Result<(DataKey, Vec<u8>), SseError> {
            let nonce = [0x22u8; 12];
            let wrapped = serde_json::to_vec(&serde_json::json!({
                "key_id": "dek-test-get",
                "master_key_id": kms_key_id,
                "key_spec": "AES_256",
                "encrypted_key": self.plaintext_dek.to_vec(),
                "nonce": nonce.to_vec(),
                "encryption_context": context.encryption_context,
                "created_at": "2026-01-01T00:00:00Z[UTC]",
                "master_key_version": 1,
            }))
            .expect("serialize envelope");
            Ok((
                DataKey {
                    plaintext_key: self.plaintext_dek,
                    nonce,
                },
                wrapped,
            ))
        }

        async fn decrypt_sse_dek(
            &self,
            _encrypted_dek: &[u8],
            kms_key_id: &str,
            _context: &ObjectEncryptionContext,
        ) -> Result<[u8; 32], SseError> {
            self.decrypt_calls.fetch_add(1, Ordering::SeqCst);
            let outcome = *self.outcome.lock().expect("outcome lock");
            match outcome {
                DecryptOutcome::Ok => Ok(self.plaintext_dek),
                DecryptOutcome::KeyNotFound => Err(SseError::internal(rustfs_kms::KmsError::key_not_found(kms_key_id))),
                DecryptOutcome::ServiceUnavailable => Err(SseError::internal(rustfs_kms::KmsUnavailableError)),
            }
        }
    }

    let _reset = ProviderResetGuard;
    let decrypt_calls = Arc::new(AtomicUsize::new(0));
    let outcome = Arc::new(std::sync::Mutex::new(DecryptOutcome::Ok));
    let plaintext_dek = [0x6B; 32];
    set_sse_dek_provider_for_test(Arc::new(CountingKmsProvider {
        decrypt_calls: Arc::clone(&decrypt_calls),
        outcome: Arc::clone(&outcome),
        plaintext_dek,
    }));

    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    if current_app_context().is_none() {
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
    }
    let ambient = current_app_context().expect("GetObject KMS test requires an AppContext");
    let bucket = format!("get-kms-preauth-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create KMS get test bucket");

    let kms_key = "kms-secret.bin";
    let payload = b"confidential-kms-plaintext";
    let write_principal = SseKmsPrincipal::new("writer".to_string(), None, false, HashMap::new(), HashMap::new())
        .with_test_hooks(Some(TestAuthorizationHooks {
            enforced: true,
            authorizer: RecordingKmsKeyAuthorizer::new(true),
        }));
    let kms_material = sse_encryption(EncryptionRequest {
        bucket: &bucket,
        key: kms_key,
        server_side_encryption: Some("aws:kms".to_string()),
        ssekms_key_id: Some("finance-key".to_string()),
        ssekms_context: None,
        sse_customer_algorithm: None,
        sse_customer_key: None,
        sse_customer_key_md5: None,
        content_size: payload.len() as i64,
        principal: Some(&write_principal),
    })
    .await
    .expect("encrypt SSE-KMS test object")
    .expect("SSE-KMS material");
    let mut kms_meta = encryption_material_to_metadata(&kms_material).expect("kms metadata");
    let kms_reader = WritePlan::new()
        .with_encryption(kms_material.write_encryption(None))
        .apply(
            HashReader::from_stream(
                std::io::Cursor::new(payload.to_vec()),
                payload.len() as i64,
                payload.len() as i64,
                None,
                None,
                false,
            )
            .expect("hash reader"),
            payload.len() as i64,
        )
        .expect("apply SSE-KMS write plan");
    store
        .put_object(
            &bucket,
            kms_key,
            &mut PutObjReader::new(kms_reader),
            &ObjectOptions {
                user_defined: kms_meta.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("store SSE-KMS object");

    let corrupt_key = "kms-corrupt.bin";
    kms_meta.insert(
        rustfs_utils::http::object_encryption_keys::INTERNAL_ENCRYPTION_KEY_HEADER.to_string(),
        "not-a-valid-envelope".to_string(),
    );
    store
        .put_object(
            &bucket,
            corrupt_key,
            &mut PutObjReader::from_vec(b"ciphertext-stub".to_vec()),
            &ObjectOptions {
                user_defined: kms_meta,
                ..Default::default()
            },
        )
        .await
        .expect("store corrupt SSE-KMS object");

    // Also seed an SSE-S3 object to confirm SSE-S3 stays exempt from per-key kms:Decrypt.
    let s3_key = "sse-s3.bin";
    let s3_payload = b"sse-s3-plaintext";
    let s3_material = sse_encryption(EncryptionRequest {
        bucket: &bucket,
        key: s3_key,
        server_side_encryption: Some("AES256".to_string()),
        ssekms_key_id: None,
        ssekms_context: None,
        sse_customer_algorithm: None,
        sse_customer_key: None,
        sse_customer_key_md5: None,
        content_size: s3_payload.len() as i64,
        principal: None,
    })
    .await
    .expect("encrypt SSE-S3 test object")
    .expect("SSE-S3 material");
    let s3_meta = encryption_material_to_metadata(&s3_material).expect("sse-s3 metadata");
    let s3_reader = WritePlan::new()
        .with_encryption(s3_material.write_encryption(None))
        .apply(
            HashReader::from_stream(
                std::io::Cursor::new(s3_payload.to_vec()),
                s3_payload.len() as i64,
                s3_payload.len() as i64,
                None,
                None,
                false,
            )
            .expect("hash reader"),
            s3_payload.len() as i64,
        )
        .expect("apply SSE-S3 write plan");
    store
        .put_object(
            &bucket,
            s3_key,
            &mut PutObjReader::new(s3_reader),
            &ObjectOptions {
                user_defined: s3_meta,
                ..Default::default()
            },
        )
        .await
        .expect("store SSE-S3 object");

    let envelope_for = |headers: HeaderMap, allowed: bool| -> (RequestEnvelope, Arc<RecordingKmsKeyAuthorizer>) {
        let authorizer = RecordingKmsKeyAuthorizer::new(allowed);
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo::default());
        extensions.insert(TestAuthorizationHooks {
            enforced: true,
            authorizer: Arc::clone(&authorizer) as _,
        });
        (get_envelope(headers, extensions), authorizer)
    };

    let cache_disabled_context = temp_env::with_vars([(rustfs_config::ENV_OBJECT_DATA_CACHE_ENABLE, Some("false"))], || {
        Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()))
    });
    assert!(cache_disabled_context.object_data_cache().is_disabled());
    let cache_enabled_context = temp_env::with_vars(
        [
            (rustfs_config::ENV_OBJECT_DATA_CACHE_ENABLE, Some("true")),
            (rustfs_config::ENV_OBJECT_DATA_CACHE_MODE, Some("fill_materialize_enabled")),
            (rustfs_config::ENV_OBJECT_DATA_CACHE_MAX_BYTES, Some("8388608")),
            (rustfs_config::ENV_OBJECT_DATA_CACHE_MAX_ENTRY_BYTES, Some("2097152")),
            (rustfs_config::ENV_OBJECT_DATA_CACHE_MIN_FREE_MEMORY_PERCENT, Some("0")),
        ],
        || Arc::new(AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms())),
    );
    assert!(cache_enabled_context.object_data_cache().materialize_fill_enabled());

    for (cache_label, context) in [
        ("cache-disabled", cache_disabled_context),
        ("cache-enabled", cache_enabled_context),
    ] {
        let usecase = DefaultObjectUsecase::with_context(Some(context));

        // 1. Unauthorized caller denied BEFORE DEK unwrap across healthy, range, conditional, deleted-key, unavailable-KMS, and corrupt-envelope states.
        for (case_label, key, range, headers, mode) in [
            ("full-healthy", kms_key, None, HeaderMap::new(), DecryptOutcome::Ok),
            ("range-healthy", kms_key, Some("bytes=0-11"), HeaderMap::new(), DecryptOutcome::Ok),
            (
                "conditional-if-none-match",
                kms_key,
                None,
                {
                    let mut h = HeaderMap::new();
                    h.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("*"));
                    h
                },
                DecryptOutcome::Ok,
            ),
            ("key-deleted", kms_key, None, HeaderMap::new(), DecryptOutcome::KeyNotFound),
            ("kms-unavailable", kms_key, None, HeaderMap::new(), DecryptOutcome::ServiceUnavailable),
            ("corrupt-envelope", corrupt_key, None, HeaderMap::new(), DecryptOutcome::Ok),
        ] {
            *outcome.lock().expect("outcome lock") = mode;
            decrypt_calls.store(0, Ordering::SeqCst);
            let mut input = get_object_input(&bucket, key, None);
            if let Some(range) = range {
                input.range = Some(rustfs_gateway_types::RangeSpec::new(range));
            }
            let (envelope, authorizer) = envelope_for(headers, false);
            let err = Box::pin(get_object_gateway(&usecase, envelope, input))
                .await
                .expect_err("unauthorized GetObject must be denied before DEK unwrap");
            assert_eq!(
                err.code(),
                &S3ErrorCode::AccessDenied,
                "{cache_label}/{case_label}: unexpected error {err:?}"
            );
            assert_eq!(
                decrypt_calls.load(Ordering::SeqCst),
                0,
                "{cache_label}/{case_label}: unauthorized GetObject must never invoke KMS decrypt"
            );
            assert_eq!(
                authorizer.calls(),
                vec![(KmsAction::DecryptAction, "finance-key".to_string())],
                "{cache_label}/{case_label}: must authorize kms:Decrypt on finance-key"
            );
        }

        // 2. Authorized caller decrypts full object and range reads cleanly.
        *outcome.lock().expect("outcome lock") = DecryptOutcome::Ok;
        decrypt_calls.store(0, Ordering::SeqCst);
        let (envelope, _) = envelope_for(HeaderMap::new(), true);
        let output = Box::pin(get_object_gateway(&usecase, envelope, get_object_input(&bucket, kms_key, None)))
            .await
            .expect("authorized GetObject should succeed");
        let body = crate::app::test_seams::read_get_body(output.output.body.expect("GET body")).await;
        assert_eq!(body.as_ref(), payload, "{cache_label}: full plaintext mismatch");
        assert_eq!(decrypt_calls.load(Ordering::SeqCst), 1, "{cache_label}: expected 1 KMS decrypt");

        decrypt_calls.store(0, Ordering::SeqCst);
        let mut range_input = get_object_input(&bucket, kms_key, None);
        range_input.range = Some(rustfs_gateway_types::RangeSpec::new("bytes=0-11"));
        let (envelope, _) = envelope_for(HeaderMap::new(), true);
        let range_output = Box::pin(get_object_gateway(&usecase, envelope, range_input))
            .await
            .expect("authorized range GetObject should succeed");
        let range_body = crate::app::test_seams::read_get_body(range_output.output.body.expect("range GET body")).await;
        assert_eq!(range_body.as_ref(), &payload[..12], "{cache_label}: range plaintext mismatch");

        // 3. Authorized caller on deleted KMS key observes KMS.NotFoundException (proving KMS was reached).
        *outcome.lock().expect("outcome lock") = DecryptOutcome::KeyNotFound;
        decrypt_calls.store(0, Ordering::SeqCst);
        let (envelope, _) = envelope_for(HeaderMap::new(), true);
        let err = Box::pin(get_object_gateway(&usecase, envelope, get_object_input(&bucket, kms_key, None)))
            .await
            .expect_err("authorized GetObject against deleted key must fail in KMS");
        assert_eq!(
            err.code(),
            &S3ErrorCode::Custom("KMS.NotFoundException".into()),
            "{cache_label}: unexpected error {err:?}"
        );
        assert_eq!(
            decrypt_calls.load(Ordering::SeqCst),
            1,
            "{cache_label}: authorized deleted-key call hits KMS"
        );

        // 4. SSE-S3 remains readable even when KMS per-key authorizer denies kms:Decrypt.
        *outcome.lock().expect("outcome lock") = DecryptOutcome::Ok;
        let (envelope, authorizer) = envelope_for(HeaderMap::new(), false);
        let s3_output = Box::pin(get_object_gateway(&usecase, envelope, get_object_input(&bucket, s3_key, None)))
            .await
            .expect("SSE-S3 GetObject must not be gated by kms:Decrypt");
        let s3_body = crate::app::test_seams::read_get_body(s3_output.output.body.expect("SSE-S3 GET body")).await;
        assert_eq!(s3_body.as_ref(), s3_payload, "{cache_label}: SSE-S3 plaintext mismatch");
        assert!(authorizer.calls().is_empty(), "{cache_label}: SSE-S3 must not invoke KMS authorizer");
    }

    // 5. Mid-stream resume denies an unauthorized principal before DEK unwrap.
    *outcome.lock().expect("outcome lock") = DecryptOutcome::Ok;
    decrypt_calls.store(0, Ordering::SeqCst);
    let stored_info = store
        .get_object_info(&bucket, kms_key, &ObjectOptions::default())
        .await
        .expect("get stored object info");
    let denied_resume_principal = SseKmsPrincipal::new("revoked".to_string(), None, false, HashMap::new(), HashMap::new())
        .with_test_hooks(Some(TestAuthorizationHooks {
            enforced: true,
            authorizer: RecordingKmsKeyAuthorizer::new(false),
        }));
    let resume_ctx = GetObjectResumeContext::new(
        Arc::clone(&store),
        &bucket,
        kms_key,
        ObjectOptions::default(),
        &HeaderMap::new(),
        &stored_info,
        0,
        -1,
    )
    .with_principal(Some(denied_resume_principal));
    let resume_result = resume_ctx.reopen(0).await;
    assert!(
        matches!(resume_result, Err(GetObjectResumeFailure::Fatal)),
        "unauthorized resume reopen must fail fatally before DEK unwrap"
    );
    assert_eq!(
        decrypt_calls.load(Ordering::SeqCst),
        0,
        "unauthorized resume reopen must never invoke KMS decrypt"
    );

    store
        .delete_bucket(
            &bucket,
            &DeleteBucketOptions {
                force: true,
                ..Default::default()
            },
        )
        .await
        .expect("clean up KMS get test bucket");
}

#[tokio::test]
async fn cold_fill_producer_kms_denial_bypasses_without_leaking_to_or_blocking_follower() {
    use crate::app::storage_api::test::sse::{RecordingKmsKeyAuthorizer, TestAuthorizationHooks, sse_kms_object_metadata};
    use rustfs_policy::policy::action::KmsAction;

    let adapter = Arc::new(
        ObjectDataCacheAdapter::new(rustfs_object_data_cache::ObjectDataCacheConfig {
            mode: rustfs_object_data_cache::ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 1024 * 1024,
            max_memory_percent: 0,
            max_entry_bytes: 1024,
            min_free_memory_percent: 0,
            fill_concurrency_max: 1,
            ..rustfs_object_data_cache::ObjectDataCacheConfig::default()
        })
        .expect("cold-fill cache config must be valid"),
    );
    let plan = adapter.plan_get(rustfs_object_data_cache::ObjectDataCacheGetRequest {
        bucket: "kms-bypass-bucket",
        object: "kms-bypass-object",
        version_id: None,
        etag: "kms-bypass-etag",
        size: 16,
        data_dir_u128: Some(1),
        mod_time_unix_nanos: 1,
        body_variant: rustfs_object_data_cache::ObjectDataCacheBodyVariant::FullObjectPlainV1,
    });
    let cache_key = plan.key().cloned().expect("cache key");
    let coordinator = adapter.cold_fill_coordinator();
    let metadata = sse_kms_object_metadata();

    let denied_authorizer = RecordingKmsKeyAuthorizer::new(false);
    let denied_principal = SseKmsPrincipal::new("denied-user".to_string(), None, false, HashMap::new(), HashMap::new())
        .with_test_hooks(Some(TestAuthorizationHooks {
            enforced: true,
            authorizer: Arc::clone(&denied_authorizer) as _,
        }));
    let allowed_authorizer = RecordingKmsKeyAuthorizer::new(true);
    let allowed_principal = SseKmsPrincipal::new("allowed-user".to_string(), None, false, HashMap::new(), HashMap::new())
        .with_test_hooks(Some(TestAuthorizationHooks {
            enforced: true,
            authorizer: Arc::clone(&allowed_authorizer) as _,
        }));

    let producer_started = Arc::new(tokio::sync::Notify::new());
    let follower_joined = Arc::new(tokio::sync::Notify::new());
    let producer_attempts = Arc::new(AtomicUsize::new(0));
    let reader_opens = Arc::new(AtomicUsize::new(0));

    let denied_task = {
        let coordinator = Arc::clone(&coordinator);
        let cache_key = cache_key.clone();
        let metadata = metadata.clone();
        let denied_principal = denied_principal.clone();
        let producer_started = Arc::clone(&producer_started);
        let follower_joined = Arc::clone(&follower_joined);
        let producer_attempts = Arc::clone(&producer_attempts);
        let reader_opens = Arc::clone(&reader_opens);
        tokio::spawn(async move {
            coordinate_cold_fill(&coordinator, cache_key, None, None, move |producer| {
                let metadata = metadata.clone();
                let denied_principal = denied_principal.clone();
                let producer_started = Arc::clone(&producer_started);
                let follower_joined = Arc::clone(&follower_joined);
                let producer_attempts = Arc::clone(&producer_attempts);
                let reader_opens = Arc::clone(&reader_opens);
                async move {
                    producer_attempts.fetch_add(1, AtomicOrdering::SeqCst);
                    producer_started.notify_one();
                    follower_joined.notified().await;
                    let Some(_producer) =
                        authorize_cold_fill_producer_or_bypass(producer, Some(&denied_principal), &metadata).await
                    else {
                        return;
                    };
                    reader_opens.fetch_add(1, AtomicOrdering::SeqCst);
                }
            })
            .await
        })
    };

    producer_started.notified().await;

    let allowed_task = {
        let coordinator = Arc::clone(&coordinator);
        let cache_key = cache_key.clone();
        let reader_opens = Arc::clone(&reader_opens);
        tokio::spawn(async move {
            coordinate_cold_fill(&coordinator, cache_key, None, None, move |producer| {
                let reader_opens = Arc::clone(&reader_opens);
                async move {
                    // A follower must never be promoted into a shared fill whose
                    // result could be handed back to the denied producer.
                    reader_opens.fetch_add(1, AtomicOrdering::SeqCst);
                    producer.finish_shared(Ok(Bytes::from_static(b"leaked-plaintext")));
                }
            })
            .await
        })
    };

    // Wait until the follower has joined the active session as a waiter.
    tokio::time::timeout(Duration::from_secs(5), async {
        while coordinator.global_waiter_count_for_test() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("follower must join the active cold-fill session");
    follower_joined.notify_one();

    let (denied_outcome, allowed_outcome) = tokio::join!(denied_task, allowed_task);
    assert!(
        matches!(denied_outcome.expect("denied task join"), ColdFillCoordinateOutcome::Bypass),
        "denied producer must bypass rather than wait for a successor's plaintext"
    );
    assert!(
        matches!(allowed_outcome.expect("allowed task join"), ColdFillCoordinateOutcome::Bypass),
        "authorized follower must bypass rather than inherit producer denial"
    );
    assert_eq!(producer_attempts.load(AtomicOrdering::SeqCst), 1, "denied producer must not be retried");
    assert_eq!(
        reader_opens.load(AtomicOrdering::SeqCst),
        0,
        "bypass must neither unwrap DEK for denied producer nor promote follower inside shared session"
    );
    assert_eq!(
        denied_authorizer.calls(),
        vec![(KmsAction::DecryptAction, "finance-key".to_string())],
        "denied producer must record exactly one KMS denial check in the session"
    );
    assert_eq!(coordinator.active_session_count_for_test(), 0);
    assert_eq!(coordinator.global_waiter_count_for_test(), 0);

    // After bypass, each caller authorizes independently before opening its own reader.
    let denied_err = authorize_sse_kms_object_read(Some(&denied_principal), &metadata)
        .await
        .expect_err("denied caller still fails with AccessDenied on bypass path");
    assert_eq!(denied_err.code, S3ErrorCode::AccessDenied);
    authorize_sse_kms_object_read(Some(&allowed_principal), &metadata)
        .await
        .expect("authorized follower succeeds independently on bypass path");
    assert_eq!(allowed_authorizer.calls(), vec![(KmsAction::DecryptAction, "finance-key".to_string())]);
}

#[test]
fn build_get_object_checksums_preserves_part_number_checksums_with_synthesized_range() {
    let info = ObjectInfo {
        parts: Arc::new(vec![
            rustfs_filemeta::ObjectPartInfo {
                number: 1,
                size: 5 * 1024 * 1024,
                checksums: Some(HashMap::from([("CRC32".to_string(), "cGFydDE=".to_string())])),
                ..Default::default()
            },
            rustfs_filemeta::ObjectPartInfo {
                number: 2,
                size: 4096,
                checksums: Some(HashMap::from([("CRC32".to_string(), "cGFydDI=".to_string())])),
                ..Default::default()
            },
        ]),
        ..Default::default()
    };

    let mut headers = HeaderMap::new();
    headers.insert(AMZ_CHECKSUM_MODE, HeaderValue::from_static("ENABLED"));

    let synthesized_part_range = HTTPRangeSpec {
        is_suffix_length: false,
        start: 5 * 1024 * 1024,
        end: 5 * 1024 * 1024 + 4095,
    };

    // GET ?partNumber=2 with a synthesized Content-Range spec MUST still return part 2's checksum.
    let part2 = DefaultObjectUsecase::build_get_object_checksums(&info, &headers, Some(2), Some(&synthesized_part_range))
        .expect("partNumber=2 checksum lookup must succeed");
    assert_eq!(part2.crc32.as_deref(), Some("cGFydDI="));

    // A regular byte-range GET (part_number = None, rs = Some(..)) must still omit checksums.
    let ranged = DefaultObjectUsecase::build_get_object_checksums(&info, &headers, None, Some(&synthesized_part_range))
        .expect("byte-range checksum lookup must succeed");
    assert!(ranged.crc32.is_none());
}

#[tokio::test]
async fn get_object_chunk_sink_streams_exact_bytes_and_surfaces_short_or_overlong_errors() {
    use futures::StreamExt as _;

    // 1. Exact multi-chunk stream delivers byte-identical payload and clean EOF.
    let (sink, rx) = crate::app::storage_api::object_usecase::new_get_object_chunk_sink(64 * 1024);
    let (mut writer, _emitter) = sink.take().expect("take chunk sink writer").into_parts();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt as _;
        writer.write_all(b"hello ").await.expect("write chunk 1");
        writer.write_all(b"zero-copy ").await.expect("write chunk 2");
        writer.write_all(b"world").await.expect("write chunk 3");
        writer.shutdown().await.expect("shutdown chunk writer");
    });

    let mut streaming_reader = GetObjectStreamingReader::new(
        tokio::io::empty(),
        "test-bucket",
        "exact.bin",
        "req-exact",
        None,
        21,
        Duration::from_secs(5),
        GetObjectBodyLifecycle::disabled(),
        None,
    )
    .with_chunk_receiver(rx, None);
    let first = std::future::poll_fn(|cx| streaming_reader.poll_read_chunk(cx, 21))
        .await
        .expect("preflight chunk")
        .expect("non-empty preflight chunk");
    let mut stream = GetObjectChunkReaderStream {
        reader: Some(streaming_reader),
        primed_chunk: Some(first),
        held_last: None,
        strategy: "standard",
        buffer_source: "default",
        remaining: 21,
        emitted: 0,
        expected: 21,
        diagnostics: GetObjectReaderStreamDiagnostics::default(),
    };
    let mut collected = Vec::new();
    while let Some(item) = stream.next().await {
        collected.extend_from_slice(&item.expect("chunk item should succeed"));
    }
    assert_eq!(collected, b"hello zero-copy world");

    // 2. Short producer close before expected length surfaces IncompleteBody error.
    let (short_sink, short_rx) = crate::app::storage_api::object_usecase::new_get_object_chunk_sink(64 * 1024);
    let (mut short_writer, _) = short_sink.take().expect("take short sink").into_parts();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt as _;
        short_writer.write_all(b"short").await.expect("write partial chunk");
    });
    let mut short_reader = GetObjectStreamingReader::new(
        tokio::io::empty(),
        "test-bucket",
        "short.bin",
        "req-short",
        None,
        10,
        Duration::from_secs(5),
        GetObjectBodyLifecycle::disabled(),
        None,
    )
    .with_chunk_receiver(short_rx, None);
    let first_short = std::future::poll_fn(|cx| short_reader.poll_read_chunk(cx, 10))
        .await
        .expect("short preflight")
        .expect("short prefix");
    let mut short_stream = GetObjectChunkReaderStream {
        reader: Some(short_reader),
        primed_chunk: Some(first_short),
        held_last: None,
        strategy: "standard",
        buffer_source: "default",
        remaining: 10,
        emitted: 0,
        expected: 10,
        diagnostics: GetObjectReaderStreamDiagnostics::default(),
    };
    let head = short_stream.next().await.expect("first item").expect("prefix ok");
    assert_eq!(head.as_ref(), b"short");
    let err = short_stream
        .next()
        .await
        .expect("short EOF must yield an error item")
        .expect_err("short EOF must fail");
    let short_io = err
        .downcast_ref::<std::io::Error>()
        .expect("short EOF must surface std::io::Error");
    assert_eq!(short_io.kind(), std::io::ErrorKind::UnexpectedEof);
    let incomplete = short_io
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<rustfs_rio::IncompleteBody>())
        .expect("short EOF must carry IncompleteBody");
    assert_eq!(incomplete.remaining, 5);

    // 3. Over-long producer emitting past committed length fails closed at terminal check.
    let (over_sink, over_rx) = crate::app::storage_api::object_usecase::new_get_object_chunk_sink(64 * 1024);
    let (mut over_writer, _) = over_sink.take().expect("take overlong sink").into_parts();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt as _;
        over_writer.write_all(b"abcdef").await.expect("write overlong bytes");
    });
    let mut over_reader = GetObjectStreamingReader::new(
        tokio::io::empty(),
        "test-bucket",
        "overlong.bin",
        "req-overlong",
        None,
        4,
        Duration::from_secs(5),
        GetObjectBodyLifecycle::disabled(),
        None,
    )
    .with_chunk_receiver(over_rx, None);
    let first_over = std::future::poll_fn(|cx| over_reader.poll_read_chunk(cx, 4))
        .await
        .expect("bounded preflight")
        .expect("4-byte prefix");
    assert_eq!(first_over.as_ref(), b"abcd");
    let mut over_stream = GetObjectChunkReaderStream {
        reader: Some(over_reader),
        primed_chunk: Some(first_over),
        held_last: None,
        strategy: "standard",
        buffer_source: "default",
        remaining: 4,
        emitted: 0,
        expected: 4,
        diagnostics: GetObjectReaderStreamDiagnostics::default(),
    };
    let head_over = over_stream.next().await.expect("bounded chunk").expect("3 visible bytes");
    assert_eq!(head_over.as_ref(), b"abc");
    let trailing_err = over_stream
        .next()
        .await
        .expect("over-long stream must yield terminal error")
        .expect_err("trailing bytes must fail");
    assert!(trailing_err.to_string().contains("past committed length"));

    // 4. Dropping a stream before its primed chunk is consumed rewinds emitted accounting.
    let (drop_sink, drop_rx) = crate::app::storage_api::object_usecase::new_get_object_chunk_sink(64 * 1024);
    let (mut drop_writer, _) = drop_sink.take().expect("take drop sink").into_parts();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt as _;
        drop_writer.write_all(b"fullbody").await.expect("write full body");
        drop_writer.shutdown().await.expect("shutdown drop writer");
    });
    let mut drop_reader = GetObjectStreamingReader::new(
        tokio::io::empty(),
        "test-bucket",
        "dropped.bin",
        "req-dropped",
        None,
        8,
        Duration::from_secs(5),
        GetObjectBodyLifecycle::disabled(),
        None,
    )
    .with_chunk_receiver(drop_rx, None);
    let primed = std::future::poll_fn(|cx| drop_reader.poll_read_chunk(cx, 8))
        .await
        .expect("preflight primed")
        .expect("8-byte primed chunk");
    assert_eq!(drop_reader.emitted, 8);
    let mut unpolled_stream = GetObjectChunkReaderStream {
        reader: Some(drop_reader),
        primed_chunk: Some(primed),
        held_last: None,
        strategy: "standard",
        buffer_source: "default",
        remaining: 8,
        emitted: 0,
        expected: 8,
        diagnostics: GetObjectReaderStreamDiagnostics::default(),
    };
    unpolled_stream.unwind_unconsumed_primed();
    assert_eq!(
        unpolled_stream.reader.as_ref().expect("reader present").emitted,
        0,
        "unconsumed primed chunk must be subtracted from reader.emitted before drop"
    );
    drop(unpolled_stream);

    // 5. Dropping HttpChunkBridgedReader aborts the chunk pipe even if the shared bridge Arc stays alive.
    let (abort_sink, abort_rx) = crate::app::storage_api::object_usecase::new_get_object_chunk_sink(64 * 1024);
    let abort_handle = abort_rx.abort_handle();
    let shared_bridge = Arc::new(parking_lot::Mutex::new(HttpChunkBridgeState {
        rx: Some(abort_rx),
        buffered_chunk: None,
        async_read_started: false,
        lease_control: None,
    }));
    let bridged_reader = HttpChunkBridgedReader {
        bridge: Arc::clone(&shared_bridge),
        _abort_handle: abort_handle,
        tail: Box::new(tokio::io::empty()),
    };
    let (mut blocked_writer, _) = abort_sink.take().expect("take abort sink").into_parts();
    let write_task = tokio::spawn(async move {
        use tokio::io::AsyncWriteExt as _;
        blocked_writer
            .write_all(&[0x5au8; 64 * 1024])
            .await
            .expect("initial write fills 64 KiB pipe");
        blocked_writer.write_all(&[0x5au8; 64]).await
    });
    tokio::task::yield_now().await;
    assert!(!write_task.is_finished(), "second write must park while pipe is full");
    drop(bridged_reader);
    let write_err = tokio::time::timeout(Duration::from_secs(2), write_task)
        .await
        .expect("producer must wake when bridged reader drops")
        .expect("producer task must not panic")
        .expect_err("aborted chunk pipe must fail producer write");
    assert_eq!(write_err.kind(), std::io::ErrorKind::BrokenPipe);
    assert!(
        write_err.get_ref().is_some_and(|inner| inner.source().is_some()),
        "chunk pipe close must wrap BrokenPipe in downstream-closed marker"
    );
    drop(shared_bridge);
}

#[tokio::test]
async fn get_object_chunk_sink_holds_final_byte_until_terminal_status_reaches_http_body() {
    use http_body::Body as _;

    let (sink, rx) = crate::app::storage_api::object_usecase::new_get_object_chunk_sink(64 * 1024);
    let (mut writer, _) = sink.take().expect("take terminal-error sink").into_parts();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt as _;
        writer.write_all(b"abcd").await.expect("write complete chunk");
    });

    let inner = ErrAfterReader {
        data: cursor_reader(b""),
        fail_after: 0,
        emitted: 0,
    };
    let mut reader = GetObjectStreamingReader::new(
        inner,
        "test-bucket",
        "terminal-error.bin",
        "req-terminal-error",
        None,
        4,
        Duration::from_secs(5),
        GetObjectBodyLifecycle::disabled(),
        None,
    )
    .with_chunk_receiver(rx, None);
    let primed = std::future::poll_fn(|cx| reader.poll_read_chunk(cx, 4))
        .await
        .expect("preflight complete chunk")
        .expect("4-byte primed chunk");
    let stream = GetObjectChunkReaderStream {
        reader: Some(reader),
        primed_chunk: Some(primed),
        held_last: None,
        strategy: "standard",
        buffer_source: "default",
        remaining: 4,
        emitted: 0,
        expected: 4,
        diagnostics: GetObjectReaderStreamDiagnostics::default(),
    };
    let stream = rustfs_gateway_stream::ByteStream::new(Box::pin(stream)).expect("known-length chunk stream");
    let mut body = stream.into_body();
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);

    let first = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
        .await
        .expect("first body frame")
        .expect("three visible bytes");
    assert_eq!(first.into_data().expect("data frame"), Bytes::from_static(b"abc"));
    assert_eq!(body.size_hint().exact(), Some(1));
    assert!(!body.is_end_stream(), "the transport must still poll terminal status");

    let error = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
        .await
        .expect("terminal read error must reach the HTTP body")
        .expect_err("producer error must fail before final byte");
    assert!(error.to_string().contains("injected mid-stream read error"));
    assert!(body.is_end_stream());
    assert!(matches!(Pin::new(&mut body).poll_frame(&mut cx), Poll::Ready(None)));
}

#[tokio::test(start_paused = true)]
async fn get_object_chunk_sink_watchdog_closes_queue_before_draining_producer() {
    use tokio::io::AsyncWriteExt as _;

    let capacity = 64 * 1024;
    let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = Arc::clone(&semaphore).acquire_owned().await.expect("initial admission");
    let (sink, rx) = crate::app::storage_api::object_usecase::new_get_object_chunk_sink(capacity);
    let (mut writer, _) = sink.take().expect("take chunk writer").into_parts();
    let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
    let tail: DynReader = wrap_reader(tokio_util::io::StreamReader::new(Box::pin(futures::stream::once(async {
        finished_rx.await.expect("producer sends terminal status");
        Ok::<_, std::io::Error>(Bytes::new())
    }))));

    PENDING_GET_CHUNK_BRIDGE
        .scope(std::cell::RefCell::new(None), async {
            let reader = finalize_http_chunk_sink_reader(
                GetObjectReader {
                    stream: tail,
                    object_info: ObjectInfo::default(),
                    buffered_body: None,
                    body_source: Default::default(),
                },
                Some((sink, rx)),
            );
            let reader = DiskReadPermitReader::with_idle_timeout_and_chunk_abort(
                wrap_reader(reader.stream),
                permit.into(),
                GET_DISK_READ_IDLE_TIMEOUT,
                pending_get_chunk_abort_handle(),
            );
            attach_lease_to_pending_get_chunk_bridge(reader.lease_control());
            let (chunks, lease) = take_unconsumed_get_chunk_bridge().expect("detach chunk receiver from the tail");
            let mut body = GetObjectStreamingReader::new(
                reader,
                "bucket",
                "parked-producer",
                "watchdog",
                None,
                2 * capacity,
                Duration::ZERO,
                GetObjectBodyLifecycle::disabled(),
                None,
            )
            .with_chunk_receiver(chunks, lease);
            let mut waiting = std::future::poll_fn(|cx| body.poll_read_chunk(cx, capacity));
            assert!(futures::poll!(&mut waiting).is_pending(), "the empty queue registers a chunk wait");
            assert!(pending_get_chunk_abort_handle().is_none(), "the receiver was detached");

            let (parked_tx, parked_rx) = tokio::sync::oneshot::channel();
            let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
            let (complete_tx, complete_rx) = tokio::sync::oneshot::channel();
            let producer = tokio::spawn(async move {
                writer.write_all(&vec![0; capacity]).await.expect("fill the chunk queue");
                {
                    let mut write = std::pin::pin!(writer.write(b"x"));
                    assert!(futures::poll!(&mut write).is_pending(), "producer must wait for queue space");
                    parked_tx.send(()).expect("signal producer backpressure");
                    assert_eq!(write.await.expect_err("watchdog closes the queue").kind(), std::io::ErrorKind::BrokenPipe);
                }
                closed_tx.send(()).expect("signal queue closure");
                complete_rx.await.expect("allow outstanding work to finish");
                drop(writer);
                finished_tx.send(()).expect("the drain still owns the producer tail");
            });
            parked_rx.await.expect("producer is parked on the full queue");

            tokio::time::advance(GET_DISK_READ_IDLE_TIMEOUT).await;
            tokio::time::timeout(Duration::from_secs(1), closed_rx)
                .await
                .expect("the watchdog must close the queue without repolling the body")
                .expect("the producer observes the close");
            assert_eq!(semaphore.available_permits(), 0, "the terminal drain still holds admission");
            complete_tx.send(()).expect("let the producer send its terminal status");
            let _replacement = tokio::time::timeout(Duration::from_secs(1), Arc::clone(&semaphore).acquire_owned())
                .await
                .expect("the watchdog drain releases admission without a body poll")
                .expect("semaphore remains open");
            producer.await.expect("producer task completes");
        })
        .await;
}

#[tokio::test(start_paused = true)]
async fn get_object_chunk_sink_checks_resumed_reader_terminal_status() {
    use http_body::Body as _;
    use tokio::io::AsyncWriteExt as _;

    for (payload, late_error, expected_error) in [
        (b"cd".as_slice(), true, Some("replacement checksum failed")),
        (b"cd!".as_slice(), false, Some("past committed length")),
        (b"cd".as_slice(), false, None),
    ] {
        let (sink, rx) = crate::app::storage_api::object_usecase::new_get_object_chunk_sink(64 * 1024);
        sink.take()
            .expect("take chunk sink")
            .write_all(b"ab")
            .await
            .expect("write initial prefix");

        let reopen_count = Arc::new(AtomicUsize::new(0));
        let resume = counting_resume_control(Arc::clone(&reopen_count), move |offset| {
            assert_eq!(offset, 2, "the replacement must resume after the initial prefix");
            let error = late_error.then(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "replacement checksum failed"));
            Ok(FailAtEndReader::new(payload, error))
        });
        let mut reader = GetObjectStreamingReader::new(
            FailAtEndReader::new(b"", Some(relocation_read_error())),
            "bucket",
            "resumed-object",
            "terminal-after-resume",
            None,
            4,
            Duration::from_secs(5),
            GetObjectBodyLifecycle::disabled(),
            Some(resume),
        )
        .with_chunk_receiver(rx, None);
        let primed_chunk = std::future::poll_fn(|cx| reader.poll_read_chunk(cx, 4))
            .await
            .expect("prime original stream");
        let stream = GetObjectChunkReaderStream {
            reader: Some(reader),
            primed_chunk,
            held_last: None,
            strategy: "standard",
            buffer_source: "default",
            remaining: 4,
            emitted: 0,
            expected: 4,
            diagnostics: GetObjectReaderStreamDiagnostics::default(),
        };
        let mut body = rustfs_gateway_stream::ByteStream::new(Box::pin(stream))
            .expect("known-length response")
            .into_body();
        for expected in [b"ab".as_slice(), b"c".as_slice()] {
            let data = body
                .frame()
                .await
                .expect("body frame")
                .expect("data before terminal check")
                .into_data()
                .expect("data frame");
            assert_eq!(data.as_ref(), expected);
        }
        assert_eq!(body.size_hint().exact(), Some(1));
        assert_eq!(reopen_count.load(Ordering::Relaxed), 1);

        let terminal = body.frame().await.expect("terminal result or last byte");
        if let Some(expected) = expected_error {
            let error = terminal.expect_err("never send the final byte after a replacement failure");
            assert!(error.to_string().contains(expected), "unexpected terminal error: {error}");
        } else {
            assert_eq!(terminal.expect("clean terminal status").into_data().expect("final byte"), &b"d"[..]);
        }
        assert!(body.frame().await.is_none());
    }
}
