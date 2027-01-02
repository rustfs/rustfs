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

#[test]
fn collected_put_body_joins_frames_only_when_they_match_the_size() {
    let collector: super::PutBodyCacheCollector =
        Arc::new(Mutex::new(vec![Bytes::from_static(b"he"), Bytes::from_static(b"llo")]));
    assert_eq!(super::collected_put_body(&collector, 5).as_deref(), Some(&b"hello"[..]));
    let collector: super::PutBodyCacheCollector = Arc::new(Mutex::new(vec![Bytes::from_static(b"hello")]));
    assert!(super::collected_put_body(&collector, 4).is_none(), "a size mismatch must not fill");
    let collector: super::PutBodyCacheCollector = Arc::new(Mutex::new(vec![Bytes::from_static(b"hello")]));
    assert_eq!(super::collected_put_body(&collector, 5).as_deref(), Some(&b"hello"[..]));
    assert!(collector.lock().unwrap().is_empty(), "frames are released after the join");
}

use super::*;
use crate::app::test_seams::{
    get_envelope, get_object_gateway, get_object_input, head_envelope, head_object_input, read_get_body,
};
use futures::StreamExt;
use http::{HeaderMap, HeaderName, HeaderValue, Method};
use rustfs_gateway_types::SseCustomerKey;
use rustfs_s3_types::S3ErrorCode as OwnedS3ErrorCode;

fn write_envelope(method: Method, uri: http::Uri, headers: HeaderMap, mut extensions: http::Extensions) -> RequestEnvelope {
    if method == Method::POST {
        extensions.insert(PostObjectRequestMarker);
    }
    RequestEnvelope::from_parts(
        crate::app::RequestHead {
            method,
            uri,
            headers,
            credentials: None,
            region: None,
            service: None,
        },
        extensions,
    )
}

fn method_only_put_envelope() -> RequestEnvelope {
    write_envelope(Method::PUT, http::Uri::from_static("/"), HeaderMap::new(), http::Extensions::new())
}

fn put_bytes(bucket: String, key: &str, bytes: Bytes) -> PutObjectWriteInput {
    PutObjectWriteInput {
        bucket,
        key: key.to_owned(),
        content_length: Some(i64::try_from(bytes.len()).expect("test payload length must fit i64")),
        body: Some(NativeBody::from_bytes(bytes)),
        ..Default::default()
    }
}

async fn put_method_only(usecase: &DefaultObjectUsecase, input: PutObjectWriteInput) -> S3Result<PutObjectWriteOutput> {
    Box::pin(usecase.execute_put_object(method_only_put_envelope(), input)).await
}

async fn put_extract_method_only(usecase: &DefaultObjectUsecase, input: PutObjectWriteInput) -> S3Result<PutObjectWriteOutput> {
    Box::pin(usecase.execute_put_object_extract_owned(method_only_put_envelope(), input)).await
}

#[tokio::test]
#[serial_test::serial]
async fn s3_put_uses_tail_drained_completion_before_acknowledgement() {
    use crate::app::storage_api::object_usecase::WriteCompletion;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_store_test_context().await;
    let bucket = format!("put-tail-completion-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create PUT completion bucket");
    let payload = Bytes::from_static(b"readable after PUT acknowledgement");
    let input = put_bytes(bucket.clone(), "object", payload.clone());
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let (response, observed) = PUT_STORAGE_TEST_COMPLETION
        .scope(std::cell::Cell::new(None), async {
            let response = Box::pin(put_method_only(&usecase, input)).await;
            (response, PUT_STORAGE_TEST_COMPLETION.with(std::cell::Cell::get))
        })
        .await;
    response.expect("PUT completion response");
    assert_eq!(observed, Some(WriteCompletion::TailDrained));
    let object = store
        .get_object_info(&bucket, "object", &ObjectOptions::default())
        .await
        .expect("acknowledged PUT metadata remains readable");
    assert_eq!(object.size, i64::try_from(payload.len()).expect("small payload length"));
}

#[test]
#[serial_test::serial]
/// The PutObject use cases count nothing: the gateway's dispatch counts each request once before
/// the use case runs (`GatewayBackend::serve`), so a count here would count it twice.
fn owned_put_entry_points_never_count_the_operation() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

    fn put_count(snapshotter: &Snapshotter, total: &mut u64) -> u64 {
        // DebuggingRecorder drains counters on each snapshot.
        *total += snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter_map(|(key, _, _, value)| {
                if key.key().name() == "rustfs_s3_operations_total"
                    && key
                        .key()
                        .labels()
                        .any(|label| label.key() == "op" && label.value() == S3Operation::PutObject.as_str())
                {
                    match value {
                        DebugValue::Counter(count) => Some(count),
                        _ => None,
                    }
                } else {
                    None
                }
            })
            .sum::<u64>();
        *total
    }

    fn official_count() -> u64 {
        rustfs_io_metrics::s3_op_metrics_snapshot()
            .into_iter()
            .find(|row| row.op == S3Operation::PutObject.as_str())
            .map_or(0, |row| row.total)
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let (store, context) = runtime.block_on(Box::pin(real_store_test_context()));
    let bucket = format!("put-count-{}", Uuid::new_v4());
    runtime
        .block_on(Box::pin(store.make_bucket(&bucket, &MakeBucketOptions::default())))
        .expect("count test bucket");
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let input = |invalid_class: bool| PutObjectWriteInput {
        storage_class: invalid_class.then(|| "INVALID".to_owned()),
        ..put_bytes(bucket.clone(), "counted", Bytes::from_static(b"count"))
    };
    let baseline = official_count();
    let mut observed = 0;
    metrics::with_local_recorder(&recorder, || {
        drop(put_method_only(&usecase, input(false)));
        assert_eq!(put_count(&snapshotter, &mut observed), 0, "constructing a future does not count a PUT");
        assert_eq!(official_count() - baseline, 0, "official operation total");
        let error = runtime
            .block_on(Box::pin(put_method_only(&usecase, input(true))))
            .expect_err("invalid class");
        assert_eq!(error.code(), &S3ErrorCode::InvalidStorageClass);
        assert_eq!(put_count(&snapshotter, &mut observed), 0, "the use case does not count a refused PUT");
        assert_eq!(official_count() - baseline, 0, "official operation total");
        runtime
            .block_on(Box::pin(put_method_only(&usecase, input(false))))
            .expect("successful PUT");
        assert_eq!(put_count(&snapshotter, &mut observed), 0, "the use case does not count an accepted PUT");
        assert_eq!(official_count() - baseline, 0, "official operation total");
        let input = PutObjectWriteInput {
            bucket: bucket.clone(),
            key: "archive.tar".to_owned(),
            ..Default::default()
        };
        let error = runtime
            .block_on(Box::pin(put_extract_method_only(&usecase, input)))
            .expect_err("missing archive body");
        assert_eq!(error.code(), &S3ErrorCode::IncompleteBody);
        assert_eq!(
            put_count(&snapshotter, &mut observed),
            0,
            "the archive use case does not count a refused PUT"
        );
        assert_eq!(official_count() - baseline, 0, "official operation total");
    });
}

#[test]
#[serial_test::serial]
fn put_commit_lock_failure_keeps_request_operation_in_spawned_owner() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use rustfs_io_metrics::s3_http_metrics::S3HttpRequestGuard;
    use rustfs_lock::LockError;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let (store, context) = runtime.block_on(Box::pin(real_store_test_context()));
    let bucket = format!("put-lock-context-{}", Uuid::new_v4());
    runtime
        .block_on(Box::pin(store.make_bucket(&bucket, &MakeBucketOptions::default())))
        .expect("test bucket");
    let input = put_bytes(bucket, "test-object", Bytes::from_static(b"payload"));
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let mut request = S3HttpRequestGuard::new("PUT");
    let error = metrics::with_local_recorder(&recorder, || {
        let mut future = Box::pin(PUT_STORAGE_TEST_FAILURE.scope(
            (
                PutStorageTestStage::Commit,
                StorageError::Lock(LockError::timeout("private-bucket/private-key", Duration::from_secs(5))),
            ),
            // The gateway's dispatch names the operation before the use case runs.
            Box::pin(async {
                rustfs_io_metrics::record_s3_op(S3Operation::PutObject);
                put_method_only(&usecase, input).await
            }),
        ));
        runtime.block_on(std::future::poll_fn(|cx| {
            request.in_scope(|| std::future::Future::poll(future.as_mut(), cx))
        }))
    })
    .expect_err("lock failure must reject the PUT");
    assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
    assert_eq!(error.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
    assert!(matches!(
        error.source().and_then(|source| source.downcast_ref::<StorageError>()),
        Some(StorageError::Lock(_))
    ));
    let headers = error.headers().expect("lock refusal carries retry advice");
    assert_eq!(
        headers.get("x-rustfs-error-cause"),
        Some(&HeaderValue::from_static("namespace_lock_timeout"))
    );
    assert_eq!(headers.get(http::header::RETRY_AFTER), Some(&HeaderValue::from_static("1")));
    assert_eq!(
        headers.get(http::header::CONTENT_TYPE),
        Some(&HeaderValue::from_static("application/xml"))
    );

    let rows = snapshotter.snapshot().into_vec();
    let (key, _, _, value) = rows
        .iter()
        .find(|(key, _, _, _)| key.key().name() == "rustfs_s3_lock_failures_total")
        .expect("spawned commit lock failure must be counted");
    assert!(matches!(value, DebugValue::Counter(1)));
    let labels = key
        .key()
        .labels()
        .map(|label| (label.key(), label.value()))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(labels["op"], S3Operation::PutObject.as_str());
    assert_eq!(labels["resource_class"], "object_namespace");
    assert_eq!(labels["mode"], "unknown");
    assert_eq!(labels["reason"], "timeout");
    assert!(!labels.values().any(|value| value.contains("private")));
}

#[tokio::test]
#[serial_test::serial]
async fn put_read_quorum_failures_are_normalized_at_each_stage() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_store_test_context().await;
    let bucket = format!("put-quorum-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("read-quorum PUT bucket must be created");
    let usecase = DefaultObjectUsecase::with_context(Some(context));

    for (index, stage) in [
        PutStorageTestStage::DefaultSse,
        PutStorageTestStage::Prelookup,
        PutStorageTestStage::Commit,
    ]
    .into_iter()
    .enumerate()
    {
        for method in [Method::PUT, Method::POST] {
            let key = format!("refused-{index}-{method}");
            let input = put_bytes(bucket.clone(), &key, Bytes::from_static(b"quorum probe"));
            let probe = crate::app::storage_api::object_usecase::helper::MutationCompletionProbe::install(&bucket);
            let envelope = write_envelope(
                method.clone(),
                format!("/{bucket}/{key}").parse().expect("PUT URI"),
                HeaderMap::new(),
                http::Extensions::new(),
            );
            let err = PUT_STORAGE_TEST_FAILURE
                .scope(
                    (stage, StorageError::InsufficientReadQuorum("bucket".into(), "object".into())),
                    Box::pin(usecase.execute_put_object(envelope, input)),
                )
                .await
                .expect_err("read quorum failure must refuse the upload");
            if stage == PutStorageTestStage::Commit {
                probe.wait_for(1, 0).await;
                let audits = probe.audits.lock().expect("audits");
                assert_eq!(audits.len(), 1);
                assert_eq!(audits[0].api.status.as_deref(), Some("failure"));
                assert_eq!(audits[0].api.status_code, Some(503));
                assert!(probe.events.lock().expect("events").is_empty());
            }
            assert_eq!(err.code(), &OwnedS3ErrorCode::ServiceUnavailable, "stage {index}, method {method}");
            assert_eq!(err.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
            assert_eq!(err.message(), Some("The service is unavailable. Please retry."));
            assert!(matches!(
                err.source().and_then(|source| source.downcast_ref::<StorageError>()),
                Some(StorageError::InsufficientReadQuorum(_, _))
            ));
            let response = err.to_http_response().expect("PUT error must serialize");
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            let xml = http_body_util::BodyExt::collect(response.into_body())
                .await
                .expect("PUT error XML must be readable")
                .to_bytes();
            let xml = std::str::from_utf8(&xml).expect("PUT error XML must be UTF-8");
            assert!(xml.contains("<Code>ServiceUnavailable</Code>"), "{xml}");
            assert!(!xml.contains("SlowDownRead"), "{xml}");
            let lookup = store.get_object_info(&bucket, &key, &ObjectOptions::default()).await;
            assert!(
                lookup.as_ref().is_err_and(is_err_object_not_found),
                "failed PUT must leave no object: {lookup:?}"
            );
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn put_capacity_failure_returns_unavailable_without_publishing_object() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_store_test_context().await;
    let bucket = format!("put-capacity-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("capacity PUT bucket must be created");
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    for (index, failure) in [StorageError::DiskFull, StorageError::StorageFull].into_iter().enumerate() {
        let key = format!("refused-{index}");
        let input = put_bytes(bucket.clone(), &key, Bytes::from_static(b"capacity probe"));
        let error = PUT_STORAGE_TEST_FAILURE
            .scope((PutStorageTestStage::Commit, failure), put_method_only(&usecase, input))
            .await
            .expect_err("capacity refusal must fail PUT");
        assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
        assert!(matches!(
            error.source().and_then(|source| source.downcast_ref::<StorageError>()),
            Some(StorageError::DiskFull | StorageError::StorageFull)
        ));
        let response = error.to_http_response().expect("PUT error must serialize");
        assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert!(!response.headers().contains_key(http::header::RETRY_AFTER));
        let body = http_body_util::BodyExt::collect(response.into_body())
            .await
            .expect("PUT error XML must be readable")
            .to_bytes();
        let xml = std::str::from_utf8(&body).expect("PUT error XML must be UTF-8");
        assert!(xml.contains("<Code>ServiceUnavailable</Code>"));
        let lookup = store.get_object_info(&bucket, &key, &ObjectOptions::default()).await;
        assert!(
            lookup.as_ref().is_err_and(is_err_object_not_found),
            "failed PUT must publish no object: {lookup:?}"
        );
    }
}

#[test]
fn failed_put_completion_keeps_write_safe_quorum_code() {
    let error = || rustfs_s3_types::S3Error::from(ApiError::from(StorageError::ErasureReadQuorum));
    let err = fail_put_object(PutObjectCompletion::S3(OperationHelper::Disabled), error());
    assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
    assert_eq!(err.message(), Some("The service is unavailable. Please retry."));
    // Internal completions share the write-safe default; SlowDownRead is GET-only.
    let internal = fail_put_object(PutObjectCompletion::Internal(None), error());
    assert_eq!(internal.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
}
use rustfs_gateway_types::persistence::{
    PersistedBucketEncryptionConfiguration as ServerSideEncryptionConfiguration,
    PersistedBucketEncryptionRule as ServerSideEncryptionRule, PersistedEncryptionByDefault as ServerSideEncryptionByDefault,
};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, ReadBuf};

#[tokio::test]
async fn cancelled_eager_put_commit_owner_reaps_stalled_storage_task() {
    let health = Arc::new(ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
    let task_health = Arc::clone(&health);
    let cancellation = tokio_util::sync::CancellationToken::new();
    let task_cancellation = cancellation.clone();
    let task = spawn_traced_join(async move {
        let _progress = task_health.track_write_storage().expect("write tracking must be enabled");
        task_cancellation.cancelled().await;
    });
    let owner = EagerPutCommitOwner::new(task, cancellation, Duration::from_millis(10));
    let request = spawn_traced_join(owner.join());

    tokio::time::timeout(Duration::from_secs(2), async {
        while !health.snapshot().write_stalled {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stalled owner must publish write-storage progress");

    request.abort();
    let _ = request.await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while health.snapshot().write_stalled {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelled owner must abort and reap the stalled storage task");
}

#[tokio::test]
async fn max_content_length_stream_rejects_the_first_chunk_over_limit() {
    let inner = futures::stream::iter([Ok(Bytes::from_static(b"1234")), Ok(Bytes::from_static(b"56"))]);
    let mut limited = MaxContentLengthStream {
        inner,
        limit: 5,
        received: 0,
        exceeded: false,
    };

    assert_eq!(limited.next().await.unwrap().unwrap(), Bytes::from_static(b"1234"));
    let error = limited.next().await.unwrap().unwrap_err();
    assert!(error.downcast_ref::<UploadLimitExceeded>().is_some());
    assert!(limited.next().await.is_none());
}

#[tokio::test]
async fn max_content_length_stream_allows_exact_limit() {
    let inner = futures::stream::iter([Ok(Bytes::from_static(b"12345"))]);
    let mut limited = MaxContentLengthStream {
        inner,
        limit: 5,
        received: 0,
        exceeded: false,
    };

    assert_eq!(limited.next().await.unwrap().unwrap(), Bytes::from_static(b"12345"));
    assert!(limited.next().await.is_none());
}

#[test]
#[serial_test::serial(ec_block_size_hint)]
fn put_ec_block_size_hint_enforces_strict_wire_rules_only_after_rollout() {
    let vars = [
        (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_ENABLE, Some("true")),
        (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_FLEET_CONFIRMED, Some("true")),
    ];
    temp_env::with_vars(vars, || {
        let header_name = HeaderName::from_static("x-amz-meta-rustfs-ec-block-size-hint");
        let mut duplicate_headers = HeaderMap::new();
        duplicate_headers.append(header_name.clone(), HeaderValue::from_static("65536"));
        duplicate_headers.append(header_name.clone(), HeaderValue::from_static("262144"));
        let duplicate_error = extract_ec_block_size_hint(&duplicate_headers, None).expect_err("duplicate header");
        assert_eq!(duplicate_error.code(), &OwnedS3ErrorCode::InvalidArgument);

        let duplicate_metadata = HashMap::from([
            (EC_BLOCK_SIZE_HINT_METADATA_KEY.to_string(), "65536".to_string()),
            (EC_BLOCK_SIZE_HINT_METADATA_KEY.to_uppercase(), "262144".to_string()),
        ]);
        let metadata_error =
            extract_ec_block_size_hint(&HeaderMap::new(), Some(&duplicate_metadata)).expect_err("case-variant metadata names");
        assert_eq!(metadata_error.code(), &OwnedS3ErrorCode::InvalidArgument);

        let mut malformed_headers = HeaderMap::new();
        malformed_headers.insert(header_name, HeaderValue::from_static("65_536"));
        let malformed_error = extract_ec_block_size_hint(&malformed_headers, None).expect_err("malformed value");
        assert_eq!(malformed_error.code(), &OwnedS3ErrorCode::InvalidArgument);
    });

    temp_env::with_vars(
        [
            (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_ENABLE, Some("false")),
            (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_FLEET_CONFIRMED, Some("false")),
        ],
        || {
            let header_name = HeaderName::from_static("x-amz-meta-rustfs-ec-block-size-hint");
            let mut ordinary_metadata = HeaderMap::new();
            ordinary_metadata.insert(header_name, HeaderValue::from_static("not-a-number"));
            assert_eq!(
                extract_ec_block_size_hint(&ordinary_metadata, None).unwrap().as_deref(),
                Some("not-a-number")
            );
        },
    );
}

#[test]
fn put_request_user_metadata_cannot_suppress_bucket_default_retention() {
    let mut metadata = HashMap::from([(AMZ_OBJECT_LOCK_MODE_LOWER.to_string(), "GOVERNANCE".to_string())]);
    apply_put_request_metadata_native(
        &mut metadata,
        &HeaderMap::new(),
        "object",
        PutObjectContentInput {
            cache_control: None,
            content_disposition: None,
            content_encoding: None,
            content_language: None,
            content_type: None,
            expires: None,
            website_redirect_location: None,
            tagging: None,
            storage_class: None,
        },
    )
    .unwrap();

    let state = metadata_sys::ObjectLockConfigState::Configured {
        config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: Some(rustfs_gateway_types::persistence::PersistedObjectLockRule {
                default_retention: Some(rustfs_gateway_types::persistence::PersistedDefaultRetention {
                    mode: Some("COMPLIANCE".to_owned()),
                    days: Some(1),
                    years: None,
                }),
            }),
        },
        updated_at: OffsetDateTime::now_utc(),
    };
    apply_bucket_default_lock_retention("bucket", &state, &mut metadata, false).unwrap();

    assert_eq!(metadata.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str), Some("COMPLIANCE"));
    assert!(metadata.contains_key(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER));
    assert_eq!(metadata.get("x-amz-meta-x-amz-object-lock-mode").map(String::as_str), Some("GOVERNANCE"));

    let mut replication_headers = HeaderMap::new();
    insert_header(&mut replication_headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
    insert_header(
        &mut replication_headers,
        rustfs_utils::http::SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP,
        "2026-01-01T00:00:00Z",
    );
    let mut replica_metadata = HashMap::new();
    let explicit_clear = has_replication_retention_update(&replication_headers, true);
    apply_bucket_default_lock_retention("bucket", &state, &mut replica_metadata, explicit_clear).unwrap();
    assert!(!replica_metadata.contains_key(AMZ_OBJECT_LOCK_MODE_LOWER));
    assert!(!replica_metadata.contains_key(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER));
}

/// rustfs/backlog#1009: the backfill→accounting mapping must mirror the
/// prelookup exactly — a live latest version maps to `Some(size)` (clamped
/// at 0 like the prelookup's `.max(0)`), absent/delete-marker maps to
/// `None`, and an unknown backfill maps to outer `None` so the caller
/// takes the degraded path instead of fabricating "new object".
#[test]
fn previous_current_size_from_backfill_mirrors_prelookup_semantics() {
    assert_eq!(previous_current_size_from_backfill(Some(OldCurrentSize::Present(42))), Some(Some(42)));
    assert_eq!(previous_current_size_from_backfill(Some(OldCurrentSize::Present(-7))), Some(Some(0)));
    assert_eq!(previous_current_size_from_backfill(Some(OldCurrentSize::Absent)), Some(None));
    assert_eq!(previous_current_size_from_backfill(None), None);
}

#[test]
fn should_use_zero_copy_rejects_boundary_at_1mb() {
    let headers = HeaderMap::new();

    assert!(!should_use_zero_copy(1024 * 1024, &headers));
}

#[test]
fn should_use_zero_copy_rejects_small_objects() {
    let headers = HeaderMap::new();

    assert!(!should_use_zero_copy(1024 * 1024 - 1, &headers));
}

#[test]
fn should_use_zero_copy_rejects_one_megabyte() {
    let headers = HeaderMap::new();

    assert!(!should_use_zero_copy(1024 * 1024, &headers));
}

#[test]
fn should_use_zero_copy_rejects_encrypted_requests() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SERVER_SIDE_ENCRYPTION, HeaderValue::from_static("AES256"));

    assert!(!should_use_zero_copy(2 * 1024 * 1024, &headers));
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn object_progress_tracks_real_get_and_small_put_lock_waits() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let object_traffic_health = Arc::new(ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
    let context = temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DATA_CACHE_ENABLE, Some("false"))], async {
        crate::app::gating_test_env::app_context_with_object_traffic_health(Arc::clone(&object_traffic_health)).await
    })
    .await;
    let store = context.object_store();
    let bucket = format!("object-progress-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("object progress bucket must be created");
    put_real_cold_fill_object(&store, &bucket, object, b"initial").await;

    let metadata_entered = Arc::new(tokio::sync::Barrier::new(2));
    let metadata_resume = Arc::new(tokio::sync::Barrier::new(2));
    crate::storage::options::install_versioning_config_test_hook(
        bucket.clone(),
        Arc::clone(&metadata_entered),
        Arc::clone(&metadata_resume),
    );
    let metadata_input = get_object_input(&bucket, object, None);
    let metadata_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
    let metadata_get = tokio::spawn(async move {
        get_object_gateway(&metadata_usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), metadata_input).await
    });
    tokio::time::timeout(Duration::from_secs(2), metadata_entered.wait())
        .await
        .expect("GET must enter the bucket metadata stage");
    assert!(object_traffic_health.snapshot().read_stalled);
    assert!(!metadata_get.is_finished(), "GET must still be waiting in bucket metadata");
    metadata_resume.wait().await;
    let metadata_response = tokio::time::timeout(Duration::from_secs(10), metadata_get)
        .await
        .expect("metadata GET must finish after release")
        .expect("metadata GET task must join")
        .expect("metadata GET must succeed after release");
    assert!(!object_traffic_health.snapshot().read_stalled);
    drop(metadata_response);

    let read_lock = store
        .new_ns_lock(&bucket, object)
        .await
        .expect("read test namespace lock must be created")
        .get_write_lock(Duration::from_secs(5))
        .await
        .expect("read test namespace lock must be held");
    let get_input = get_object_input(&bucket, object, None);
    let get_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
    let get = tokio::spawn(async move {
        get_object_gateway(&get_usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get_input).await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !object_traffic_health.read_storage_stalled_for_test() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("blocked GET must publish a storage stall");
    assert!(!get.is_finished(), "GET must still be waiting for the held namespace lock");
    drop(read_lock);
    let get_response = tokio::time::timeout(Duration::from_secs(10), get)
        .await
        .expect("GET must finish after releasing the lock")
        .expect("GET task must join")
        .expect("GET must succeed after releasing the lock");
    assert!(!object_traffic_health.snapshot().read_stalled);
    drop(get_response);

    let write_lock = store
        .new_ns_lock(&bucket, object)
        .await
        .expect("write test namespace lock must be created")
        .get_write_lock(Duration::from_secs(5))
        .await
        .expect("write test namespace lock must be held");
    let post_store_entered = Arc::new(tokio::sync::Barrier::new(2));
    let post_store_resume = Arc::new(tokio::sync::Barrier::new(2));
    install_put_post_store_test_hook(bucket.clone(), Arc::clone(&post_store_entered), Arc::clone(&post_store_resume));
    let payload = Bytes::from_static(b"replacement");
    let put_input = put_bytes(bucket, object, payload.clone());
    let put_usecase = DefaultObjectUsecase::with_context(Some(context));
    let put = tokio::spawn(async move { Box::pin(put_usecase.execute_put_object(method_only_put_envelope(), put_input)).await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !object_traffic_health.snapshot().write_stalled {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("blocked small PUT must publish a storage stall");
    assert!(!put.is_finished(), "PUT must still be waiting for the held namespace lock");
    drop(write_lock);
    tokio::time::timeout(Duration::from_secs(10), post_store_entered.wait())
        .await
        .expect("PUT must reach the first post-store hook");
    assert!(!object_traffic_health.snapshot().write_stalled);
    assert!(!put.is_finished(), "PUT must remain blocked after the store guard has ended");
    post_store_resume.wait().await;
    tokio::time::timeout(Duration::from_secs(10), put)
        .await
        .expect("PUT must finish after releasing the lock")
        .expect("PUT task must join")
        .expect("PUT must succeed after releasing the lock");
    let recovered = object_traffic_health.snapshot();
    assert!(!recovered.read_stalled);
    assert!(!recovered.write_stalled);
}

async fn assert_put_preserves_committed_versioning(initially_enabled: bool) {
    use crate::app::bucket_usecase::DefaultBucketUsecase;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use crate::app::storage_api::test::data_usage::{get_bucket_usage_memory, seed_bucket_usage_memory_for_test};
    use rustfs_gateway_types::persistence::PersistedVersioningConfiguration;
    use tokio::io::AsyncReadExt;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("put-versioning-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(
            &bucket,
            &MakeBucketOptions {
                versioning_enabled: true,
                ..Default::default()
            },
        )
        .await
        .expect("create versioning test bucket");
    let bucket_usecase = DefaultBucketUsecase::with_context(Some(Arc::clone(&context)));
    let initial_status = if initially_enabled { "Enabled" } else { "Suspended" };
    bucket_usecase
        .execute_put_bucket_versioning(
            method_only_put_envelope(),
            &bucket,
            Ok(PersistedVersioningConfiguration {
                status: Some(initial_status.to_owned()),
                ..Default::default()
            }),
        )
        .await
        .expect("set initial bucket versioning");
    seed_bucket_usage_memory_for_test(&bucket, 0).await;
    let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
    let old_body = Bytes::from_static(b"0123456789");
    let old = put_method_only(&usecase, put_bytes(bucket.clone(), object, old_body.clone()))
        .await
        .expect("write the original object");
    assert_eq!(old.version_id.is_some(), initially_enabled, "initial versioning state must reach the PUT");
    assert_eq!(get_bucket_usage_memory(&bucket).await, Some(10));

    let entered = Arc::new(tokio::sync::Barrier::new(2));
    let resume = Arc::new(tokio::sync::Barrier::new(2));
    install_put_post_store_test_hook(bucket.clone(), Arc::clone(&entered), Arc::clone(&resume));
    let input = put_bytes(bucket.clone(), object, Bytes::from_static(b"01234567890123456789"));
    let put = tokio::spawn(async move { put_method_only(&usecase, input).await });
    tokio::time::timeout(Duration::from_secs(10), entered.wait())
        .await
        .expect("PUT must pause after committing its object");
    let committed = store
        .get_object_info(&bucket, object, &ObjectOptions::default())
        .await
        .expect("the paused PUT must already be readable");
    assert_eq!(committed.size, 20);
    let changed_status = if initially_enabled { "Suspended" } else { "Enabled" };
    tokio::time::timeout(
        Duration::from_secs(10),
        bucket_usecase.execute_put_bucket_versioning(
            method_only_put_envelope(),
            &bucket,
            Ok(PersistedVersioningConfiguration {
                status: Some(changed_status.to_owned()),
                ..Default::default()
            }),
        ),
    )
    .await
    .expect("versioning update must finish while the PUT is paused")
    .expect("change versioning after the object commit");
    tokio::time::timeout(Duration::from_secs(10), resume.wait())
        .await
        .expect("resume PUT post-commit processing");
    let response = tokio::time::timeout(Duration::from_secs(10), put)
        .await
        .expect("PUT must finish after resuming")
        .expect("PUT task must join")
        .expect("PUT must succeed");

    if initially_enabled {
        let committed_version = committed.version_id.expect("enabled PUT must create a UUID version");
        assert!(!committed_version.is_nil());
        assert_eq!(response.version_id, Some(committed_version.to_string()));
        let mut previous = store
            .get_object_reader(
                &bucket,
                object,
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    version_id: old.version_id,
                    ..Default::default()
                },
            )
            .await
            .expect("the previous UUID version must remain readable");
        let mut bytes = Vec::new();
        previous
            .stream
            .read_to_end(&mut bytes)
            .await
            .expect("read the previous version");
        assert_eq!(bytes, old_body);
    } else {
        assert!(committed.version_id.is_none_or(|version| version.is_nil()));
        assert_eq!(response.version_id, None, "suspended PUT keeps its original null-version response");
    }
    assert_eq!(
        get_bucket_usage_memory(&bucket).await,
        Some(if initially_enabled { 30 } else { 20 }),
        "usage must follow the committed write's versioning state"
    );
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn put_keeps_committed_version_after_bucket_versioning_is_suspended() {
    assert_put_preserves_committed_versioning(true).await;
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn put_keeps_committed_null_version_after_bucket_versioning_is_enabled() {
    assert_put_preserves_committed_versioning(false).await;
}

#[tokio::test]
#[serial_test::serial(body_cache_hook)]
async fn cancelled_put_request_completes_post_commit_publication() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_cold_fill_test_context().await;
    let bucket = format!("put-owner-tail-{}", Uuid::new_v4());
    let object = "object.bin";
    let probe = crate::app::storage_api::object_usecase::helper::MutationCompletionProbe::install(&bucket);
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("PUT owner-tail bucket must be created");

    // As in the cold-fill GET tests, use a non-inline body so the old copy is cacheable.
    let old_body = Bytes::from(vec![b'a'; 1_300_000]);
    let old_info = put_real_cold_fill_object(&store, &bucket, object, &old_body).await;
    let adapter = context.object_data_cache();
    let old_plan = real_cold_fill_plan(&adapter, &bucket, object, &old_info);

    let post_store_entered = Arc::new(tokio::sync::Barrier::new(2));
    let post_store_resume = Arc::new(tokio::sync::Barrier::new(2));
    install_put_post_store_test_hook(bucket.clone(), Arc::clone(&post_store_entered), Arc::clone(&post_store_resume));

    let payload = Bytes::from_static(b"published despite caller cancellation");
    let put_input = put_bytes(bucket.clone(), object, payload.clone());
    let put_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
    let envelope = write_envelope(
        Method::PUT,
        format!("/{bucket}/{object}").parse().expect("PUT URI"),
        HeaderMap::new(),
        http::Extensions::new(),
    );
    let put = tokio::spawn(async move { Box::pin(put_usecase.execute_put_object(envelope, put_input)).await });

    tokio::time::timeout(Duration::from_secs(10), post_store_entered.wait())
        .await
        .expect("PUT must reach the post-store owner-tail hook");
    assert_eq!(
        adapter.fill_body(&old_plan, old_body.clone()).await,
        rustfs_object_data_cache::ObjectDataCacheFillResult::Inserted,
        "test must republish the old body while the owner tail is paused"
    );
    put.abort();
    post_store_resume.wait().await;
    let _ = put.await.expect_err("outer request task must be cancelled");

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if matches!(
                adapter.lookup_body(&old_plan).await,
                rustfs_object_data_cache::ObjectDataCacheLookup::Miss
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("post-commit owner tail must invalidate stale body cache after caller cancellation");

    let recovered = store
        .get_object_info(&bucket, object, &ObjectOptions::default())
        .await
        .expect("cancelled request's owned commit must still publish the object");
    assert_eq!(recovered.size, i64::try_from(payload.len()).expect("test payload length must fit i64"));
    probe.wait_for(1, 1).await;
    let normal_input = put_bytes(bucket.clone(), "normal.bin", Bytes::from_static(b"normal"));
    let envelope = write_envelope(
        Method::PUT,
        format!("/{bucket}/normal.bin").parse().expect("URI"),
        HeaderMap::new(),
        http::Extensions::new(),
    );
    Box::pin(DefaultObjectUsecase::with_context(Some(context)).execute_put_object(envelope, normal_input))
        .await
        .expect("normal response completion");
    let audits = probe.audits.lock().expect("audits");
    assert_eq!(audits.len(), 2, "both cancelled and returned commits audit exactly once");
    assert_eq!(audits[0].api.status.as_deref(), Some("success"));
    let events = probe.events.lock().expect("events");
    assert_eq!(events.len(), 2, "explicit completion and Drop must not double publish");
    assert_eq!(events[0].event_name, EventName::ObjectCreatedPut);
    assert_eq!(events[0].object.name, object);
}

#[tokio::test]
async fn object_progress_tracks_zero_byte_and_zero_copy_put_lock_waits() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let object_traffic_health = Arc::new(ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
    let context = crate::app::gating_test_env::app_context_with_object_traffic_health(Arc::clone(&object_traffic_health)).await;
    let store = context.object_store();
    let bucket = format!("progress-buffered-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("buffered PUT progress bucket must be created");

    let extra_body_object = "zero-byte-extra.bin";
    let extra_body_input = PutObjectWriteInput {
        content_length: Some(88),
        ..put_bytes(bucket.clone(), extra_body_object, Bytes::from_static(b"x"))
    };
    let extra_body_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
    let extra_body_envelope = write_envelope(
        Method::PUT,
        http::Uri::from_static("/"),
        streaming_headers(Some("0")),
        http::Extensions::new(),
    );
    let extra_body_err = Box::pin(extra_body_usecase.execute_put_object(extra_body_envelope, extra_body_input))
        .await
        .expect_err("decoded zero-byte PUT with body data must fail");
    assert_eq!(extra_body_err.code(), &OwnedS3ErrorCode::UnexpectedContent);
    assert!(!object_traffic_health.snapshot().write_stalled);
    let lookup_err = store
        .get_object_info(&bucket, extra_body_object, &ObjectOptions::default())
        .await
        .expect_err("rejected zero-byte PUT must not create an object");
    assert!(is_err_object_not_found(&lookup_err));

    let zero_object = "zero-byte.bin";
    let zero_write_lock = store
        .new_ns_lock(&bucket, zero_object)
        .await
        .expect("zero-byte PUT namespace lock must be created")
        .get_write_lock(Duration::from_secs(30))
        .await
        .expect("zero-byte PUT namespace lock must be held");
    let (body_polled_tx, body_polled_rx) = tokio::sync::oneshot::channel();
    let (body_release_tx, body_release_rx) = tokio::sync::oneshot::channel();
    let pending_zero_body = super::super::native_body::from_io_stream(futures::stream::once(async move {
        body_polled_tx.send(()).expect("zero-byte body poll signal must be received");
        body_release_rx.await.expect("zero-byte body EOF must be released");
        Ok::<Bytes, std::io::Error>(Bytes::new())
    }));
    let zero_input = PutObjectWriteInput {
        bucket: bucket.clone(),
        key: zero_object.to_string(),
        body: Some(pending_zero_body),
        content_length: Some(87),
        ..Default::default()
    };
    let zero_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
    let zero_envelope = write_envelope(
        Method::PUT,
        http::Uri::from_static("/"),
        streaming_headers(Some("0")),
        http::Extensions::new(),
    );
    let zero_put = tokio::spawn(async move { Box::pin(zero_usecase.execute_put_object(zero_envelope, zero_input)).await });

    tokio::time::timeout(Duration::from_secs(30), body_polled_rx)
        .await
        .expect("zero-byte PUT body must be polled for EOF")
        .expect("zero-byte PUT body poll signal must be sent");
    assert!(!object_traffic_health.snapshot().write_stalled);
    assert!(!zero_put.is_finished(), "zero-byte PUT must still be waiting for request EOF");

    body_release_tx.send(()).expect("zero-byte PUT body EOF must be released");
    tokio::time::timeout(Duration::from_secs(30), async {
        while !object_traffic_health.snapshot().write_stalled {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("fully received zero-byte PUT must publish a storage stall");
    assert!(!zero_put.is_finished(), "zero-byte PUT must still be waiting for the held namespace lock");

    drop(zero_write_lock);
    tokio::time::timeout(Duration::from_secs(30), zero_put)
        .await
        .expect("zero-byte PUT must finish after releasing the lock")
        .expect("zero-byte PUT task must join")
        .expect("zero-byte PUT must succeed after releasing the lock");
    assert!(!object_traffic_health.snapshot().write_stalled);

    let zero_copy_object = "zero-copy-eager.jpg";
    let zero_copy_payload = Bytes::from(vec![b'z'; 1024 * 1024 + 1]);
    let zero_copy_size = i64::try_from(zero_copy_payload.len()).expect("zero-copy payload length must fit i64");
    let zero_copy_headers = HeaderMap::new();
    assert!(!is_disk_compressible(&zero_copy_headers, zero_copy_object));
    assert_eq!(
        zero_copy_eager_put_path_status(zero_copy_size, &zero_copy_headers, false, false, false),
        PUT_EAGER_STATUS_ELIGIBLE,
        "test payload must exercise the production zero-copy eager path",
    );
    let zero_copy_write_lock = store
        .new_ns_lock(&bucket, zero_copy_object)
        .await
        .expect("zero-copy PUT namespace lock must be created")
        .get_write_lock(Duration::from_secs(30))
        .await
        .expect("zero-copy PUT namespace lock must be held");
    let zero_copy_input = put_bytes(bucket, zero_copy_object, zero_copy_payload);
    let zero_copy_usecase = DefaultObjectUsecase::with_context(Some(context));
    let zero_copy_put =
        tokio::spawn(
            async move { Box::pin(zero_copy_usecase.execute_put_object(method_only_put_envelope(), zero_copy_input)).await },
        );

    tokio::time::timeout(Duration::from_secs(30), async {
        while !object_traffic_health.snapshot().write_stalled {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("blocked zero-copy eager PUT must publish a storage stall");
    assert!(
        !zero_copy_put.is_finished(),
        "zero-copy PUT must still be waiting for the held namespace lock"
    );

    drop(zero_copy_write_lock);
    tokio::time::timeout(Duration::from_secs(30), zero_copy_put)
        .await
        .expect("zero-copy PUT must finish after releasing the lock")
        .expect("zero-copy PUT task must join")
        .expect("zero-copy PUT must succeed after releasing the lock");
    assert!(!object_traffic_health.snapshot().write_stalled);
}

#[tokio::test(start_paused = true)]
async fn put_object_body_read_timeout_guard_aborts_on_stall() {
    // Inner stream never yields and never reports EOF (a proxy that forwarded
    // a partial body then went silent while holding the connection open).
    let inner: UploadChunks = Box::new(futures::stream::pending());
    let (mut guarded, _) = super::super::request_body::guard_native_upload_progress(
        inner,
        Duration::from_millis(1),
        "test-bucket",
        "stalled-object",
        "req-1",
        1024,
    );

    let err = guarded
        .next()
        .await
        .expect("guard should yield a stall error")
        .expect_err("stalled body should return an error");
    let io_err = err
        .downcast_ref::<std::io::Error>()
        .expect("stall error should wrap an io::Error");
    assert_eq!(io_err.kind(), std::io::ErrorKind::TimedOut);
    let error = S3Error::from(ApiError::from(s3s_body_error_to_io(err)));
    assert_eq!(error.code(), &S3ErrorCode::RequestTimeout);
    assert_eq!(error.status_code(), Some(http::StatusCode::BAD_REQUEST));

    // After a stall the guard terminates the stream instead of re-polling the
    // abandoned inner stream.
    assert!(guarded.next().await.is_none());
}

#[tokio::test]
async fn put_object_body_read_timeout_guard_preserves_length_and_passes_through() {
    let body = super::super::native_body::from_io_stream_with_length(
        futures::stream::iter([Ok(Bytes::from_static(b"hello world"))]),
        Some(11),
    );
    assert_eq!(body.len_hint(), Some(11));

    let (chunks, _) = super::super::native_body::BodyChunks::new(body);
    let (mut guarded, _) = super::super::request_body::guard_native_upload_progress(
        Box::new(chunks),
        Duration::from_secs(60),
        "test-bucket",
        "ok-object",
        "req-2",
        11,
    );

    let mut collected = Vec::new();
    while let Some(chunk) = guarded.next().await {
        collected.extend_from_slice(&chunk.expect("chunk should read"));
    }
    assert_eq!(collected, b"hello world");

    // size_hint on UploadProgressStream must also forward the inner stream's bounds.
    let (sized_guarded, _) = super::super::request_body::guard_native_upload_progress(
        Box::new(futures::stream::iter([Ok(Bytes::from_static(b"hello world"))])),
        Duration::from_secs(60),
        "test-bucket",
        "ok-object",
        "req-3",
        11,
    );
    assert_eq!(sized_guarded.size_hint(), (1, Some(1)));
}

#[tokio::test]
async fn put_object_body_read_timeout_guard_disabled_passthrough() {
    let (body, _) = super::super::native_body::BodyChunks::new(NativeBody::from_bytes(Bytes::from_static(b"data")));
    let (mut guarded, _) = super::super::request_body::guard_native_upload_progress(
        Box::new(body),
        Duration::ZERO,
        "test-bucket",
        "ok-object",
        "req-3",
        4,
    );

    let mut collected = Vec::new();
    while let Some(chunk) = guarded.next().await {
        collected.extend_from_slice(&chunk.expect("chunk should read"));
    }
    assert_eq!(collected, b"data");
}

#[test]
fn should_use_zero_copy_rejects_encrypted_requests_with_sse_customer_algorithm() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM, HeaderValue::from_static("AES256"));

    assert!(!should_use_zero_copy(2 * 1024 * 1024, &headers));
}

#[test]
fn should_use_zero_copy_rejects_encrypted_requests_with_kms_key_id() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID, HeaderValue::from_static("test-kms-key-id"));

    assert!(!should_use_zero_copy(2 * 1024 * 1024, &headers));
}

#[test]
fn should_use_zero_copy_rejects_compressible_content_types() {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json; charset=utf-8"));

    assert!(!should_use_zero_copy(2 * 1024 * 1024, &headers));
}

#[test]
fn should_use_small_eager_put_path_keeps_small_objects_eager() {
    let headers = HeaderMap::new();

    assert!(should_use_small_eager_put_path(1024, &headers, false, false, false));
    assert!(should_use_small_eager_put_path(128 * 1024, &headers, false, false, false));
    assert!(should_use_small_eager_put_path(512 * 1024, &headers, false, false, false));
    assert!(!should_use_small_eager_put_path(512 * 1024 + 1, &headers, false, false, false));
    assert!(!should_use_small_eager_put_path(1024 * 1024, &headers, false, false, false));
}

#[test]
fn select_put_path_switches_at_small_eager_boundary() {
    let headers = HeaderMap::new();

    let (small_path, _, use_zero_copy, use_small_eager) = select_put_path(512 * 1024, &headers, false, false, false);
    assert_eq!(small_path, "small_eager");
    assert!(!use_zero_copy);
    assert!(use_small_eager);

    let (streaming_path, _, use_zero_copy, use_small_eager) = select_put_path(512 * 1024 + 1, &headers, false, false, false);
    assert_eq!(streaming_path, "streaming");
    assert!(!use_zero_copy);
    assert!(!use_small_eager);
}

#[test]
fn select_put_path_treats_bucket_default_sse_as_encrypted() {
    for (algorithm, kms_key_id) in [("AES256", None), ("aws:kms", Some("bucket-key"))] {
        let config = ServerSideEncryptionConfiguration {
            rules: vec![ServerSideEncryptionRule {
                apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                    sse_algorithm: algorithm.to_owned(),
                    kms_master_key_id: kms_key_id.map(|id| id.to_string()),
                }),
                blocked_encryption_types: None,
                bucket_key_enabled: None,
            }],
        };
        let (effective_sse, effective_kms_key_id) = resolve_bucket_default_sse(Some(&config), None, None, false);
        let encryption_requested = effective_sse.is_some() || effective_kms_key_id.is_some();

        for size in [512 * 1024, 2 * 1024 * 1024] {
            let (path, status, use_zero_copy, use_small_eager) =
                select_put_path_with_concurrency(size, &HeaderMap::new(), encryption_requested, false, false, 256);

            assert_eq!(path, "streaming");
            assert_eq!(status, PUT_EAGER_STATUS_ENCRYPTED);
            assert!(!use_zero_copy);
            assert!(!use_small_eager);
        }
    }
}

#[test]
fn should_use_small_eager_put_path_allows_a_b_override_at_1mb() {
    let headers = HeaderMap::new();

    assert!(should_use_small_eager_put_path_with_max_size(
        1024 * 1024,
        &headers,
        false,
        false,
        false,
        1024 * 1024,
    ));
    assert!(!should_use_small_eager_put_path_with_max_size(
        1024 * 1024 + 1,
        &headers,
        false,
        false,
        false,
        1024 * 1024,
    ));
}

#[test]
fn should_use_small_eager_put_path_keeps_conditional_1mb_writes_atomic() {
    for header in [http::header::IF_MATCH, http::header::IF_NONE_MATCH] {
        let mut headers = HeaderMap::new();
        headers.insert(header, HeaderValue::from_static("*"));

        assert!(should_use_small_eager_put_path_with_max_size(
            1024 * 1024,
            &headers,
            false,
            false,
            false,
            512 * 1024,
        ));
        assert!(!should_use_small_eager_put_path_with_max_size(
            1024 * 1024 + 1,
            &headers,
            false,
            false,
            false,
            512 * 1024,
        ));
    }
}

#[test]
fn should_use_small_eager_put_path_rejects_sse_requests() {
    let headers = HeaderMap::new();

    assert!(!should_use_small_eager_put_path(1024, &headers, true, false, false));
}

#[test]
fn should_use_small_eager_put_path_rejects_compressible_objects() {
    let headers = HeaderMap::new();

    assert!(!should_use_small_eager_put_path(1024, &headers, false, true, false));
}

#[test]
fn should_use_small_eager_put_path_rejects_extract_requests() {
    let headers = HeaderMap::new();

    assert!(!should_use_small_eager_put_path(1024, &headers, false, false, true));
}

#[test]
fn should_use_small_eager_put_path_rejects_large_or_empty_objects() {
    let headers = HeaderMap::new();

    assert!(!should_use_small_eager_put_path(0, &headers, false, false, false));
    assert!(!should_use_small_eager_put_path(1024 * 1024 + 1, &headers, false, false, false));
}

#[test]
fn dynamic_small_eager_threshold_sheds_memory_only_above_concurrency_limits() {
    assert_eq!(dynamic_small_eager_put_max_size_bytes(0), 512 * 1024);
    assert_eq!(dynamic_small_eager_put_max_size_bytes(SMALL_EAGER_CONCURRENCY_SOFT_LIMIT), 512 * 1024);
    assert_eq!(dynamic_small_eager_put_max_size_bytes(SMALL_EAGER_CONCURRENCY_SOFT_LIMIT + 1), 256 * 1024);
    assert_eq!(dynamic_small_eager_put_max_size_bytes(SMALL_EAGER_CONCURRENCY_HARD_LIMIT + 1), 128 * 1024);
}

#[test]
fn dynamic_small_eager_threshold_preserves_tiny_objects_under_pressure() {
    let headers = HeaderMap::new();

    let (path, _, _, small_eager) = select_put_path_with_concurrency(128 * 1024, &headers, false, false, false, 256);
    assert_eq!(path, "small_eager");
    assert!(small_eager);

    let (path, _, _, small_eager) = select_put_path_with_concurrency(256 * 1024, &headers, false, false, false, 256);
    assert_eq!(path, "streaming");
    assert!(!small_eager);
}

#[tokio::test]
async fn eager_rdma_reader_releases_each_multi_frame_owner_before_polling_again() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Frame(Arc<AtomicUsize>);
    impl AsRef<[u8]> for Frame {
        fn as_ref(&self) -> &[u8] {
            b"abcd"
        }
    }
    impl Drop for Frame {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let released = Arc::new(AtomicUsize::new(0));
    let body = futures::stream::iter((0..3).map(|i| {
        assert_eq!(released.load(Ordering::SeqCst), i);
        Ok::<_, std::io::Error>(Bytes::from_owner(Frame(released.clone())))
    }));
    let _reader = read_zero_copy_put_body_exact(body, 12, true).await.unwrap();
    assert_eq!(released.load(Ordering::SeqCst), 3);

    let body = futures::stream::once(std::future::ready(Ok::<_, std::io::Error>(Bytes::from_owner(Frame(released.clone())))));
    let reader = read_zero_copy_put_body_exact(body, 4, true).await.unwrap();
    assert_eq!(released.load(Ordering::SeqCst), 3);
    drop(reader);
    assert_eq!(released.load(Ordering::SeqCst), 4);

    let frame = Bytes::from_owner(Frame(released.clone()));
    let cached = retained_put_frame(frame, true);
    assert_eq!(released.load(Ordering::SeqCst), 5);
    assert_eq!(cached.as_ref(), b"abcd");
}

#[tokio::test]
async fn eager_put_read_fills_across_frames_and_resumes_inside_the_last_one() {
    use tokio::io::AsyncReadExt;

    let mut reader = ChunkedBytesReader::new(vec![
        Bytes::new(),
        Bytes::from_static(b"abc"),
        Bytes::new(),
        Bytes::from_static(b"defgh"),
        Bytes::from_static(b"ij"),
    ]);
    let mut buf = [0; 6];
    assert_eq!(reader.read(&mut []).await.expect("empty destination"), 0);
    assert_eq!(reader.read(&mut buf).await.expect("first read"), 6);
    assert_eq!(&buf, b"abcdef");
    assert_eq!(reader.read(&mut buf).await.expect("second read"), 4);
    assert_eq!(&buf[..4], b"ghij");
    assert_eq!(reader.read(&mut buf).await.expect("end of body"), 0);
}

#[tokio::test]
async fn eager_put_drops_each_frame_as_soon_as_it_is_consumed() {
    use tokio::io::AsyncReadExt;

    let first = Bytes::from(vec![1; 4]);
    let last = Bytes::from(vec![2; 4]);
    let mut reader = ChunkedBytesReader::new(vec![first.clone(), last.clone()]);
    let mut buf = [0; 4];
    assert!(!first.is_unique());
    reader.read_exact(&mut buf).await.expect("read first frame");
    assert_eq!(buf, [1; 4]);
    assert!(first.is_unique(), "the reader should release the first frame before commit");
    reader.read_exact(&mut buf[..2]).await.expect("read half a frame");
    assert!(!last.is_unique(), "the unread tail must stay alive");
    reader.read_exact(&mut buf[2..]).await.expect("read the rest");
    assert_eq!(buf, [2; 4]);
    assert!(last.is_unique(), "the final read should release the last frame without another poll");
}

#[test]
fn should_use_zero_copy_eager_put_path_allows_large_plain_objects_within_cap() {
    let headers = HeaderMap::new();

    assert!(should_use_zero_copy_eager_put_path(2 * 1024 * 1024, &headers, false, false, false));
    assert!(should_use_zero_copy_eager_put_path(16 * 1024 * 1024, &headers, false, false, false));
    assert!(!should_use_zero_copy_eager_put_path(16 * 1024 * 1024 + 1, &headers, false, false, false));
    assert_eq!(
        zero_copy_eager_put_path_status(16 * 1024 * 1024, &headers, false, false, false),
        PUT_EAGER_STATUS_ELIGIBLE
    );
    assert_eq!(
        zero_copy_eager_put_path_status(16 * 1024 * 1024 + 1, &headers, false, false, false),
        PUT_EAGER_STATUS_ABOVE_EAGER_MAX
    );
}

#[test]
fn zero_copy_eager_put_path_status_honors_configured_cap() {
    let headers = HeaderMap::new();
    let max_size = 64 * 1024 * 1024;

    assert_eq!(
        zero_copy_eager_put_path_status_with_max_size(33 * 1024 * 1024, &headers, false, false, false, max_size),
        PUT_EAGER_STATUS_ELIGIBLE
    );
    assert_eq!(
        zero_copy_eager_put_path_status_with_max_size(65 * 1024 * 1024, &headers, false, false, false, max_size),
        PUT_EAGER_STATUS_ABOVE_EAGER_MAX
    );
}

#[test]
fn should_use_zero_copy_eager_put_path_rejects_compression_sse_and_extract() {
    let headers = HeaderMap::new();

    assert!(!should_use_zero_copy_eager_put_path(2 * 1024 * 1024, &headers, true, false, false));
    assert!(!should_use_zero_copy_eager_put_path(2 * 1024 * 1024, &headers, false, true, false));
    assert!(!should_use_zero_copy_eager_put_path(2 * 1024 * 1024, &headers, false, false, true));
    assert_eq!(
        zero_copy_eager_put_path_status(2 * 1024 * 1024, &headers, true, false, false),
        PUT_EAGER_STATUS_ENCRYPTED
    );
    assert_eq!(
        zero_copy_eager_put_path_status(2 * 1024 * 1024, &headers, false, true, false),
        PUT_EAGER_STATUS_COMPRESSED
    );
    assert_eq!(
        zero_copy_eager_put_path_status(2 * 1024 * 1024, &headers, false, false, true),
        PUT_EAGER_STATUS_EXTRACT
    );
}

#[tokio::test]
async fn read_small_put_body_maps_upload_stream_sha256_mismatch_to_content_sha256_mismatch() {
    let body = StreamReader::new(futures::stream::iter(vec![Err::<Bytes, std::io::Error>(s3s_body_error_to_io(Box::new(
        rustfs_rio::Sha256Mismatch {
            expected_sha256: "expected".into(),
            calculated_sha256: "calculated".into(),
        },
    )))]));

    let error = read_small_put_body_exact_direct(body, 1)
        .await
        .expect_err("SHA256 mismatch should reject the small PUT body");

    assert_eq!(error.code().as_str(), "XAmzContentSHA256Mismatch");
}

#[tokio::test]
async fn read_zero_copy_put_body_maps_upload_stream_sha256_mismatch_to_content_sha256_mismatch() {
    let body = futures::stream::iter([Err::<Bytes, _>(rustfs_rio::Sha256Mismatch {
        expected_sha256: "expected".into(),
        calculated_sha256: "calculated".into(),
    })]);

    let error = match read_zero_copy_put_body_exact(body, 1, false).await {
        Ok(_) => panic!("SHA256 mismatch should reject the zero-copy PUT body"),
        Err(error) => error,
    };

    assert_eq!(error.code().as_str(), "XAmzContentSHA256Mismatch");
}

#[tokio::test]
async fn eager_put_readers_preserve_typed_producer_failure() {
    use rustfs_gateway_stream::StreamError;
    use rustfs_io_core::BytesPoolConfig;

    #[derive(Debug, thiserror::Error)]
    #[error("fixture producer failure")]
    struct ProducerFailure;

    fn producer_error() -> StreamError {
        StreamError::upstream(Box::new(ProducerFailure))
    }

    fn assert_producer_failure<T>(result: Result<T, impl Into<rustfs_s3_types::S3Error>>, path: &str) {
        let Err(error) = result else {
            panic!("{path} accepted a producer error");
        };
        let error = error.into();
        assert_eq!(error.code().as_str(), "InternalError", "{path}");
        let mut cause = std::error::Error::source(&error);
        let mut stream = false;
        let mut producer = false;
        for _ in 0..8 {
            let Some(error) = cause else { break };
            stream |= error.is::<StreamError>();
            producer |= error.is::<ProducerFailure>();
            cause = error
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::get_ref)
                .map(|inner| inner as &dyn std::error::Error)
                .or_else(|| error.source());
        }
        assert!(stream, "{path} lost the typed stream error");
        assert!(producer, "{path} lost the typed producer failure");
    }

    let stream_reader = || {
        StreamReader::new(futures::stream::iter([
            Ok(Bytes::from_static(b"a")),
            Err(std::io::Error::other(producer_error())),
        ]))
    };
    assert_producer_failure(read_small_put_body_exact_direct(stream_reader(), 2).await, "direct");
    let pool = BytesPool::with_config(BytesPoolConfig::default());
    assert_producer_failure(read_small_put_body_exact_pooled(stream_reader(), 2, &pool).await, "pooled");
    let zero_copy = futures::stream::iter([Ok(Bytes::from_static(b"a")), Err(producer_error())]);
    assert_producer_failure(read_zero_copy_put_body_exact(zero_copy, 2, false).await, "zero-copy");
}

struct FragmentedBody {
    data: std::io::Cursor<Vec<u8>>,
}

impl AsyncRead for FragmentedBody {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let position = usize::try_from(self.data.position()).expect("test cursor position should fit usize");
        let remaining = &self.data.get_ref()[position..];
        let copied = remaining.len().min(buf.remaining()).min(2);
        buf.put_slice(&remaining[..copied]);
        self.data
            .set_position(u64::try_from(position + copied).expect("test cursor position should fit u64"));
        Poll::Ready(Ok(()))
    }
}

struct InitializedLengthProbe {
    data: std::io::Cursor<Vec<u8>>,
    initialized_lengths: Arc<Mutex<Vec<usize>>>,
}

impl AsyncRead for InitializedLengthProbe {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        self.initialized_lengths
            .lock()
            .expect("initialized-length probe lock should not poison")
            .push(buf.initialized().len());
        let position = usize::try_from(self.data.position()).expect("test cursor position should fit usize");
        let remaining = &self.data.get_ref()[position..];
        let copied = remaining.len().min(buf.remaining());
        buf.put_slice(&remaining[..copied]);
        self.data
            .set_position(u64::try_from(position + copied).expect("test cursor position should fit u64"));
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
#[serial_test::serial]
async fn execute_put_object_expires_stalled_body_without_creating_object() {
    use super::super::request_body::{BodyReadControl, ObservedBody};
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use http_body::Frame;
    use http_body_util::{BodyExt, StreamBody};
    use tokio_stream::wrappers::UnboundedReceiverStream;
    let (store, context) = real_store_test_context().await;
    let bucket = format!("put-progress-{}", Uuid::new_v4().simple());
    store.make_bucket(&bucket, &MakeBucketOptions::default()).await.unwrap();
    for size in [8192, 2 * 1024 * 1024, 32 * 1024 * 1024] {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel::<Result<Frame<Bytes>, std::io::Error>>();
        let control = BodyReadControl::default();
        let observed = ObservedBody::new(StreamBody::new(UnboundedReceiverStream::new(receiver)), control.clone());
        let body = super::super::native_body::from_io_stream(
            observed.into_data_stream().map(|chunk| chunk.map_err(std::io::Error::other)),
        );
        let key = format!("object-{size}.bin");
        let input = PutObjectWriteInput {
            bucket: bucket.clone(),
            key: key.clone(),
            body: Some(body),
            content_length: Some(size),
            ..Default::default()
        };
        let mut extensions = http::Extensions::new();
        extensions.insert(control.clone());
        let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), HeaderMap::new(), extensions);
        let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
        let owner = tokio::spawn(async move { Box::pin(usecase.execute_put_object(envelope, input)).await });
        control.wait_until_pending_for_test().await;
        control.advance_wait_for_test(Duration::from_secs(60));
        sender.send(Ok(Frame::data(Bytes::new()))).unwrap();
        let error = owner.await.unwrap().expect_err("stalled eager/zero-copy/streaming body");
        assert_eq!(error.code(), &OwnedS3ErrorCode::RequestTimeout);
        assert!(is_err_object_not_found(
            &store
                .get_object_info(&bucket, &key, &ObjectOptions::default())
                .await
                .unwrap_err()
        ));
    }
}

#[tokio::test]
#[serial_test::serial]
async fn pooled_upload_keeps_admission_and_buffer_during_real_commit_after_caller_cancel() {
    use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};
    use rustfs_io_core::BytesPoolConfig;
    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("upload-commit-owner", 16384).await;
    let manager = ConcurrencyManager::with_put_admission_for_test(true, 1, Duration::ZERO);
    let admission = manager.admit_put_object(8192).await.unwrap();
    let permit = match admission {
        ForegroundWriteAdmission::Admitted(permit) => permit,
        _ => panic!("initial permit"),
    };
    let pool = Arc::new(BytesPool::with_config(BytesPoolConfig {
        small_max: 1,
        ..Default::default()
    }));
    let (chunks, _) = super::super::native_body::BodyChunks::new(NativeBody::from_bytes(Bytes::from(vec![7; 8192])));
    let (body, control) = super::super::request_body::guard_native_upload_progress(
        Box::new(chunks),
        Duration::ZERO,
        &bucket,
        "object",
        "request",
        8192,
    );
    let buffer =
        read_small_put_body_exact_pooled(StreamReader::new(body.map(|item| item.map_err(s3s_body_error_to_io))), 8192, &pool)
            .await
            .unwrap();
    let reader = super::super::request_body::DemandReader::new(PooledBufferReader::new(buffer, 8192), control);
    let mut reader = PutObjReader::new(HashReader::from_stream(reader, 8192, 8192, None, None, false).unwrap());
    let barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::BeforeQuotaRename);
    let write_store = Arc::clone(&store);
    let write_bucket = bucket.clone();
    let (finished, completion) = tokio::sync::oneshot::channel();
    let owner = tokio::spawn(async move {
        let permit_guard = permit;
        let result = write_store
            .put_object(&write_bucket, "object", &mut reader, &ObjectOptions::default())
            .await;
        drop(reader);
        drop(permit_guard);
        finished.send(result).unwrap();
    });
    barrier.wait_until_paused().await;
    drop(owner);
    assert!(pool.try_acquire_buffer(8192).is_none());
    assert!(matches!(
        manager.admit_put_object(8192).await.unwrap(),
        ForegroundWriteAdmission::Rejected(_)
    ));
    barrier.release();
    completion.await.unwrap().unwrap();
    assert!(pool.try_acquire_buffer(8192).is_some());
    assert!(matches!(
        manager.admit_put_object(8192).await.unwrap(),
        ForegroundWriteAdmission::Admitted(_)
    ));
    assert_eq!(
        store
            .get_object_info(&bucket, "object", &ObjectOptions::default())
            .await
            .unwrap()
            .size,
        8192
    );
}

#[tokio::test(start_paused = true)]
async fn pooled_upload_exhaustion_falls_back_to_unpooled_and_recovers_after_stall() {
    use futures::poll;
    use rustfs_io_core::BytesPoolConfig;
    use tokio_stream::wrappers::UnboundedReceiverStream;
    let pool = BytesPool::with_config(BytesPoolConfig {
        small_max: 1,
        ..Default::default()
    });
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
    let (chunks, _) = super::super::native_body::BodyChunks::new(super::super::native_body::from_io_stream(
        UnboundedReceiverStream::new(receiver),
    ));
    let (body, _control) = super::super::request_body::guard_native_upload_progress(
        Box::new(chunks),
        Duration::ZERO,
        "bucket",
        "object",
        "request",
        8192,
    );
    let mut owner = Box::pin(read_small_put_body_exact_pooled(
        StreamReader::new(body.map(|item| item.map_err(s3s_body_error_to_io))),
        8192,
        &pool,
    ));
    assert!(poll!(owner.as_mut()).is_pending());
    let fallback = read_small_put_body_exact_pooled(std::io::Cursor::new(vec![0; 8192]), 8192, &pool)
        .await
        .expect("a full pool hands out an unpooled buffer instead of refusing");
    assert_eq!(&fallback[..], &[0; 8192]);
    drop(fallback);
    assert!(pool.try_acquire_buffer(8192).is_none(), "the unpooled buffer never touched pool capacity");
    for _ in 0..5 {
        tokio::time::advance(Duration::from_secs(10)).await;
        sender.send(Ok(Bytes::from_static(b"x"))).unwrap();
        assert!(poll!(owner.as_mut()).is_pending());
        assert!(pool.try_acquire_buffer(8192).is_none());
    }
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(owner.await.err().expect("trickle must expire").code(), &OwnedS3ErrorCode::RequestTimeout);
    let healthy = read_small_put_body_exact_pooled(std::io::Cursor::new(vec![1; 8192]), 8192, &pool)
        .await
        .expect("timed-out buffer must be reusable");
    assert_eq!(&healthy[..], &[1; 8192]);
    assert!(pool.try_acquire_buffer(8192).is_none(), "commit reader still owns capacity");
    drop(healthy);
    assert!(pool.try_acquire_buffer(8192).is_some());
}

#[tokio::test]
async fn read_small_put_body_exact_pooled_reads_exact_bytes_without_prefill() {
    let pool = get_concurrency_manager().bytes_pool();
    let initialized_lengths = Arc::new(Mutex::new(Vec::new()));
    let body = InitializedLengthProbe {
        data: std::io::Cursor::new(b"hello".to_vec()),
        initialized_lengths: Arc::clone(&initialized_lengths),
    };

    let buffer = read_small_put_body_exact_pooled(body, 5, pool.as_ref())
        .await
        .expect("pooled exact read should succeed");

    assert_eq!(&buffer[..5], b"hello");
    assert_eq!(buffer.len(), 5);
    assert_eq!(
        initialized_lengths
            .lock()
            .expect("initialized-length probe lock should not poison")[0],
        0,
        "the first pooled body read must use uninitialized spare capacity rather than a zero-filled slice"
    );
}

#[tokio::test]
async fn read_small_put_body_exact_pooled_rejects_short_body() {
    let pool = get_concurrency_manager().bytes_pool();
    let body = std::io::Cursor::new(b"hell".to_vec());

    let err = match read_small_put_body_exact_pooled(body, 5, pool.as_ref()).await {
        Ok(_) => panic!("short pooled body should fail"),
        Err(err) => err,
    };

    assert_eq!(err.code(), &OwnedS3ErrorCode::IncompleteBody);
}

#[tokio::test]
async fn read_small_put_body_exact_pooled_rejects_extra_body() {
    let pool = get_concurrency_manager().bytes_pool();
    let body = std::io::Cursor::new(b"hello!".to_vec());

    let err = match read_small_put_body_exact_pooled(body, 5, pool.as_ref()).await {
        Ok(_) => panic!("extra pooled body should fail"),
        Err(err) => err,
    };

    assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
}

#[tokio::test]
async fn read_small_put_body_exact_direct_reads_exact_bytes_without_prefill() {
    let body = std::io::Cursor::new(b"hello".to_vec());
    let reader = read_small_put_body_exact_direct(body, 5)
        .await
        .expect("direct exact read should succeed");

    assert_eq!(reader.get_ref().as_slice(), b"hello");
    assert_eq!(reader.get_ref().len(), 5);
}

#[tokio::test]
async fn read_small_put_body_exact_direct_rejects_short_and_extra_bodies() {
    let short = read_small_put_body_exact_direct(std::io::Cursor::new(b"hell".to_vec()), 5)
        .await
        .expect_err("short direct body should fail");
    assert_eq!(short.code(), &OwnedS3ErrorCode::IncompleteBody);

    let extra = read_small_put_body_exact_direct(std::io::Cursor::new(b"hello!".to_vec()), 5)
        .await
        .expect_err("extra direct body should fail");
    assert_eq!(extra.code(), &OwnedS3ErrorCode::UnexpectedContent);
}

#[tokio::test]
async fn streaming_put_hash_reader_rejects_extra_byte_at_eager_boundary() {
    use tokio::io::AsyncReadExt;

    let declared_size = 512 * 1024;
    let declared_size_i64 = i64::try_from(declared_size).expect("test size should fit i64");
    let mut reader = HashReader::from_stream(
        std::io::Cursor::new(vec![0x5a; declared_size + 1]),
        declared_size_i64,
        declared_size_i64,
        None,
        None,
        false,
    )
    .expect("streaming PUT hash reader should be constructed");
    let mut body = Vec::new();

    let err = reader
        .read_to_end(&mut body)
        .await
        .expect_err("streaming PUT must reject a body larger than Content-Length");

    assert!(
        err.to_string().contains("more bytes than specified"),
        "unexpected extra-body error: {err}"
    );
    assert_eq!(body.len(), declared_size);
}

#[tokio::test]
async fn read_small_put_body_exact_direct_handles_empty_body_boundary() {
    let empty = read_small_put_body_exact_direct(std::io::Cursor::new(Vec::<u8>::new()), 0)
        .await
        .expect("empty direct body should succeed");
    assert!(empty.get_ref().is_empty());

    let extra = read_small_put_body_exact_direct(std::io::Cursor::new(vec![1u8]), 0)
        .await
        .expect_err("non-empty body declared as empty should fail");
    assert_eq!(extra.code(), &OwnedS3ErrorCode::UnexpectedContent);
}

#[tokio::test]
async fn read_small_put_body_exact_direct_rejects_error_after_partial_read() {
    struct PartialThenError {
        delivered_prefix: bool,
    }

    impl AsyncRead for PartialThenError {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            if self.delivered_prefix {
                return Poll::Ready(Err(std::io::Error::other("body read failed")));
            }

            self.delivered_prefix = true;
            buf.put_slice(b"he");
            Poll::Ready(Ok(()))
        }
    }

    let err = read_small_put_body_exact_direct(PartialThenError { delivered_prefix: false }, 5)
        .await
        .expect_err("a partial body followed by an I/O error must fail");

    assert_eq!(err.code(), &OwnedS3ErrorCode::InternalError);
}

#[tokio::test]
async fn read_small_put_body_exact_direct_accepts_fragmented_body() {
    let reader = read_small_put_body_exact_direct(
        FragmentedBody {
            data: std::io::Cursor::new(b"hello".to_vec()),
        },
        5,
    )
    .await
    .expect("a fragmented exact-length body should succeed");

    assert_eq!(reader.get_ref().as_slice(), b"hello");
}

#[tokio::test]
async fn read_small_put_body_exact_direct_rejects_fragmented_extra_body() {
    let err = read_small_put_body_exact_direct(
        FragmentedBody {
            data: std::io::Cursor::new(b"hello!".to_vec()),
        },
        5,
    )
    .await
    .expect_err("a fragmented body longer than declared must fail");

    assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
}

#[tokio::test]
async fn read_small_put_body_exact_direct_reads_into_uninitialized_spare_capacity() {
    let initialized_lengths = Arc::new(Mutex::new(Vec::new()));
    let body = InitializedLengthProbe {
        data: std::io::Cursor::new(b"hello".to_vec()),
        initialized_lengths: Arc::clone(&initialized_lengths),
    };

    let reader = read_small_put_body_exact_direct(body, 5)
        .await
        .expect("direct exact read should succeed");

    assert_eq!(reader.get_ref().as_slice(), b"hello");
    assert_eq!(
        initialized_lengths
            .lock()
            .expect("initialized-length probe lock should not poison")[0],
        0,
        "the first body read must use uninitialized spare capacity rather than a zero-filled slice"
    );
}

#[tokio::test]
async fn read_zero_copy_put_body_exact_reads_chunked_body() {
    use tokio::io::AsyncReadExt;

    let body = futures::stream::iter(vec![
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"hello ")),
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"world")),
    ]);

    let mut reader = read_zero_copy_put_body_exact(body, 11, false)
        .await
        .expect("zero-copy eager body read should succeed");
    let mut out = Vec::new();
    reader
        .read_to_end(&mut out)
        .await
        .expect("chunked bytes reader should be readable");

    assert_eq!(out, b"hello world");
}

#[tokio::test]
async fn read_zero_copy_put_body_exact_rejects_extra_bytes() {
    let body = futures::stream::iter(vec![
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"hello")),
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"!")),
    ]);

    let err = match read_zero_copy_put_body_exact(body, 5, false).await {
        Ok(_) => panic!("extra bytes should fail"),
        Err(err) => err,
    };

    assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
}

#[tokio::test]
async fn pooled_buffer_reader_keeps_buffer_alive_until_consumed() {
    use tokio::io::AsyncReadExt;

    let pool = get_concurrency_manager().bytes_pool();
    let body = std::io::Cursor::new(b"hello".to_vec());
    let buffer = read_small_put_body_exact_pooled(body, 5, pool.as_ref())
        .await
        .expect("pooled exact read should succeed");
    let mut reader = PooledBufferReader::new(buffer, 5);
    let mut out = Vec::new();

    reader.read_to_end(&mut out).await.expect("pooled reader should be readable");

    assert_eq!(out, b"hello");
}

#[test]
fn should_use_zero_copy_allows_large_unencrypted_binary_objects() {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));

    assert!(should_use_zero_copy(2 * 1024 * 1024, &headers));
}

#[tokio::test]
async fn post_object_metadata_cannot_dispatch_legacy_archive_extraction() {
    let input = PutObjectWriteInput::default();
    let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), HeaderMap::new(), http::Extensions::new());
    let err = Box::pin(DefaultObjectUsecase::without_context().execute_put_object_extract_owned(envelope, input))
        .await
        .expect_err("a legacy form cannot authorize archive replay");
    assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
}

#[tokio::test]
async fn execute_put_object_rejects_post_object_etag_if_none_match_header() {
    let input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "test-key".to_owned(),
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("\"different-etag\""));

    let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
    let usecase = DefaultObjectUsecase::without_context();
    let err = Box::pin(usecase.execute_put_object(envelope, input))
        .await
        .expect_err("POST header-only ETag precondition must fail before storage access");
    assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
}

#[tokio::test]
async fn gateway_post_archive_is_refused_before_body_on_both_internal_paths() {
    for direct_extract in [false, true] {
        let (body, polls) = PollCountingBody::native_body();
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "archive.tar".to_owned(),
            body: Some(body),
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
        // POST `/`, the snowball header, and the post-object marker. Credentials, region, and service stay absent.
        let mut envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
        assert!(!envelope.is_gateway_post(), "legacy provenance must remain distinct");
        envelope.mark_gateway_post();
        assert!(envelope.fork_for_authorization().is_gateway_post());
        let usecase = DefaultObjectUsecase::without_context();
        let result = if direct_extract {
            Box::pin(usecase.execute_put_object_extract_owned(envelope, input)).await
        } else {
            Box::pin(usecase.execute_put_object(envelope, input)).await
        };
        let error = result.expect_err("unbound gateway archive must be refused");
        assert_eq!(error.code().as_str(), "NotImplemented", "direct={direct_extract}");
        assert_eq!(
            polls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "direct={direct_extract}: refused archive must not poll its body"
        );
    }
}

#[tokio::test]
async fn execute_put_object_rejects_post_object_sse_kms_from_input() {
    let input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "test-key".to_owned(),
        server_side_encryption: Some("aws:kms".to_owned()),
        ..Default::default()
    };

    let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), HeaderMap::new(), http::Extensions::new());
    let usecase = DefaultObjectUsecase::without_context();

    let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
    assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
}

#[tokio::test]
async fn execute_put_object_rejects_extract_sse_kms() {
    let input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "archive.tar".to_owned(),
        server_side_encryption: Some("aws:kms".to_owned()),
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));

    let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new());
    let usecase = DefaultObjectUsecase::without_context();

    let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
    assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
}

#[tokio::test]
async fn execute_put_object_extract_rejects_invalid_storage_class() {
    let input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "archive.tar".to_owned(),
        storage_class: Some("INVALID".to_owned()),
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));

    let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new());
    let usecase = DefaultObjectUsecase::without_context();

    let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
    assert_eq!(err.code(), &OwnedS3ErrorCode::InvalidStorageClass);
}

/// issue #7596: a single PUT whose declared length exceeds the 5 GiB
/// ceiling must be rejected from the headers, before any body byte is
/// requested.
#[tokio::test]
async fn execute_put_object_rejects_oversize_content_length_before_reading_the_body() {
    let ceiling = i64::try_from(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE).expect("ceiling fits i64");
    let polls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let body_polls = std::sync::Arc::clone(&polls);
    let body = super::super::native_body::from_io_stream(futures::stream::repeat_with(move || {
        body_polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Bytes::from_static(b"x"))
    }));
    // Same facts `from_legacy` carried. Checksums, SSE, metadata, and trailers stay absent.
    let input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "huge.bin".to_owned(),
        body: Some(body),
        content_length: Some(ceiling + 1),
        ..Default::default()
    };
    let usecase = DefaultObjectUsecase::without_context();

    let err = Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
        .await
        .unwrap_err();
    assert_eq!(err.code(), &OwnedS3ErrorCode::EntityTooLarge);
    assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 0, "body must not be polled");
}

/// Admission uses the logical object size, not the wire length: a signed
/// aws-chunked request whose framed `Content-Length` exceeds the cap but
/// whose decoded length is within it must not be rejected as oversize,
/// while a decoded length above the cap must be.
#[tokio::test]
async fn execute_put_object_oversize_admission_uses_decoded_length_for_aws_chunked() {
    let ceiling = i64::try_from(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE).expect("ceiling fits i64");
    let framing_overhead = 1_000_000;

    for (decoded, expect_too_large) in [(ceiling, false), (ceiling + 1, true)] {
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let body_polls = Arc::clone(&polls);
        let body = super::super::native_body::from_io_stream(futures::stream::repeat_with(move || {
            body_polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Bytes::from_static(b"x"))
        }));
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "huge.bin".to_owned(),
            body: Some(body),
            content_length: Some(decoded + framing_overhead),
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_ENCODING, HeaderValue::from_static("aws-chunked"));
        headers.insert(
            HeaderName::from_static("x-amz-content-sha256"),
            HeaderValue::from_static("STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
        );
        headers.insert(
            HeaderName::from_static("x-amz-decoded-content-length"),
            HeaderValue::from_str(&decoded.to_string()).unwrap(),
        );
        let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new());
        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
        if expect_too_large {
            assert_eq!(err.code(), &OwnedS3ErrorCode::EntityTooLarge, "decoded {decoded}");
            assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 0, "body must not be polled");
        } else {
            assert_ne!(
                err.code(),
                &OwnedS3ErrorCode::EntityTooLarge,
                "framed wire length above the cap must not reject a decoded length at the cap"
            );
        }
    }
}

#[tokio::test]
async fn execute_put_object_rejects_post_object_sse_kms_from_headers() {
    let input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "test-key".to_owned(),
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SERVER_SIDE_ENCRYPTION, HeaderValue::from_static("aws:kms"));

    let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
    let usecase = DefaultObjectUsecase::without_context();

    let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
    assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
}

#[tokio::test]
async fn execute_put_object_rejects_post_object_sse_kms_key_id_header() {
    let input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "test-key".to_owned(),
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID, HeaderValue::from_static("test-kms-key-id"));

    let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
    let usecase = DefaultObjectUsecase::without_context();

    let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
    assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
}

#[tokio::test]
async fn execute_put_object_rejects_post_object_unsigned_wire_sse_headers() {
    let key_b64 = base64_simd::STANDARD.encode_to_string([0x11_u8; 32]);
    let key_md5 = base64_simd::STANDARD.encode_to_string(Md5::digest([0x11_u8; 32]));
    let cases: &[(&str, Vec<(&str, &str)>)] = &[
        ("sse-s3", vec![("x-amz-server-side-encryption", "AES256")]),
        (
            "sse-c",
            vec![
                ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
                ("x-amz-server-side-encryption-customer-key", key_b64.as_str()),
                ("x-amz-server-side-encryption-customer-key-md5", key_md5.as_str()),
            ],
        ),
        ("sse-context", vec![("x-amz-server-side-encryption-context", "e30=")]),
        ("sse-bucket-key", vec![("x-amz-server-side-encryption-bucket-key-enabled", "true")]),
    ];
    let usecase = DefaultObjectUsecase::without_context();

    for (label, wire_headers) in cases {
        let mut headers = HeaderMap::new();
        for (name, value) in wire_headers {
            headers.insert(
                HeaderName::from_bytes(name.as_bytes()).expect("header name"),
                HeaderValue::from_str(value).expect("header value"),
            );
        }
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            ..Default::default()
        };
        let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers.clone(), http::Extensions::new());
        let err = Box::pin(usecase.execute_put_object(envelope, input))
            .await
            .expect_err("unsigned wire SSE on POST must be rejected, not downgraded");
        assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied, "{label}");

        // Even when the form specifies SSE-S3, additional unsigned wire SSE headers must be rejected.
        let combined_input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            server_side_encryption: Some("AES256".to_owned()),
            ..Default::default()
        };
        let mut gateway_envelope = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::POST,
                uri: http::Uri::from_static("/"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            http::Extensions::new(),
        );
        gateway_envelope.mark_gateway_post();
        let err = Box::pin(usecase.execute_put_object(gateway_envelope, combined_input))
            .await
            .expect_err("wire SSE alongside form SSE must be rejected");
        assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied, "{label} (gateway)");
    }

    // Positive control: form-supplied SSE-S3 without wire SSE headers passes the POST wire-SSE guard.
    let form_sse_input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "test-key".to_owned(),
        server_side_encryption: Some("AES256".to_owned()),
        ..Default::default()
    };
    let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), HeaderMap::new(), http::Extensions::new());
    let err = Box::pin(usecase.execute_put_object(envelope, form_sse_input))
        .await
        .expect_err("without_context stops at missing body");
    assert_eq!(err.code(), &OwnedS3ErrorCode::IncompleteBody);

    // Positive control: PUT keeps honoring signed wire SSE headers.
    let mut put_headers = HeaderMap::new();
    put_headers.insert(AMZ_SERVER_SIDE_ENCRYPTION, HeaderValue::from_static("AES256"));
    let put_input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "test-key".to_owned(),
        ..Default::default()
    };
    let put_envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), put_headers, http::Extensions::new());
    let err = Box::pin(usecase.execute_put_object(put_envelope, put_input))
        .await
        .expect_err("without_context stops at missing body");
    assert_eq!(err.code(), &OwnedS3ErrorCode::IncompleteBody);
}

#[tokio::test]
#[serial_test::serial]
async fn execute_put_object_post_ignores_wire_lock_and_content_headers_without_projection() {
    use crate::app::storage_api::test::bucket::metadata::OBJECT_LOCK_CONFIG;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_store_test_context().await;
    let bucket = format!("post-wire-lock-{}", Uuid::new_v4());
    store
        .make_bucket(
            &bucket,
            &MakeBucketOptions {
                lock_enabled: true,
                versioning_enabled: true,
                ..Default::default()
            },
        )
        .await
        .expect("create object-lock bucket");
    metadata_sys::update(
        &bucket,
        OBJECT_LOCK_CONFIG,
        b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days></DefaultRetention></Rule></ObjectLockConfiguration>".to_vec(),
    )
    .await
    .expect("install bucket default retention");

    let mut headers = HeaderMap::new();
    headers.insert(AMZ_OBJECT_LOCK_MODE_LOWER, HeaderValue::from_static("GOVERNANCE"));
    headers.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, HeaderValue::from_static("2000-01-01T00:00:00Z"));
    headers.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, HeaderValue::from_static("ON"));
    headers.insert("content-disposition", HeaderValue::from_static("inline"));
    headers.insert("cache-control", HeaderValue::from_static("no-store"));
    headers.insert("x-amz-tagging", HeaderValue::from_static("injected=wire"));

    let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
    let input = put_bytes(bucket.clone(), "post-object.txt", Bytes::from_static(b"hello"));
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    Box::pin(usecase.execute_put_object(envelope, input))
        .await
        .expect("POST upload should commit with bucket defaults");

    let stored = store
        .get_object_info(&bucket, "post-object.txt", &ObjectOptions::default())
        .await
        .expect("read stored POST object");
    assert!(!stored.user_defined.contains_key("content-disposition"));
    assert!(!stored.user_defined.contains_key("cache-control"));
    assert!(!stored.user_defined.contains_key(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER));
    assert!(stored.user_tags.is_empty(), "wire tags must not persist: {}", stored.user_tags);
    assert_eq!(
        stored.user_defined.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str),
        Some("COMPLIANCE"),
        "bucket default retention mode must not be suppressed by wire headers"
    );
    let retain_until = stored
        .user_defined
        .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
        .expect("bucket default retain-until date");
    let parsed = time::OffsetDateTime::parse(retain_until, &time::format_description::well_known::Rfc3339)
        .expect("valid RFC3339 default retain-until date");
    assert!(
        parsed > time::OffsetDateTime::now_utc(),
        "wire past retain-until date must not suppress bucket default retention: {retain_until}"
    );
}

#[tokio::test]
async fn execute_put_object_rejects_invalid_storage_class() {
    // Same facts `from_legacy` carried. Body, checksums, SSE, metadata, and trailers stay absent.
    let input = PutObjectWriteInput {
        bucket: "test-bucket".to_owned(),
        key: "test-key".to_owned(),
        storage_class: Some("INVALID-STORAGE-CLASS".to_owned()),
        ..Default::default()
    };

    let usecase = DefaultObjectUsecase::without_context();

    let err = Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
        .await
        .unwrap_err();
    assert_eq!(err.code(), &OwnedS3ErrorCode::InvalidStorageClass);
}

// https://github.com/rustfs/backlog/issues/1311 — bucket-quota admission must run against the authoritative
// decoded/plain object length, never the aws-chunked wire Content-Length, and must reject negative/unknown lengths.
// https://github.com/rustfs/backlog/issues/1336 — but Content-Encoding: aws-chunked alone is only a declared
// encoding: without a STREAMING-* payload the body is unframed and the wire Content-Length is authoritative.
fn aws_chunked_headers(decoded_len: Option<&str>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(http::header::CONTENT_ENCODING, HeaderValue::from_static("aws-chunked"));
    if let Some(decoded) = decoded_len {
        headers.insert(
            HeaderName::from_bytes(AMZ_DECODED_CONTENT_LENGTH.as_bytes()).unwrap(),
            HeaderValue::from_str(decoded).unwrap(),
        );
    }
    headers
}

fn streaming_headers(decoded_len: Option<&str>) -> HeaderMap {
    let mut headers = aws_chunked_headers(decoded_len);
    headers.insert(
        HeaderName::from_bytes(AMZ_CONTENT_SHA256.as_bytes()).unwrap(),
        HeaderValue::from_static("STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
    );
    headers
}

#[test]
fn authoritative_size_prefers_aws_chunked_decoded_over_wire_content_length() {
    // Wire Content-Length (chunk framing) differs from the decoded object length; the decoded length wins.
    let headers = streaming_headers(Some("1000"));
    let size = resolve_put_object_authoritative_size(&headers, Some(1088)).expect("decoded length is authoritative");
    assert_eq!(
        size, 1000,
        "aws-chunked admission must use the decoded object length, not the framed wire length"
    );

    // A declared-only aws-chunked request that still carries a decoded length behaves the same.
    let headers = aws_chunked_headers(Some("1000"));
    let size = resolve_put_object_authoritative_size(&headers, Some(1088)).expect("decoded length is authoritative");
    assert_eq!(size, 1000);
}

#[test]
fn authoritative_size_streaming_without_content_encoding_uses_decoded_length() {
    // A streaming payload signals framing via x-amz-content-sha256 alone; Content-Encoding is optional.
    let mut headers = HeaderMap::new();
    headers.insert(
        HeaderName::from_bytes(AMZ_CONTENT_SHA256.as_bytes()).unwrap(),
        HeaderValue::from_static("STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
    );
    headers.insert(
        HeaderName::from_bytes(AMZ_DECODED_CONTENT_LENGTH.as_bytes()).unwrap(),
        HeaderValue::from_static("1000"),
    );
    let size = resolve_put_object_authoritative_size(&headers, Some(1088)).expect("decoded length is authoritative");
    assert_eq!(
        size, 1000,
        "a streaming payload without Content-Encoding must still use the decoded length"
    );
}

#[test]
fn authoritative_size_rejects_framed_body_without_decoded_length() {
    // A genuinely framed upload without x-amz-decoded-content-length has no authoritative size;
    // the framed wire length must NOT be a fallback.
    let headers = streaming_headers(None);
    let err = resolve_put_object_authoritative_size(&headers, Some(1088))
        .expect_err("framed upload without decoded length must be rejected");
    assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);

    // ... even when the wire Content-Length is also absent.
    let err =
        resolve_put_object_authoritative_size(&headers, None).expect_err("framed upload without any length must be rejected");
    assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
}

#[test]
fn authoritative_size_declared_aws_chunked_without_streaming_uses_wire_content_length() {
    // backlog#1336: an SDK PUT that merely declares Content-Encoding: aws-chunked (issue #1857
    // clients) has an unframed body and no decoded length; the wire Content-Length is the real
    // object size and the request must be admitted, not rejected with UnexpectedContent.
    let headers = aws_chunked_headers(None);
    let size = resolve_put_object_authoritative_size(&headers, Some(1088))
        .expect("declared-only aws-chunked must fall back to the wire Content-Length");
    assert_eq!(size, 1088);

    // Same for a combined declared encoding (aws-chunked,gzip).
    let mut headers = HeaderMap::new();
    headers.insert(http::header::CONTENT_ENCODING, HeaderValue::from_static("aws-chunked,gzip"));
    let size = resolve_put_object_authoritative_size(&headers, Some(2048))
        .expect("declared-only aws-chunked,gzip must fall back to the wire Content-Length");
    assert_eq!(size, 2048);

    // Without any length information it is still rejected.
    let headers = aws_chunked_headers(None);
    let err = resolve_put_object_authoritative_size(&headers, None)
        .expect_err("declared-only aws-chunked with no length at all must be rejected");
    assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
}

#[test]
fn authoritative_size_plain_put_uses_content_length() {
    let headers = HeaderMap::new();
    let size = resolve_put_object_authoritative_size(&headers, Some(4096)).expect("plain PUT uses Content-Length");
    assert_eq!(size, 4096);
}

#[test]
fn authoritative_size_plain_put_falls_back_to_decoded_length() {
    // Non-chunked request that only surfaced an explicit decoded length.
    let mut headers = HeaderMap::new();
    headers.insert(
        HeaderName::from_bytes(AMZ_DECODED_CONTENT_LENGTH.as_bytes()).unwrap(),
        HeaderValue::from_static("2048"),
    );
    let size = resolve_put_object_authoritative_size(&headers, None).expect("decoded length is the fallback");
    assert_eq!(size, 2048);
}

#[test]
fn authoritative_size_rejects_unknown_length() {
    let headers = HeaderMap::new();
    let err = resolve_put_object_authoritative_size(&headers, None).expect_err("no length information must be rejected");
    assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
    assert_eq!(err.message(), Some("This request does not support content."));
    assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));
}

#[test]
fn authoritative_size_rejects_negative_length() {
    // A negative decoded length would wrap to an enormous unsigned size for quota/buffer sizing; reject it.
    let headers = aws_chunked_headers(Some("-1"));
    let err = resolve_put_object_authoritative_size(&headers, Some(64)).expect_err("negative decoded length must be rejected");
    assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);

    let plain = HeaderMap::new();
    let err = resolve_put_object_authoritative_size(&plain, Some(-100)).expect_err("negative Content-Length must be rejected");
    assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
}

#[test]
fn authoritative_size_accepts_exact_and_rejects_negative_boundary() {
    // Exact zero-length object is admissible (the over-by-1/exact-limit boundary is enforced by the quota checker on this value).
    let headers = aws_chunked_headers(Some("0"));
    assert_eq!(
        resolve_put_object_authoritative_size(&headers, Some(87)).expect("zero-length decoded is valid"),
        0
    );
}

async fn install_bucket_default_sse_for_test(bucket: &str, algorithm: &'static str, kms_key_id: Option<&str>) {
    use crate::app::storage_api::test::bucket::utils::serialize;
    use crate::app::storage_api::test::{get_global_bucket_metadata_sys, set_bucket_metadata};

    let sys = get_global_bucket_metadata_sys().expect("bucket metadata system");
    let metadata = {
        let sys = sys.read().await;
        sys.get(bucket).await.expect("bucket metadata cached")
    };
    let mut metadata = (*metadata).clone();
    let config = ServerSideEncryptionConfiguration {
        rules: vec![ServerSideEncryptionRule {
            apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                sse_algorithm: algorithm.to_owned(),
                kms_master_key_id: kms_key_id.map(|id| id.to_string()),
            }),
            blocked_encryption_types: None,
            bucket_key_enabled: None,
        }],
    };
    metadata.encryption_config_xml = serialize(&config).expect("sse config serializes");
    metadata.sse_config = Some(config);
    set_bucket_metadata(bucket.to_string(), metadata)
        .await
        .expect("install bucket default SSE");
}

/// backlog#2368 B1: an SSE-C request suppresses the bucket default, the way
/// COPY already did. PUT passed a hard-coded `has_explicit_ssec = false`,
/// so the default filled in a managed algorithm and the request then failed
/// its own mutual-exclusion check — every bucket with default encryption
/// refused SSE-C outright.
#[tokio::test]
#[serial_test::serial]
async fn sse_c_put_is_accepted_on_a_bucket_with_default_encryption() {
    use md5::{Digest as _, Md5};

    let context = crate::storage::storage_api::bootstrap_instance_ctx();
    assert!(
        context.object_encryption_resolver().is_some(),
        "real SSE-C reads need the production encryption resolver"
    );

    for (algorithm, kms_key_id, prefix) in [
        ("AES256", None, "ssec-over-aes256-default"),
        ("aws:kms", Some("bucket-key"), "ssec-over-kms-default"),
    ] {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket(prefix, 1 << 20).await;
        install_bucket_default_sse_for_test(&bucket, algorithm, kms_key_id).await;

        let customer_key = [0x2a_u8; 32];
        let key_md5 = {
            let mut hasher = Md5::new();
            hasher.update(customer_key);
            base64_simd::STANDARD.encode_to_string(hasher.finalize())
        };
        let payload = Bytes::from_static(b"customer-key protected payload");
        let input = PutObjectWriteInput {
            sse_customer_algorithm: Some("AES256".to_string()),
            sse_customer_key: Some(base64_simd::STANDARD.encode_to_string(customer_key)),
            sse_customer_key_md5: Some(key_md5.clone()),
            ..put_bytes(bucket.clone(), "ledger.csv", payload.clone())
        };

        let usecase = DefaultObjectUsecase::from_global();
        let response = Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
            .await
            .unwrap_or_else(|err| panic!("a {algorithm} default bucket must accept an SSE-C PUT: {err:?}"));
        assert_eq!(response.server_side_encryption, None);
        assert_eq!(response.sse_customer_algorithm.as_deref(), Some("AES256"));
        assert_eq!(response.sse_customer_key_md5.as_deref(), Some(key_md5.as_str()));

        let encoded_key = base64_simd::STANDARD.encode_to_string(customer_key);
        let mut read_headers = HeaderMap::new();
        read_headers.insert("x-amz-server-side-encryption-customer-algorithm", HeaderValue::from_static("AES256"));
        read_headers.insert(
            "x-amz-server-side-encryption-customer-key",
            HeaderValue::from_str(&encoded_key).expect("encoded customer key is a valid header"),
        );
        read_headers.insert(
            "x-amz-server-side-encryption-customer-key-md5",
            HeaderValue::from_str(&key_md5).expect("customer key MD5 is a valid header"),
        );
        let head_input = rustfs_gateway_types::dto::HeadObjectInput {
            sse_customer_algorithm: Some("AES256".to_owned()),
            sse_customer_key: Some(SseCustomerKey::new(encoded_key.clone())),
            sse_customer_key_md5: Some(key_md5.clone()),
            ..head_object_input(&bucket, "ledger.csv", None)
        };
        let head = Box::pin(crate::app::test_seams::head_object_gateway(
            &usecase,
            head_envelope(read_headers.clone(), http::Extensions::new()),
            head_input,
        ))
        .await
        .expect("matching SSE-C key must authorize HEAD");
        assert_eq!(head.output.dto.server_side_encryption, None);
        assert_eq!(head.output.dto.sse_customer_algorithm.as_deref(), Some("AES256"));
        assert_eq!(head.output.dto.sse_customer_key_md5.as_deref(), Some(key_md5.as_str()));

        let get_input = rustfs_gateway_types::dto::GetObjectInput {
            sse_customer_algorithm: Some("AES256".to_owned()),
            sse_customer_key: Some(SseCustomerKey::new(encoded_key)),
            sse_customer_key_md5: Some(key_md5.clone()),
            ..get_object_input(&bucket, "ledger.csv", None)
        };
        let get = Box::pin(get_object_gateway(
            &usecase,
            get_envelope(read_headers, http::Extensions::new()),
            get_input,
        ))
        .await
        .expect("matching SSE-C key must authorize GET");
        assert_eq!(get.output.dto.server_side_encryption, None);
        assert_eq!(get.output.dto.sse_customer_algorithm.as_deref(), Some("AES256"));
        assert_eq!(get.output.dto.sse_customer_key_md5.as_deref(), Some(key_md5.as_str()));
        let body = get.output.body.expect("SSE-C GET must include the decrypted body");
        let plaintext = read_get_body(body).await;
        assert_eq!(plaintext, payload, "header classification must preserve the complete decrypted payload");

        let stored = store
            .get_object_info(&bucket, "ledger.csv", &ObjectOptions::default())
            .await
            .expect("the SSE-C object should be readable");
        assert!(
            stored
                .user_defined
                .keys()
                .any(|key| key.eq_ignore_ascii_case("x-amz-server-side-encryption-customer-algorithm")),
            "the object must be stored as SSE-C: {:?}",
            stored.user_defined
        );
        assert!(
            !stored
                .user_defined
                .keys()
                .any(|key| key.eq_ignore_ascii_case("x-amz-server-side-encryption-aws-kms-key-id")),
            "the bucket default must not attach a KMS key to an SSE-C object: {:?}",
            stored.user_defined
        );
        assert!(
            !stored.user_defined.values().any(|value| value == "aws:kms"),
            "the bucket default must not claim managed encryption on an SSE-C object: {:?}",
            stored.user_defined
        );
    }
}

/// The stored ETag form of a single-part customer-key object on an imported
/// drive set; a response shows its last 32 characters.
#[cfg(feature = "m-compatible")]
const SEALED_ETAG: &str = "20000f00ae1b28a996b85ecef920fb8da6843e2838328dbfef3a9a266201f27ee3f8c64555ea36a2196275c2261d745d";

#[cfg(feature = "m-compatible")]
struct SealedEtagObject {
    store: Arc<ECStore>,
    bucket: String,
    encoded_key: String,
    key_md5: String,
    payload: Bytes,
}

/// Writes `ledger.csv` under a customer key and gives it [`SEALED_ETAG`]
/// as its stored ETag, the way such an object arrives on an imported
/// drive set.
#[cfg(feature = "m-compatible")]
async fn customer_key_object_with_sealed_etag(bucket_prefix: &str) -> SealedEtagObject {
    use md5::{Digest as _, Md5};

    let context = crate::storage::storage_api::bootstrap_instance_ctx();
    assert!(
        context.object_encryption_resolver().is_some(),
        "real SSE-C reads need the production encryption resolver"
    );
    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket(bucket_prefix, 1 << 20).await;
    let object = "ledger.csv";

    let customer_key = [0x2a_u8; 32];
    let encoded_key = base64_simd::STANDARD.encode_to_string(customer_key);
    let key_md5 = {
        let mut hasher = Md5::new();
        hasher.update(customer_key);
        base64_simd::STANDARD.encode_to_string(hasher.finalize())
    };
    let payload = Bytes::from_static(b"customer-key protected payload");
    Box::pin(DefaultObjectUsecase::from_global().execute_put_object(
        method_only_put_envelope(),
        PutObjectWriteInput {
            sse_customer_algorithm: Some("AES256".to_string()),
            sse_customer_key: Some(encoded_key.clone()),
            sse_customer_key_md5: Some(key_md5.clone()),
            ..put_bytes(bucket.clone(), object, payload.clone())
        },
    ))
    .await
    .expect("SSE-C PUT");
    store
        .put_object_metadata(
            &bucket,
            object,
            &ObjectOptions {
                eval_metadata: Some(HashMap::from([("etag".to_owned(), SEALED_ETAG.to_owned())])),
                ..Default::default()
            },
        )
        .await
        .expect("store the sealed ETag form");
    let stored = store
        .get_object_info(&bucket, object, &ObjectOptions::default())
        .await
        .expect("stored object");
    assert_eq!(stored.etag.as_deref(), Some(SEALED_ETAG), "the fixture must reach the read path sealed");

    SealedEtagObject {
        store,
        bucket,
        encoded_key,
        key_md5,
        payload,
    }
}

/// A client can only send back the ETag a read answered with. Where the
/// stored ETag is sealed that is not the stored one, and a conditional GET
/// or HEAD has to compare the one the client holds: the ETag from HEAD
/// must satisfy `If-Match` and turn `If-None-Match` into a 304.
#[cfg(feature = "m-compatible")]
#[tokio::test]
#[serial_test::serial]
async fn etag_answered_by_head_round_trips_through_conditional_reads_of_a_sealed_etag() {
    const SEALED: &str = SEALED_ETAG;
    let SealedEtagObject {
        bucket,
        encoded_key,
        key_md5,
        payload,
        ..
    } = customer_key_object_with_sealed_etag("sealed-etag-round-trip").await;
    let object = "ledger.csv";
    let usecase = DefaultObjectUsecase::from_global();

    let read_headers = |condition: Option<(http::HeaderName, &str)>| {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-server-side-encryption-customer-algorithm", HeaderValue::from_static("AES256"));
        headers.insert(
            "x-amz-server-side-encryption-customer-key",
            HeaderValue::from_str(&encoded_key).expect("encoded customer key is a valid header"),
        );
        headers.insert(
            "x-amz-server-side-encryption-customer-key-md5",
            HeaderValue::from_str(&key_md5).expect("customer key MD5 is a valid header"),
        );
        if let Some((name, value)) = condition {
            let value = if name == http::header::IF_MATCH || name == http::header::IF_NONE_MATCH {
                format!("\"{value}\"")
            } else {
                value.to_owned()
            };
            headers.insert(name, HeaderValue::from_str(&value).expect("condition header"));
        }
        headers
    };
    let head = |condition: Option<(http::HeaderName, &'static str)>| {
        let input = rustfs_gateway_types::dto::HeadObjectInput {
            sse_customer_algorithm: Some("AES256".to_owned()),
            sse_customer_key: Some(SseCustomerKey::new(encoded_key.clone())),
            sse_customer_key_md5: Some(key_md5.clone()),
            ..head_object_input(&bucket, object, None)
        };
        let envelope = head_envelope(read_headers(condition), http::Extensions::new());
        let usecase = &usecase;
        async move { Box::pin(crate::app::test_seams::head_object_gateway(usecase, envelope, input)).await }
    };
    let get = |condition: Option<(http::HeaderName, &'static str)>| {
        let input = rustfs_gateway_types::dto::GetObjectInput {
            sse_customer_algorithm: Some("AES256".to_owned()),
            sse_customer_key: Some(SseCustomerKey::new(encoded_key.clone())),
            sse_customer_key_md5: Some(key_md5.clone()),
            ..get_object_input(&bucket, object, None)
        };
        let envelope = get_envelope(read_headers(condition), http::Extensions::new());
        let usecase = &usecase;
        async move { Box::pin(get_object_gateway(usecase, envelope, input)).await }
    };

    let answered: &'static str = Box::leak(
        head(None)
            .await
            .expect("unconditional HEAD")
            .output
            .etag
            .expect("HEAD answers with an ETag")
            .opaque
            .into_boxed_str(),
    );
    assert_eq!(
        answered,
        &SEALED[SEALED.len() - 32..],
        "HEAD answers with the presented ETag, not the stored form"
    );

    // If-Match with the ETag HEAD answered with: both reads go through.
    head(Some((http::header::IF_MATCH, answered)))
        .await
        .expect("HEAD If-Match with the ETag HEAD answered with");
    let matched = get(Some((http::header::IF_MATCH, answered)))
        .await
        .expect("GET If-Match with the ETag HEAD answered with");
    assert_eq!(matched.output.etag.as_ref().map(|etag| etag.opaque.as_str()), Some(answered));
    assert_eq!(read_get_body(matched.output.body.expect("GET body")).await, payload);

    // If-None-Match with it: both reads are a 304 that carries the same ETag.
    let quoted = format!("\"{answered}\"");
    for not_modified in [
        head(Some((http::header::IF_NONE_MATCH, answered))).await.err(),
        get(Some((http::header::IF_NONE_MATCH, answered))).await.err(),
    ] {
        let not_modified = not_modified.expect("If-None-Match with the ETag HEAD answered with is a 304");
        assert_eq!(not_modified.code(), &OwnedS3ErrorCode::NotModified);
        assert_eq!(not_modified.headers().expect("304 validators")["etag"], quoted.as_str());
    }

    // A date condition names no ETag, and its 304 still carries the ETag
    // HEAD answers with, not the stored form.
    let last_modified = head(None)
        .await
        .expect("unconditional HEAD")
        .output
        .dto
        .last_modified
        .expect("HEAD answers with Last-Modified");
    let http_date: &'static str = Box::leak(
        time::OffsetDateTime::from_unix_timestamp(last_modified.secs())
            .expect("Last-Modified is a valid time")
            .format(&super::super::RFC1123)
            .expect("HTTP date")
            .into_boxed_str(),
    );
    for not_modified in [
        head(Some((http::header::IF_MODIFIED_SINCE, http_date))).await.err(),
        get(Some((http::header::IF_MODIFIED_SINCE, http_date))).await.err(),
    ] {
        let not_modified = not_modified.expect("If-Modified-Since with the Last-Modified HEAD answered with is a 304");
        assert_eq!(not_modified.code(), &OwnedS3ErrorCode::NotModified);
        assert_eq!(not_modified.headers().expect("304 validators")["etag"], quoted.as_str());
    }

    // The stored form was never shown to a client and matches nothing.
    for precondition_failed in [
        head(Some((http::header::IF_MATCH, SEALED))).await.err(),
        get(Some((http::header::IF_MATCH, SEALED))).await.err(),
    ] {
        assert_eq!(
            precondition_failed.expect("If-Match with the stored form fails").code(),
            &OwnedS3ErrorCode::PreconditionFailed
        );
    }
    let unmatched = get(Some((http::header::IF_NONE_MATCH, SEALED)))
        .await
        .expect("If-None-Match with the stored form reads the object");
    assert_eq!(read_get_body(unmatched.output.body.expect("GET body")).await, payload);
}

/// The same holds for the source conditions of a copy: the ETag HEAD
/// answered with for the source satisfies `x-amz-copy-source-if-match` on
/// CopyObject and UploadPartCopy, and the stored form matches nothing.
#[cfg(feature = "m-compatible")]
#[tokio::test]
#[serial_test::serial]
async fn etag_answered_by_head_satisfies_copy_source_conditions_on_a_sealed_etag() {
    use super::super::{CopyObjectWriteInput, CopySourceCondition};
    use crate::app::multipart_usecase::{DefaultMultipartUsecase, UploadPartCopyWriteInput, UploadPartTarget};
    use crate::storage::storage_api::contract::multipart::MultipartOperations as _;
    use rustfs_gateway_types::CopySourceValue;

    let SealedEtagObject {
        store,
        bucket,
        encoded_key,
        key_md5,
        payload,
    } = customer_key_object_with_sealed_etag("sealed-etag-copy-source").await;
    let answered = &SEALED_ETAG[SEALED_ETAG.len() - 32..];
    let source = || CopySourceValue::Bucket {
        bucket: bucket.clone(),
        key: "ledger.csv".to_owned(),
        version_id: None,
    };
    let strong = |etag: &str| Some(CopySourceCondition::Strong(etag.to_owned()));

    let usecase = DefaultObjectUsecase::from_global();
    let copy = |destination: &'static str, if_match: Option<CopySourceCondition>, if_none_match: Option<CopySourceCondition>| {
        let input = CopyObjectWriteInput {
            bucket: bucket.clone(),
            key: destination.to_owned(),
            copy_source: Some(source()),
            copy_source_sse_customer_algorithm: Some("AES256".to_owned()),
            copy_source_sse_customer_key: Some(encoded_key.clone()),
            copy_source_sse_customer_key_md5: Some(key_md5.clone()),
            copy_source_if_match: if_match,
            copy_source_if_none_match: if_none_match,
            ..Default::default()
        };
        usecase.execute_copy_object_owned(method_only_put_envelope(), input)
    };
    copy("copied.csv", strong(answered), None)
        .await
        .expect("CopyObject with the ETag HEAD answered with for the source");
    let mut copied = store
        .get_object_reader(&bucket, "copied.csv", None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("copied object");
    let mut plaintext = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut copied.stream, &mut plaintext)
        .await
        .expect("copied body");
    assert_eq!(plaintext, payload, "the copy reads the source plaintext");
    for (refused, why) in [
        (copy("refused.csv", strong(SEALED_ETAG), None).await, "if-match with the stored form"),
        (copy("refused.csv", None, strong(answered)).await, "if-none-match with the answered ETag"),
    ] {
        let error = refused.err().unwrap_or_else(|| panic!("CopyObject must refuse {why}"));
        assert_eq!(error.code(), &OwnedS3ErrorCode::PreconditionFailed, "{why}");
    }

    let multipart = DefaultMultipartUsecase::from_global();
    let upload = store
        .new_multipart_upload(&bucket, "assembled.csv", &ObjectOptions::default())
        .await
        .expect("multipart upload");
    let copy_part = |if_match: Option<CopySourceCondition>, if_none_match: Option<CopySourceCondition>| {
        let input = UploadPartCopyWriteInput {
            target: UploadPartTarget::Legacy {
                bucket: bucket.clone(),
                key: "assembled.csv".to_owned(),
                upload_id: upload.upload_id.clone(),
            },
            part_number: 1,
            copy_source: source(),
            copy_source_range: None,
            copy_source_if_match: if_match,
            copy_source_if_none_match: if_none_match,
            copy_source_dates: Default::default(),
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            copy_source_sse_customer_algorithm: Some("AES256".to_owned()),
            copy_source_sse_customer_key: Some(encoded_key.clone()),
            copy_source_sse_customer_key_md5: Some(key_md5.clone()),
        };
        let multipart = &multipart;
        async move { Box::pin(multipart.execute_upload_part_copy_owned(method_only_put_envelope(), input)).await }
    };
    copy_part(strong(answered), None)
        .await
        .expect("UploadPartCopy with the ETag HEAD answered with for the source");
    for (refused, why) in [
        (copy_part(strong(SEALED_ETAG), None).await, "if-match with the stored form"),
        (copy_part(None, strong(answered)).await, "if-none-match with the answered ETag"),
    ] {
        let error = refused.err().unwrap_or_else(|| panic!("UploadPartCopy must refuse {why}"));
        assert_eq!(error.code(), &OwnedS3ErrorCode::PreconditionFailed, "{why}");
    }
}

#[tokio::test]
#[serial_test::serial]
async fn quota_rejects_ciphertext_replication_before_polling_the_body() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let (_store, bucket) =
        crate::app::gating_test_env::durable_quota_test_bucket("ciphertext-replication-early-reject", 4096).await;
    let body_polled = Arc::new(AtomicBool::new(false));
    let body_polled_in_stream = Arc::clone(&body_polled);
    let body = super::super::native_body::from_io_stream(futures::stream::once(async move {
        body_polled_in_stream.store(true, Ordering::Release);
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"ciphertext"))
    }));
    let input = PutObjectWriteInput {
        bucket,
        key: "object".to_owned(),
        body: Some(body),
        content_length: Some(10),
        ..Default::default()
    };
    let mut headers = HeaderMap::new();
    insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
    headers.insert(rustfs_utils::http::REPLICATION_SSEC_ALGORITHM_HEADER, HeaderValue::from_static("AES256"));
    let mut extensions = http::Extensions::new();
    extensions.insert(crate::storage::req_info::ReqInfo {
        replication_request_authorized: true,
        ..Default::default()
    });

    let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, extensions);
    let err = Box::pin(DefaultObjectUsecase::from_global().execute_put_object(envelope, input))
        .await
        .expect_err("quota-enabled ciphertext replication should fail at ingress");
    assert_eq!(err.code(), &OwnedS3ErrorCode::InvalidRequest);
    assert!(!body_polled.load(Ordering::Acquire), "rejected ciphertext body must not be consumed");
}

#[tokio::test]
#[serial_test::serial]
async fn legacy_quota_rejects_full_put_before_polling_the_body() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use std::sync::atomic::{AtomicBool, Ordering};

    const GI_B: u64 = 1024 * 1024 * 1024;
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
    let bucket = format!("legacy-quota-{}", Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create legacy quota test bucket");
    crate::app::storage_api::test::data_usage::seed_bucket_usage_memory_for_test(&bucket, 4 * GI_B).await;
    let metadata_sys = DefaultObjectUsecase::from_global()
        .bucket_metadata_sys()
        .expect("test app context should expose bucket metadata");
    QuotaChecker::new(metadata_sys)
        .set_quota_config(
            &bucket,
            BucketQuota {
                quota: Some(5 * GI_B),
                ..Default::default()
            },
        )
        .await
        .expect("configure legacy quota");

    let body_polled = Arc::new(AtomicBool::new(false));
    let body_polled_in_stream = Arc::clone(&body_polled);
    let body = super::super::native_body::from_io_stream(futures::stream::once(async move {
        body_polled_in_stream.store(true, Ordering::Release);
        Ok::<Bytes, std::io::Error>(Bytes::new())
    }));
    let input = PutObjectWriteInput {
        bucket,
        key: "object".to_string(),
        body: Some(body),
        content_length: Some(i64::try_from(2 * GI_B).expect("test size should fit i64")),
        ..Default::default()
    };

    let err = put_method_only(&DefaultObjectUsecase::from_global(), input)
        .await
        .expect_err("4 GiB used plus a 2 GiB PUT must exceed a 5 GiB legacy quota");
    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    assert!(!body_polled.load(Ordering::Acquire), "legacy quota rejection must not consume the body");
}

/// Regression (rustfs/backlog#2904, decision D3 in rustfs/backlog#2872): a
/// bucket admitted by the durable reservation ledger must accept a write
/// even when no scanner usage baseline exists anywhere, and the ledger
/// alone still refuses an over-limit write. Before the fix the checker's
/// `UsageUnavailable` was mapped to a retryable 503 for every PUT.
#[tokio::test]
#[serial_test::serial]
async fn durable_quota_put_succeeds_without_any_usage_baseline() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    const LIMIT: u64 = 1 << 20;
    let store = crate::app::gating_test_env::shared_gating_ecstore().await;
    crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
    let bucket = format!("durable-no-usage-{}", Uuid::new_v4().simple());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create durable quota test bucket");
    // Deliberately no usage seed: neither the memory cache nor a persisted
    // snapshot knows this bucket, so the scanner-side lookup fails.
    let metadata_sys = DefaultObjectUsecase::from_global()
        .bucket_metadata_sys()
        .expect("test app context should expose bucket metadata");
    QuotaChecker::new(metadata_sys)
        .set_quota_config(&bucket, BucketQuota::new(Some(LIMIT)))
        .await
        .expect("configure durable quota");
    crate::app::storage_api::test::set_disk::initialize_quota_ledger_for_test(Arc::clone(&store), &bucket)
        .await
        .expect("bootstrap authoritative quota usage");

    let payload = Bytes::from(vec![0x42; 1024]);
    let input = put_bytes(bucket.clone(), "fits", payload.clone());
    Box::pin(DefaultObjectUsecase::from_global().execute_put_object(method_only_put_envelope(), input))
        .await
        .expect("a ledger-admitted bucket must accept a write without scanner usage");

    let too_large = Bytes::from(vec![0x42; (LIMIT + 1) as usize]);
    let input = put_bytes(bucket, "too-large", too_large.clone());
    let err = Box::pin(DefaultObjectUsecase::from_global().execute_put_object(method_only_put_envelope(), input))
        .await
        .expect_err("the ledger must still reject a write above the quota limit");
    assert_eq!(err.code(), &OwnedS3ErrorCode::InvalidRequest);
}

#[tokio::test]
#[serial_test::serial]
async fn concurrent_puts_share_durable_bucket_quota_reservations() {
    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("concurrent-put-quota", 6000).await;

    let first_opts = ObjectOptions::default();
    let second_opts = ObjectOptions::default();
    let first_store = Arc::clone(&store);
    let first_bucket = bucket.clone();
    let first = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x73; 4096]);
        first_store.put_object(&first_bucket, "first", &mut reader, &first_opts).await
    });
    let second = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x74; 4096]);
        store.put_object(&bucket, "second", &mut reader, &second_opts).await
    });
    let (first, second) = tokio::join!(first, second);
    let first = first.expect("first PUT task should not panic");
    let second = second.expect("second PUT task should not panic");

    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    let denied = first.err().or_else(|| second.err()).expect("one PUT must be denied");
    assert!(matches!(
        denied,
        StorageError::QuotaExceeded {
            current: 4096,
            limit: 6000
        }
    ));
}

#[tokio::test]
#[serial_test::serial]
async fn concurrent_within_limit_puts_keep_independent_mutation_fences() {
    use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("concurrent-fence-quota", 8192).await;
    let first_barrier = PutObjectCommitBarrier::install(&bucket, "first", PutObjectCommitPause::BeforeQuotaRename);
    let second_barrier = PutObjectCommitBarrier::install(&bucket, "second", PutObjectCommitPause::BeforeQuotaRename);

    let first_store = Arc::clone(&store);
    let first_bucket = bucket.clone();
    let first = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x75; 4096]);
        first_store
            .put_object(&first_bucket, "first", &mut reader, &ObjectOptions::default())
            .await
    });
    let second_store = Arc::clone(&store);
    let second_bucket = bucket.clone();
    let second = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x76; 4096]);
        second_store
            .put_object(&second_bucket, "second", &mut reader, &ObjectOptions::default())
            .await
    });

    first_barrier.wait_until_paused().await;
    second_barrier.wait_until_paused().await;
    first_barrier.release();
    second_barrier.release();

    first
        .await
        .expect("first PUT task should not panic")
        .expect("first within-limit PUT should commit");
    second
        .await
        .expect("second PUT task should not panic")
        .expect("second within-limit PUT should commit");
}

#[tokio::test]
#[serial_test::serial]
async fn put_commits_after_quota_fleet_proof_loss_before_rename() {
    use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("rotated-proof-put-quota", 4096).await;
    let barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::BeforeQuotaRename);
    let put_store = Arc::clone(&store);
    let put_bucket = bucket.clone();
    let put = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x77; 4096]);
        put_store
            .put_object(&put_bucket, "object", &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;
    let _without_proof = crate::storage::storage_api::ecstore_notification::without_cross_pool_fence_fleet_proof_for_test();
    assert!(crate::storage::storage_api::ecstore_notification::acquire_cross_pool_fence_fleet_proof().is_none());
    barrier.release();

    put.await
        .expect("PUT task should not panic")
        .expect("fleet proof loss must not invalidate a live quota reservation and its disk fences");
    let stored = store
        .get_object_info(&bucket, "object", &ObjectOptions::default())
        .await
        .expect("the committed object must remain readable after fleet proof loss");
    assert_eq!(stored.size, 4096);
}

#[tokio::test]
#[serial_test::serial]
async fn data_movement_put_has_zero_quota_growth() {
    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("data-movement-put-quota", 0).await;
    let mut reader = PutObjReader::from_vec(vec![0x79; 4096]);
    let stored = store
        .put_object(
            &bucket,
            "object",
            &mut reader,
            &ObjectOptions {
                data_movement: true,
                ..Default::default()
            },
        )
        .await
        .expect("moving an already-accounted object between pools must have zero quota growth");
    assert_eq!(stored.size, 4096);
}

#[tokio::test]
#[serial_test::serial]
async fn cancelled_put_releases_durable_quota_reservation() {
    use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("cancelled-put-quota", 4096).await;

    let barrier = PutObjectCommitBarrier::install(&bucket, "cancelled", PutObjectCommitPause::AfterQuotaReservation);
    let cancelled_store = Arc::clone(&store);
    let cancelled_bucket = bucket.clone();
    let cancelled = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x51; 4096]);
        cancelled_store
            .put_object(&cancelled_bucket, "cancelled", &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;
    cancelled.abort();
    let cancelled_result = cancelled.await;
    assert!(cancelled_result.is_err(), "the paused request must be cancelled");
    drop(barrier);

    let mut replacement = PutObjReader::from_vec(vec![0x52; 4096]);
    store
        .put_object(&bucket, "replacement", &mut replacement, &ObjectOptions::default())
        .await
        .expect("cancelling before commit must release the complete reservation");
}

#[tokio::test]
#[serial_test::serial]
async fn cancelled_put_before_rename_releases_marked_quota_reservation() {
    use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("cancelled-spawned-put-quota", 4096).await;
    let commit_barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::BeforeQuotaRename);
    let first_store = Arc::clone(&store);
    let first_bucket = bucket.clone();
    let first = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x53; 4096]);
        first_store
            .put_object(&first_bucket, "object", &mut reader, &ObjectOptions::default())
            .await
    });
    commit_barrier.wait_until_paused().await;
    let mut denied = PutObjReader::from_vec(vec![0x54; 4096]);
    let error = store
        .put_object(&bucket, "replacement", &mut denied, &ObjectOptions::default())
        .await
        .expect_err("the live commit marker must still reserve the entire quota");
    assert!(matches!(error, StorageError::QuotaExceeded { .. }));
    first.abort();
    assert!(first.await.is_err(), "the outer request task must be cancelled");
    drop(commit_barrier);

    store
        .get_object_info(&bucket, "object", &ObjectOptions::default())
        .await
        .expect_err("cancelling before rename must not commit the object");
    // The owned pre-rename cancellation path proves no publication occurred,
    // releases the mutation fences, and aborts the reservation before unlock.
    let mut replacement = PutObjReader::from_vec(vec![0x54; 4096]);
    store
        .put_object(&bucket, "replacement", &mut replacement, &ObjectOptions::default())
        .await
        .expect("safe pre-rename rollback must release the marked reservation without a scan");
    let mut excess = PutObjReader::from_vec(vec![0x55]);
    let error = store
        .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
        .await
        .expect_err("the replacement must consume the reclaimed quota exactly once");
    assert!(matches!(
        error,
        StorageError::QuotaExceeded {
            current: 4096,
            limit: 4096
        }
    ));
}

#[tokio::test]
#[serial_test::serial]
async fn committed_put_survives_quota_ledger_settlement_failure() {
    use crate::app::storage_api::test::set_disk::{
        PutObjectCommitBarrier, PutObjectCommitPause, fail_next_quota_ledger_save_for_test,
    };

    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("settlement-failure-quota", 4096).await;
    let barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::BeforeQuotaRename);
    let put_store = Arc::clone(&store);
    let put_bucket = bucket.clone();
    let put = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x59; 4096]);
        put_store
            .put_object(&put_bucket, "object", &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;
    fail_next_quota_ledger_save_for_test();
    barrier.release();
    put.await
        .expect("PUT task should not panic")
        .expect("a post-commit ledger failure must not change the successful write result");
    let stored = store
        .get_object_info(&bucket, "object", &ObjectOptions::default())
        .await
        .expect("the committed object must remain visible");
    assert_eq!(stored.size, 4096);
}

#[tokio::test]
#[serial_test::serial]
async fn suspended_null_version_overwrite_uses_exact_quota_delta() {
    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("suspended-version-quota", 6200).await;
    let mut versioned_reader = PutObjReader::from_vec(vec![0x61; 4096]);
    store
        .put_object(
            &bucket,
            "object",
            &mut versioned_reader,
            &ObjectOptions {
                versioned: true,
                ..Default::default()
            },
        )
        .await
        .expect("write UUID version");

    for (size, byte) in [(1024, 0x62), (2048, 0x63)] {
        let mut reader = PutObjReader::from_vec(vec![byte; size]);
        store
            .put_object(
                &bucket,
                "object",
                &mut reader,
                &ObjectOptions {
                    version_suspended: true,
                    ..Default::default()
                },
            )
            .await
            .expect("suspended write should replace only the exact null version");
    }

    let mut excess = PutObjReader::from_vec(vec![0x64; 57]);
    let err = store
        .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
        .await
        .expect_err("UUID plus replacement null version must consume 6144 bytes");
    assert!(matches!(
        err,
        StorageError::QuotaExceeded {
            current: 6144,
            limit: 6200
        }
    ));
}

#[tokio::test]
#[serial_test::serial]
async fn durable_quota_reservation_observes_lowered_config_revision() {
    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("lowered-quota-revision", 8192).await;
    let mut initial = PutObjReader::from_vec(vec![0x71; 4096]);
    store
        .put_object(&bucket, "initial", &mut initial, &ObjectOptions::default())
        .await
        .expect("write under original quota");

    let metadata_sys = DefaultObjectUsecase::from_global()
        .bucket_metadata_sys()
        .expect("test app context should expose bucket metadata");
    QuotaChecker::new(metadata_sys)
        .set_quota_config(&bucket, BucketQuota::new(Some(4096)))
        .await
        .expect("lower bucket quota");
    crate::app::storage_api::test::set_disk::initialize_quota_ledger_for_test(Arc::clone(&store), &bucket)
        .await
        .expect("bootstrap authoritative quota usage");
    let mut excess = PutObjReader::from_vec(vec![0x72]);
    let err = store
        .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
        .await
        .expect_err("reservation must not use the stale larger quota revision");
    assert!(matches!(
        err,
        StorageError::QuotaExceeded {
            current: 4096,
            limit: 4096
        }
    ));
}

#[tokio::test]
#[serial_test::serial]
async fn quota_enable_waits_for_unlimited_commit() {
    use crate::app::storage_api::test::metadata_sys::ConfigWriteLockProbe;
    use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

    let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("quota-config-fence", 8192).await;
    let metadata_sys = DefaultObjectUsecase::from_global()
        .bucket_metadata_sys()
        .expect("test app context should expose bucket metadata");
    QuotaChecker::new(Arc::clone(&metadata_sys))
        .set_quota_config(&bucket, BucketQuota::new(None))
        .await
        .expect("clear quota before the fenced write");
    let barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::AfterQuotaReservation);
    let put_store = Arc::clone(&store);
    let put_bucket = bucket.clone();
    let put = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x73; 4096]);
        put_store
            .put_object(&put_bucket, "object", &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;

    let update_probe = ConfigWriteLockProbe::install(&bucket);
    let update_bucket = bucket.clone();
    let update = tokio::spawn(async move {
        QuotaChecker::new(metadata_sys)
            .set_quota_config(&update_bucket, BucketQuota::new(Some(0)))
            .await
    });
    update_probe.wait_until_attempted().await;
    assert!(
        !update.is_finished(),
        "quota mutation must wait for the reservation's metadata transaction guard"
    );

    barrier.release();
    put.await
        .expect("PUT task should not panic")
        .expect("the write linearized before the quota update must commit");
    update
        .await
        .expect("quota update task should not panic")
        .expect("quota update should proceed after commit");
    crate::app::storage_api::test::set_disk::initialize_quota_ledger_for_test(Arc::clone(&store), &bucket)
        .await
        .expect("bootstrap authoritative quota usage");

    let mut excess = PutObjReader::from_vec(vec![0x74]);
    let err = store
        .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
        .await
        .expect_err("writes after the zero-byte quota update must be denied");
    assert!(matches!(err, StorageError::QuotaExceeded { current: 4096, limit: 0 }));
}

#[tokio::test]
#[serial_test::serial]
async fn execute_put_object_refuses_a_bucket_whose_encryption_config_is_unreadable() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_store_test_context().await;
    let bucket = format!("put-sse-unreadable-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("unreadable-encryption PUT bucket must be created");
    install_unreadable_bucket_sse_config(&bucket).await;

    let payload = Bytes::from_static(b"an operator mandated encryption for this bucket");
    let input = put_bytes(bucket.clone(), object, payload.clone());
    let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

    let err = Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
        .await
        .expect_err("an unreadable bucket encryption configuration must refuse the write");

    assert_eq!(err.code(), &OwnedS3ErrorCode::ServiceUnavailable);
    let lookup_err = store
        .get_object_info(&bucket, object, &ObjectOptions::default())
        .await
        .expect_err("a refused PUT must not leave an object behind");
    assert!(is_err_object_not_found(&lookup_err), "{lookup_err}");
}

#[cfg(feature = "diagnostic-read-version-caller")]
#[test]
#[serial_test::serial]
fn diagnostic_s3_put_preserves_api_through_app_owner_and_tier_lookup() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use rustfs_io_metrics::s3_http_metrics::{S3HttpRequestGuard, current_s3_http_operation_name};

    const TEST: &str = "app::object::put::tests::diagnostic_s3_put_preserves_api_through_app_owner_and_tier_lookup";
    const CHILD: &str = "RUSTFS_TEST_PUT_DIAGNOSTIC_TIER_LOOKUP_CHILD";
    // Local disks normally reuse the rename result. Select the separate source lookup
    // before ecstore caches the setting, without changing other tests' write paths.
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", TEST, "--test-threads=1", "--color=never"])
            .env(CHILD, "1")
            .env("RUSTFS_PUT_TIER_FREE_VERSION_SOURCE_REUSE_RENAME_DATA", "false")
            .env("RUSTFS_PUT_TIER_FREE_VERSION_SOURCE_LOOKUP_COUNTERFACTUAL_SKIP", "false")
            .output()
            .expect("run isolated tier lookup");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.lines().any(|line| line.starts_with("test result: ok. 1 passed;")),
            "isolated tier lookup failed:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let (store, context) = runtime.block_on(Box::pin(real_store_test_context()));
    let bucket = format!("put-context-{}", Uuid::new_v4());
    runtime
        .block_on(Box::pin(store.make_bucket(&bucket, &MakeBucketOptions::default())))
        .expect("test bucket");
    let payload = Bytes::from_static(b"diagnostic PUT context");
    let slot = crate::app::runtime_sources::ServerContextSlot::new();
    assert!(slot.install(Arc::clone(&context)));
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    rustfs_io_metrics::set_get_stage_metrics_enabled(true);
    let mut request = S3HttpRequestGuard::new("PUT");
    metrics::with_local_recorder(&recorder, || {
        request.in_scope(|| {
            runtime.block_on(async {
                let gateway = crate::server::TestGateway::over(&context, slot);
                let response = Box::pin(gateway.signed(Method::PUT, &format!("/{bucket}/object.bin"), vec![], payload.clone()))
                    .await
                    .expect("signed PUT request");
                assert_eq!(response.status(), http::StatusCode::OK, "S3 PUT must commit");
                assert_eq!(current_s3_http_operation_name(), Some("s3:PutObject"));
                assert_eq!(crate::app::storage_api::diagnostic::current_read_version_entry_source(), None);
            })
        });
    });
    let context_rows = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, _, _, _)| key.key().name() == "rustfs_storage_diagnostic_context_transitions_total")
        .map(|(key, _, _, value)| {
            (
                key.key()
                    .labels()
                    .map(|l| (l.key().to_string(), l.value().to_string()))
                    .collect::<HashMap<_, _>>(),
                value,
            )
        })
        .collect::<Vec<_>>();
    for boundary in ["app_put_owner", "put_commit_owner", "tier_free_version_source_lookup"] {
        assert!(
            context_rows.iter().any(|(labels, value)| {
                labels.get("entry_source").map(String::as_str) == Some("app_put_owner")
                    && labels.get("boundary").map(String::as_str) == Some(boundary)
                    && labels.get("parent_api_operation").map(String::as_str) == Some("s3:PutObject")
                    && labels.get("child_api_operation").map(String::as_str) == Some("s3:PutObject")
                    && labels.get("api_context").map(String::as_str) == Some("preserved")
                    && matches!(value, DebugValue::Counter(count) if *count > 0)
            }),
            "actual S3 PUT boundary must preserve the parent API: {boundary}; {context_rows:?}"
        );
    }
    let info = runtime
        .block_on(Box::pin(store.get_object_info(&bucket, "object.bin", &ObjectOptions::default())))
        .expect("committed object");
    assert_eq!(info.size, i64::try_from(payload.len()).expect("payload length"));
    assert_eq!(current_s3_http_operation_name(), None);
    assert_eq!(crate::app::storage_api::diagnostic::current_read_version_entry_source(), None);
}

#[tokio::test]
#[serial_test::serial]
async fn execute_put_object_still_writes_plaintext_without_bucket_encryption() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_store_test_context().await;
    let bucket = format!("put-sse-absent-{}", Uuid::new_v4());
    let object = "object.bin";
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("plaintext PUT bucket must be created");

    let payload = Bytes::from_static(b"no default encryption is configured for this bucket");
    let input = put_bytes(bucket.clone(), object, payload.clone());
    let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

    Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
        .await
        .expect("a bucket without default encryption must still accept a plaintext write");

    let stored = store
        .get_object_info(&bucket, object, &ObjectOptions::default())
        .await
        .expect("the plaintext object must be readable");
    assert_eq!(stored.size, i64::try_from(payload.len()).expect("test payload length must fit i64"));
    assert!(
        !stored
            .user_defined
            .keys()
            .any(|key| key.eq_ignore_ascii_case(AMZ_SERVER_SIDE_ENCRYPTION)
                || key.starts_with("x-rustfs-encryption-")
                || key.starts_with("x-minio-encryption-")),
        "the object must carry no encryption metadata: {:?}",
        stored.user_defined
    );
}

#[tokio::test]
#[serial_test::serial]
async fn execute_put_object_extract_refuses_a_bucket_whose_encryption_config_is_unreadable() {
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

    let (store, context) = real_store_test_context().await;
    let bucket = format!("extract-sse-unreadable-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("unreadable-encryption extract bucket must be created");
    install_unreadable_bucket_sse_config(&bucket).await;

    let payload = Bytes::from_static(b"archive bytes that must never be unpacked in plaintext");
    let input = put_bytes(bucket.clone(), "archive.tar", payload.clone());
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
    let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

    let err = Box::pin(usecase.execute_put_object(
        write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new()),
        input,
    ))
    .await
    .expect_err("an unreadable bucket encryption configuration must refuse the extract upload");

    assert_eq!(err.code(), &OwnedS3ErrorCode::ServiceUnavailable);
    let lookup_err = store
        .get_object_info(&bucket, "archive.tar", &ObjectOptions::default())
        .await
        .expect_err("a refused extract upload must not leave an object behind");
    assert!(is_err_object_not_found(&lookup_err), "{lookup_err}");
}

#[test]
#[serial_test::serial]
fn forged_replication_put_cannot_unlock_or_overwrite_locked_version() {
    crate::app::gating_test_env::run_large_stack_test("forged-replication-put-worm", || async {
        use crate::app::storage_api::object_usecase::StoragePutObjReader;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::object::ObjectIO as _;
        use rustfs_utils::http::metadata_compat::{
            SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, insert_str,
        };
        use rustfs_utils::http::{
            SUFFIX_SOURCE_ETAG, SUFFIX_SOURCE_MTIME, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP,
            SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP,
        };
        use tokio::io::AsyncReadExt as _;

        async fn set_policy(bucket: &str, statements: &str) {
            let policy_json = format!(r#"{{"Version":"2012-10-17","Statement":[{statements}]}}"#).replace("BUCKET", bucket);
            let mut metadata = (*crate::storage::get_bucket_metadata(bucket)
                .await
                .expect("load bucket metadata"))
            .clone();
            metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse bucket policy"));
            metadata.policy_config_json = policy_json.into_bytes();
            crate::storage::storage_api::set_bucket_metadata(bucket.to_owned(), metadata)
                .await
                .expect("publish bucket policy");
        }

        async fn read_version_bytes(store: &Arc<ECStore>, bucket: &str, key: &str, version_id: &str) -> Vec<u8> {
            let opts = ObjectOptions {
                versioned: true,
                version_id: Some(version_id.to_owned()),
                ..Default::default()
            };
            let mut reader = store
                .get_object_reader(bucket, key, None, HeaderMap::new(), &opts)
                .await
                .expect("read locked object version");
            let mut bytes = Vec::new();
            reader.stream.read_to_end(&mut bytes).await.expect("read object bytes");
            bytes
        }

        fn replication_put_envelope(bucket: &str, key: &str, version_id: &str, headers: HeaderMap) -> RequestEnvelope {
            let mut envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new());
            envelope.install_req_info(crate::storage::req_info::ReqInfo {
                bucket: Some(bucket.to_owned()),
                object: Some(key.to_owned()),
                version_id: Some(version_id.to_owned()),
                replication_request_authorized: true,
                ..Default::default()
            });
            envelope
        }

        const T_OLD: &str = "2026-01-01T00:00:00Z";
        const T_STALE: &str = "2025-01-01T00:00:00Z";
        const T_NEW: &str = "2099-01-01T00:00:00Z";
        const ALLOW_PUT_AND_REPLICATE: &str = r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:PutObject","s3:ReplicateObject"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
        const ALLOW_ALL: &str =
            r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:*"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
        const DENY_BYPASS: &str = r#"{"Effect":"Deny","Principal":{"AWS":"*"},"Action":["s3:BypassGovernanceRetention"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;

        let (store, context) = real_store_test_context().await;
        let bucket = format!("forged-repl-worm-{}", Uuid::new_v4().simple());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    lock_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create Object Lock bucket");
        let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

        // Seed a COMPLIANCE + LegalHold ON version.
        let compliance_key = "compliance-evidence.bin";
        let compliance_payload = b"original compliance evidence";
        let mut compliance_meta = HashMap::new();
        compliance_meta.insert(AMZ_OBJECT_LOCK_MODE_LOWER.to_owned(), "COMPLIANCE".to_owned());
        compliance_meta.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), "2099-01-01T00:00:00Z".to_owned());
        compliance_meta.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER.to_owned(), "ON".to_owned());
        insert_str(&mut compliance_meta, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, T_OLD.to_owned());
        insert_str(&mut compliance_meta, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, T_OLD.to_owned());
        let mut compliance_reader = StoragePutObjReader::from_vec(compliance_payload.to_vec());
        let seeded_compliance = store
            .put_object(
                &bucket,
                compliance_key,
                &mut compliance_reader,
                &ObjectOptions {
                    versioned: true,
                    user_defined: compliance_meta,
                    ..Default::default()
                },
            )
            .await
            .expect("seed COMPLIANCE + LegalHold version");
        let compliance_vid = seeded_compliance.version_id.expect("compliance version id").to_string();

        // Seed a GOVERNANCE-retained version.
        let governance_key = "governance-evidence.bin";
        let governance_payload = b"original governance evidence";
        let mut governance_meta = HashMap::new();
        governance_meta.insert(AMZ_OBJECT_LOCK_MODE_LOWER.to_owned(), "GOVERNANCE".to_owned());
        governance_meta.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), "2099-01-01T00:00:00Z".to_owned());
        insert_str(&mut governance_meta, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, T_OLD.to_owned());
        let mut governance_reader = StoragePutObjReader::from_vec(governance_payload.to_vec());
        let seeded_governance = store
            .put_object(
                &bucket,
                governance_key,
                &mut governance_reader,
                &ObjectOptions {
                    versioned: true,
                    user_defined: governance_meta,
                    ..Default::default()
                },
            )
            .await
            .expect("seed GOVERNANCE version");
        let governance_vid = seeded_governance.version_id.expect("governance version id").to_string();

        // 1. Caller with only PutObject + ReplicateObject cannot send source lock timestamp headers
        //    (via either x-rustfs-* or x-minio-* alias) without PutObjectRetention / PutObjectLegalHold.
        set_policy(&bucket, ALLOW_PUT_AND_REPLICATE).await;
        for (header_name, header_val) in [
            ("x-rustfs-source-replication-retention-timestamp", T_NEW),
            ("x-minio-source-replication-legalhold-timestamp", T_NEW),
        ] {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            headers.insert(HeaderName::from_static(header_name), HeaderValue::from_static(header_val));
            let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged"));
            input.version_id = Some(compliance_vid.clone());
            let err = Box::pin(
                usecase.execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
            )
            .await
            .expect_err("source lock timestamp headers must require PutObjectRetention/PutObjectLegalHold");
            assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied, "{header_name}");
        }

        // 2. Even with full s3:* permissions, forged future timestamps omitting lock headers or
        //    attempting to downgrade/shorten COMPLIANCE retention must be rejected.
        set_policy(&bucket, ALLOW_ALL).await;
        {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, T_NEW);
            let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged"));
            input.version_id = Some(compliance_vid.clone());
            let err = Box::pin(
                usecase.execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
            )
            .await
            .expect_err("forged future timestamps must not clear COMPLIANCE or LegalHold");
            assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied);
        }
        {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, T_NEW);
            let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged"));
            input.version_id = Some(compliance_vid.clone());
            input.object_lock_mode = Some("GOVERNANCE".to_owned());
            input.object_lock_retain_until_date = Some(
                time::OffsetDateTime::parse("2099-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339)
                    .expect("valid RFC3339 date"),
            );
            input.object_lock_legal_hold_status = Some("ON".to_owned());
            let err = Box::pin(
                usecase.execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
            )
            .await
            .expect_err("replication PUT must not downgrade COMPLIANCE to GOVERNANCE");
            assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied);
        }

        // 3. Stale timestamps and legitimate COMPLIANCE extension + LegalHold OFF updates must
        //    never overwrite payload bytes, ETag, or mod_time on the locked version.
        {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_STALE);
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, T_STALE);
            insert_header(&mut headers, SUFFIX_SOURCE_MTIME, "2001-01-01T00:00:00Z");
            insert_header(&mut headers, SUFFIX_SOURCE_ETAG, "deadbeefdeadbeefdeadbeefdeadbeef");
            let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged stale body 28 bytes!!"));
            input.version_id = Some(compliance_vid.clone());
            let out = Box::pin(
                usecase.execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
            )
            .await
            .expect("stale replication PUT stays idempotent without mutating locked bytes");
            assert_eq!(out.e_tag.as_deref().map(|s| s.trim_matches('"')), seeded_compliance.etag.as_deref());
            assert_eq!(
                read_version_bytes(&store, &bucket, compliance_key, &compliance_vid).await,
                compliance_payload
            );
        }
        {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, T_NEW);
            insert_header(&mut headers, SUFFIX_SOURCE_MTIME, "2001-01-01T00:00:00Z");
            insert_header(&mut headers, SUFFIX_SOURCE_ETAG, "0123456789abcdef0123456789abcdef");
            let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged same-len payload!!!!!"));
            input.version_id = Some(compliance_vid.clone());
            input.object_lock_mode = Some("COMPLIANCE".to_owned());
            input.object_lock_retain_until_date = Some(
                time::OffsetDateTime::parse("2100-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339)
                    .expect("valid RFC3339 date"),
            );
            input.object_lock_legal_hold_status = Some("OFF".to_owned());
            let out = Box::pin(
                usecase.execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
            )
            .await
            .expect("authorized COMPLIANCE extension + LegalHold release updates metadata only");
            assert_eq!(out.e_tag.as_deref().map(|s| s.trim_matches('"')), seeded_compliance.etag.as_deref());

            let info = store
                .get_object_info(
                    &bucket,
                    compliance_key,
                    &ObjectOptions {
                        versioned: true,
                        version_id: Some(compliance_vid.clone()),
                        ..Default::default()
                    },
                )
                .await
                .expect("load updated compliance object info");
            assert_eq!(info.etag, seeded_compliance.etag);
            assert_eq!(info.mod_time, seeded_compliance.mod_time);
            assert_eq!(info.size, seeded_compliance.size);
            assert_eq!(info.user_defined.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str), Some("COMPLIANCE"));
            assert_eq!(
                info.user_defined
                    .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
                    .map(String::as_str),
                Some("2100-01-01T00:00:00Z")
            );
            assert_eq!(info.user_defined.get(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER).map(String::as_str), Some("OFF"));
            assert_eq!(
                read_version_bytes(&store, &bucket, compliance_key, &compliance_vid).await,
                compliance_payload,
                "locked version payload bytes must remain byte-for-byte immutable"
            );
        }

        // 4. Clearing/weakening active GOVERNANCE via replication PUT requires s3:BypassGovernanceRetention.
        set_policy(&bucket, &format!("{ALLOW_ALL},{DENY_BYPASS}")).await;
        {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
            let mut input = put_bytes(bucket.clone(), governance_key, Bytes::from_static(b"forged"));
            input.version_id = Some(governance_vid.clone());
            let err = Box::pin(
                usecase.execute_put_object(replication_put_envelope(&bucket, governance_key, &governance_vid, headers), input),
            )
            .await
            .expect_err("clearing GOVERNANCE via replication PUT without BypassGovernanceRetention must be denied");
            assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied);
        }
        set_policy(&bucket, ALLOW_ALL).await;
        {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
            let mut input = put_bytes(bucket.clone(), governance_key, Bytes::from_static(b"forged"));
            input.version_id = Some(governance_vid.clone());
            Box::pin(
                usecase.execute_put_object(replication_put_envelope(&bucket, governance_key, &governance_vid, headers), input),
            )
            .await
            .expect("clearing GOVERNANCE via replication PUT with BypassGovernanceRetention updates metadata only");
            let info = store
                .get_object_info(
                    &bucket,
                    governance_key,
                    &ObjectOptions {
                        versioned: true,
                        version_id: Some(governance_vid.clone()),
                        ..Default::default()
                    },
                )
                .await
                .expect("load updated governance object info");
            assert_eq!(info.etag, seeded_governance.etag);
            assert_eq!(info.mod_time, seeded_governance.mod_time);
            assert_eq!(info.user_defined.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str), None);
            assert_eq!(
                read_version_bytes(&store, &bucket, governance_key, &governance_vid).await,
                governance_payload,
                "governance-locked version payload bytes must remain immutable on metadata-only LWW clear"
            );
        }
    });
}

/// Two sites of a group, and a version that arrives late. The default retention of the bucket locks it on both of them,
/// counted from its modification time. Stored with the version, it would count from the arrival and outlast the lock on
/// the other site, and a deletion that is allowed there would be refused here.
#[test]
#[serial_test::serial]
fn a_version_from_another_site_does_not_take_the_default_retention_of_this_one() {
    crate::app::gating_test_env::run_large_stack_test("peer-default-retention", || async {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::contract::multipart::MultipartOperations as _;

        let (store, context) = real_store_test_context().await;
        let bucket = format!("peer-default-retention-{}", Uuid::new_v4().simple());
        let lock_bucket = MakeBucketOptions {
            lock_enabled: true,
            ..Default::default()
        };
        store
            .make_bucket(&bucket, &lock_bucket)
            .await
            .expect("create Object Lock bucket");
        let policy = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"*"}},"Action":["s3:*"],"Resource":["arn:aws:s3:::{bucket}/*"]}}]}}"#
        );
        let mut metadata = (*crate::storage::get_bucket_metadata(&bucket)
            .await
            .expect("load bucket metadata"))
        .clone();
        metadata.policy_config = Some(serde_json::from_str(&policy).expect("parse bucket policy"));
        metadata.policy_config_json = policy.into_bytes();
        metadata.object_lock_config_xml = b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days></DefaultRetention></Rule></ObjectLockConfiguration>".to_vec();
        metadata.object_lock_config = Some(rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: Some(rustfs_gateway_types::persistence::PersistedObjectLockRule {
                default_retention: Some(rustfs_gateway_types::persistence::PersistedDefaultRetention {
                    mode: Some("COMPLIANCE".to_owned()),
                    days: Some(1),
                    years: None,
                }),
            }),
        });
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), metadata)
            .await
            .expect("publish bucket configuration");
        let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
        let multipart = crate::app::multipart_usecase::DefaultMultipartUsecase::with_context(Some(context));

        for (access_key, retention) in [
            (rustfs_iam::sys::SITE_REPLICATOR_SERVICE_ACCOUNT, None),
            // A replication that the operator set up follows the rules of this site.
            ("replication-account", Some("COMPLIANCE")),
        ] {
            let version_id = Uuid::new_v4().to_string();
            let envelope = || {
                let mut headers = HeaderMap::new();
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
                let mut envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new());
                envelope.install_req_info(crate::storage::req_info::ReqInfo {
                    cred: Some(rustfs_credentials::Credentials {
                        access_key: access_key.to_owned(),
                        ..Default::default()
                    }),
                    bucket: Some(bucket.clone()),
                    object: Some(access_key.to_owned()),
                    version_id: Some(version_id.clone()),
                    replication_request_authorized: true,
                    ..Default::default()
                });
                envelope
            };
            let fields = crate::app::multipart_usecase::CreateMultipartUploadFields {
                bucket: bucket.clone(),
                key: access_key.to_owned(),
                metadata: None,
                tagging: None,
                storage_class: None,
                server_side_encryption: None,
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
                ssekms_key_id: None,
                bucket_key_enabled: None,
                object_lock_legal_hold_status: None,
                object_lock_mode: None,
                object_lock_retain_until_date: None,
            };
            let upload = multipart
                .execute_create_multipart_upload(envelope(), fields, Some(version_id.clone()))
                .await
                .map(|result| result.upload_id)
                .expect("start the upload of a replica");
            let upload = store
                .get_multipart_info(&bucket, access_key, &upload, &ObjectOptions::default())
                .await
                .expect("read the upload");
            assert_eq!(
                upload.user_defined.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str),
                retention,
                "{access_key}: multipart"
            );

            let mut input = put_bytes(bucket.clone(), access_key, Bytes::from_static(b"replica"));
            input.version_id = Some(version_id.clone());
            Box::pin(usecase.execute_put_object(envelope(), input))
                .await
                .expect("store the replica");
            let opts = ObjectOptions {
                versioned: true,
                version_id: Some(version_id),
                ..Default::default()
            };
            let info = store
                .get_object_info(&bucket, access_key, &opts)
                .await
                .expect("read the replica");
            assert_eq!(
                info.user_defined.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str),
                retention,
                "{access_key}"
            );
        }
    });
}

#[test]
fn hoisted_bucket_key_enabled_header_reaches_put_input() {
    let mut headers = HeaderMap::new();
    headers.insert(rustfs_sse::BUCKET_KEY_HEADER, HeaderValue::from_static("TRUE"));
    let mut input = PutObjectWriteInput::default();
    apply_hoisted_put_headers(&mut input, &headers).expect("hoisted bucket-key-enabled header must apply");
    assert_eq!(input.bucket_key_enabled, Some(true));

    let mut decoded = PutObjectWriteInput {
        bucket_key_enabled: Some(false),
        ..Default::default()
    };
    apply_hoisted_put_headers(&mut decoded, &headers).expect("decoded DTO values take precedence");
    assert_eq!(decoded.bucket_key_enabled, Some(false));

    let mut invalid = HeaderMap::new();
    invalid.insert(rustfs_sse::BUCKET_KEY_HEADER, HeaderValue::from_static("yes"));
    let err = apply_hoisted_put_headers(&mut PutObjectWriteInput::default(), &invalid)
        .expect_err("an invalid boolean header must be rejected");
    assert_eq!(err.code(), &OwnedS3ErrorCode::InvalidArgument);
}

#[test]
fn hoisted_bucket_key_header_requires_requested_kms_algorithm() {
    for (algorithm, expected_error) in [
        (None, OwnedS3ErrorCode::InvalidArgument),
        (Some("AES256"), OwnedS3ErrorCode::InvalidArgument),
        (Some("aws:kms"), OwnedS3ErrorCode::InvalidArgument),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(rustfs_sse::BUCKET_KEY_HEADER, HeaderValue::from_static("true"));
        if let Some(algorithm) = algorithm {
            headers.insert("x-amz-server-side-encryption", HeaderValue::from_static(algorithm));
        }
        let mut input = PutObjectWriteInput::default();
        apply_hoisted_put_headers(&mut input, &headers).expect("hoisted bucket-key header must apply");
        let requested_sse =
            crate::storage::sse::extract_server_side_encryption_from_headers(&headers).expect("hoisted algorithm header parse");
        let validation = crate::storage::sse::validate_sse_headers_for_write(
            requested_sse.as_deref(),
            input.ssekms_key_id.as_ref(),
            None,
            input.sse_customer_algorithm.as_ref(),
            input.sse_customer_key.as_ref(),
            input.sse_customer_key_md5.as_ref(),
            true,
            input.bucket_key_enabled,
        );
        match algorithm {
            Some("aws:kms") => assert!(validation.is_ok(), "aws:kms bucket-key header must validate"),
            _ => {
                let error = validation.expect_err("bucket-key header without aws:kms must be rejected");
                assert_eq!(&error.code, &expected_error, "algorithm={algorithm:?}");
            }
        }
    }
}
