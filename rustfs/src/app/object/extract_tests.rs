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
use rustfs_s3_types::s3_error;

use http::{HeaderMap, HeaderName, HeaderValue};
use rustfs_gateway_stream::Body;
use rustfs_s3_types::StdError;
use tokio::io::AsyncReadExt;
use tokio_tar::{Builder, EntryType, Header};

fn archive_input(bucket: &str, key: &str, archive: Vec<u8>) -> PutObjectWriteInput {
    PutObjectWriteInput {
        bucket: bucket.to_owned(),
        key: key.to_owned(),
        content_length: Some(i64::try_from(archive.len()).expect("archive size")),
        body: Some(Body::from_bytes(Bytes::from(archive))),
        ..Default::default()
    }
}

fn archive_envelope(method: http::Method, extensions: http::Extensions) -> RequestEnvelope {
    RequestEnvelope::from_parts(
        crate::app::RequestHead {
            method,
            uri: http::Uri::from_static("/"),
            headers: HeaderMap::new(),
            credentials: None,
            region: None,
            service: None,
        },
        extensions,
    )
}

struct RecordingNotify {
    events: tokio::sync::mpsc::UnboundedSender<String>,
}

#[async_trait::async_trait]
impl crate::runtime_sources::NotifyInterface for RecordingNotify {
    async fn notify(&self, args: rustfs_notify::EventArgs) {
        let _ = self.events.send(args.version_id);
    }

    async fn validate_event_specific_rules(
        &self,
        _bucket_name: &str,
        _region: &str,
        _event_rules: &[(Vec<rustfs_targets::EventName>, String, String, Vec<rustfs_targets::arn::TargetID>)],
    ) -> Result<(), rustfs_notify::NotificationError> {
        Ok(())
    }
}

async fn recording_extract_commit_context(notify: Arc<dyn crate::runtime_sources::NotifyInterface>) -> Arc<ExtractCommitContext> {
    Arc::new(ExtractCommitContext {
        store: crate::app::gating_test_env::shared_gating_ecstore().await,
        cache_adapter: ObjectDataCacheAdapter::disabled_arc(),
        notify,
        bucket: "snowball-owner-test".to_string(),
        quota_enabled: false,
        request_context: request_context::RequestContext::from_headers(&HeaderMap::new()),
        req_params: hashbrown::HashMap::new(),
        host: String::new(),
        port: 0,
        user_agent: String::new(),
        wrote_any_entry: AtomicBool::new(false),
    })
}

#[tokio::test(start_paused = true)]
async fn snowball_stalled_archives_release_actual_decoder_slots() {
    use futures::poll;
    use tokio_stream::wrappers::UnboundedReceiverStream;
    let manager = ConcurrencyManager::new();
    let mut senders = Vec::new();
    let mut owners = Vec::new();
    for _ in 0..4 {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
        let chunks = UnboundedReceiverStream::new(receiver).map(|chunk| chunk.map_err(Into::into));
        let (body, _control) = super::super::request_body::guard_native_upload_progress(
            Box::new(chunks),
            Duration::ZERO,
            "bucket",
            "archive.tar",
            "request",
            1024,
        );
        let body = StreamReader::new(body.map(|item| item.map_err(s3s_body_error_to_io)));
        let mut owner = Box::pin(build_admitted_extract_archive_decoder(&manager, "archive.tar", body));
        assert!(poll!(owner.as_mut()).is_pending());
        senders.push(sender);
        owners.push(owner);
    }
    assert!(manager.try_acquire_snowball_archive_decoder().is_none());
    for _ in 0..5 {
        tokio::time::advance(Duration::from_secs(10)).await;
        for (sender, owner) in senders.iter().zip(&mut owners) {
            sender.send(Ok(Bytes::from_static(b"x"))).unwrap();
            assert!(poll!(owner.as_mut()).is_pending());
        }
    }
    tokio::time::advance(Duration::from_secs(10)).await;
    for owner in owners {
        let error = owner.await.err().expect("stalled archive sniff must expire");
        assert_eq!(error.code(), &S3ErrorCode::RequestTimeout);
    }
    let recovered: Vec<_> = (0..4)
        .map(|_| manager.try_acquire_snowball_archive_decoder().expect("reusable slot"))
        .collect();
    assert!(manager.try_acquire_snowball_archive_decoder().is_none());
    drop(recovered);
}

#[tokio::test]
async fn snowball_archive_decoder_admission_is_global_and_lifetime_bound() {
    struct PanicOnRead;
    struct ErrorOnRead;

    impl AsyncRead for PanicOnRead {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            panic!("a saturated decoder admission must not inspect the archive body")
        }
    }

    impl AsyncRead for ErrorOnRead {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Err(std::io::Error::other("injected decoder source failure")))
        }
    }

    let manager = ConcurrencyManager::new();
    let clone = manager.clone();
    let mut held = Vec::new();
    while let Some(permit) = manager.try_acquire_snowball_archive_decoder() {
        held.push(permit);
    }
    assert!(!held.is_empty(), "the global decoder gate must admit at least one archive");

    let error = match build_admitted_extract_archive_decoder(&clone, "archive.tar", PanicOnRead).await {
        Ok(_) => {
            panic!("a saturated decoder gate must reject without constructing another decoder")
        }
        Err(error) => error,
    };
    assert_eq!(error.code(), &S3ErrorCode::SlowDown);

    drop(
        held.pop()
            .expect("one decoder permit must be available for the lifetime test"),
    );
    let error = match build_admitted_extract_archive_decoder(&clone, "archive.tar", ErrorOnRead).await {
        Ok(_) => panic!("archive inspection failure must remain an error"),
        Err(error) => error,
    };
    assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
    let released_after_error = clone
        .try_acquire_snowball_archive_decoder()
        .expect("archive inspection failure must release decoder capacity");
    drop(released_after_error);

    let mut builder = Builder::new(Vec::new());
    let mut header = Header::new_gnu();
    header.set_size(0);
    header.set_cksum();
    builder
        .append_data(&mut header, "member.txt", &b""[..])
        .await
        .expect("decoder lifetime fixture should append its member");
    let archive_bytes = builder.into_inner().await.expect("decoder lifetime fixture should finalize");
    let expected_length = u64::try_from(archive_bytes.len()).expect("fixture length must fit u64");
    let upload_state = Arc::new(Mutex::new(ExtractArchiveUploadState::default()));
    let tracked_archive =
        ExtractArchiveEtagReader::new(std::io::Cursor::new(archive_bytes), expected_length, upload_state.clone());
    let decoder = build_admitted_extract_archive_decoder(&clone, "archive.tar", tracked_archive)
        .await
        .expect("released decoder capacity must be reusable");
    assert!(
        manager.try_acquire_snowball_archive_decoder().is_none(),
        "the decoder reader must retain admission while it is active"
    );

    let extract_limits = put_object_extract_limits();
    let decoder = ExtractDecodedLimitReader::new(decoder, extract_limits.max_decoded_size);
    let mut archive = build_put_object_extract_archive(decoder, extract_limits);
    let mut entries = archive.entries().expect("admitted archive entries should be readable");
    let entry = entries
        .next()
        .await
        .expect("admitted archive should contain its member")
        .expect("admitted archive member should parse");
    assert_eq!(entry.path_bytes().expect("archive member path should parse").as_ref(), b"member.txt");
    drop(entry);
    assert!(entries.next().await.is_none(), "admitted archive should contain one member");
    drop(entries);
    let mut decoder = match archive.into_inner() {
        Ok(decoder) => decoder,
        Err(_) => panic!("admitted archive should finalize"),
    };
    tokio::io::copy(&mut decoder, &mut tokio::io::sink())
        .await
        .expect("admitted archive should consume its remaining transport body");
    assert!(
        upload_state
            .lock()
            .expect("archive upload state lock must remain healthy")
            .body_complete,
        "transport-length validation must complete while decoder admission is held"
    );
    assert!(
        manager.try_acquire_snowball_archive_decoder().is_none(),
        "archive finalization and transport validation must retain decoder admission"
    );
    drop(decoder);
    assert!(
        clone.try_acquire_snowball_archive_decoder().is_some(),
        "dropping the finalized decoder must release its global slot"
    );

    let cancelled = build_admitted_extract_archive_decoder(&manager, "archive.tar", std::io::Cursor::new(b"cancelled".to_vec()))
        .await
        .expect("the decoder gate must remain reusable");
    drop(cancelled);
    assert!(
        clone.try_acquire_snowball_archive_decoder().is_some(),
        "dropping an unfinished decoder must release admission for cancellation"
    );
}

#[test]
fn snowball_max_inflight_has_a_serial_compatibility_floor_and_bounded_ceiling() {
    assert_eq!(EXTRACT_DEFAULT_MAX_INFLIGHT, EXTRACT_BATCH_MAX_MEMBERS);
    assert_eq!(normalize_put_object_extract_max_inflight(0), 1);
    assert_eq!(normalize_put_object_extract_max_inflight(1), 1);
    assert_eq!(normalize_put_object_extract_max_inflight(usize::MAX), EXTRACT_BATCH_MAX_MEMBERS);
    assert_eq!(
        select_put_object_extract_max_inflight(EXTRACT_BATCH_MAX_MEMBERS, false, false),
        1,
        "requests that stop on write errors must preserve serial member semantics"
    );
    assert_eq!(
        select_put_object_extract_max_inflight(EXTRACT_BATCH_MAX_MEMBERS, true, false),
        EXTRACT_BATCH_MAX_MEMBERS,
        "ignore-errors requests may use bounded parallel member commits"
    );
    assert_eq!(
        select_put_object_extract_max_inflight(EXTRACT_BATCH_MAX_MEMBERS, true, true),
        1,
        "quota accounting can fail after storage commit and must remain serial"
    );
}

#[test]
fn snowball_archive_limits_preserve_defaults_and_clamp_operator_overrides() {
    let defaults = ArchiveLimits::default();
    assert_eq!(
        normalize_put_object_extract_limits(
            rustfs_config::DEFAULT_SNOWBALL_MAX_ENTRY_BYTES,
            rustfs_config::DEFAULT_SNOWBALL_MAX_UNPACKED_BYTES,
        ),
        defaults
    );

    let minimum = normalize_put_object_extract_limits(0, 0);
    assert_eq!(minimum.max_entry_size, 1);
    assert_eq!(minimum.max_total_unpacked_size, 1);
    assert_eq!(minimum.max_decoded_size, 2);

    let bounded = normalize_put_object_extract_limits(u64::MAX, u64::MAX);
    assert_eq!(bounded.max_entry_size, rustfs_config::MAX_SNOWBALL_ENTRY_BYTES);
    assert_eq!(bounded.max_total_unpacked_size, rustfs_config::MAX_SNOWBALL_UNPACKED_BYTES);
    assert_eq!(
        bounded.max_decoded_size,
        rustfs_config::MAX_SNOWBALL_UNPACKED_BYTES + rustfs_config::MAX_SNOWBALL_ENTRY_BYTES
    );

    let entry_is_bounded_by_the_request_total = normalize_put_object_extract_limits(1024, 512);
    assert_eq!(entry_is_bounded_by_the_request_total.max_entry_size, 512);
    assert_eq!(entry_is_bounded_by_the_request_total.max_total_unpacked_size, 512);
}

#[test]
fn snowball_batch_state_flushes_on_duplicates_limits_and_serial_barriers() {
    let mut state = ExtractBatchState::default();
    assert_eq!(
        state.action("first", 4096, 8192, EXTRACT_BATCH_MAX_MEMBERS, false),
        ExtractBatchAction::Stage
    );
    state.record("first", 8192);
    assert_eq!(
        state.action("first", 4096, 8192, EXTRACT_BATCH_MAX_MEMBERS, false),
        ExtractBatchAction::FlushThenStage
    );
    assert_eq!(
        state.action("large", EXTRACT_SMALL_MEMBER_MAX_BYTES + 1, 8192, EXTRACT_BATCH_MAX_MEMBERS, false,),
        ExtractBatchAction::SerialBarrier
    );
    assert_eq!(
        state.action("quota", 4096, 8192, EXTRACT_BATCH_MAX_MEMBERS, true),
        ExtractBatchAction::SerialBarrier
    );
    assert_eq!(state.action("compat", 4096, 8192, 1, false), ExtractBatchAction::SerialBarrier);
    assert_eq!(
        state.action(
            "exact-small-boundary",
            EXTRACT_SMALL_MEMBER_MAX_BYTES,
            8192,
            EXTRACT_BATCH_MAX_MEMBERS,
            false,
        ),
        ExtractBatchAction::Stage
    );
    assert_eq!(
        state.action(
            "oversized-context",
            4096,
            EXTRACT_BATCH_MAX_STAGING_BYTES + 1,
            EXTRACT_BATCH_MAX_MEMBERS,
            false,
        ),
        ExtractBatchAction::SerialBarrier
    );

    state.clear();
    state.staging_bytes = EXTRACT_BATCH_MAX_STAGING_BYTES - 1024;
    assert_eq!(
        state.action("exact-memory", 4096, 1024, EXTRACT_BATCH_MAX_MEMBERS, false),
        ExtractBatchAction::Stage
    );
    assert_eq!(
        state.action("memory", 4096, 2048, EXTRACT_BATCH_MAX_MEMBERS, false),
        ExtractBatchAction::FlushThenStage
    );

    state.clear();
    for index in 0..EXTRACT_BATCH_MAX_MEMBERS {
        state.record(&format!("key-{index}"), 1);
    }
    assert_eq!(
        state.action("overflow", 1, 1, EXTRACT_BATCH_MAX_MEMBERS, false),
        ExtractBatchAction::FlushThenStage
    );
}

#[test]
fn snowball_staging_weight_includes_body_capacity_path_and_frozen_metadata() {
    let mut opts = ObjectOptions::default();
    opts.user_defined.insert("x-amz-meta-one".to_string(), "value".to_string());
    opts.eval_metadata = Some(HashMap::from([("auth-view".to_string(), "retained".to_string())]));
    let path = "prefix/object";
    let weight = checked_extract_member_staging_weight(path, 1, &opts, &ReplicateDecision::new())
        .expect("valid metadata must have a weight");
    assert_eq!(
        weight,
        EXTRACT_SMALL_MEMBER_MAX_BYTES
            + EXTRACT_MEMBER_CONTEXT_OVERHEAD_BYTES
            + (2 * path.len())
            + "x-amz-meta-one".len()
            + "value".len()
            + EXTRACT_METADATA_ENTRY_OVERHEAD_BYTES
            + "auth-view".len()
            + "retained".len()
            + EXTRACT_METADATA_ENTRY_OVERHEAD_BYTES
    );
    let empty_weight = checked_extract_member_staging_weight(path, 0, &ObjectOptions::default(), &ReplicateDecision::new())
        .expect("empty member must have a weight");
    assert_eq!(empty_weight, EXTRACT_MEMBER_CONTEXT_OVERHEAD_BYTES + (2 * path.len()));
}

#[test]
fn snowball_staging_weight_accounts_replication_target_capacity() {
    let path = "replicated/object";
    let opts = ObjectOptions::default();
    let baseline = checked_extract_member_staging_weight(path, 0, &opts, &ReplicateDecision::new())
        .expect("empty replication decision must have a weight");

    let mut target_name = String::with_capacity(128);
    target_name.push_str("target");
    let mut replication = ReplicateDecision::new();
    replication.targets_map.insert(target_name, Default::default());
    let map_allocation = checked_extract_hash_map_allocation(&replication.targets_map).expect("target map allocation must fit");
    let retained_strings = {
        let (name, target) = replication.targets_map.iter_mut().next().expect("target must exist");
        let mut arn = String::with_capacity(EXTRACT_BATCH_MAX_STAGING_BYTES);
        arn.push('a');
        target.arn = arn;
        let mut id = String::with_capacity(256);
        id.push_str("id");
        target.id = id;
        name.capacity() + target.arn.capacity() + target.id.capacity()
    };
    let weight = checked_extract_member_staging_weight(path, 0, &opts, &replication)
        .expect("replication decision must have a bounded weight");
    assert_eq!(weight, baseline + retained_strings + map_allocation);
    assert_eq!(
        ExtractBatchState::default().action("replicated/object", 0, weight, EXTRACT_BATCH_MAX_MEMBERS, false),
        ExtractBatchAction::SerialBarrier,
        "a retained target capacity above the micro-batch budget must remain serial"
    );
}

#[test]
fn snowball_serial_members_consume_the_global_staging_budget() {
    let manager = ConcurrencyManager::new();
    let serial_weight = EXTRACT_BATCH_MAX_STAGING_BYTES + 1;
    assert_eq!(
        ExtractBatchState::default().action("large-context", 0, serial_weight, EXTRACT_BATCH_MAX_MEMBERS, false),
        ExtractBatchAction::SerialBarrier
    );

    let first = try_acquire_extract_staging_permit(&manager, serial_weight)
        .expect("the first serial member must reserve its retained context");
    let error = try_acquire_extract_staging_permit(&manager, serial_weight)
        .expect_err("a second serial member must not exceed the global staging budget");
    assert_eq!(error.code(), &S3ErrorCode::SlowDown);

    drop(first);
    assert!(
        try_acquire_extract_staging_permit(&manager, serial_weight).is_ok(),
        "serial staging capacity must be reusable after storage releases it"
    );
}

#[test]
fn snowball_staging_admission_rejects_without_retaining_waiters() {
    let manager = ConcurrencyManager::new();
    let full_budget = manager
        .try_acquire_snowball_staging_bytes(
            u32::try_from(SNOWBALL_STAGING_BYTES_LIMIT).expect("the staging budget must fit into u32"),
        )
        .expect("the exact global staging budget must be available");
    let error = try_acquire_extract_staging_permit(&manager, 1).expect_err("a saturated staging budget must reject immediately");
    assert_eq!(error.code(), &S3ErrorCode::SlowDown);
    drop(full_budget);

    let error = try_acquire_extract_staging_permit(&manager, SNOWBALL_STAGING_BYTES_LIMIT + 1)
        .expect_err("a single retained context larger than the global budget must reject");
    assert_eq!(error.code(), &S3ErrorCode::SlowDown);
}

#[tokio::test]
async fn snowball_staging_rejects_truncated_and_oversized_member_bodies() {
    let mut truncated = std::io::Cursor::new(b"ab".to_vec());
    let error = stage_extract_member_body(&mut truncated, 3)
        .await
        .err()
        .expect("a truncated TAR member must fail staging");
    assert_eq!(error.code(), &S3ErrorCode::IncompleteBody);
    assert_eq!(error.message(), S3ErrorCode::IncompleteBody.default_message());

    let mut oversized = std::io::Cursor::new(b"abc".to_vec());
    let error = stage_extract_member_body(&mut oversized, 2)
        .await
        .err()
        .expect("a TAR member longer than its declared size must fail staging");
    assert_eq!(error.code(), &S3ErrorCode::UnexpectedContent);
    assert_eq!(error.message(), S3ErrorCode::UnexpectedContent.default_message());
}

#[tokio::test]
async fn snowball_staging_consumes_each_tar_entry_before_advancing() {
    let mut builder = Builder::new(Vec::new());
    for (path, payload) in [("first", b"first-body".as_slice()), ("second", b"second-body".as_slice())] {
        let mut header = Header::new_gnu();
        header.set_size(payload.len() as u64);
        header.set_cksum();
        builder
            .append_data(&mut header, path, std::io::Cursor::new(payload))
            .await
            .expect("TAR member must append");
    }
    let archive_bytes = builder.into_inner().await.expect("TAR fixture must finalize");
    let mut archive = Archive::new(std::io::Cursor::new(archive_bytes));
    let mut entries = archive.entries().expect("TAR entries must open");

    let mut first = entries
        .next()
        .await
        .expect("first entry must exist")
        .expect("first entry must parse");
    let mut staged = stage_extract_member_body(&mut first, "first-body".len())
        .await
        .expect("first body must stage");
    let mut staged_bytes = Vec::new();
    staged.read_to_end(&mut staged_bytes).await.expect("staged body must read");
    assert_eq!(staged_bytes, b"first-body");
    drop(first);

    let mut second = entries
        .next()
        .await
        .expect("second entry must exist")
        .expect("second entry must parse");
    let mut second_bytes = Vec::new();
    second.read_to_end(&mut second_bytes).await.expect("second body must read");
    assert_eq!(second_bytes, b"second-body");
    drop(second);
    drop(entries);
    assert!(archive.into_inner().is_ok(), "no TAR entry may escape the sequential producer");
}

#[test]
fn snowball_batch_error_selection_uses_archive_order() {
    let outcomes = vec![
        ExtractCommitOutcome {
            archive_seq: 2,
            event: None,
            error: Some(ExtractCommitError::Fatal(S3Error::with_message(S3ErrorCode::InvalidArgument, "later"))),
        },
        ExtractCommitOutcome {
            archive_seq: 1,
            event: None,
            error: Some(ExtractCommitError::Fatal(S3Error::with_message(S3ErrorCode::NoSuchKey, "earlier"))),
        },
    ];
    let (_, error) = ordered_extract_outcomes(outcomes, false);
    let error = error.expect("the earliest archive error must be returned");
    assert_eq!(error.code(), &S3ErrorCode::NoSuchKey);
}

#[test]
fn snowball_batch_notifications_follow_archive_order() {
    let outcomes = vec![
        ExtractCommitOutcome {
            archive_seq: 2,
            event: Some(EventArgsBuilder::default().version_id("second").build()),
            error: None,
        },
        ExtractCommitOutcome {
            archive_seq: 1,
            event: Some(EventArgsBuilder::default().version_id("first").build()),
            error: None,
        },
    ];
    let (events, error) = ordered_extract_outcomes(outcomes, false);
    assert!(error.is_none(), "successful outcomes must be accepted");
    assert_eq!(
        events.iter().map(|event| event.version_id.as_str()).collect::<Vec<_>>(),
        ["first", "second"]
    );
}

#[tokio::test]
async fn snowball_notification_dispatch_detaches_slow_delivery() {
    let started = Arc::new(tokio::sync::Notify::new());
    spawn_extract_notification_batch(None, vec![EventArgsBuilder::default().version_id("slow-target").build()], {
        let started = started.clone();
        move |_event| {
            let started = started.clone();
            async move {
                started.notify_one();
                std::future::pending::<()>().await;
            }
        }
    });

    tokio::time::timeout(std::time::Duration::from_secs(1), started.notified())
        .await
        .expect("detached notification delivery must start without blocking the caller");
}

#[tokio::test]
#[serial_test::serial]
async fn snowball_commit_owner_survives_request_cancellation() {
    let entered = Arc::new(tokio::sync::Barrier::new(2));
    let release = Arc::new(tokio::sync::Barrier::new(2));
    let (events, mut received_events) = tokio::sync::mpsc::unbounded_channel();
    let context = recording_extract_commit_context(Arc::new(RecordingNotify { events })).await;
    let manager = ConcurrencyManager::new();
    let owner_permit = manager
        .acquire_snowball_member_commit()
        .await
        .expect("owner lifecycle admission must remain open");
    let mut other_permits = Vec::with_capacity(SNOWBALL_MEMBER_COMMIT_LIMIT - 1);
    for _ in 1..SNOWBALL_MEMBER_COMMIT_LIMIT {
        other_permits.push(
            manager
                .acquire_snowball_member_commit()
                .await
                .expect("remaining lifecycle admission must remain open"),
        );
    }

    let request = spawn_traced_join({
        let entered = entered.clone();
        let release = release.clone();
        async move {
            run_extract_outcomes_owner(context, false, async move {
                let owner_permit = owner_permit;
                entered.wait().await;
                release.wait().await;
                let outcome = ExtractCommitOutcome {
                    archive_seq: 1,
                    event: Some(EventArgsBuilder::default().version_id("cancelled-owner-event").build()),
                    error: None,
                };
                drop(owner_permit);
                vec![outcome]
            })
            .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), entered.wait())
        .await
        .expect("commit owner must start before the request waits for storage");
    request.abort();
    let join_error = request.await.expect_err("request task must be cancelled");
    assert!(join_error.is_cancelled());
    assert!(
        manager.try_acquire_snowball_member_commit().is_none(),
        "a cancelled request must not admit a 33rd member while its detached tail is running"
    );
    release.wait().await;
    let replacement = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if let Some(permit) = manager.try_acquire_snowball_member_commit() {
                break permit;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("commit owner must finish after request cancellation");
    let event = tokio::time::timeout(std::time::Duration::from_secs(1), received_events.recv())
        .await
        .expect("the detached owner must dispatch its committed event")
        .expect("the notification recorder must remain open");
    assert_eq!(event, "cancelled-owner-event");
    assert!(
        matches!(
            received_events.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty | tokio::sync::mpsc::error::TryRecvError::Disconnected)
        ),
        "the detached owner must dispatch the committed event exactly once"
    );
    drop((replacement, other_permits));
}

#[test]
fn snowball_ignore_errors_skips_storage_write_failure_and_keeps_later_success() {
    let outcomes = vec![
        ExtractCommitOutcome {
            archive_seq: 1,
            event: None,
            error: Some(ExtractCommitError::StorageWrite(S3Error::with_message(
                S3ErrorCode::InternalError,
                "injected write failure",
            ))),
        },
        ExtractCommitOutcome {
            archive_seq: 2,
            event: Some(EventArgsBuilder::default().version_id("later-success").build()),
            error: None,
        },
    ];

    let (events, error) = ordered_extract_outcomes(outcomes, true);
    assert!(error.is_none(), "ignore-errors must skip a storage-only write failure");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].version_id, "later-success");

    let slowdown = ExtractCommitError::StorageWrite(S3Error::with_message(S3ErrorCode::SlowDown, "injected admission rejection"));
    assert!(
        slowdown.into_unignored(true).is_none(),
        "ignore-errors must treat member admission rejection as a skipped write"
    );
    let slowdown = ExtractCommitError::StorageWrite(S3Error::with_message(S3ErrorCode::SlowDown, "injected admission rejection"));
    assert_eq!(
        slowdown
            .into_unignored(false)
            .expect("non-ignore requests must return admission rejection")
            .code(),
        &S3ErrorCode::SlowDown
    );
}

#[test]
fn snowball_ignore_errors_never_skips_reader_or_other_fatal_failures() {
    let outcomes = vec![ExtractCommitOutcome {
        archive_seq: 1,
        event: None,
        error: Some(ExtractCommitError::Fatal(S3Error::with_message(
            S3ErrorCode::IncompleteBody,
            "injected reader failure",
        ))),
    }];

    let (_, error) = ordered_extract_outcomes(outcomes, true);
    let error = error.expect("ignore-errors must not hide reader, codec, length, resource, or post-commit failures");
    assert_eq!(error.code(), &S3ErrorCode::IncompleteBody);
}

#[tokio::test]
async fn snowball_batch_runner_polls_commits_concurrently_and_drains_every_outcome() {
    let completed = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let max_active = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let outcomes = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        run_extract_commits(1..=3, {
            let active = active.clone();
            let max_active = max_active.clone();
            let barrier = barrier.clone();
            let completed = completed.clone();
            move |archive_seq| {
                let active = active.clone();
                let max_active = max_active.clone();
                let barrier = barrier.clone();
                let completed = completed.clone();
                async move {
                    let current = active.fetch_add(1, Ordering::AcqRel) + 1;
                    max_active.fetch_max(current, Ordering::AcqRel);
                    barrier.wait().await;
                    active.fetch_sub(1, Ordering::AcqRel);
                    completed.fetch_add(1, Ordering::Relaxed);
                    ExtractCommitOutcome {
                        archive_seq,
                        event: None,
                        error: (archive_seq == 2)
                            .then(|| ExtractCommitError::Fatal(S3Error::with_message(S3ErrorCode::InvalidArgument, "injected"))),
                    }
                }
            }
        }),
    )
    .await
    .expect("the production batch runner must poll all commits concurrently");
    assert_eq!(outcomes.len(), 3);
    assert_eq!(completed.load(Ordering::Relaxed), 3);
    assert_eq!(max_active.load(Ordering::Acquire), 3);
    assert_eq!(outcomes.iter().filter(|outcome| outcome.error.is_some()).count(), 1);
}

#[test]
fn archive_format_uses_only_the_ambiguous_zlib_extension_as_a_fallback() {
    assert_eq!(
        resolve_extract_archive_format("archive.zlib", CompressionFormat::Tar),
        CompressionFormat::Zlib
    );
    assert_eq!(
        resolve_extract_archive_format("archive.zz", CompressionFormat::Tar),
        CompressionFormat::Zlib
    );
    assert_eq!(
        resolve_extract_archive_format("raw-but-named.tar.gz", CompressionFormat::Tar),
        CompressionFormat::Tar
    );
    assert_eq!(
        resolve_extract_archive_format("gzip-but-named.zlib", CompressionFormat::Gzip),
        CompressionFormat::Gzip
    );
}

#[tokio::test]
async fn raw_tar_member_names_starting_with_codec_magic_are_not_misdetected() {
    let cases = [
        ("PK\u{3}\u{4}-member.txt", b"PK\x03\x04".as_slice()),
        ("BZh9-report.txt", b"BZh9".as_slice()),
        ("\u{4}\"M\u{18}-report.txt", b"\x04\x22\x4d\x18".as_slice()),
    ];

    for (path, expected_prefix) in cases {
        let mut builder = Builder::new(Vec::new());
        let mut header = Header::new_gnu();
        header.set_size(0);
        header.set_cksum();
        builder
            .append_data(&mut header, path, &b""[..])
            .await
            .expect("raw TAR fixture should accept the codec-like member name");
        let bytes = builder.into_inner().await.expect("raw TAR fixture should finalize");
        assert_eq!(&bytes[..expected_prefix.len()], expected_prefix);

        let (format, sniffed) = CompressionFormat::sniff(std::io::Cursor::new(bytes))
            .await
            .expect("raw TAR prefix should be inspected");
        assert_eq!(format, CompressionFormat::Tar, "member path={path:?}");
        let decoder = format.get_decoder(sniffed).expect("raw TAR decoder should be created");
        let mut archive = Archive::new(decoder);
        let mut entries = archive.entries().expect("raw TAR entry stream should be created");
        let entry = entries
            .next()
            .await
            .expect("raw TAR should contain its first member")
            .expect("raw TAR member should parse");

        assert_eq!(entry.path_bytes().expect("raw TAR member path should parse").as_ref(), path.as_bytes());
    }
}

#[tokio::test]
async fn archive_error_mapping_preserves_classified_body_errors() {
    use crate::error::{ClientBodyReadTimeout, ServerSideSourceReadError, UploadLimitExceeded};
    let mut body = rustfs_s3_types::Body::from(bytes::Bytes::from_static(b"abcdef"));
    let too_large = body.store_all_limited(5).await.expect_err("six bytes exceed the limit");
    for (error, code) in [
        (
            io::Error::other(ClientBodyReadTimeout {
                timeout: Duration::from_secs(1),
                raw_bytes_received: 16,
            }),
            S3ErrorCode::RequestTimeout,
        ),
        (io::Error::other(too_large), S3ErrorCode::EntityTooLarge),
        (io::Error::other(UploadLimitExceeded { limit: 5 }), S3ErrorCode::EntityTooLarge),
        (
            io::Error::other(ServerSideSourceReadError::new("CopyObject", io::Error::other("source unavailable"))),
            S3ErrorCode::ServiceUnavailable,
        ),
    ] {
        let error = map_extract_archive_error(error);
        assert_eq!(error.code(), &code);
        assert_eq!(error.message(), Some(ApiError::error_code_to_message(&code).as_str()));
        assert!(error.source().is_some());
    }
    let error = map_extract_archive_error(io::Error::new(io::ErrorKind::InvalidData, "invalid TAR header"));
    assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
    assert_eq!(error.message(), Some("Failed to process archive entry: invalid TAR header"));
    assert!(error.source().is_some());
}

#[test]
fn archive_body_errors_do_not_format_discarded_diagnostics() {
    #[derive(Debug)]
    struct DisplayProbe {
        source: io::Error,
        displays: Arc<AtomicUsize>,
    }
    impl std::fmt::Display for DisplayProbe {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.displays.fetch_add(1, Ordering::Relaxed);
            f.write_str("archive transport diagnostics")
        }
    }
    impl std::error::Error for DisplayProbe {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.source)
        }
    }
    let displays = Arc::new(AtomicUsize::new(0));
    let error = map_extract_archive_error(io::Error::other(DisplayProbe {
        source: io::Error::other(rustfs_rio::Sha256Mismatch {
            expected_sha256: "expected".into(),
            calculated_sha256: "calculated".into(),
        }),
        displays: Arc::clone(&displays),
    }));
    assert_eq!(error.code().as_str(), "XAmzContentSHA256Mismatch");
    assert_eq!(
        displays.load(Ordering::Relaxed),
        0,
        "classified body failures need only their public message"
    );
}

#[tokio::test]
#[serial_test::serial]
async fn snowball_member_mtime_requires_member_replication_authorization() {
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::bucket::metadata::{BUCKET_POLICY_CONFIG, BUCKET_VERSIONING_CONFIG};
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use http::Method;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("extract-time-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    metadata_sys::update(
        &bucket,
        BUCKET_VERSIONING_CONFIG,
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
    )
    .await
    .expect("enable versioning");
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    for (replicate, explicit_version, mtime) in [
        (false, false, 2_524_608_000_u64),
        (false, false, 1_000_000_000),
        (false, true, 2_524_608_000),
        (true, false, 1_704_000_123),
        (true, true, 2_524_608_000),
    ] {
        let actions = if replicate {
            vec!["s3:PutObject", "s3:ReplicateObject"]
        } else {
            vec!["s3:PutObject"]
        };
        let policy = serde_json::json!({"Version":"2012-10-17", "Statement":[{
            "Effect":"Allow", "Principal":"*", "Action":actions,
            "Resource":format!("arn:aws:s3:::{bucket}/*")
        }]});
        metadata_sys::update(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).expect("policy JSON"))
            .await
            .expect("install member permissions");
        let member = match (replicate, explicit_version) {
            (true, false) => "authorized-time-only.txt",
            (true, true) => "replicated.txt",
            (false, true) => "denied-version.txt",
            (false, false) => "ordinary.txt",
        };
        let mut builder = Builder::new(Vec::new());
        let mut header = Header::new_gnu();
        header.set_size(1);
        header.set_mode(0o644);
        header.set_mtime(mtime);
        header.set_cksum();
        builder
            .append_data(&mut header, member, &b"x"[..])
            .await
            .expect("append member");
        let folder = format!("{member}-folder/");
        let mut header = Header::new_gnu();
        header.set_entry_type(tokio_tar::EntryType::Directory);
        header.set_size(0);
        header.set_mode(0o755);
        header.set_mtime(mtime);
        header.set_cksum();
        if !explicit_version {
            builder
                .append_data(&mut header, &folder, &b""[..])
                .await
                .expect("append folder");
        }
        let archive = builder.into_inner().await.expect("finish archive");
        let before = OffsetDateTime::now_utc();
        let input = PutObjectWriteInput {
            version_id: explicit_version.then(|| Uuid::new_v4().to_string()),
            ..archive_input(&bucket, "archive.tar", archive)
        };
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo::default());
        let result = Box::pin(usecase.execute_put_object_extract_owned(archive_envelope(Method::PUT, extensions), input)).await;
        if explicit_version && !replicate {
            assert_eq!(
                result
                    .expect_err("version selection requires member replication permission")
                    .code(),
                &S3ErrorCode::AccessDenied
            );
            let missing = store
                .get_object_info(&bucket, member, &ObjectOptions::default())
                .await
                .expect_err("unauthorized version cannot publish a member");
            assert!(is_err_object_not_found(&missing));
            continue;
        }
        result.expect("extract member");
        let info = store
            .get_object_info(&bucket, member, &ObjectOptions::default())
            .await
            .expect("current member");
        let actual = info.mod_time.expect("stored timestamp");
        if replicate {
            assert_eq!(actual.unix_timestamp(), i64::try_from(mtime).expect("timestamp"));
        } else {
            assert!(
                actual >= before && actual <= OffsetDateTime::now_utc(),
                "ordinary upload used archive time: {actual}"
            );
        }
        if !explicit_version {
            // It replaces a folder of the same name, and has to be newer than that.
            let info = store
                .get_object_info(&bucket, &folder, &ObjectOptions::default())
                .await
                .expect("extracted folder");
            assert!(info.mod_time >= Some(before), "folder used archive time: {:?}", info.mod_time);
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn snowball_owned_member_put_iam_gates_creation_and_overwrite() {
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::bucket::metadata::BUCKET_POLICY_CONFIG;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use crate::app::storage_api::test::contract::object::ObjectIO as _;
    use crate::app::storage_api::test::{StorageObjectOptions, StoragePutObjReader};
    use http::Method;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("extract-member-iam-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    store
        .put_object(
            &bucket,
            "denied-existing",
            &mut StoragePutObjReader::from_vec(b"original".to_vec()),
            &StorageObjectOptions::default(),
        )
        .await
        .expect("create original object");
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {"Effect":"Allow", "Principal":"*", "Action":"s3:PutObject", "Resource":format!("arn:aws:s3:::{bucket}/*")},
            {"Effect":"Deny", "Principal":"*", "Action":"s3:PutObject", "Resource":format!("arn:aws:s3:::{bucket}/denied*")}
        ]
    });
    metadata_sys::update(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).expect("policy JSON"))
        .await
        .expect("install member policy");
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let options = ObjectOptions::default();
    let original = store
        .get_object_info(&bucket, "denied-existing", &options)
        .await
        .expect("original object");
    for (member, allowed) in [("denied-existing", false), ("denied-new", false), ("allowed-new", true)] {
        let mut builder = Builder::new(Vec::new());
        let mut header = Header::new_gnu();
        header.set_size(1);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, member, &b"x"[..])
            .await
            .expect("archive member");
        let archive = builder.into_inner().await.expect("finish archive");
        let input = archive_input(&bucket, "archive.tar", archive);
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo::default());
        let envelope = archive_envelope(Method::PUT, extensions);

        let result = Box::pin(usecase.execute_put_object_extract_owned(envelope, input)).await;
        if allowed {
            result.expect("caller is allowed to write member");
            let info = store
                .get_object_info(&bucket, member, &options)
                .await
                .expect("allowed member exists");
            assert_eq!(info.size, 1);
        } else {
            assert_eq!(result.expect_err("IAM must deny the member").code().as_str(), "AccessDenied");
            if member == "denied-existing" {
                let after = store
                    .get_object_info(&bucket, member, &options)
                    .await
                    .expect("original remains");
                assert_eq!(after.size, original.size);
                assert_eq!(after.etag, original.etag);
            } else {
                let missing = store
                    .get_object_info(&bucket, member, &options)
                    .await
                    .expect_err("denied member absent");
                assert!(is_err_object_not_found(&missing), "{missing}");
            }
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn snowball_member_iam_reloads_outer_cached_tags_after_change() {
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::bucket::metadata::BUCKET_POLICY_CONFIG;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use crate::app::storage_api::test::{StorageObjectOptions, StoragePutObjReader};
    use http::Method;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("extract-stale-member-tags-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {"Effect":"Allow", "Principal":"*", "Action":"s3:PutObject",
             "Resource":format!("arn:aws:s3:::{bucket}/*")},
            {"Effect":"Deny", "Principal":"*", "Action":"s3:PutObject",
             "Resource":format!("arn:aws:s3:::{bucket}/*"),
             "Condition":{"StringEquals":{"s3:ExistingObjectTag/classification":"private"}}}
        ]
    });
    metadata_sys::update(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).expect("policy JSON"))
        .await
        .expect("install bucket policy");
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    for (key, current_tag, allowed) in [("changed.tar", "private", false), ("unchanged.tar", "public", true)] {
        let opts = |tag: &str| StorageObjectOptions {
            user_defined: HashMap::from([(AMZ_OBJECT_TAGGING.to_owned(), format!("classification={tag}"))]),
            ..Default::default()
        };
        store
            .put_object(&bucket, key, &mut StoragePutObjReader::from_vec(b"before".to_vec()), &opts("public"))
            .await
            .expect("create public original");
        let mut builder = Builder::new(Vec::new());
        let mut header = Header::new_ustar();
        header.set_size(1);
        header.set_mode(0o644);
        builder
            .append_data(&mut header, key, &b"x"[..])
            .await
            .expect("archive member");
        let archive = builder.into_inner().await.expect("finish archive");
        let input = archive_input(&bucket, key, archive);
        let mut extensions = http::Extensions::new();
        let req_info = ReqInfo {
            bucket: Some(bucket.clone()),
            object: Some(key.to_owned()),
            ..Default::default()
        };
        extensions.insert(req_info);
        let mut envelope = archive_envelope(Method::PUT, extensions);
        authorize_request(&mut envelope, Action::S3Action(S3Action::PutObjectAction))
            .await
            .expect("outer authorization caches public tags");
        assert!(envelope.object_tag_conditions().is_some(), "outer tag lookup must be exercised");
        if !allowed {
            store
                .put_object(
                    &bucket,
                    key,
                    &mut StoragePutObjReader::from_vec(b"private original".to_vec()),
                    &opts(current_tag),
                )
                .await
                .expect("change the object after outer authorization");
        }
        let before = store
            .get_object_info(&bucket, key, &ObjectOptions::default())
            .await
            .expect("object before");

        let result = Box::pin(usecase.execute_put_object_extract_owned(envelope, input)).await;
        let after = store
            .get_object_info(&bucket, key, &ObjectOptions::default())
            .await
            .expect("object after");
        if allowed {
            result.expect("unchanged public member is allowed");
            assert_eq!(after.size, 1);
        } else {
            assert_eq!(result.expect_err("private member must be denied").code().as_str(), "AccessDenied");
            assert_eq!(after.etag, before.etag, "denied member must not overwrite");
            assert_eq!(after.user_tags.as_str(), "classification=private");
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn snowball_pax_tags_override_post_policy_projection_for_member_iam() {
    use crate::app::storage_api::context::{PostObjectPolicyHeaders, PostObjectRequestMarker};
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::bucket::metadata::BUCKET_POLICY_CONFIG;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use http::Method;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("extract-pax-post-policy-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {"Effect":"Allow", "Principal":"*", "Action":["s3:PutObject", "s3:PutObjectTagging"],
             "Resource":format!("arn:aws:s3:::{bucket}/*")},
            {"Effect":"Deny", "Principal":"*", "Action":"s3:PutObject",
             "Resource":format!("arn:aws:s3:::{bucket}/*"),
             "Condition":{"StringEquals":{"s3:RequestObjectTag/classification":"public"}}}
        ]
    });
    metadata_sys::update(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).expect("policy JSON"))
        .await
        .expect("install bucket policy");
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    for (projected, tag, allowed) in [(true, "public", false), (false, "public", false), (true, "private", true)] {
        let member = format!("member-{projected}-{tag}");
        let record = pax_record("minio.metadata.x-amz-tagging", format!("classification={tag}").as_bytes());
        let mut builder = Builder::new(Vec::new());
        let mut extension = Header::new_ustar();
        extension.set_size(u64::try_from(record.len()).expect("PAX size"));
        extension.set_entry_type(EntryType::XHeader);
        builder
            .append_data(&mut extension, "pax", &record[..])
            .await
            .expect("PAX record");
        let mut header = Header::new_ustar();
        header.set_size(1);
        header.set_mode(0o644);
        builder
            .append_data(&mut header, &member, &b"x"[..])
            .await
            .expect("archive member");
        let archive = builder.into_inner().await.expect("finish archive");
        let input = archive_input(&bucket, "archive.tar", archive);
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo::default());
        extensions.insert(PostObjectRequestMarker);
        if projected {
            let mut headers = HeaderMap::new();
            headers.insert("x-amz-tagging", HeaderValue::from_static("classification=private"));
            extensions.insert(PostObjectPolicyHeaders(headers));
        }
        let envelope = archive_envelope(Method::POST, extensions);

        // Exercise member IAM independently of the outer POST admission check.
        let result = Box::pin(usecase.execute_put_object_extract_inner(envelope, input)).await;
        let stored = store.get_object_info(&bucket, &member, &ObjectOptions::default()).await;
        if allowed {
            result.expect("private member is authorized");
            assert_eq!(stored.expect("private member stored").user_tags.as_str(), "classification=private");
        } else {
            assert_eq!(result.expect_err("public member must be denied").code().as_str(), "AccessDenied");
            assert!(is_err_object_not_found(&stored.expect_err("denied member must not be stored")));
        }
    }
}

#[tokio::test]
#[serial_test::serial]
async fn snowball_owned_member_privileges_gate_storage() {
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::bucket::metadata::BUCKET_POLICY_CONFIG;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use http::Method;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("extract-privileges-{}", Uuid::new_v4());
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
        .expect("create locked bucket");
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let mut retention = pax_record("minio.metadata.x-amz-object-lock-mode", b"GOVERNANCE");
    retention.extend(pax_record("minio.metadata.x-amz-object-lock-retain-until-date", b"2099-01-01T00:00:00Z"));
    for (action, record, metadata_key, expected) in [
        (
            "s3:PutObjectTagging",
            pax_record("minio.metadata.x-amz-tagging", b"classification=public"),
            AMZ_OBJECT_TAGGING,
            "classification=public",
        ),
        ("s3:PutObjectRetention", retention, AMZ_OBJECT_LOCK_MODE_LOWER, "GOVERNANCE"),
        (
            "s3:PutObjectLegalHold",
            pax_record("minio.metadata.x-amz-object-lock-legal-hold", b"ON"),
            AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER,
            "ON",
        ),
    ] {
        for permission in ["missing", "deny", "allow"] {
            let resource = format!("arn:aws:s3:::{bucket}/*");
            let mut statements = vec![serde_json::json!({
                "Effect":"Allow", "Principal":"*", "Action":["s3:PutObject"], "Resource":resource
            })];
            if permission != "missing" {
                statements.push(serde_json::json!({
                    "Effect":if permission == "allow" { "Allow" } else { "Deny" },
                    "Principal":"*", "Action":[action], "Resource":resource
                }));
            }
            let policy = serde_json::json!({"Version":"2012-10-17", "Statement":statements});
            metadata_sys::update(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).expect("policy JSON"))
                .await
                .expect("install member policy");
            let member = format!("{}-{permission}.txt", action.trim_start_matches("s3:"));
            let mut builder = Builder::new(Vec::new());
            let mut extension = Header::new_ustar();
            extension.set_size(record.len() as u64);
            extension.set_entry_type(EntryType::XHeader);
            builder
                .append_data(&mut extension, "pax", &record[..])
                .await
                .expect("PAX record");
            let mut header = Header::new_ustar();
            header.set_size(1);
            header.set_mode(0o644);
            builder
                .append_data(&mut header, &member, &b"x"[..])
                .await
                .expect("archive member");
            let archive = builder.into_inner().await.expect("finish archive");
            let input = archive_input(&bucket, "archive.tar", archive);
            let mut extensions = http::Extensions::new();
            extensions.insert(ReqInfo::default());
            let envelope = archive_envelope(Method::PUT, extensions);

            let result = Box::pin(usecase.execute_put_object_extract_owned(envelope, input)).await;
            let stored = store.get_object_info(&bucket, &member, &ObjectOptions::default()).await;
            if permission == "allow" {
                result.expect("authorized member");
                let info = stored.expect("authorized member stored");
                assert_eq!(info.size, 1);
                if metadata_key == AMZ_OBJECT_TAGGING {
                    assert_eq!(info.user_tags.as_str(), expected, "{action}");
                } else {
                    assert_eq!(info.user_defined.get(metadata_key).map(String::as_str), Some(expected), "{action}");
                }
            } else {
                assert_eq!(
                    result.expect_err("member privilege required").code().as_str(),
                    "AccessDenied",
                    "{action}: {permission}"
                );
                assert!(is_err_object_not_found(&stored.expect_err("refused member must not be stored")));
            }
        }
    }
}

#[tokio::test]
async fn archive_etag_reader_validates_sha256_before_completion() {
    let payload = b"archive-with-wrong-sha256".to_vec();
    let expected_length = i64::try_from(payload.len()).expect("fixture length must fit i64");
    let hash_reader = HashReader::from_stream(
        std::io::Cursor::new(payload),
        expected_length,
        expected_length,
        None,
        Some("00".repeat(32)),
        false,
    )
    .expect("hash reader should be created");
    let state = Arc::new(Mutex::new(ExtractArchiveUploadState::default()));
    let mut reader = ExtractArchiveEtagReader::new(
        hash_reader,
        u64::try_from(expected_length).expect("fixture length must fit u64"),
        state.clone(),
    );
    let mut output = Vec::new();
    let err = reader
        .read_to_end(&mut output)
        .await
        .expect_err("SHA-256 must be checked before upload completion");

    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(!state.lock().expect("archive state lock must remain healthy").body_complete);
    let error = map_extract_archive_error(err);
    assert_eq!(error.code().as_str(), "XAmzContentSHA256Mismatch");
    assert_eq!(error.status_code(), Some(http::StatusCode::BAD_REQUEST));
    let mismatch = error
        .source()
        .and_then(|source| source.downcast_ref::<std::io::Error>())
        .and_then(std::io::Error::get_ref)
        .and_then(|source| source.downcast_ref::<rustfs_rio::Sha256Mismatch>())
        .expect("the mapped failure must retain the digest verifier's typed source");
    assert_eq!(mismatch.expected_sha256, "00".repeat(32));
    assert_ne!(mismatch.calculated_sha256, mismatch.expected_sha256);
}

fn pax_record(key: &str, value: &[u8]) -> Vec<u8> {
    let body_len = 1 + key.len() + 1 + value.len() + 1;
    let mut len = body_len + 1;
    loop {
        let actual_len = len.to_string().len() + body_len;
        if actual_len == len {
            break;
        }
        len = actual_len;
    }

    let mut record = format!("{len} {key}=").into_bytes();
    record.extend_from_slice(value);
    record.push(b'\n');
    assert_eq!(record.len(), len);
    record
}

async fn entry_with_local_pax(record: &[u8], entry_type: EntryType) -> tokio_tar::Entry<Archive<std::io::Cursor<Vec<u8>>>> {
    let mut builder = Builder::new(std::io::Cursor::new(Vec::new()));
    let mut extension = Header::new_ustar();
    extension.set_size(record.len() as u64);
    extension.set_entry_type(EntryType::XHeader);
    builder
        .append_data(&mut extension, "pax", record)
        .await
        .expect("local PAX fixture should be appended");

    let mut member = Header::new_ustar();
    member.set_size(0);
    member.set_entry_type(entry_type);
    if entry_type == EntryType::Symlink {
        member.set_link_name("target").expect("symlink fixture should have a target");
    }
    builder
        .append_data(&mut member, "member", std::io::Cursor::new(Vec::new()))
        .await
        .expect("member fixture should be appended");

    let bytes = builder
        .into_inner()
        .await
        .expect("fixture builder should finish")
        .into_inner();
    let mut archive = Archive::new(std::io::Cursor::new(bytes));
    let mut entries = archive.entries().expect("fixture archive should be iterable");
    entries
        .next()
        .await
        .expect("fixture should contain a logical member")
        .expect("fixture member should parse")
}

#[tokio::test]
async fn archive_transport_checks_eof_before_releasing_the_final_frame() {
    let data = || Ok(Bytes::from_static(b"ab"));
    let late_error: StdError = Box::new(std::io::Error::other("trailer verification failed"));
    for (tail, expected) in [
        (Ok(Bytes::new()), None),
        (data(), Some("archive body exceeded expected Content-Length")),
        (Err(late_error), Some("trailer verification failed")),
    ] {
        let body = Box::new(futures::stream::iter([data(), data(), tail]));
        let mut chunks = Box::pin(archive_transport_chunks(body, 4));
        assert_eq!(chunks.next().await.unwrap().unwrap(), "ab");
        let last = chunks.next().await.unwrap();
        if let Some(message) = expected {
            assert_eq!(last.unwrap_err().to_string(), message);
        } else {
            assert_eq!(last.unwrap(), "ab");
        }
        assert!(chunks.next().await.is_none());
    }
}

#[tokio::test]
async fn archive_etag_reader_validates_raw_eof_before_returning_final_byte() {
    let payload = b"decoder-consumed-exact-body".to_vec();
    let state = Arc::new(Mutex::new(ExtractArchiveUploadState::default()));
    let mut reader = ExtractArchiveEtagReader::new(
        std::io::Cursor::new(payload.clone()),
        u64::try_from(payload.len()).expect("fixture length must fit u64"),
        state.clone(),
    );
    let mut output = Vec::new();

    reader
        .read_to_end(&mut output)
        .await
        .expect("exact body should validate through raw EOF");

    assert_eq!(output, payload);
    let expected_etag = hex_simd::encode_to_string(Md5::digest(&payload), hex_simd::AsciiCase::Lower);
    let state = state.lock().expect("archive state lock must remain healthy");
    assert!(state.body_complete);
    assert_eq!(state.etag.as_deref(), Some(expected_etag.as_str()));
}

#[tokio::test]
async fn archive_etag_reader_rejects_short_and_overlong_bodies() {
    let payload = b"body-length-fixture".to_vec();

    let short_state = Arc::new(Mutex::new(ExtractArchiveUploadState::default()));
    let mut short = ExtractArchiveEtagReader::new(
        std::io::Cursor::new(payload.clone()),
        u64::try_from(payload.len() + 1).expect("fixture length must fit u64"),
        short_state.clone(),
    );
    let short_err = short
        .read_to_end(&mut Vec::new())
        .await
        .expect_err("short body must be rejected");
    assert_eq!(short_err.kind(), std::io::ErrorKind::UnexpectedEof);
    assert!(
        !short_state
            .lock()
            .expect("archive state lock must remain healthy")
            .body_complete
    );

    let overlong_state = Arc::new(Mutex::new(ExtractArchiveUploadState::default()));
    let mut overlong = ExtractArchiveEtagReader::new(
        std::io::Cursor::new(payload.clone()),
        u64::try_from(payload.len() - 1).expect("fixture length must fit u64"),
        overlong_state.clone(),
    );
    let overlong_err = overlong
        .read_to_end(&mut Vec::new())
        .await
        .expect_err("overlong body must be rejected");
    assert_eq!(overlong_err.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        !overlong_state
            .lock()
            .expect("archive state lock must remain healthy")
            .body_complete
    );
}

#[tokio::test]
async fn archive_etag_reader_validates_content_md5_before_completion() {
    let payload = b"archive-with-wrong-content-md5".to_vec();
    let expected_length = i64::try_from(payload.len()).expect("fixture length must fit i64");
    let hash_reader = HashReader::from_stream(
        std::io::Cursor::new(payload),
        expected_length,
        expected_length,
        Some("00000000000000000000000000000000".to_string()),
        None,
        false,
    )
    .expect("hash reader should be created");
    let state = Arc::new(Mutex::new(ExtractArchiveUploadState::default()));
    let mut reader = ExtractArchiveEtagReader::new(
        hash_reader,
        u64::try_from(expected_length).expect("fixture length must fit u64"),
        state.clone(),
    );

    let err = reader
        .read_to_end(&mut Vec::new())
        .await
        .expect_err("Content-MD5 must be checked before upload completion");

    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(!state.lock().expect("archive state lock must remain healthy").body_complete);
    let error = map_extract_archive_error(err);
    assert_eq!(error.code(), &S3ErrorCode::BadDigest);
    assert_eq!(error.status_code(), Some(http::StatusCode::BAD_REQUEST));
}

#[tokio::test]
async fn snowball_pax_rejects_unpaired_object_lock_retention() {
    let record = pax_record("minio.metadata.x-amz-object-lock-mode", b"GOVERNANCE");
    let mut builder = Builder::new(Vec::new());
    let mut extension = Header::new_ustar();
    extension.set_size(record.len() as u64);
    extension.set_entry_type(EntryType::XHeader);
    builder.append_data(&mut extension, "pax", &record[..]).await.unwrap();

    let mut file = Header::new_ustar();
    file.set_size(0);
    builder.append_data(&mut file, "object", &b""[..]).await.unwrap();
    let mut archive = Archive::new(std::io::Cursor::new(builder.into_inner().await.unwrap()));
    let mut entries = archive.entries().unwrap();
    let mut entry = entries.next().await.unwrap().unwrap();
    let mut metadata = HashMap::from([
        (AMZ_OBJECT_LOCK_MODE_LOWER.to_string(), "COMPLIANCE".to_string()),
        (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_string(), "2030-01-01T00:00:00Z".to_string()),
    ]);
    let mut opts = ObjectOptions::default();
    let state = metadata_sys::ObjectLockConfigState::Configured {
        config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        },
        updated_at: OffsetDateTime::now_utc(),
    };

    let err = apply_extract_entry_pax_extensions_for_test(&mut entry, "bucket", "object", &state, &mut metadata, &mut opts)
        .await
        .unwrap_err()
        .into_s3_error();

    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(metadata.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str), Some("COMPLIANCE"));
}

#[tokio::test]
async fn snowball_pax_privileged_fields_require_independent_authorization() {
    let mut retention = pax_record("minio.metadata.X-Amz-Object-Lock-Mode", b"GOVERNANCE");
    retention.extend(pax_record("minio.metadata.X-Amz-Object-Lock-Retain-Until-Date", b"2099-01-01T00:00:00Z"));
    let cases = [
        ("retention", retention, (true, false, false)),
        (
            "legal-hold",
            pax_record("minio.metadata.X-Amz-Object-Lock-Legal-Hold", b"ON"),
            (false, true, false),
        ),
        (
            "version-id",
            pax_record("minio.versionId", Uuid::nil().to_string().as_bytes()),
            (false, false, true),
        ),
        (
            "replication-status",
            pax_record("minio.metadata.x-amz-replication-status", b"REPLICA"),
            (false, false, true),
        ),
    ];
    let state = metadata_sys::ObjectLockConfigState::Configured {
        config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        },
        updated_at: OffsetDateTime::now_utc(),
    };

    for (case, record, expected) in cases {
        let mut builder = Builder::new(Vec::new());
        let mut extension = Header::new_ustar();
        extension.set_size(record.len() as u64);
        extension.set_entry_type(EntryType::XHeader);
        builder.append_data(&mut extension, "pax", &record[..]).await.unwrap();
        let mut file = Header::new_ustar();
        file.set_size(0);
        builder.append_data(&mut file, "object", &b""[..]).await.unwrap();
        let mut archive = Archive::new(std::io::Cursor::new(builder.into_inner().await.unwrap()));
        let mut entries = archive.entries().unwrap();
        let mut entry = entries.next().await.unwrap().unwrap();

        let mut opts = ObjectOptions::default();
        let authorization =
            apply_extract_entry_pax_extensions_for_test(&mut entry, "bucket", "object", &state, &mut HashMap::new(), &mut opts)
                .await
                .unwrap();

        assert_eq!(
            (
                authorization.object_lock_mode.is_some() || authorization.object_lock_retain_until_date.is_some(),
                authorization.object_lock_legal_hold_status.is_some(),
                opts.version_id.is_some() || opts.delete_marker_replication_status() == ReplicationStatusType::Replica,
            ),
            expected,
            "{case} must request only its own additional authorization"
        );
        match case {
            "retention" => {
                assert!(authorization.headers.contains_key(AMZ_OBJECT_LOCK_MODE_LOWER));
                assert!(authorization.headers.contains_key(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER));
            }
            "legal-hold" => {
                assert_eq!(
                    authorization
                        .headers
                        .get(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER)
                        .and_then(|value| value.to_str().ok()),
                    Some("ON")
                );
                assert!(authorization.object_lock_legal_hold_status.is_some());
            }
            "version-id" => assert_eq!(opts.version_id.as_deref(), Some(Uuid::nil().to_string().as_str())),
            "replication-status" => {
                assert!(!authorization.headers.contains_key(AMZ_BUCKET_REPLICATION_STATUS));
                assert_eq!(opts.delete_marker_replication_status(), ReplicationStatusType::Replica);
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn snowball_pax_rejects_invalid_retention_and_replication_values() {
    let mut invalid_mode = pax_record("minio.metadata.X-Amz-Object-Lock-Mode", b"INVALID");
    invalid_mode.extend(pax_record("minio.metadata.X-Amz-Object-Lock-Retain-Until-Date", b"2099-01-01T00:00:00Z"));
    let mut invalid_date = pax_record("minio.metadata.X-Amz-Object-Lock-Mode", b"COMPLIANCE");
    invalid_date.extend(pax_record("minio.metadata.X-Amz-Object-Lock-Retain-Until-Date", b"not-a-date"));
    let cases = [
        ("invalid-mode", invalid_mode),
        ("invalid-date", invalid_date),
        (
            "invalid-replication-status",
            pax_record("minio.metadata.x-amz-replication-status", b"INVALID"),
        ),
        ("invalid-version-id", pax_record("minio.versionId", b"not-a-uuid")),
        ("non-exact-null-version-id", pax_record("minio.versionId", b"NULL")),
    ];
    let state = metadata_sys::ObjectLockConfigState::Configured {
        config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        },
        updated_at: OffsetDateTime::now_utc(),
    };

    for (case, record) in cases {
        let mut builder = Builder::new(Vec::new());
        let mut extension = Header::new_ustar();
        extension.set_size(record.len() as u64);
        extension.set_entry_type(EntryType::XHeader);
        builder.append_data(&mut extension, "pax", &record[..]).await.unwrap();
        let mut file = Header::new_ustar();
        file.set_size(0);
        builder.append_data(&mut file, "object", &b""[..]).await.unwrap();
        let mut archive = Archive::new(std::io::Cursor::new(builder.into_inner().await.unwrap()));
        let mut entries = archive.entries().unwrap();
        let mut entry = entries.next().await.unwrap().unwrap();
        let err = apply_extract_entry_pax_extensions_for_test(
            &mut entry,
            "bucket",
            "object",
            &state,
            &mut HashMap::new(),
            &mut ObjectOptions::default(),
        )
        .await
        .unwrap_err()
        .into_s3_error();

        assert!(
            err.code() == &S3ErrorCode::InvalidArgument || err.code() == &S3ErrorCode::MalformedXML,
            "{case}"
        );
    }
}

#[tokio::test]
async fn snowball_pax_preserves_canonical_minio_metadata_and_valid_retention() {
    let mut record = pax_record("minio.metadata.Content-Type", b"text/plain");
    record.extend(pax_record("minio.metadata.X-Amz-Meta-Owner", b"alice"));
    record.extend(pax_record("minio.metadata.project", b"alpha-demo"));
    record.extend(pax_record("minio.metadata.x-amz-tagging", b"classification=public"));
    record.extend(pax_record("minio.versionId", Uuid::nil().to_string().as_bytes()));
    record.extend(pax_record("minio.metadata.x-amz-replication-status", b"REPLICA"));
    record.extend(pax_record("minio.metadata.X-Amz-Object-Lock-Mode", b"GOVERNANCE"));
    record.extend(pax_record("minio.metadata.X-Amz-Object-Lock-Retain-Until-Date", b"2099-01-01T00:00:00Z"));
    record.extend(pax_record("minio.metadata.X-Amz-Object-Lock-Legal-Hold", b"ON"));
    let mut builder = Builder::new(Vec::new());
    let mut extension = Header::new_ustar();
    extension.set_size(record.len() as u64);
    extension.set_entry_type(EntryType::XHeader);
    builder.append_data(&mut extension, "pax", &record[..]).await.unwrap();

    let mut file = Header::new_ustar();
    file.set_size(0);
    builder.append_data(&mut file, "object.txt", &b""[..]).await.unwrap();
    let mut archive = Archive::new(std::io::Cursor::new(builder.into_inner().await.unwrap()));
    let mut entries = archive.entries().unwrap();
    let mut entry = entries.next().await.unwrap().unwrap();
    let mut metadata = HashMap::from([
        (AMZ_OBJECT_LOCK_MODE_LOWER.to_string(), "COMPLIANCE".to_string()),
        (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_string(), "2030-01-01T00:00:00Z".to_string()),
    ]);
    let mut opts = ObjectOptions::default();
    let state = metadata_sys::ObjectLockConfigState::Configured {
        config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        },
        updated_at: OffsetDateTime::now_utc(),
    };

    let authorization =
        apply_extract_entry_pax_extensions_for_test(&mut entry, "bucket", "object.txt", &state, &mut metadata, &mut opts)
            .await
            .unwrap();

    assert_eq!(metadata.get("content-type").map(String::as_str), Some("text/plain"));
    assert_eq!(visible_user_metadata(&metadata, "owner").as_deref(), Some("alice"));
    assert_eq!(visible_user_metadata(&metadata, "project").as_deref(), Some("alpha-demo"));
    assert_eq!(metadata.get(AMZ_OBJECT_TAGGING).map(String::as_str), Some("classification=public"));
    assert!(!metadata.contains_key("x-amz-tagging"));
    assert_eq!(metadata.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str), Some("GOVERNANCE"));
    assert_eq!(
        metadata.get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER).map(String::as_str),
        Some("2099-01-01T00:00:00Z")
    );
    assert_eq!(metadata.get(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER).map(String::as_str), Some("ON"));
    assert!(metadata.contains_key("x-rustfs-internal-objectlock-legalhold-timestamp"));
    assert!(metadata.contains_key("x-minio-internal-objectlock-legalhold-timestamp"));
    assert_eq!(metadata.get(AMZ_BUCKET_REPLICATION_STATUS).map(String::as_str), Some("REPLICA"));
    assert_eq!(opts.version_id.as_deref(), Some("00000000-0000-0000-0000-000000000000"));
    assert!(authorization.object_lock_mode.is_some());
    assert!(authorization.object_lock_retain_until_date.is_some());
    assert!(authorization.object_lock_legal_hold_status.is_some());
    assert!(opts.version_id.is_some());
    assert!(!authorization.headers.contains_key(AMZ_BUCKET_REPLICATION_STATUS));
    assert_eq!(opts.delete_marker_replication_status(), ReplicationStatusType::Replica);
}

#[test]
fn snowball_pax_retention_auth_view_normalizes_offset_to_same_instant() {
    let mut overrides = ExtractPaxOverrides::default();
    overrides
        .overlay_record("minio.metadata.x-amz-object-lock-mode", "GOVERNANCE")
        .expect("retention mode should parse");
    overrides
        .overlay_record("minio.metadata.x-amz-object-lock-retain-until-date", "2099-01-01T00:00:00-02:00")
        .expect("offset retention date should parse");
    let state = metadata_sys::ObjectLockConfigState::Configured {
        config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        },
        updated_at: OffsetDateTime::now_utc(),
    };
    let mut metadata = HashMap::new();
    let authorization =
        apply_extract_pax_overrides(&overrides, "bucket", "object", &state, &mut metadata, &mut ObjectOptions::default())
            .expect("valid offset retention should apply");

    let auth_value = authorization
        .headers
        .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
        .and_then(|value| value.to_str().ok())
        .expect("IAM view should contain canonical retention date");
    assert_eq!(auth_value, "2099-01-01T02:00:00Z");
    let stored_value = metadata
        .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
        .expect("retention date should be persisted");
    let auth_instant = OffsetDateTime::parse(auth_value, &Rfc3339).expect("canonical auth time should parse");
    let stored_instant = OffsetDateTime::parse(stored_value, &Rfc3339).expect("stored retention time should parse");
    assert_eq!(auth_instant, stored_instant);
}

#[tokio::test]
async fn snowball_pax_rejects_legal_hold_without_bucket_object_lock() {
    let record = pax_record("minio.metadata.X-Amz-Object-Lock-Legal-Hold", b"ON");
    let mut builder = Builder::new(Vec::new());
    let mut extension = Header::new_ustar();
    extension.set_size(record.len() as u64);
    extension.set_entry_type(EntryType::XHeader);
    builder.append_data(&mut extension, "pax", &record[..]).await.unwrap();

    let mut file = Header::new_ustar();
    file.set_size(0);
    builder.append_data(&mut file, "object", &b""[..]).await.unwrap();
    let mut archive = Archive::new(std::io::Cursor::new(builder.into_inner().await.unwrap()));
    let mut entries = archive.entries().unwrap();
    let mut entry = entries.next().await.unwrap().unwrap();
    let mut metadata = HashMap::new();
    let err = apply_extract_entry_pax_extensions_for_test(
        &mut entry,
        "bucket",
        "object",
        &metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
        &mut metadata,
        &mut ObjectOptions::default(),
    )
    .await
    .unwrap_err()
    .into_s3_error();

    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    assert!(!metadata.contains_key(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER));
}

#[tokio::test]
async fn snowball_pax_rejects_invalid_legal_hold_status() {
    let record = pax_record("minio.metadata.X-Amz-Object-Lock-Legal-Hold", b"INVALID");
    let mut builder = Builder::new(Vec::new());
    let mut extension = Header::new_ustar();
    extension.set_size(record.len() as u64);
    extension.set_entry_type(EntryType::XHeader);
    builder.append_data(&mut extension, "pax", &record[..]).await.unwrap();

    let mut file = Header::new_ustar();
    file.set_size(0);
    builder.append_data(&mut file, "object", &b""[..]).await.unwrap();
    let mut archive = Archive::new(std::io::Cursor::new(builder.into_inner().await.unwrap()));
    let mut entries = archive.entries().unwrap();
    let mut entry = entries.next().await.unwrap().unwrap();
    let mut metadata = HashMap::new();
    let state = metadata_sys::ObjectLockConfigState::Configured {
        config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        },
        updated_at: OffsetDateTime::now_utc(),
    };
    let err = apply_extract_entry_pax_extensions_for_test(
        &mut entry,
        "bucket",
        "object",
        &state,
        &mut metadata,
        &mut ObjectOptions::default(),
    )
    .await
    .unwrap_err()
    .into_s3_error();

    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    assert!(!metadata.contains_key(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER));
}

#[test]
fn snowball_entry_type_allowlist_matches_minio_object_semantics() {
    for entry_type in [
        EntryType::Regular,
        EntryType::new(b'\0'),
        EntryType::Char,
        EntryType::Block,
        EntryType::Fifo,
        EntryType::GNUSparse,
    ] {
        assert_eq!(classify_extract_entry_type(entry_type), ExtractEntryKind::Object);
    }
    assert_eq!(classify_extract_entry_type(EntryType::Directory), ExtractEntryKind::Directory);
    for entry_type in [
        EntryType::Link,
        EntryType::Symlink,
        EntryType::Continuous,
        EntryType::XGlobalHeader,
        EntryType::XHeader,
        EntryType::SolarisXHeader,
        EntryType::Other(b'9'),
    ] {
        assert_eq!(classify_extract_entry_type(entry_type), ExtractEntryKind::Skip);
    }
}

#[test]
fn snowball_legacy_null_regular_directory_uses_effective_path_suffix() {
    let mut header = Header::new_old();
    header.as_mut_bytes()[TAR_TYPEFLAG_OFFSET] = b'\0';

    assert!(is_legacy_null_directory(&header, "directory/"));
    assert!(!is_legacy_null_directory(&header, "object"));

    header.set_entry_type(EntryType::Regular);
    assert!(!is_legacy_null_directory(&header, "directory/"));
}

#[test]
fn snowball_special_members_require_zero_declared_size() {
    for entry_type in [EntryType::Char, EntryType::Block, EntryType::Fifo] {
        validate_extract_special_entry_size(entry_type, 0).expect("zero-sized special member should be accepted");
        assert!(validate_extract_special_entry_size(entry_type, 1).is_err());
    }
    validate_extract_special_entry_size(EntryType::GNUSparse, 1).expect("GNU sparse members retain payload semantics");
}

#[test]
fn snowball_header_views_preserve_auth_context_and_filter_member_storage() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
    headers.insert(AMZ_SNOWBALL_EXTRACT_COMPAT, HeaderValue::from_static("true"));
    headers.insert(AMZ_MINIO_SNOWBALL_PREFIX, HeaderValue::from_static("prefix"));
    headers.insert("x-amz-meta-acme-snowball-ignore-dirs", HeaderValue::from_static("true"));
    headers.insert("snowball-auto-extract", HeaderValue::from_static("true"));
    headers.insert("rustfs-snowball-ignore-errors", HeaderValue::from_static("true"));
    headers.insert("x-amz-meta-owner", HeaderValue::from_static("alice"));
    headers.insert("cache-control", HeaderValue::from_static("max-age=60"));

    let auth_headers = headers.clone();
    let member_headers = snowball_member_headers(&headers);

    assert_eq!(auth_headers, headers, "IAM conditions must see every signed request header");
    assert!(auth_headers.contains_key(AMZ_SNOWBALL_EXTRACT));
    assert!(auth_headers.contains_key(AMZ_MINIO_SNOWBALL_PREFIX));
    assert!(!member_headers.contains_key(AMZ_SNOWBALL_EXTRACT));
    assert!(!member_headers.contains_key(AMZ_SNOWBALL_EXTRACT_COMPAT));
    assert!(!member_headers.contains_key(AMZ_MINIO_SNOWBALL_PREFIX));
    assert!(!member_headers.contains_key("x-amz-meta-acme-snowball-ignore-dirs"));
    assert!(!member_headers.contains_key("snowball-auto-extract"));
    assert!(!member_headers.contains_key("rustfs-snowball-ignore-errors"));
    assert_eq!(member_headers.get("x-amz-meta-owner"), Some(&HeaderValue::from_static("alice")));
    assert_eq!(member_headers.get("cache-control"), Some(&HeaderValue::from_static("max-age=60")));
}

#[test]
fn snowball_pax_tagging_reuses_put_tag_parser_and_validator() {
    let mut valid = ExtractPaxOverrides::default();
    valid
        .overlay_record("minio.metadata.x-amz-tagging", "project=rustfs&label=snowball%20import")
        .expect("encoded tags should fit in a PAX header");
    let mut metadata = HashMap::new();
    apply_extract_pax_overrides(
        &valid,
        "bucket",
        "tagged.txt",
        &metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
        &mut metadata,
        &mut ObjectOptions::default(),
    )
    .expect("valid object tags should be canonicalized");
    assert_eq!(
        metadata.get(AMZ_OBJECT_TAGGING).map(String::as_str),
        Some("project=rustfs&label=snowball+import")
    );

    let too_many = (0..11)
        .map(|index| format!("k{index}=v{index}"))
        .collect::<Vec<_>>()
        .join("&");
    for (case, tagging) in [
        ("duplicate", "project=rustfs&project=cli".to_string()),
        ("bad-percent-encoding", "project=rustfs%ZZ".to_string()),
        ("too-many", too_many),
    ] {
        let mut invalid = ExtractPaxOverrides::default();
        invalid
            .overlay_record("minio.metadata.x-amz-tagging", &tagging)
            .expect("tag validation should happen at member application");
        let err = apply_extract_pax_overrides(
            &invalid,
            "bucket",
            "tagged.txt",
            &metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
            &mut HashMap::new(),
            &mut ObjectOptions::default(),
        )
        .expect_err("invalid PAX object tags must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidTag, "{case}");
    }
}

#[test]
fn snowball_pax_auth_view_only_contains_applied_condition_fields() {
    let mut overrides = ExtractPaxOverrides::default();
    for (name, value) in [
        ("user-agent", "trusted"),
        ("authorization", "AWS4-HMAC-SHA256 injected"),
        ("x-amz-server-side-encryption", "AES256"),
        (AMZ_STORAGE_CLASS, "STANDARD"),
        ("x-amz-tagging", "project=rustfs"),
    ] {
        overrides
            .overlay_record(&format!("minio.metadata.{name}"), value)
            .expect("test PAX metadata should parse");
    }

    let authorization = apply_extract_pax_overrides(
        &overrides,
        "bucket",
        "object",
        &metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
        &mut HashMap::new(),
        &mut ObjectOptions::default(),
    )
    .expect("allowed PAX metadata should apply");

    assert_eq!(authorization.headers.len(), 2);
    assert_eq!(authorization.headers.get(AMZ_STORAGE_CLASS), Some(&HeaderValue::from_static("STANDARD")));
    assert_eq!(
        authorization.headers.get("x-amz-tagging"),
        Some(&HeaderValue::from_static("project=rustfs"))
    );
    for prohibited in ["user-agent", "authorization", "x-amz-server-side-encryption"] {
        assert!(!authorization.headers.contains_key(prohibited));
    }
}

#[test]
fn snowball_pax_rejects_invalid_storage_class() {
    let mut overrides = ExtractPaxOverrides::default();
    overrides
        .overlay_record("minio.metadata.x-amz-storage-class", "INVALID")
        .expect("storage class validation should happen after PAX parsing");

    let err = apply_extract_pax_overrides(
        &overrides,
        "bucket",
        "object",
        &metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
        &mut HashMap::new(),
        &mut ObjectOptions::default(),
    )
    .expect_err("invalid PAX storage class must be rejected");
    assert_eq!(err.code(), &S3ErrorCode::InvalidStorageClass);
    assert_eq!(err.message(), S3ErrorCode::InvalidStorageClass.default_message());
}

#[test]
fn snowball_pax_enforces_effective_metadata_budgets_without_panicking() {
    let header_name = "x-test";
    let exact_header_value = "v".repeat(EXTRACT_MAX_EFFECTIVE_PAX_HEADER_BYTES - header_name.len());
    let mut exact_headers = ExtractPaxOverrides::default();
    exact_headers
        .overlay_record(&format!("minio.metadata.{header_name}"), &exact_header_value)
        .expect("exact effective header budget should be accepted");
    assert_eq!(exact_headers.header_bytes, EXTRACT_MAX_EFFECTIVE_PAX_HEADER_BYTES);
    assert!(
        exact_headers
            .overlay_record(
                &format!("minio.metadata.{header_name}"),
                "v".repeat(EXTRACT_MAX_EFFECTIVE_PAX_HEADER_BYTES - header_name.len() + 1),
            )
            .is_err()
    );

    let user_name = "x-amz-meta-owner";
    let exact_user_value = "u".repeat(EXTRACT_MAX_EFFECTIVE_PAX_USER_METADATA_BYTES - user_name.len());
    let mut exact_user_metadata = ExtractPaxOverrides::default();
    exact_user_metadata
        .overlay_record(&format!("minio.metadata.{user_name}"), &exact_user_value)
        .expect("exact user metadata budget should be accepted");
    assert_eq!(exact_user_metadata.user_metadata_bytes, EXTRACT_MAX_EFFECTIVE_PAX_USER_METADATA_BYTES);
    assert!(
        exact_user_metadata
            .overlay_record(
                &format!("minio.metadata.{user_name}"),
                "u".repeat(EXTRACT_MAX_EFFECTIVE_PAX_USER_METADATA_BYTES - user_name.len() + 1),
            )
            .is_err()
    );

    let mut many_fields = ExtractPaxOverrides::default();
    let mut first_error = None;
    for index in 0..EXTRACT_MAX_EFFECTIVE_PAX_FIELDS + 1 {
        if let Err(err) = many_fields.overlay_record(&format!("minio.metadata.x-field-{index}"), "v") {
            first_error = Some(err);
            break;
        }
    }
    assert!(first_error.is_some(), "bounded PAX state must reject before HeaderMap capacity");
    assert!(many_fields.headers.len() < EXTRACT_MAX_EFFECTIVE_PAX_FIELDS);
}

#[test]
fn snowball_expanded_pax_metadata_total_accepts_exact_limit() {
    validate_extract_expanded_pax_metadata_total(EXTRACT_MAX_EXPANDED_PAX_METADATA_BYTES)
        .expect("exact expanded metadata limit should be accepted");
    assert!(validate_extract_expanded_pax_metadata_total(EXTRACT_MAX_EXPANDED_PAX_METADATA_BYTES + 1).is_err());
}

#[test]
fn snowball_pax_metadata_precedence_is_outer_then_local() {
    let mut local = ExtractPaxOverrides::default();
    local
        .overlay_record("minio.metadata.x-amz-meta-snowball-auto-extract", "true")
        .expect("transport metadata should be ignored");
    local
        .overlay_record("minio.metadata.X-Amz-Meta-Owner", "local")
        .expect("local owner metadata should parse");
    local
        .overlay_record("minio.metadata.x-amz-tagging", "classification=public")
        .expect("local tags should parse");
    // The outer request's user metadata, in the shape the PUT path stores it.
    let mut local_metadata = HashMap::from([("owner".to_string(), "outer".to_string())]);
    namespace_reserved_user_metadata(&mut local_metadata);
    let authorization = apply_extract_pax_overrides(
        &local,
        "bucket",
        "local.txt",
        &metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
        &mut local_metadata,
        &mut ObjectOptions::default(),
    )
    .expect("local PAX metadata should apply");
    assert_eq!(visible_user_metadata(&local_metadata, "owner").as_deref(), Some("local"));
    assert_eq!(local_metadata.get(AMZ_OBJECT_TAGGING).map(String::as_str), Some("classification=public"));
    assert_eq!(visible_user_metadata(&local_metadata, "snowball-auto-extract"), None);
    assert!(!authorization.headers.contains_key(AMZ_SNOWBALL_EXTRACT));
}

#[test]
fn snowball_version_id_accepts_exact_null_and_requires_versioning_for_uuids() {
    let mut unversioned = ObjectOptions::default();
    assert_eq!(
        apply_extract_version_id("null", &mut unversioned).expect("exact null should be accepted"),
        "null"
    );
    assert_eq!(unversioned.version_id.as_deref(), Some(Uuid::nil().to_string().as_str()));
    assert!(apply_extract_version_id("NULL", &mut ObjectOptions::default()).is_err());

    let version_id = Uuid::new_v4().to_string();
    assert!(apply_extract_version_id(&version_id, &mut ObjectOptions::default()).is_err());
    let mut versioned = ObjectOptions {
        versioned: true,
        ..Default::default()
    };
    assert_eq!(
        apply_extract_version_id(&version_id, &mut versioned).expect("UUID should be accepted for a versioned key"),
        version_id
    );
}

#[test]
fn snowball_notification_version_id_follows_member_versioning_state() {
    let nil = Some(Uuid::nil());
    assert!(extract_notification_version_id(nil, false, false).is_empty());
    assert_eq!(extract_notification_version_id(nil, true, false), "null");
    assert_eq!(extract_notification_version_id(nil, false, true), "null");
    assert!(extract_notification_version_id(None, true, false).is_empty());

    let version_id = Uuid::new_v4();
    assert_eq!(extract_notification_version_id(Some(version_id), true, false), version_id.to_string());
}

#[test]
fn snowball_iam_requirements_follow_final_member_state() {
    let metadata = HashMap::from([(AMZ_OBJECT_TAGGING.to_string(), "project=snowball".to_string())]);
    let legal_hold = "ON".to_string();
    let mode = "GOVERNANCE".to_string();
    let retain_until = OffsetDateTime::now_utc();

    assert_eq!(
        extract_member_iam_requirements(&metadata, Some(&legal_hold), Some(&mode), Some(&retain_until), Some("null"), true,),
        ExtractMemberIamRequirements {
            tagging: true,
            retention: true,
            legal_hold: true,
            replication: true,
        }
    );

    let bucket_default_retention = HashMap::from([
        (AMZ_OBJECT_LOCK_MODE_LOWER.to_string(), "COMPLIANCE".to_string()),
        (AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_string(), "2099-01-01T00:00:00Z".to_string()),
    ]);
    assert!(!extract_member_iam_requirements(&bucket_default_retention, None, None, None, None, false,).retention);
}

#[test]
fn is_put_object_extract_requested_accepts_meta_header() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));

    assert!(is_put_object_extract_requested(&headers));
}

#[test]
fn is_put_object_extract_requested_accepts_compat_header_case_insensitive() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_EXTRACT_COMPAT, HeaderValue::from_static(" TRUE "));

    assert!(is_put_object_extract_requested(&headers));
}

#[test]
fn is_put_object_extract_requested_rejects_missing_or_false_value() {
    let mut headers = HeaderMap::new();
    assert!(!is_put_object_extract_requested(&headers));

    headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("false"));
    assert!(!is_put_object_extract_requested(&headers));
}

#[test]
fn normalize_snowball_prefix_trims_slashes_and_whitespace() {
    assert_eq!(
        normalize_snowball_prefix(" /batch/incoming/ ").unwrap(),
        Some("batch/incoming".to_string())
    );
    assert_eq!(normalize_snowball_prefix("///").unwrap(), None);
}

#[test]
fn normalize_snowball_prefix_rejects_parent_dir_components() {
    assert!(normalize_snowball_prefix("../victim-bucket").is_err());
    assert!(normalize_snowball_prefix("safe/../../victim-bucket").is_err());
    assert!(normalize_snowball_prefix("safe\\..\\victim-bucket").is_err());
}

#[test]
fn normalize_extract_entry_key_applies_prefix_and_directory_suffix() {
    assert_eq!(
        normalize_extract_entry_key("nested/path.txt", Some("imports"), false).unwrap(),
        "imports/nested/path.txt"
    );
    assert_eq!(
        normalize_extract_entry_key("nested/dir/", Some("imports"), true).unwrap(),
        "imports/nested/dir/"
    );
    assert_eq!(normalize_extract_entry_key("top-level", None, false).unwrap(), "top-level");
}

#[test]
fn normalize_extract_entry_key_rejects_bucket_escape_paths() {
    assert!(normalize_extract_entry_key("../victim-bucket/evil.txt", None, false).is_err());
    assert!(normalize_extract_entry_key("safe/../../victim-bucket/evil.txt", None, false).is_err());
    assert!(normalize_extract_entry_key("safe\\..\\victim-bucket\\evil.txt", None, false).is_err());
    assert!(normalize_extract_entry_key("evil.txt", Some("../victim-bucket"), false).is_err());
}

#[test]
fn resolve_put_object_extract_options_defaults_when_headers_missing() {
    let headers = HeaderMap::new();
    let options = resolve_put_object_extract_options(&headers).unwrap();
    assert_eq!(
        options,
        PutObjectExtractOptions {
            prefix: None,
            ignore_dirs: false,
            ignore_errors: false
        }
    );
}

#[test]
fn resolve_put_object_extract_options_accepts_internal_headers() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_PREFIX_INTERNAL, HeaderValue::from_static("/internal/prefix/"));
    headers.insert(AMZ_SNOWBALL_IGNORE_DIRS_INTERNAL, HeaderValue::from_static("true"));
    headers.insert(AMZ_SNOWBALL_IGNORE_ERRORS_INTERNAL, HeaderValue::from_static("TRUE"));

    let options = resolve_put_object_extract_options(&headers).unwrap();
    assert_eq!(options.prefix.as_deref(), Some("internal/prefix"));
    assert!(options.ignore_dirs);
    assert!(options.ignore_errors);
}

#[test]
fn resolve_put_object_extract_options_sees_hoisted_query_controls() {
    // The AWS SDK presigner moves `x-amz-meta-snowball-*` into the query
    // string. The request-hoist layer restores them as headers, and the
    // extraction options must resolve from them before member headers drop
    // the transport keys — otherwise members land under their bare names
    // and can overwrite unrelated objects (rustfs/rustfs#9146).
    let mut query = String::from("X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKID&X-Amz-Signature=deadbeef");
    query.push_str("&x-amz-meta-snowball-auto-extract=true&x-amz-meta-snowball-prefix=batch/");
    query.push_str("&x-amz-meta-snowball-ignore-dirs=true&x-amz-meta-minio-snowball-ignore-errors=true");
    let mut req = http::Request::builder()
        .method(http::Method::PUT)
        .uri(format!("/bucket/key?{query}"))
        .body(())
        .expect("request");
    let hoisted_query = req.uri().query().map(str::to_owned);
    crate::auth::hoist_signed_query_params(req.headers_mut(), hoisted_query.as_deref()).expect("hoist");

    assert!(is_put_object_extract_requested(req.headers()));
    let options = resolve_put_object_extract_options(req.headers()).unwrap();
    assert_eq!(options.prefix.as_deref(), Some("batch"));
    assert!(options.ignore_dirs);
    assert!(options.ignore_errors);

    // Member headers keep the archive's own metadata and drop the transport
    // keys, so no member object stores the controls that drove extraction.
    let member_headers = snowball_member_headers(req.headers());
    assert!(!member_headers.contains_key(AMZ_SNOWBALL_EXTRACT));
    assert!(!member_headers.contains_key("x-amz-meta-snowball-prefix"));
}

#[test]
fn extract_request_discovery_honors_an_explicit_false_header_over_query() {
    // Header precedence: `x-amz-meta-snowball-auto-extract: false` must not
    // fall through to a hoisted `true` of the same key.
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("false"));
    assert!(!is_put_object_extract_requested(&headers));
}

#[test]
fn resolve_put_object_extract_options_accepts_standard_headers() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_PREFIX, HeaderValue::from_static(" /standard/prefix/ "));
    headers.insert(AMZ_SNOWBALL_IGNORE_DIRS, HeaderValue::from_static(" true "));
    headers.insert(AMZ_SNOWBALL_IGNORE_ERRORS, HeaderValue::from_static("TRUE"));

    let options = resolve_put_object_extract_options(&headers).unwrap();
    assert_eq!(options.prefix.as_deref(), Some("standard/prefix"));
    assert!(options.ignore_dirs);
    assert!(options.ignore_errors);
}

#[test]
fn resolve_put_object_extract_options_accepts_suffix_compatible_headers() {
    let mut headers = HeaderMap::new();
    headers.insert(
        HeaderName::from_static("x-amz-meta-acme-snowball-prefix"),
        HeaderValue::from_static(" /partner/import "),
    );
    headers.insert(
        HeaderName::from_static("x-amz-meta-acme-snowball-ignore-dirs"),
        HeaderValue::from_static(" true "),
    );
    headers.insert(
        HeaderName::from_static("x-amz-meta-acme-snowball-ignore-errors"),
        HeaderValue::from_static("TRUE"),
    );

    let options = resolve_put_object_extract_options(&headers).unwrap();
    assert_eq!(options.prefix.as_deref(), Some("partner/import"));
    assert!(options.ignore_dirs);
    assert!(options.ignore_errors);
}

#[test]
fn resolve_put_object_extract_options_prefers_exact_headers_over_suffix_fallback() {
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-meta-acme-snowball-prefix", HeaderValue::from_static("/fallback/prefix/"));
    headers.insert(AMZ_RUSTFS_SNOWBALL_PREFIX, HeaderValue::from_static("/internal/prefix/"));
    headers.insert(AMZ_SNOWBALL_PREFIX, HeaderValue::from_static("/standard/prefix/"));
    headers.insert(AMZ_MINIO_SNOWBALL_PREFIX, HeaderValue::from_static("/minio/prefix/"));

    let options = resolve_put_object_extract_options(&headers).unwrap();
    assert_eq!(options.prefix.as_deref(), Some("minio/prefix"));
}

#[test]
fn resolve_put_object_extract_options_exact_flags_override_suffix_fallback() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_IGNORE_DIRS, HeaderValue::from_static("false"));
    headers.insert("x-amz-meta-acme-snowball-ignore-dirs", HeaderValue::from_static("true"));
    headers.insert(AMZ_RUSTFS_SNOWBALL_IGNORE_ERRORS, HeaderValue::from_static("false"));
    headers.insert("x-amz-meta-acme-snowball-ignore-errors", HeaderValue::from_static("true"));

    let options = resolve_put_object_extract_options(&headers).unwrap();
    assert!(!options.ignore_dirs);
    assert!(!options.ignore_errors);
}

#[test]
fn resolve_put_object_extract_options_rejects_unsafe_prefix_header() {
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_PREFIX, HeaderValue::from_static("../victim-bucket"));

    assert!(resolve_put_object_extract_options(&headers).is_err());
}

#[test]
fn validate_put_object_extract_entry_count_rejects_limit_overflow() {
    let limits = ArchiveLimits {
        max_entries: 1,
        ..ArchiveLimits::default()
    };

    let err = validate_put_object_extract_entry_count(2, limits).unwrap_err();
    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
}

#[test]
fn validate_put_object_extract_entry_size_rejects_oversized_entry() {
    let limits = ArchiveLimits {
        max_entry_size: 8,
        ..ArchiveLimits::default()
    };

    let err = validate_put_object_extract_entry_size("payload.bin", 9, limits).unwrap_err();
    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
}

#[test]
fn validate_put_object_extract_total_size_rejects_cumulative_overflow() {
    let limits = ArchiveLimits {
        max_total_unpacked_size: 16,
        ..ArchiveLimits::default()
    };

    let err = validate_put_object_extract_total_size(17, limits).unwrap_err();
    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
}

#[test]
fn validate_put_object_extract_entry_path_rejects_overlong_path() {
    let limits = ArchiveLimits {
        max_path_length: 8,
        ..ArchiveLimits::default()
    };

    let err = validate_put_object_extract_entry_path("toolong-path", limits).unwrap_err();
    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);

    let long_path = format!("{}.txt", "a".repeat(1100));
    let default_limits = ArchiveLimits::default();
    let err = validate_put_object_extract_entry_path(&long_path, default_limits).unwrap_err();
    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    let message = err.message().expect("overlong path error message");
    assert!(
        message.len() <= 1024,
        "overlong archive path error must stay within gateway message ceiling: len={}",
        message.len()
    );
}

#[test]
fn extract_entry_error_boundary_only_ignores_recoverable_members() {
    let recoverable = ExtractEntryError::Recoverable(S3Error::with_message(S3ErrorCode::InvalidArgument, "invalid member"));
    recoverable
        .ignore_or_return(true)
        .expect("recoverable member should be skipped");

    let recoverable = ExtractEntryError::Recoverable(S3Error::with_message(S3ErrorCode::InvalidArgument, "invalid member"));
    assert_eq!(
        recoverable
            .ignore_or_return(false)
            .expect_err("recoverable member should fail without ignore-errors")
            .code(),
        &S3ErrorCode::InvalidArgument
    );

    let fatal = ExtractEntryError::Fatal(S3Error::with_message(S3ErrorCode::InvalidArgument, "invalid archive"));
    assert_eq!(
        fatal
            .ignore_or_return(true)
            .expect_err("fatal archive errors must ignore ignore-errors")
            .code(),
        &S3ErrorCode::InvalidArgument
    );
}

#[test]
fn strict_extract_entry_path_rejects_non_utf8_without_lossy_replacement() {
    let invalid = strict_extract_entry_path(b"same-\xff-key").expect_err("non-UTF-8 member path must be rejected");
    assert!(invalid.is_recoverable());
    invalid
        .ignore_or_return(true)
        .expect("ignore-errors should skip an invalid member key");
}

#[test]
fn classify_extract_entry_type_skips_links_extensions_and_continuous_entries() {
    assert_eq!(classify_extract_entry_type(EntryType::Regular), ExtractEntryKind::Object);
    assert_eq!(classify_extract_entry_type(EntryType::Directory), ExtractEntryKind::Directory);
    for entry_type in [
        EntryType::Link,
        EntryType::Symlink,
        EntryType::Continuous,
        EntryType::XGlobalHeader,
        EntryType::Other(b'V'),
    ] {
        assert_eq!(
            classify_extract_entry_type(entry_type),
            ExtractEntryKind::Skip,
            "{entry_type:?} must not be materialized as an object"
        );
    }
}

#[test]
fn extract_entry_quota_growth_counts_only_materialized_files() {
    assert_eq!(extract_entry_quota_growth(ExtractEntryKind::Object, 9), 9);
    assert_eq!(extract_entry_quota_growth(ExtractEntryKind::Directory, 9), 0);
    assert_eq!(extract_entry_quota_growth(ExtractEntryKind::Skip, 9), 0);
}

#[test]
fn archive_mod_time_treats_negative_gnu_base256_as_unset() {
    let mut header = Header::new_gnu();
    header.as_old_mut().mtime.fill(0xff);

    assert_eq!(
        extract_archive_entry_mod_time(&header).expect("negative GNU mtime should be accepted"),
        None
    );
}

#[test]
fn archive_mod_time_keeps_malformed_octal_fatal() {
    let mut header = Header::new_ustar();
    header.as_old_mut().mtime.fill(b'9');

    let err = extract_archive_entry_mod_time(&header).expect_err("malformed octal mtime must be rejected");
    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
}

#[test]
fn pax_metadata_budget_is_fatal_even_with_ignore_errors() {
    let limits = ArchiveLimits {
        max_pax_metadata_size: 3,
        ..ArchiveLimits::default()
    };
    let mut entry_size = 0;
    let mut total_size = 0;
    let err = record_extract_pax_metadata_bytes(&mut entry_size, &mut total_size, 2, 2, limits)
        .expect_err("PAX metadata over the resource budget must fail");
    assert!(!err.is_recoverable());
    assert!(err.ignore_or_return(true).is_err(), "ignore-errors must not bypass resource limits");
}

#[test]
fn pax_metadata_record_budget_is_fatal_even_with_ignore_errors() {
    let limits = ArchiveLimits {
        max_pax_metadata_records: 1,
        ..ArchiveLimits::default()
    };
    let mut entry_records = 0;
    let mut total_records = 0;

    record_extract_pax_metadata_record(&mut entry_records, &mut total_records, limits)
        .expect("first PAX record should fit the budget");
    let err = record_extract_pax_metadata_record(&mut entry_records, &mut total_records, limits)
        .expect_err("second PAX record must exceed the per-entry budget");

    assert!(!err.is_recoverable());
    assert!(err.ignore_or_return(true).is_err(), "ignore-errors must not bypass record limits");

    let limits = ArchiveLimits {
        max_pax_metadata_records: 2,
        max_total_pax_metadata_records: 1,
        ..ArchiveLimits::default()
    };
    let mut first_entry_records = 0;
    let mut second_entry_records = 0;
    let mut total_records = 0;
    record_extract_pax_metadata_record(&mut first_entry_records, &mut total_records, limits)
        .expect("first archive PAX record should fit the total budget");
    let err = record_extract_pax_metadata_record(&mut second_entry_records, &mut total_records, limits)
        .expect_err("second archive PAX record must exceed the total budget");
    assert!(!err.is_recoverable());
}

#[tokio::test]
async fn extract_archive_builder_rejects_oversized_extension_payload() {
    let record = pax_record("comment", b"value");
    let mut builder = Builder::new(Vec::new());
    let mut extension = Header::new_ustar();
    extension.set_entry_type(EntryType::XHeader);
    extension.set_size(u64::try_from(record.len()).expect("fixture size must fit u64"));
    extension.set_cksum();
    builder
        .append_data(&mut extension, "pax", record.as_slice())
        .await
        .expect("PAX extension fixture should be appended");
    let bytes = builder.into_inner().await.expect("PAX extension fixture should finalize");
    let limits = ArchiveLimits {
        max_pax_metadata_size: u64::try_from(record.len() - 1).expect("fixture size must fit u64"),
        ..ArchiveLimits::default()
    };

    let mut archive = build_put_object_extract_archive(std::io::Cursor::new(bytes), limits);
    let err = archive
        .entries()
        .expect("archive entry stream should be created")
        .next()
        .await
        .expect("extension header should produce a result")
        .expect_err("dependency must reject the extension before buffering its payload");

    assert_eq!(err.to_string(), "archive extension entry size limit exceeded");
}

#[tokio::test]
async fn pax_binary_xattr_leaves_object_metadata_intact() {
    let mut record = pax_record("SCHILY.xattr.com.apple.provenance", &[0, 0xff, 0x80]);
    record.extend(pax_record("minio.metadata.x-amz-meta-owner", b"archive-owner"));
    let mut entry = entry_with_local_pax(&record, EntryType::Regular).await;
    let mut overrides = ExtractPaxOverrides::default();

    super::overlay_extract_pax_extensions(&mut entry, &mut overrides)
        .await
        .expect("unrelated binary file attributes should be ignored");

    assert_eq!(overrides.headers.len(), 1);
    assert_eq!(overrides.headers["x-amz-meta-owner"], "archive-owner");
}

#[tokio::test]
async fn pax_binary_object_metadata_still_requires_utf8() {
    for key in [
        "minio.metadata.x-amz-meta-owner",
        "minio.versionId",
        "minio.metadata.x-amz-meta-snowball-auto-extract",
        "minio.metadata.",
    ] {
        let mut entry = entry_with_local_pax(&pax_record(key, &[0xff]), EntryType::Regular).await;
        let mut overrides = ExtractPaxOverrides::default();

        let err = super::overlay_extract_pax_extensions(&mut entry, &mut overrides)
            .await
            .expect_err("object metadata and version IDs must be text");

        assert_eq!(err.code().as_str(), "InvalidArgument");
        assert!(overrides.headers.is_empty());
        assert!(overrides.version_id.is_none());
    }
}

#[tokio::test]
async fn pax_metadata_budget_counts_format_skipped_members() {
    let record = pax_record("comment", b"oversized-symlink-metadata");
    let mut entry = entry_with_local_pax(&record, EntryType::Symlink).await;
    let limits = ArchiveLimits {
        max_pax_metadata_size: 8,
        ..ArchiveLimits::default()
    };
    let mut total_size = 0;
    let mut total_records = 0;

    let err = count_extract_entry_pax_metadata(&mut entry, &mut total_size, &mut total_records, limits)
        .await
        .expect_err("format-skipped members must still consume the PAX budget");

    assert!(!err.is_recoverable());
    assert!(err.ignore_or_return(true).is_err());
}

#[tokio::test]
async fn pax_metadata_budget_precedes_recoverable_semantic_errors() {
    let invalid_key = "minio.metadata.x-amz-meta-owner";
    let mut record = pax_record(invalid_key, b"\0");
    record.extend(pax_record("comment", b"oversized-tail"));
    let mut entry = entry_with_local_pax(&record, EntryType::Regular).await;

    let semantic_err = apply_extract_entry_pax_extensions(
        &mut entry,
        "bucket",
        "member",
        &metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
        &mut HashMap::new(),
        &mut ObjectOptions::default(),
    )
    .await
    .expect_err("NUL metadata value should be a recoverable member error");
    assert!(semantic_err.is_recoverable());

    let limits = ArchiveLimits {
        max_pax_metadata_size: u64::try_from(invalid_key.len() + 1).expect("fixture size must fit u64"),
        ..ArchiveLimits::default()
    };
    let mut total_size = 0;
    let mut total_records = 0;
    let budget_err = count_extract_entry_pax_metadata(&mut entry, &mut total_size, &mut total_records, limits)
        .await
        .expect_err("the oversized tail must be counted before ignore-errors can skip the member");

    assert!(!budget_err.is_recoverable());
    assert!(budget_err.ignore_or_return(true).is_err());
}

#[tokio::test]
async fn extract_decoded_reader_enforces_exact_byte_limit() {
    let mut exact = ExtractDecodedLimitReader::new(std::io::Cursor::new(b"1234"), 4);
    let mut exact_bytes = Vec::new();
    exact
        .read_to_end(&mut exact_bytes)
        .await
        .expect("decoded stream at the limit should succeed");
    assert_eq!(exact_bytes, b"1234");

    let mut oversized = ExtractDecodedLimitReader::new(std::io::Cursor::new(b"12345"), 4);
    let mut oversized_bytes = Vec::new();
    let err = oversized
        .read_to_end(&mut oversized_bytes)
        .await
        .expect_err("decoded stream over the limit must fail");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[tokio::test]
async fn extract_member_read_tracker_keeps_integrity_errors_fatal_under_ignore_errors() {
    struct FailingReader;

    impl AsyncRead for FailingReader {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "member decoder failed")))
        }
    }

    let reader = HashReader::from_stream(FailingReader, 1, 1, None, None, false).unwrap();
    let (mut tracked, failed) = track_extract_member_read_errors(reader).unwrap();
    let mut output = Vec::new();
    let err = tracked.read_to_end(&mut output).await.unwrap_err();

    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(failed.load(Ordering::Acquire));
    let classified = classify_extract_member_write_error(S3Error::new(S3ErrorCode::IncompleteBody), &failed, false)
        .into_unignored(true)
        .expect("a reader-backed store error must remain fatal");
    assert_eq!(classified.code(), &S3ErrorCode::IncompleteBody);

    let storage_only_failure = AtomicBool::new(false);
    assert!(
        classify_extract_member_write_error(S3Error::new(S3ErrorCode::InternalError), &storage_only_failure, false)
            .into_unignored(true)
            .is_none(),
        "a storage-only write failure may be ignored"
    );

    let quota_failure = classify_extract_member_write_error(quota_exceeded_extract_error(0, 1024), &storage_only_failure, true)
        .into_unignored(true)
        .expect("a quota exceeded failure must remain fatal even with ignore-errors");
    assert_eq!(quota_failure.code(), &S3ErrorCode::InvalidRequest);
}

#[tokio::test(start_paused = true)]
async fn snowball_extract_body_guard_aborts_stalled_upload() {
    let (mut guarded, _) = super::request_body::guard_native_upload_progress(
        Box::new(futures::stream::pending()),
        Duration::from_millis(1),
        "test-bucket",
        "archive.tar",
        "snowball-timeout",
        512,
    );

    let err = guarded
        .next()
        .await
        .expect("stalled Snowball body should yield an error")
        .expect_err("stalled Snowball body must not hang");
    let io_err = err
        .downcast_ref::<std::io::Error>()
        .expect("stall error should retain its I/O kind");
    assert_eq!(io_err.kind(), std::io::ErrorKind::TimedOut);
    let error = map_extract_archive_error(s3s_body_error_to_io(err));
    assert_eq!(error.code(), &S3ErrorCode::RequestTimeout);
    assert_eq!(error.status_code(), Some(http::StatusCode::BAD_REQUEST));
}

#[test]
fn extract_member_quota_rejects_oversize_members_for_durable_and_legacy_quotas() {
    let legacy = QuotaCheckResult {
        allowed: true,
        current_usage: Some(4),
        quota_limit: Some(5),
        operation_size: 0,
        remaining: Some(1),
        uses_durable_reservations: false,
    };
    let err = ensure_extract_member_within_quota(&legacy, 2, 2).expect_err("cumulative legacy growth must fail");
    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    assert!(ensure_extract_member_within_quota(&legacy, 1, 1).is_ok());

    let legacy_over_quota = QuotaCheckResult {
        current_usage: Some(6),
        remaining: Some(0),
        ..legacy
    };
    let error = ensure_extract_member_within_quota(&legacy_over_quota, 0, 0)
        .expect_err("an over-quota legacy bucket must reject the archive before reading it");
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
    let durable_over_quota = QuotaCheckResult {
        uses_durable_reservations: true,
        ..legacy_over_quota
    };
    assert!(ensure_extract_member_within_quota(&durable_over_quota, 0, 0).is_ok());

    let maxed = QuotaCheckResult {
        current_usage: Some(u64::MAX),
        quota_limit: Some(u64::MAX),
        ..legacy
    };
    assert!(ensure_extract_member_within_quota(&maxed, 1, 1).is_err());

    let durable = QuotaCheckResult {
        allowed: true,
        current_usage: Some(30),
        quota_limit: Some(1024),
        operation_size: 0,
        remaining: Some(994),
        uses_durable_reservations: true,
    };
    let err = ensure_extract_member_within_quota(&durable, 2048, 2048)
        .expect_err("single member exceeding durable quota limit must fail fast");
    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    assert!(
        err.message().is_some_and(|message| message.contains("Bucket quota exceeded")),
        "unexpected quota error message: {:?}",
        err.message()
    );
    // Members <= quota_limit may overwrite an existing object under durable
    // quota, so authoritative net-delta checks remain in ecstore.
    assert!(ensure_extract_member_within_quota(&durable, 1024, 2048).is_ok());
}

#[test]
fn snowball_member_headers_strip_replication_source_headers() {
    let version_id = Uuid::new_v4().to_string();
    let mut headers = HeaderMap::new();
    headers.insert("x-rustfs-source-version-id", HeaderValue::from_str(&version_id).expect("version header"));
    headers.insert("x-minio-source-version-id", HeaderValue::from_str(&version_id).expect("version header"));
    headers.insert("x-rustfs-source-replication-request", HeaderValue::from_static("true"));
    headers.insert("x-minio-source-etag", HeaderValue::from_static("deadbeef"));
    headers.insert("x-rustfs-source-mtime", HeaderValue::from_static("2025-01-01T00:00:00Z"));
    headers.insert("x-rustfs-replication-actual-object-size", HeaderValue::from_static("42"));
    headers.insert("x-minio-replication-ssec-crc", HeaderValue::from_static("0"));
    headers.insert("x-amz-meta-owner", HeaderValue::from_static("alice"));
    headers.insert("cache-control", HeaderValue::from_static("max-age=60"));

    let member_headers = snowball_member_headers(&headers);
    for excluded in [
        "x-rustfs-source-version-id",
        "x-minio-source-version-id",
        "x-rustfs-source-replication-request",
        "x-minio-source-etag",
        "x-rustfs-source-mtime",
        "x-rustfs-replication-actual-object-size",
        "x-minio-replication-ssec-crc",
    ] {
        assert!(!member_headers.contains_key(excluded), "{excluded} must be stripped from member headers");
    }
    assert_eq!(member_headers.get("x-amz-meta-owner"), Some(&HeaderValue::from_static("alice")));
    assert_eq!(member_headers.get("cache-control"), Some(&HeaderValue::from_static("max-age=60")));

    // Outer version resolution matches destination_version_id semantics.
    assert_eq!(resolve_extract_outer_version_id(None, &headers, false), None);
    assert_eq!(
        resolve_extract_outer_version_id(None, &headers, true).as_deref(),
        Some(version_id.as_str())
    );

    let query_version = Uuid::new_v4().to_string();
    assert_eq!(
        resolve_extract_outer_version_id(Some(query_version.clone()), &headers, true).as_deref(),
        Some(query_version.as_str())
    );

    for (header, raw) in [
        ("x-minio-source-version-id", version_id.as_str()),
        ("x-rustfs-source-version-id", "NULL"),
        ("x-minio-source-version-id", "00000000-0000-0000-0000-000000000000"),
    ] {
        let mut single = HeaderMap::new();
        single.insert(header, HeaderValue::from_str(raw).expect("version header"));
        let expected = if raw == version_id { version_id.as_str() } else { "null" };
        assert_eq!(
            resolve_extract_outer_version_id(None, &single, true).as_deref(),
            Some(expected),
            "{header}={raw}"
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn snowball_source_version_header_authorizes_member_version_and_replication() {
    use crate::app::storage_api::test::bucket::metadata::{BUCKET_POLICY_CONFIG, BUCKET_VERSIONING_CONFIG};
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use crate::app::storage_api::test::contract::object::ObjectIO as _;
    use crate::app::storage_api::test::{ReqInfo, StorageObjectOptions, StoragePutObjReader};
    use http::Method;
    use tokio::io::AsyncReadExt as _;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("extract-source-version-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");
    metadata_sys::update(
        &bucket,
        BUCKET_VERSIONING_CONFIG,
        b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
    )
    .await
    .expect("enable versioning");

    let v1_body = b"first-draft-protected".to_vec();
    let v1 = store
        .put_object(
            &bucket,
            "ledger.csv",
            &mut StoragePutObjReader::from_vec(v1_body.clone()),
            &StorageObjectOptions {
                versioned: true,
                user_defined: HashMap::from([(AMZ_OBJECT_TAGGING.to_owned(), "frozen=true".to_owned())]),
                ..Default::default()
            },
        )
        .await
        .expect("seed protected version");
    let v1_id = v1.version_id.expect("v1 UUID").to_string();

    let v2_body = b"second-draft-current".to_vec();
    let v2 = store
        .put_object(
            &bucket,
            "ledger.csv",
            &mut StoragePutObjReader::from_vec(v2_body.clone()),
            &StorageObjectOptions {
                versioned: true,
                ..Default::default()
            },
        )
        .await
        .expect("seed current version");
    let v2_id = v2.version_id.expect("v2 UUID").to_string();

    let build_archive = |payload: &[u8]| {
        let payload = payload.to_vec();
        async move {
            let mut builder = Builder::new(Vec::new());
            let mut header = Header::new_gnu();
            header.set_size(u64::try_from(payload.len()).expect("payload len"));
            header.set_mode(0o644);
            header.set_cksum();
            builder
                .append_data(&mut header, "ledger.csv", &payload[..])
                .await
                .expect("append archive member");
            builder.into_inner().await.expect("finish archive")
        }
    };

    let make_envelope = |header_name: &'static str, target_version: &str| {
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
        headers.insert(header_name, HeaderValue::from_str(target_version).expect("version header"));
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo {
            replication_request_authorized: true,
            ..ReqInfo::default()
        });
        RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::PUT,
                uri: http::Uri::from_static("/"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        )
    };

    let read_version = |store: Arc<ECStore>, bucket: String, version_id: String| async move {
        let mut reader = store
            .get_object_reader(
                &bucket,
                "ledger.csv",
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    version_id: Some(version_id),
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("read version");
        let mut data = Vec::new();
        reader.stream.read_to_end(&mut data).await.expect("read body");
        data
    };

    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let denied_policies = [
        (
            "versionid-deny",
            serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect":"Allow", "Principal":"*", "Action":["s3:*"], "Resource":format!("arn:aws:s3:::{bucket}/*")},
                    {"Effect":"Deny", "Principal":"*", "Action":["s3:PutObject"], "Resource":format!("arn:aws:s3:::{bucket}/ledger.csv"),
                     "Condition":{"StringEquals":{"s3:versionid":v1_id}}}
                ]
            }),
        ),
        (
            "existing-object-tag-deny",
            serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect":"Allow", "Principal":"*", "Action":["s3:*"], "Resource":format!("arn:aws:s3:::{bucket}/*")},
                    {"Effect":"Deny", "Principal":"*", "Action":["s3:PutObject"], "Resource":format!("arn:aws:s3:::{bucket}/ledger.csv"),
                     "Condition":{"StringEquals":{"s3:ExistingObjectTag/frozen":"true"}}}
                ]
            }),
        ),
        (
            "missing-member-replicate-object",
            serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect":"Allow", "Principal":"*", "Action":["s3:PutObject"], "Resource":format!("arn:aws:s3:::{bucket}/*")},
                    {"Effect":"Allow", "Principal":"*", "Action":["s3:ReplicateObject"], "Resource":format!("arn:aws:s3:::{bucket}/archive.tar")}
                ]
            }),
        ),
    ];

    for (case, policy) in denied_policies {
        metadata_sys::update(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).expect("policy JSON"))
            .await
            .expect("install policy");
        for header_name in ["x-rustfs-source-version-id", "x-minio-source-version-id"] {
            let archive = build_archive(b"tampered").await;
            let input = archive_input(&bucket, "archive.tar", archive);
            let err = Box::pin(usecase.execute_put_object_extract_owned(make_envelope(header_name, &v1_id), input))
                .await
                .expect_err("protected or unauthorized version must be denied");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{case}: {header_name}");
            assert_eq!(
                read_version(Arc::clone(&store), bucket.clone(), v1_id.clone()).await,
                v1_body,
                "{case}: {header_name} must not modify protected version"
            );
        }
    }

    // Positive control: overwriting an unprotected version remains allowed when member PutObject + ReplicateObject are permitted.
    let allow_v2_policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {"Effect":"Allow", "Principal":"*", "Action":["s3:PutObject", "s3:ReplicateObject"], "Resource":format!("arn:aws:s3:::{bucket}/*")},
            {"Effect":"Deny", "Principal":"*", "Action":["s3:PutObject"], "Resource":format!("arn:aws:s3:::{bucket}/ledger.csv"),
             "Condition":{"StringEquals":{"s3:versionid":v1_id}}}
        ]
    });
    metadata_sys::update(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&allow_v2_policy).expect("policy JSON"))
        .await
        .expect("install allow policy");
    let replacement = b"authorized-v2-update".to_vec();
    let archive = build_archive(&replacement).await;
    let input = archive_input(&bucket, "archive.tar", archive);
    Box::pin(usecase.execute_put_object_extract_owned(make_envelope("x-rustfs-source-version-id", &v2_id), input))
        .await
        .expect("authorized write to unprotected version should succeed");
    assert_eq!(read_version(Arc::clone(&store), bucket.clone(), v2_id).await, replacement);
    assert_eq!(read_version(Arc::clone(&store), bucket.clone(), v1_id).await, v1_body);

    // Unversioned bucket must reject a UUID passed via source-version-id header.
    let unversioned_bucket = format!("extract-sv-unver-{}", Uuid::new_v4());
    store
        .make_bucket(&unversioned_bucket, &MakeBucketOptions::default())
        .await
        .expect("create unversioned bucket");
    let open_policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect":"Allow", "Principal":"*", "Action":["s3:PutObject", "s3:ReplicateObject"],
            "Resource":format!("arn:aws:s3:::{unversioned_bucket}/*")
        }]
    });
    metadata_sys::update(
        &unversioned_bucket,
        BUCKET_POLICY_CONFIG,
        serde_json::to_vec(&open_policy).expect("policy JSON"),
    )
    .await
    .expect("install open policy");
    let archive = build_archive(b"unversioned").await;
    let input = archive_input(&unversioned_bucket, "archive.tar", archive);
    let err = Box::pin(
        usecase.execute_put_object_extract_owned(make_envelope("x-rustfs-source-version-id", &Uuid::new_v4().to_string()), input),
    )
    .await
    .expect_err("UUID source-version-id must be rejected on unversioned bucket");
    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
}

#[tokio::test]
#[serial_test::serial]
async fn snowball_post_extract_uses_metadata_headers_and_preserves_bucket_default_retention() {
    use crate::app::storage_api::context::{PostObjectPolicyHeaders, PostObjectRequestMarker};
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::bucket::metadata::{BUCKET_POLICY_CONFIG, OBJECT_LOCK_CONFIG};
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use http::Method;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("post-extract-meta-{}", Uuid::new_v4());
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
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": "*",
            "Action": ["s3:PutObject"],
            "Resource": format!("arn:aws:s3:::{bucket}/*")
        }]
    });
    metadata_sys::update(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).expect("policy JSON"))
        .await
        .expect("install bucket policy");

    let usecase = DefaultObjectUsecase::with_context(Some(context));
    for (member, with_projected_headers) in [("projected.txt", true), ("fallback-empty.txt", false)] {
        let mut builder = Builder::new(Vec::new());
        let mut header = Header::new_gnu();
        header.set_size(4);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, member, &b"data"[..])
            .await
            .expect("append archive member");
        let archive = builder.into_inner().await.expect("finish archive");

        let mut wire_headers = HeaderMap::new();
        wire_headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
        wire_headers.insert(AMZ_OBJECT_LOCK_MODE_LOWER, HeaderValue::from_static("GOVERNANCE"));
        wire_headers.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, HeaderValue::from_static("2000-01-01T00:00:00Z"));
        wire_headers.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, HeaderValue::from_static("ON"));
        wire_headers.insert("content-disposition", HeaderValue::from_static("inline"));
        wire_headers.insert("cache-control", HeaderValue::from_static("no-store"));
        wire_headers.insert("content-encoding", HeaderValue::from_static("gzip"));
        wire_headers.insert("content-language", HeaderValue::from_static("fr"));
        wire_headers.insert("expires", HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"));
        wire_headers.insert("x-amz-tagging", HeaderValue::from_static("injected=wire"));

        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo::default());
        extensions.insert(PostObjectRequestMarker);
        extensions.insert(PostObjectPolicyHeaders(HeaderMap::new()));
        let envelope = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::POST,
                uri: http::Uri::from_static("/"),
                headers: wire_headers,
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        );

        let mut input = archive_input(&bucket, "archive.tar", archive);
        if with_projected_headers {
            let mut projected = HeaderMap::new();
            projected.insert(AMZ_STORAGE_CLASS, HeaderValue::from_static("STANDARD"));
            input.metadata_headers = Some(projected);
            input.content_disposition = Some("attachment".to_owned());
        }

        Box::pin(usecase.execute_put_object_extract_inner(envelope, input))
            .await
            .expect("POST archive member extraction should succeed without wire metadata injection");

        let stored = store
            .get_object_info(&bucket, member, &ObjectOptions::default())
            .await
            .expect("read extracted member");
        let expected_disposition = with_projected_headers.then_some("attachment");
        assert_eq!(
            stored.user_defined.get("content-disposition").map(String::as_str),
            expected_disposition,
            "{member}: wire content-disposition must not be persisted"
        );
        for blocked in [
            "cache-control",
            "content-encoding",
            "content-language",
            "expires",
            AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER,
        ] {
            assert!(
                !stored.user_defined.contains_key(blocked),
                "{member}: unsigned wire header {blocked} must not persist"
            );
        }
        assert!(
            stored.user_tags.is_empty(),
            "{member}: unsigned wire x-amz-tagging must not persist: {}",
            stored.user_tags
        );
        assert_eq!(
            stored.user_defined.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str),
            Some("COMPLIANCE"),
            "{member}: bucket default retention mode must not be suppressed by wire headers"
        );
        let retain_until = stored
            .user_defined
            .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
            .expect("bucket default retain-until date");
        let parsed = OffsetDateTime::parse(retain_until, &Rfc3339).expect("valid RFC3339 retain-until date");
        assert!(
            parsed > OffsetDateTime::now_utc(),
            "{member}: wire past retain-until date must not suppress bucket default retention: {retain_until}"
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn snowball_post_extract_rejects_unsigned_wire_sse_headers() {
    use crate::app::storage_api::context::PostObjectRequestMarker;
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use http::Method;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("post-extract-sse-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create bucket");

    let key_b64 = base64_simd::STANDARD.encode_to_string([0x22_u8; 32]);
    let key_md5 = base64_simd::STANDARD.encode_to_string(Md5::digest([0x22_u8; 32]));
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
    ];
    let usecase = DefaultObjectUsecase::with_context(Some(context));

    for (label, wire_sse) in cases {
        let member = format!("blocked-{label}.txt");
        let mut builder = Builder::new(Vec::new());
        let mut header = Header::new_gnu();
        header.set_size(4);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, &member, &b"data"[..])
            .await
            .expect("append archive member");
        let archive = builder.into_inner().await.expect("finish archive");

        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
        for (name, value) in wire_sse {
            headers.insert(
                http::HeaderName::from_bytes(name.as_bytes()).expect("header name"),
                HeaderValue::from_str(value).expect("header value"),
            );
        }
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo::default());
        extensions.insert(PostObjectRequestMarker);
        let envelope = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::POST,
                uri: http::Uri::from_static("/"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        );
        let input = archive_input(&bucket, "archive.tar", archive);
        let err = Box::pin(usecase.execute_put_object_extract_inner(envelope, input))
            .await
            .expect_err("unsigned wire SSE on POST archive extract must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{label}");
        let missing = store
            .get_object_info(&bucket, &member, &ObjectOptions::default())
            .await
            .expect_err("rejected archive member must not be stored");
        assert!(is_err_object_not_found(&missing), "{label}: {missing}");
    }

    // Positive control: form-supplied SSE-S3 without wire SSE headers passes SSE validation and reaches body checks.
    let mut headers = HeaderMap::new();
    headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
    let mut extensions = http::Extensions::new();
    extensions.insert(ReqInfo::default());
    extensions.insert(PostObjectRequestMarker);
    let envelope = RequestEnvelope::from_parts(
        crate::app::RequestHead {
            method: Method::POST,
            uri: http::Uri::from_static("/"),
            headers,
            credentials: None,
            region: None,
            service: None,
        },
        extensions,
    );
    let input = PutObjectWriteInput {
        bucket,
        key: "archive.tar".to_owned(),
        server_side_encryption: Some("AES256".to_owned()),
        ..Default::default()
    };
    let err = Box::pin(usecase.execute_put_object_extract_inner(envelope, input))
        .await
        .expect_err("positive control without body stops at IncompleteBody");
    assert_eq!(err.code(), &S3ErrorCode::IncompleteBody);
}

#[tokio::test]
async fn recoverable_upload_chunks_drains_remaining_frames_on_early_invalid_argument() {
    let frames: Vec<Result<Bytes, StdError>> = vec![
        Ok(Bytes::from_static(b"head")),
        Ok(Bytes::from_static(b"tail-1")),
        Ok(Bytes::from_static(b"tail-2")),
    ];
    let raw: super::request_body::UploadChunks = Box::new(futures::stream::iter(frames));
    let (mut wrapped, recovered) = RecoverableUploadChunks::wrap(raw);
    assert_eq!(wrapped.next().await.expect("first frame").expect("ok frame"), Bytes::from_static(b"head"));
    drop(wrapped);

    let err = s3_error!(InvalidArgument, "key too long");
    let quota_err = quota_exceeded_extract_error(30, 1024);
    assert!(!should_drain_extract_body_on_early_error(&err, false, 1024));
    assert!(should_drain_extract_body_on_early_error(&err, true, 1024));
    assert!(should_drain_extract_body_on_early_error(&quota_err, true, 1024));
    assert!(!should_drain_extract_body_on_early_error(
        &err,
        true,
        EXTRACT_EARLY_ERROR_DRAIN_MAX_BYTES + 1
    ));
    assert!(!should_drain_extract_body_on_early_error(&s3_error!(IncompleteBody), true, 1024));
    assert!(!should_drain_extract_body_on_early_error(&s3_error!(RequestTimeout), true, 1024));
    assert!(!should_drain_extract_body_on_early_error(&s3_error!(BadDigest), true, 1024));
    assert!(!should_drain_extract_body_on_early_error(
        &S3Error::new(S3ErrorCode::Custom("XAmzContentSHA256Mismatch".into())),
        true,
        1024,
    ));

    let mut remaining = recovered
        .lock()
        .expect("slot lock")
        .take()
        .expect("raw chunks recovered on drop");
    assert!(remaining.polled);
    assert_eq!(remaining.bytes_consumed, 4);
    let mut collected = Vec::new();
    while let Some(chunk) = remaining.chunks.next().await {
        collected.extend_from_slice(&chunk.expect("drained chunk"));
    }
    assert_eq!(collected, b"tail-1tail-2");
}

#[tokio::test]
#[serial_test::serial]
async fn extract_commit_guard_keeps_shutdown_waiting_until_delivery_is_enqueued() {
    use crate::app::storage_api::object_usecase::helper::MutationCompletionProbe;
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::bucket::metadata::BUCKET_POLICY_CONFIG;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
    use crate::storage_api::startup::shutdown::{drain_background_deliveries, wait_for_detached_mutations};
    use http::Method;

    assert!(
        drain_background_deliveries(Duration::from_secs(5)).await,
        "prior serial deliveries must drain before the test starts"
    );
    assert!(
        wait_for_detached_mutations(Duration::from_secs(5)).await,
        "prior serial mutation owners must drain before the test starts"
    );

    let (store, context) = real_store_test_context().await;
    let bucket = format!("extract-shutdown-drain-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("extract shutdown test bucket should be created");
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": "*",
            "Action": ["s3:PutObject"],
            "Resource": format!("arn:aws:s3:::{bucket}/*")
        }]
    });
    metadata_sys::update(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).expect("policy JSON"))
        .await
        .expect("install extract member policy");

    let mut builder = Builder::new(Vec::new());
    let mut header = Header::new_gnu();
    header.set_size(17);
    header.set_mode(0o644);
    header.set_cksum();
    builder
        .append_data(&mut header, "member.txt", &b"extracted payload"[..])
        .await
        .expect("append archive member");
    let archive = builder.into_inner().await.expect("finish archive");

    let probe = MutationCompletionProbe::install(&bucket);
    let (entered, resume) = probe.pause_after_commit();
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let mut extensions = http::Extensions::new();
    extensions.insert(ReqInfo {
        bucket: Some(bucket.clone()),
        object: Some("archive.tar".to_owned()),
        ..Default::default()
    });
    let input = archive_input(&bucket, "archive.tar", archive);
    let mut extract = tokio::spawn(async move {
        Box::pin(usecase.execute_put_object_extract_owned(archive_envelope(Method::PUT, extensions), input)).await
    });
    if tokio::time::timeout(Duration::from_secs(10), entered.wait()).await.is_err() {
        match tokio::time::timeout(Duration::from_secs(2), &mut extract).await {
            Ok(Ok(result)) => panic!("extract finished before post-commit pause: {result:?}"),
            Ok(Err(error)) => panic!("extract task failed before post-commit pause: {error}"),
            Err(_) => panic!("extract still running without reaching post-commit pause"),
        }
    }
    assert!(
        !wait_for_detached_mutations(Duration::from_millis(50)).await,
        "shutdown must wait while the committed extract can still enqueue its completion delivery"
    );

    let mut shutdown = tokio::spawn(async move {
        let mutations = wait_for_detached_mutations(Duration::from_secs(5)).await;
        let deliveries = drain_background_deliveries(Duration::from_secs(5)).await;
        (mutations, deliveries)
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut shutdown).await.is_err(),
        "shutdown must wait for the paused extract owner"
    );
    resume.wait().await;
    let output = extract
        .await
        .expect("extract task should join")
        .expect("extract should succeed");
    assert!(output.e_tag.is_some());
    let (mutations, deliveries) = tokio::time::timeout(Duration::from_secs(5), shutdown)
        .await
        .expect("shutdown waiter should finish after the extract completes")
        .expect("shutdown waiter should not panic");
    assert!(mutations, "the detached mutation drain must complete before targets close");
    assert!(deliveries, "the completion delivery must drain after the extract enqueues it");
    probe.wait_for(1, 0).await;
    let member = store
        .get_object_info(&bucket, "member.txt", &ObjectOptions::default())
        .await
        .expect("extracted member should be stored");
    assert_eq!(member.get_actual_size().expect("member size"), 17);

    store
        .delete_bucket(
            &bucket,
            &DeleteBucketOptions {
                force: true,
                ..Default::default()
            },
        )
        .await
        .expect("extract shutdown test bucket should be removed");
}

#[tokio::test]
async fn recoverable_upload_chunks_skips_drain_when_never_polled() {
    let frames: Vec<Result<Bytes, StdError>> = vec![Ok(Bytes::from_static(b"unread"))];
    let raw: super::request_body::UploadChunks = Box::new(futures::stream::iter(frames));
    let (wrapped, recovered) = RecoverableUploadChunks::wrap(raw);
    drop(wrapped);

    let state = recovered
        .lock()
        .expect("slot lock")
        .take()
        .expect("raw chunks recovered on drop");
    assert!(!state.polled);
    assert_eq!(state.bytes_consumed, 0);
    assert!(!should_drain_extract_body_on_early_error(
        &quota_exceeded_extract_error(0, 1024),
        state.polled,
        6
    ));
}

#[tokio::test]
#[serial_test::serial]
async fn put_extract_rejects_bucket_key_header_without_kms_algorithm() {
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use http::Method;

    let (store, context) = real_store_test_context().await;
    let bucket = format!("put-extract-bucket-key-{}", Uuid::new_v4());
    store
        .make_bucket(&bucket, &MakeBucketOptions::default())
        .await
        .expect("create extract bucket");
    let usecase = DefaultObjectUsecase::with_context(Some(context));
    let ssec_key = base64_simd::STANDARD.encode_to_string([0x22_u8; 32]);
    let ssec_md5 = base64_simd::STANDARD.encode_to_string(Md5::digest([0x22_u8; 32]));
    let cases: &[(&str, Vec<(&str, &str)>)] = &[
        ("missing-algorithm", vec![("x-amz-server-side-encryption-bucket-key-enabled", "true")]),
        (
            "sse-s3",
            vec![
                ("x-amz-server-side-encryption", "AES256"),
                ("x-amz-server-side-encryption-bucket-key-enabled", "true"),
            ],
        ),
        (
            "sse-c",
            vec![
                ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
                ("x-amz-server-side-encryption-customer-key", ssec_key.as_str()),
                ("x-amz-server-side-encryption-customer-key-md5", ssec_md5.as_str()),
                ("x-amz-server-side-encryption-bucket-key-enabled", "true"),
            ],
        ),
    ];

    for (label, extra_headers) in cases {
        let member = format!("blocked-{label}.txt");
        let mut builder = Builder::new(Vec::new());
        let mut header = Header::new_gnu();
        header.set_size(4);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, &member, &b"data"[..])
            .await
            .expect("append archive member");
        let archive = builder.into_inner().await.expect("finish archive");

        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
        for (name, value) in extra_headers {
            headers.insert(
                http::HeaderName::from_bytes(name.as_bytes()).expect("header name"),
                HeaderValue::from_str(value).expect("header value"),
            );
        }
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo::default());
        let envelope = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::PUT,
                uri: http::Uri::from_static("/"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        );
        let input = archive_input(&bucket, "archive.tar", archive);
        let error = Box::pin(usecase.execute_put_object_extract_inner(envelope, input))
            .await
            .expect_err("extract upload must reject an unbound bucket-key header");
        assert_eq!(error.code(), &S3ErrorCode::InvalidArgument, "{label}");
        let missing = store
            .get_object_info(&bucket, &member, &ObjectOptions::default())
            .await
            .expect_err("rejected extract member must not be stored");
        assert!(is_err_object_not_found(&missing), "{label}: {missing}");
    }
}

#[test]
fn resolve_extract_authoritative_size_prefers_decoded_length_for_aws_chunked() {
    let mut headers = HeaderMap::new();
    headers.insert(http::header::CONTENT_ENCODING, HeaderValue::from_static("aws-chunked"));
    headers.insert(AMZ_DECODED_CONTENT_LENGTH, HeaderValue::from_static("1024"));
    assert_eq!(resolve_extract_authoritative_size(&headers, Some(1200)).unwrap(), 1024);

    let mut streaming_missing_decoded = HeaderMap::new();
    streaming_missing_decoded.insert(AMZ_CONTENT_SHA256, HeaderValue::from_static("STREAMING-AWS4-HMAC-SHA256-PAYLOAD"));
    assert_eq!(
        resolve_extract_authoritative_size(&streaming_missing_decoded, Some(1200))
            .expect_err("streaming framed upload without decoded length must fail")
            .code(),
        &S3ErrorCode::UnexpectedContent
    );
}
