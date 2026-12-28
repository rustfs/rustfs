// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::bucket_engine::{EngineRegistry, peer::serve};
use crate::kvcache_engine::tests::{bucket, custom, environment, key_owned_by, small_segments};
use proptest::prelude::*;
use std::io::{Seek as _, SeekFrom, Write as _};

#[tokio::test]
async fn verification_checks_the_exact_value_without_forgetting_corrupt_entries() {
    let root = tempfile::tempdir().expect("tempdir");
    let engine = KvCacheEngine::new(environment(root.path(), &["a:9000"]));
    let bucket = bucket(small_segments());
    engine.attach(&bucket).await.expect("attach");
    let key = "nested/数据 +%2F";
    let value = Bytes::from(vec![0x77; 131_079]);
    engine
        .put_object(&bucket, key, value, ObjectWriteMeta::default())
        .await
        .expect("put");
    assert_eq!(
        engine.verify_object_read(&bucket, key).await.unwrap(),
        ReadVerification::Readable(131_079)
    );
    assert_eq!(
        engine.verify_object_read(&bucket, "nested/数据 +/").await.unwrap(),
        ReadVerification::Missing
    );
    for bad in ["", &"x".repeat(MAX_KEY_LEN + 1)] {
        assert!(matches!(
            engine.verify_object_read(&bucket, bad).await,
            Err(EngineError::InvalidRequest(_))
        ));
    }
    let state = engine.bucket(&bucket).unwrap();
    let info = state.store.head(key).expect("indexed entry");
    let dirs = engine.environment.engine_dirs(&bucket.binding.engine, bucket.incarnation);
    let path = dirs[usize::from(info.drive)].join(rustfs_kvcache::segment_file_name(info.segment));
    let mut segment = std::fs::OpenOptions::new().write(true).open(path).expect("segment");
    segment
        .seek(SeekFrom::Start(u64::try_from(rustfs_kvcache::BLOCK_SIZE).unwrap() + info.value_len - 1))
        .unwrap();
    segment.write_all(&[0x88]).unwrap();
    for _ in 0..2 {
        assert!(matches!(engine.verify_object_read(&bucket, key).await, Err(EngineError::Unavailable(_))));
        assert!(state.store.contains(key));
    }
    let mut changed = bucket.clone();
    changed.binding.config["segment_mib"] = serde_json::json!(32);
    engine.reconfigure(&changed, &bucket.binding).await.unwrap();
    assert!(engine.verify_object_read(&bucket, "absent").await.is_err());
    assert_eq!(engine.verify_object_read(&changed, "absent").await.unwrap(), ReadVerification::Missing);
}

fn peer_frame(bucket: &BucketContext, entry: KeyRequest) -> Bytes {
    let scope = scope(bucket, &entry).unwrap();
    wire::encode(&VerifyRequest { entry, scope }, &[]).unwrap()
}

#[tokio::test]
async fn verification_peer_call_is_private_and_bound_to_the_current_owner_view_and_binding() {
    let root = tempfile::tempdir().expect("tempdir");
    let env = environment(root.path(), &["a:9000", "b:9000"]);
    let engine = Arc::new(KvCacheEngine::new(env.clone()));
    let registry = Arc::new(EngineRegistry::new());
    assert!(registry.register_engine(engine.clone()));
    assert!(registry.set_environment(env.clone()));
    let bucket = bucket(small_segments());
    let encoded = bucket.binding.to_vec().unwrap();
    registry
        .publish(&bucket.bucket, Some((&encoded, bucket.incarnation)))
        .unwrap()
        .await
        .unwrap();
    let key = key_owned_by(&engine, true);
    let remote = key_owned_by(&engine, false);
    let entry = engine.key_request(&key);
    let expected = scope(&bucket, &entry).unwrap();
    let frame = peer_frame(&bucket, entry.clone());
    let call = |body| PeerCall {
        bucket: bucket.bucket.clone(),
        incarnation: bucket.incarnation,
        engine: KV_CACHE_ENGINE.to_owned(),
        operation: wire::PEER_VERIFY_READ.to_owned(),
        body,
    };
    assert!(matches!(
        engine
            .custom_operation(&bucket, custom(wire::PEER_VERIFY_READ, frame.clone()))
            .await,
        Err(EngineError::UnknownOperation { .. })
    ));
    let empty = serve(&registry, call(frame.clone())).await.unwrap();
    assert_eq!(verify_reply(empty.clone(), expected).unwrap(), ReadVerification::Missing);
    let other = scope(&bucket, &engine.key_request("other")).unwrap();
    assert!(verify_reply(empty, other).is_err());
    engine
        .put_object(&bucket, &key, Bytes::new(), ObjectWriteMeta::default())
        .await
        .expect("empty put");
    let reply = serve(&registry, call(frame.clone())).await.unwrap();
    assert_eq!(verify_reply(reply, expected).unwrap(), ReadVerification::Readable(0));
    assert_eq!(engine.verification_slots.available_permits(), 4);
    let busy = engine.verification_slots.clone().try_acquire_many_owned(4).unwrap();
    assert_eq!(engine.verify_object_read(&bucket, &key).await.unwrap(), ReadVerification::Exhausted);
    let reply = serve(&registry, call(frame.clone())).await.unwrap();
    assert_eq!(verify_reply(reply, expected).unwrap(), ReadVerification::Exhausted);
    drop(busy);
    let mut wrong = call(frame.clone());
    wrong.incarnation += 1;
    assert!(serve(&registry, wrong).await.is_err());
    let mut wrong = call(frame.clone());
    wrong.engine = "memory".into();
    assert!(serve(&registry, wrong).await.is_err());
    let mut changed = bucket.clone();
    changed.binding.config["segment_mib"] = serde_json::json!(32);
    assert!(serve(&registry, call(peer_frame(&changed, entry.clone()))).await.is_err());
    let wrong_scope = wire::encode(&VerifyRequest { entry, scope: other }, &[]).unwrap();
    assert!(serve(&registry, call(wrong_scope)).await.is_err());
    let non_owner = peer_frame(&bucket, engine.key_request(&remote));
    assert!(matches!(serve(&registry, call(non_owner)).await, Err(EngineError::StalePlacement { .. })));
    let mut offline = (*env.placement()).clone();
    offline.nodes[1].online = false;
    env.set_placement(offline);
    assert!(matches!(
        engine.verify_object_read(&bucket, &remote).await,
        Err(EngineError::Unavailable(_))
    ));
    let updated = environment(root.path(), &["a:9000"]).placement();
    env.set_placement((*updated).clone());
    assert!(matches!(serve(&registry, call(frame)).await, Err(EngineError::StalePlacement { .. })));
    registry.shutdown().await;
}

#[test]
fn verification_discards_a_result_if_placement_or_binding_changed_during_io() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            let root = tempfile::tempdir().expect("tempdir");
            let env = environment(root.path(), &["a:9000"]);
            let engine = KvCacheEngine::new(env.clone());
            let original = bucket(small_segments());
            engine.attach(&original).await.unwrap();
            for change_view in [false, true] {
                // Hold the only blocking thread until the read has captured its binding.
                let (started, waiting) = tokio::sync::oneshot::channel();
                let (release, hold) = std::sync::mpsc::channel();
                let blocker = tokio::task::spawn_blocking(move || {
                    started.send(()).unwrap();
                    hold.recv_timeout(Duration::from_secs(10)).unwrap();
                });
                waiting.await.unwrap();
                let mut pending = engine.verify_object_read(&original, "absent");
                assert!(futures::poll!(&mut pending).is_pending());
                if change_view {
                    let view = environment(root.path(), &["a:9000", "b:9000"]).placement();
                    env.set_placement((*view).clone());
                } else {
                    let mut changed = original.clone();
                    changed.binding.config["segment_mib"] = serde_json::json!(32);
                    engine.reconfigure(&changed, &original.binding).await.unwrap();
                    engine.reconfigure(&original, &changed.binding).await.unwrap();
                }
                release.send(()).unwrap();
                blocker.await.unwrap();
                assert!(matches!(
                    pending.await,
                    Err(EngineError::StalePlacement { .. } | EngineError::Unavailable(_))
                ));
            }
        });
}

#[tokio::test]
async fn verification_classifies_size_and_storage_failures_separately() {
    let slots = Arc::new(Semaphore::new(1));
    let large = bounded_read(&slots, CancellationToken::new(), |_| {
        Err(KvError::ValueTooLarge {
            len: MAX_VALUE_BYTES + 1,
            segment_bytes: MAX_VALUE_BYTES,
        })
    })
    .await;
    assert_eq!(large.unwrap(), ReadVerification::Exhausted);
    for error in [
        KvError::ChecksumMismatch,
        KvError::Io(std::io::ErrorKind::NotFound.into()),
        KvError::Io(std::io::ErrorKind::UnexpectedEof.into()),
    ] {
        assert!(matches!(
            bounded_read(&slots, CancellationToken::new(), move |_| Err(error)).await,
            Err(EngineError::Unavailable(_))
        ));
    }
}

#[tokio::test]
async fn verification_timeout_and_caller_drop_cancel_work_but_leave_the_permit_with_the_worker() {
    for timed_out in [false, true] {
        let slots = Arc::new(Semaphore::new(1));
        let worker_slots = slots.clone();
        let cancellation = CancellationToken::new();
        let worker_cancel = cancellation.clone();
        let (started, waiting) = tokio::sync::oneshot::channel();
        let (release, hold) = std::sync::mpsc::channel();
        let (observed, stopped) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            bounded_read(&worker_slots, worker_cancel, move |cancel| {
                started.send(()).unwrap();
                hold.recv_timeout(Duration::from_secs(10)).expect("release blocking worker");
                observed.send(cancel.is_cancelled()).unwrap();
                Ok(None)
            })
            .await
        });
        waiting.await.unwrap();
        if timed_out {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(31)).await;
            assert!(matches!(caller.await.unwrap(), Err(EngineError::Unavailable(_))));
            tokio::time::resume();
        } else {
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
        }
        assert!(cancellation.is_cancelled());
        assert_eq!(slots.available_permits(), 0);
        release.send(()).unwrap();
        assert!(stopped.await.unwrap());
        let _permit = tokio::time::timeout(Duration::from_secs(5), slots.acquire())
            .await
            .unwrap()
            .unwrap();
    }
}

proptest! {
    #[test]
    fn verification_frames_reject_trailing_bytes_stale_scopes_and_unbounded_sizes(
        key in ".{1,64}",
        view in any::<u64>(),
        size in prop_oneof![Just(0), Just(MAX_VALUE_BYTES), Just(MAX_VALUE_BYTES + 1), any::<u64>()],
        extra in prop::collection::vec(any::<u8>(), 1..64),
    ) {
        let bucket = bucket(small_segments());
        let entry = KeyRequest { key, view };
        let tag = scope(&bucket, &entry).unwrap();
        let request = VerifyRequest { entry, scope: tag };
        prop_assert!(decode::<VerifyRequest>(wire::encode(&request, &extra).unwrap()).is_err());
        let reply = VerifyReply { scope: tag, result: ReadVerification::Readable(size) };
        let encoded = wire::encode(&reply, &[]).unwrap();
        prop_assert_eq!(verify_reply(encoded.clone(), tag).is_ok(), size <= MAX_VALUE_BYTES);
        let mut stale = tag;
        stale[0] ^= 1;
        prop_assert!(verify_reply(encoded.clone(), stale).is_err());
        prop_assert!(verify_reply(encoded.slice(..encoded.len()-1), tag).is_err());
        prop_assert!(verify_reply(wire::encode(&reply, &extra).unwrap(), tag).is_err());
    }
}

#[test]
fn verification_frames_accept_maximum_keys_and_reject_ambiguous_results() {
    let bucket = bucket(small_segments());
    let entry = KeyRequest {
        key: "\0".repeat(MAX_KEY_LEN),
        view: u64::MAX,
    };
    let frame = peer_frame(&bucket, entry.clone());
    assert_eq!(decode::<VerifyRequest>(frame).unwrap().entry, entry);
    assert!(decode::<VerifyRequest>(Bytes::from(vec![0; MAX_FRAME_BYTES + 1])).is_err());
    let tag = [0u8; 32];
    for result in [
        serde_json::json!(null),
        serde_json::json!({"Missing":null}),
        serde_json::json!("unknown"),
        serde_json::json!({"Readable":-1}),
        serde_json::json!({"Readable":10, "Missing":null}),
    ] {
        let reply = serde_json::json!({"scope":tag,"result":result});
        assert!(verify_reply(wire::encode(&reply, &[]).unwrap(), tag).is_err());
    }
}
