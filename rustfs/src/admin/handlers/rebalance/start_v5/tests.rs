// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::storage_api::rebalance::{RebalStatus, RebalanceStats};
use proptest::prelude::*;
use rustfs_s3_types::s3_error;
use serde_json::json;

#[tokio::test(start_paused = true)]
async fn rebalance_confirmation_rechecks_only_a_transiently_busy_read() {
    let mut reads = 0;
    let result = bounded_snapshot(true, || {
        reads += 1;
        std::future::ready(if reads == 1 {
            Err(StorageError::SlowDown)
        } else {
            Ok(Some(RebalanceMeta::default()))
        })
    })
    .await
    .unwrap();
    assert!(result.is_some());
    assert_eq!(reads, 2);

    for (after_control, busy, expected) in [(true, true, 2), (true, false, 1), (false, true, 1)] {
        let mut reads = 0;
        let error = bounded_snapshot(after_control, || {
            reads += 1;
            std::future::ready(Err(if busy {
                StorageError::SlowDown
            } else {
                StorageError::CorruptedFormat
            }))
        })
        .await
        .expect_err("unconfirmed snapshots are unavailable");
        assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
        assert_eq!(reads, expected);
    }
}

#[tokio::test(start_paused = true)]
async fn rebalance_confirmation_spends_one_deadline_across_both_reads() {
    let start = tokio::time::Instant::now();
    let mut reads = 0;
    let error = bounded_snapshot(true, || {
        reads += 1;
        let first = reads == 1;
        async move {
            if first {
                tokio::time::sleep(READ_TIMEOUT / 2).await;
                return Err(StorageError::SlowDown);
            }
            tokio::time::sleep(READ_TIMEOUT / 2).await;
            Ok(None)
        }
    })
    .await
    .expect_err("a second read gets only the remaining budget");
    assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
    assert_eq!(reads, 2);
    assert!((READ_TIMEOUT..READ_TIMEOUT + Duration::from_millis(50)).contains(&start.elapsed()));
}

#[test]
fn concurrent_start_keeps_a_confirmed_conflict_unless_the_same_run_is_visible() {
    let rejected = || Err(s3_error!(OperationAborted));
    let error = reconcile_start(rejected(), Err(unavailable())).expect_err("conflict survives a busy read");
    assert_eq!(error.code(), &S3ErrorCode::OperationAborted);
    let run = json!({"name":"operations/rebalance-original"});
    assert_eq!(reconcile_start(rejected(), Ok(Some(run.clone()))).unwrap(), run);
    let hidden = reconcile_start(rejected(), Err(not_found())).expect_err("expired run stays hidden");
    assert_eq!(hidden.code(), &S3ErrorCode::NoSuchKey);
    let unknown = reconcile_start(Ok(String::new()), Ok(None)).expect_err("publication is unconfirmed");
    assert_eq!(unknown.code(), &S3ErrorCode::ServiceUnavailable);
}

#[test]
fn rebalance_start_scope_and_request_id_are_strict() {
    let deployment = Uuid::new_v4();
    let request = Uuid::new_v4();
    let parsed: Request = serde_json::from_value(json!({"requestId":request})).unwrap();
    let id = parsed.run_id(deployment, [1; 32]).unwrap();
    assert_eq!(canonical_id(&id.to_string()), Some(id));
    assert_ne!(id, request);
    assert_eq!(id, parsed.run_id(deployment, [1; 32]).unwrap());
    assert_ne!(id, parsed.run_id(deployment, [2; 32]).unwrap());
    assert_ne!(id, parsed.run_id(Uuid::new_v4(), [1; 32]).unwrap());
    let fresh: Request = serde_json::from_str("{}").unwrap();
    assert_ne!(fresh.run_id(deployment, [1; 32]).unwrap(), fresh.run_id(deployment, [1; 32]).unwrap());
    for invalid in [
        r#"{"requestId":null}"#,
        r#"{"requestId":true}"#,
        r#"{"requestId":"a","requestId":"b"}"#,
        r#"{"force":true}"#,
    ] {
        assert!(serde_json::from_str::<Request>(invalid).is_err());
    }
}

proptest! {
    #[test]
    fn rebalance_start_accepts_only_canonical_request_ids(raw in ".{0,80}"){
        let parsed:Request=serde_json::from_value(json!({"requestId":raw})).unwrap();
        prop_assert_eq!(parsed.run_id(Uuid::new_v4(),[0;32]).is_ok(),canonical_id(&raw).is_some());
    }
}

fn fixture(id: Uuid, status: RebalStatus) -> RebalanceMeta {
    let mut pool = RebalanceStats {
        participating: true,
        bytes: 765,
        ..Default::default()
    };
    pool.info.status = status;
    pool.info.start_time = Some(OffsetDateTime::now_utc());
    RebalanceMeta {
        id: id.to_string(),
        pool_stats: vec![pool],
        ..Default::default()
    }
}

#[test]
fn operation_tracks_the_exact_generation_and_preserves_stopping() {
    let id = Uuid::new_v4();
    let deployment = Uuid::new_v4();
    let mut run = fixture(id, RebalStatus::Started);
    let view = rebalance_view(deployment, &["pools/live".into()], &run, true).unwrap();
    assert!(render(Uuid::new_v4(), view.clone(), true).is_err());
    let active = render(id, view, true).unwrap();
    assert_eq!(active["metadata"]["state"], "RUNNING");
    assert_eq!(active["metadata"]["cancelable"], true);
    assert_eq!(active["metadata"]["pools"][0]["pool"], "pools/live");
    run.pool_stats[0].info.stopping = true;
    let stopping = render(id, rebalance_view(deployment, &[], &run, false).unwrap(), true).unwrap();
    assert_eq!(stopping["done"], false);
    assert_eq!(stopping["metadata"]["state"], "STOPPING");
    assert_eq!(stopping["metadata"]["pendingTerminalReload"], true);
    assert_eq!(stopping["metadata"]["cancelable"], false);
    assert!(stopping.get("error").is_none() && stopping.get("response").is_none());
}

#[test]
fn archived_rebalance_keeps_the_actual_terminal_outcome() {
    let id = Uuid::new_v4();
    for (status, expected, code) in [
        (RebalStatus::Stopped, "CANCELLED", Some(1)),
        (RebalStatus::Failed, "FAILED", Some(13)),
        (RebalStatus::Completed, "SUCCEEDED", None),
    ] {
        let run = fixture(id, status);
        let start = run.pool_stats[0].info.start_time.unwrap();
        assert!(!admitted(&run, Some(start - time::Duration::seconds(1))));
        assert!(admitted(&run, Some(start)));
        let view = rebalance_view(Uuid::new_v4(), &[], &run, false).unwrap();
        let op = render(id, view.clone(), false).unwrap();
        assert_eq!(op["done"], true);
        assert_eq!(op["metadata"]["state"], expected);
        assert_eq!(op["metadata"]["cancelable"], false);
        assert_eq!(op["metadata"]["pools"], view["pools"]);
        assert_eq!(op["error"]["code"].as_i64(), code);
        if code.is_none() {
            assert_eq!(op["response"], view)
        } else {
            assert!(op.get("response").is_none())
        }
    }
}

#[test]
fn page_merge_defers_later_live_runs_and_deduplicates_an_archived_live_id() {
    let mut ids = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    ids.sort();
    let [a, b, c, d] = ids;
    assert_eq!(merge_page(vec![a, c], true, None, Some(b)).unwrap(), (vec![a, b, c], Some(c.to_string())));
    assert_eq!(merge_page(vec![a, c], true, None, Some(d)).unwrap().0, vec![a, c]);
    assert_eq!(merge_page(vec![a, c], true, None, Some(c)).unwrap().0, vec![a, c]);
    assert_eq!(merge_page(vec![], false, Some(c), Some(d)).unwrap().0, vec![d]);
    assert!(merge_page(vec![], true, None, Some(d)).is_err());
    assert!(merge_page(vec![], false, Some(c), Some(c)).unwrap().0.is_empty());
}
