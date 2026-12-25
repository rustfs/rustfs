// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use crate::common::{admin_ok, signal_process};
use crate::distributed::ScannerBarrier;
use serde_json::Value;

const HOT: &str = "tier-usage-hot";
const CONTROL: &str = "tier-usage-control";
const CANDIDATE: &str = "cycle_candidate";
const WALK: &str = "bucket_walk";
const WAIT: StdDuration = StdDuration::from_secs(60);

async fn snapshot(hot: &RustFSTestEnvironment) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    let body = admin_ok(hot, Method::GET, "/rustfs/admin/v3/datausageinfo?view=snapshot", None).await?;
    Ok(serde_json::from_str(&body)?)
}

async fn wait_for_certified(hot: &RustFSTestEnvironment, bucket: &str, objects: u64, bytes: u64) -> TestResult {
    let start = Instant::now();
    loop {
        let view = snapshot(hot).await?;
        let row = &view["buckets_usage"][bucket];
        if row["objects_count"] == objects
            && row["size"] == bytes
            && row["usage_value_state"] == "certified"
            && row["usage_certification"].is_object()
        {
            // A newer verified observation may appear separately beside a certified row.
            if let Some(observed) = view["observed_buckets"].get(bucket).filter(|value| !value.is_null()) {
                assert!(observed["objects"].as_u64().is_some() && observed["size"].as_u64().is_some(), "{view}");
            }
            return Ok(());
        }
        if start.elapsed() > WAIT {
            return Err(format!("missing certified usage for {bucket}: {view}").into());
        }
        tokio::time::sleep(StdDuration::from_millis(200)).await;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LifecycleChurn {
    ExistingRule,
    ChangingRule,
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hot_bucket_snapshot_with_existing_ilm_rule() -> TestResult {
    run_hot_bucket_snapshot(LifecycleChurn::ExistingRule).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hot_bucket_snapshot_with_changing_ilm_rule() -> TestResult {
    run_hot_bucket_snapshot(LifecycleChurn::ChangingRule).await
}

async fn run_hot_bucket_snapshot(churn: LifecycleChurn) -> TestResult {
    crate::common::rustfs_binary_path_with_features(Some("e2e-test-hooks"));
    let mut remote = RustFSTestEnvironment::new().await?;
    remote.access_key = "usage-tier-fixture".into();
    remote.secret_key = uuid::Uuid::new_v4().simple().to_string();
    remote.start_rustfs_server_without_cleanup(vec![]).await?;
    let remote_client = remote.create_s3_client();
    remote_client.create_bucket().bucket(TIER_BUCKET).send().await?;

    let directory = tempfile::tempdir()?;
    let barrier = ScannerBarrier::new(directory.path().to_owned(), uuid::Uuid::new_v4().simple().to_string());
    let mut source = RustFSTestEnvironment::new_with_management().await?;
    source
        .start_rustfs_server_without_cleanup_with_env(&[
            ALLOW_LOOPBACK_TIER_ENDPOINT_ENV,
            ("RUSTFS_SCANNER_CYCLE", "1"),
            ("RUSTFS_SCANNER_START_DELAY_SECS", "0"),
            ("RUSTFS_E2E_SCANNER_BARRIER_DIR", directory.path().to_str().unwrap()),
        ])
        .await?;
    let client = source.create_s3_client();
    add_rustfs_tier(&source, &remote).await?;
    client.create_bucket().bucket(CONTROL).send().await?;
    put_single_part_object(&client, CONTROL, "stable", b"steady").await?;
    wait_for_certified(&source, CONTROL, 1, 6).await?;

    let pid = source.process.as_ref().unwrap().id();
    barrier.start_session(&[HOT.to_string()])?;
    barrier.arm(CANDIDATE, pid, None)?;
    let candidate = barrier.wait_stage(CANDIDATE, pid, None, true).await?;
    client.create_bucket().bucket(HOT).send().await?;
    let due = OffsetDateTime::now_utc() - time::Duration::days(3);
    let remote_pid = remote.process.as_ref().unwrap().id();
    if churn == LifecycleChurn::ExistingRule {
        put_lifecycle_transition_rule(&client, HOT, "backlog", "backlog/", 1).await?;
        // Hold only this fixture's receiver until the source watch opens. A
        // backdated PUT can enqueue its transition immediately under a fixed rule.
        signal_process(remote_pid, "STOP")?;
    } else {
        put_backdated_single_part_object(&client, HOT, "backlog/second", b"second", due).await?;
    }
    put_backdated_single_part_object(&client, HOT, "backlog/first", b"first", due).await?;

    barrier.arm(WALK, pid, None)?;
    barrier.release(CANDIDATE, pid)?;
    let mut walk = barrier
        .wait_stage_after(WALK, pid, None, true, candidate["sequence"].as_u64().unwrap())
        .await?;
    let mut previous_observation = None;
    for (index, key) in ["backlog/first", "backlog/second"].into_iter().enumerate() {
        let identity = (walk["detail"]["epoch"].as_u64().unwrap(), walk["detail"]["cycle"].as_u64().unwrap());
        assert_not_transitioned(&client, HOT, key).await?;
        match churn {
            LifecycleChurn::ExistingRule => {
                signal_process(remote_pid, "CONT")?;
                manual_transition_run(&source, HOT, key, false).await?;
            }
            LifecycleChurn::ChangingRule => {
                // Installing this rule enqueues its existing eligible object and
                // changes the maintenance generation while the usage watch is open.
                put_lifecycle_transition_rule(&client, HOT, "churn", key, 1).await?;
            }
        }
        wait_for_transition(&client, HOT, key, WAIT).await?;
        assert_eq!(cold_tier_object_count(&remote_client).await?, index + 1);
        barrier.arm(CANDIDATE, pid, Some(identity))?;
        barrier.release(WALK, pid)?;
        let candidate = barrier.wait_stage(CANDIDATE, pid, Some(identity), true).await?;
        let (objects, bytes) = match churn {
            LifecycleChurn::ExistingRule => {
                assert_eq!(candidate["detail"]["status"], "complete", "{candidate}");
                assert!(
                    candidate["detail"]["pending_buckets"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|bucket| bucket == HOT)
                );
                if index == 0 {
                    signal_process(remote_pid, "STOP")?;
                    put_backdated_single_part_object(&client, HOT, "backlog/second", b"second", due).await?;
                    (1, 5)
                } else {
                    (2, 11)
                }
            }
            LifecycleChurn::ChangingRule => {
                assert_eq!(candidate["detail"]["status"], "superseded", "{candidate}");
                assert!(candidate["detail"]["pending_buckets"].as_array().unwrap().is_empty());
                (2, 11)
            }
        };
        // Inspect the publication while the next traversal is paused.
        barrier.arm(WALK, pid, None)?;
        barrier.release(CANDIDATE, pid)?;
        walk = barrier
            .wait_stage_after(WALK, pid, None, true, candidate["sequence"].as_u64().unwrap())
            .await?;
        let view = snapshot(&source).await?;
        assert_eq!(view["snapshot_view"], true);
        assert!(view["buckets_usage"][HOT].is_null(), "hot bucket was certified during churn: {view}");
        assert_eq!(view["observed_buckets"][HOT]["objects"], objects, "{view}");
        assert_eq!(view["observed_buckets"][HOT]["size"], bytes, "{view}");
        let completed_at: std::time::SystemTime = serde_json::from_value(view["observed_buckets"][HOT]["completed_at"].clone())?;
        assert!(
            previous_observation.is_none_or(|previous| completed_at > previous),
            "second traversal did not publish its own observation: {view}"
        );
        previous_observation = Some(completed_at);
        assert!(
            view["unmeasured_buckets"]
                .as_array()
                .unwrap()
                .iter()
                .any(|bucket| bucket == HOT)
        );
        assert_eq!(view["buckets_usage"][CONTROL]["size"], 6);
        assert_eq!(
            (view["objects_total_count"].as_u64(), view["objects_total_size"].as_u64()),
            (Some(1), Some(6))
        );
    }
    barrier.release(WALK, pid)?;
    barrier.stop_session()?;
    let listed = client.list_objects_v2().bucket(HOT).send().await?;
    let logical_bytes: i64 = listed.contents().iter().filter_map(|object| object.size()).sum();
    assert_eq!((listed.contents().len(), logical_bytes), (2, 11));
    wait_for_certified(&source, HOT, listed.contents().len().try_into()?, logical_bytes.try_into()?).await?;
    let quiet = snapshot(&source).await?;
    assert_eq!(quiet["buckets_usage"][CONTROL]["size"], 6);
    assert_eq!(quiet["objects_total_count"], 3);
    assert_eq!(quiet["objects_total_size"], 17);
    assert!(quiet["unmeasured_buckets"].as_array().unwrap().is_empty());
    Ok(())
}
