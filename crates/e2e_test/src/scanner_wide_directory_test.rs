// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, SystemTime};

use aws_sdk_s3::{Client, primitives::ByteStream};
use futures::{StreamExt, TryStreamExt, stream};
use rustfs_data_usage::{BucketUsageValueState, DataUsageInfo};
use serde::{Deserialize, de::DeserializeOwned};
use tokio::time::{Instant, sleep, timeout};

use crate::common::{RustFSTestEnvironment, signed_request};
use crate::storage_api::scanner_peer_bucket::{BUCKET_META_PREFIX, RUSTFS_META_BUCKET};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const BUCKET: &str = "wide-directory-usage";
const WIDTH: usize = 512;
// The per-disk token bucket allows an initial burst of one second. Even the
// first pass can read at most (1 + 3) * 96 = 384 of these 512 root entries.
const SCAN_ENV: &[(&str, &str)] = &[
    ("RUST_LOG", "warn,rustfs::scanner::io=debug,rustfs::scanner::data_usage=debug"),
    ("RUSTFS_SCANNER_ENABLED", "true"),
    ("RUSTFS_SCANNER_START_DELAY_SECS", "0"),
    ("RUSTFS_SCANNER_CYCLE", "1"),
    ("RUSTFS_SCANNER_CYCLE_MAX_DURATION_SECS", "3"),
    ("RUSTFS_SCANNER_SPEED", "fastest"),
    ("RUSTFS_SCANNER_DISK_IO_BUDGET_IOPS", "96"),
    ("RUSTFS_SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC", "off"),
];

#[derive(Debug, Deserialize)]
struct Status {
    metrics: Metrics,
    disk_io_budget: Vec<DiskBudget>,
}

#[derive(Debug, Deserialize)]
struct Metrics {
    current_cycle_active: bool,
    active_paths: Vec<String>,
    cycle_max_duration_seconds: f64,
    partial_cycles_runtime: u64,
}

#[derive(Debug, Deserialize)]
struct DiskBudget {
    iops: Option<u64>,
}

async fn admin<T: DeserializeOwned>(env: &RustFSTestEnvironment, resource: &str) -> TestResult<T> {
    let url = format!("{}/rustfs/admin/v3/{resource}", env.url);
    let response = signed_request(http::Method::GET, &url, &env.access_key, &env.secret_key, None, None).await?;
    Ok(response.error_for_status()?.json().await?)
}

async fn account_bucket(env: &RustFSTestEnvironment, resource: &str) -> TestResult<serde_json::Value> {
    let account: serde_json::Value = admin(env, resource).await?;
    account["buckets"]
        .as_array()
        .and_then(|buckets| buckets.iter().find(|bucket| bucket["name"] == BUCKET))
        .cloned()
        .ok_or_else(|| format!("accountinfo omitted visible bucket {BUCKET}").into())
}

async fn inventory(client: &Client) -> TestResult<BTreeMap<String, u64>> {
    let mut pages = client.list_objects_v2().bucket(BUCKET).max_keys(37).into_paginator().send();
    let mut sizes = BTreeMap::new();
    while let Some(page) = pages.next().await {
        for object in page?.contents() {
            let key = object.key().ok_or("S3 inventory omitted object key")?;
            let size = u64::try_from(object.size().ok_or("S3 inventory omitted object size")?)?;
            assert!(sizes.insert(key.to_owned(), size).is_none(), "duplicate inventory key {key}");
        }
    }
    Ok(sizes)
}

async fn scan_status(env: &RustFSTestEnvironment) -> TestResult<Status> {
    let status: Status = admin(env, "scanner/status").await?;
    assert_eq!(status.metrics.cycle_max_duration_seconds, 3.0, "effective cycle budget");
    assert!(status.disk_io_budget.iter().all(|disk| disk.iops == Some(96)), "effective disk budget");
    Ok(status)
}

#[tokio::test(flavor = "multi_thread")]
async fn certifies_wide_directory_after_mid_scan_process_restart() -> TestResult {
    let mut env = RustFSTestEnvironment::new().await?;
    let temporary_log = tempfile::NamedTempFile::new()?;
    let server_log = env
        .capture_log_path
        .get_or_insert_with(|| temporary_log.path().display().to_string())
        .clone();
    let bucket_metadata = Path::new(&env.temp_dir)
        .join(RUSTFS_META_BUCKET)
        .join(BUCKET_META_PREFIX)
        .join(BUCKET);
    // Seed a cold bucket without allowing any earlier, larger-budget sweep to count it.
    env.start_rustfs_server_without_cleanup_with_env(&[("RUSTFS_SCANNER_ENABLED", "false")])
        .await?;
    let client = env.create_s3_client();
    client.create_bucket().bucket(BUCKET).send().await?;
    stream::iter(0..WIDTH)
        .map(Ok)
        .try_for_each_concurrent(12, |i| {
            let client = &client;
            async move {
                client
                    .put_object()
                    .bucket(BUCKET)
                    .key(format!("object-{i:064x}"))
                    .body(ByteStream::from(vec![42; 1 + i % 67]))
                    .send()
                    .await
                    .map(|_| ())
            }
        })
        .await?;
    let expected = inventory(&client).await?;
    assert_eq!(expected.len(), WIDTH);

    env.restart_server_preserving_data(vec![], SCAN_ENV).await?;
    let first_pid = env.process.as_ref().ok_or("missing scanner process")?.id();
    timeout(Duration::from_secs(60), async {
        loop {
            let status = scan_status(&env).await?;
            if status.metrics.partial_cycles_runtime >= 1
                && bucket_metadata.join(".usage-cache.bin").join("xl.meta").is_file()
                && bucket_metadata.join(".usage-cache.bin.pages").is_dir()
                && status.metrics.current_cycle_active
                && status
                    .metrics
                    .active_paths
                    .iter()
                    .any(|path| path.split('/').any(|part| part == BUCKET))
            {
                let log = tokio::fs::read_to_string(&server_log).await?;
                if !log
                    .lines()
                    .any(|line| line.contains("partial_saved_not_published") && line.contains(BUCKET))
                {
                    sleep(Duration::from_millis(200)).await;
                    continue;
                }
                // The checkpoint and its display companion commit independently. Wait for
                // both before terminating the process to exercise the actual first-scan API.
                let row = account_bucket(&env, "accountinfo?view=snapshot").await?;
                if row["initial_scan"] != true {
                    sleep(Duration::from_millis(200)).await;
                    continue;
                }
                assert!(row.get("objects").is_none() && row.get("size").is_none(), "{row}");
                let progress = &row["scan_progress"];
                assert_eq!(progress["sources_observed"], 1);
                assert_eq!(progress["sources_total"], 1);
                assert!(progress["updated_at"].as_u64().is_some_and(|ts| ts > 0));
                assert_eq!(progress["partial"], true);
                assert_eq!(progress["converged"], false);
                assert!(!status.disk_io_budget.is_empty(), "scanner never admitted disk I/O");
                break Ok::<_, Box<dyn std::error::Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .map_err(|_| "scanner did not re-enter the bucket after exhausting the fixed runtime budget")??;
    let ordinary = account_bucket(&env, "accountinfo").await?;
    assert!(ordinary.get("initial_scan").is_none(), "default account view opted into initial progress");
    let partial: DataUsageInfo = admin(&env, "datausageinfo").await?;
    assert!(
        partial
            .buckets_usage
            .get(BUCKET)
            .is_none_or(|value| value.usage_certification.is_none()),
        "the first process certified the bucket before the injected crash"
    );

    env.stop_server();
    // The terminal save has returned and the old process can no longer write.
    assert!(
        bucket_metadata.join(".usage-cache.bin").join("xl.meta").is_file()
            && bucket_metadata.join(".usage-cache.bin.pages").is_dir(),
        "the interrupted process must have committed a paged checkpoint"
    );
    let restart_log_offset = usize::try_from(tokio::fs::metadata(&server_log).await?.len())?;
    let restarted_at = SystemTime::now();
    env.start_rustfs_server_without_cleanup_with_env(SCAN_ENV).await?;
    let second_pid = env.process.as_ref().ok_or("missing restarted scanner process")?.id();
    assert_ne!(first_pid, second_pid);
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let usage: DataUsageInfo = admin(&env, "datausageinfo").await?;
        let status = scan_status(&env).await?;
        if let Some(bucket) = usage.buckets_usage.get(BUCKET)
            && bucket.usage_value_state == Some(BucketUsageValueState::Certified)
        {
            let log = tokio::fs::read_to_string(&server_log).await?;
            let first_admission = log
                .get(restart_log_offset..)
                .ok_or("server log truncated across restart")?
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .find(|record| record["state"] == "bucket_checkpoint_prepared" && record["bucket"] == BUCKET)
                .ok_or("no checkpoint admission in the restarted process")?;
            assert_eq!(first_admission["resume_position"], true, "restarted scanner discarded the checkpoint");
            assert!(usage.is_complete_bucket_usage_snapshot());
            let certificate = bucket
                .usage_certification
                .ok_or("missing certificate for the measured bucket")?;
            assert!(certificate.certified_at >= restarted_at, "stale pre-restart certificate");
            assert!(status.metrics.partial_cycles_runtime > 0, "new process must cross a cycle deadline");
            assert!(!status.disk_io_budget.is_empty(), "restarted scanner never admitted disk I/O");
            assert_eq!(inventory(&client).await?, expected, "durable S3 inventory changed across restart");
            let count = u64::try_from(expected.len())?;
            let bytes = expected.values().sum::<u64>();
            assert_eq!((bucket.objects_count, bucket.size), (count, bytes));
            assert_eq!((usage.objects_total_count, usage.objects_total_size), (count, bytes));
            let completed = account_bucket(&env, "accountinfo?view=snapshot").await?;
            assert_eq!(completed["initial_scan"], false);
            if let Some(progress) = completed.get("scan_progress") {
                assert_eq!(progress["stage"], "completed", "{completed}");
                assert_eq!(progress["partial"], false, "{completed}");
                assert_eq!(progress["converged"], true, "{completed}");
                assert_eq!(progress["objects"], count, "{completed}");
                assert_eq!(progress["size"], bytes, "{completed}");
            }
            assert_eq!(completed["objects"], count);
            assert_eq!(completed["size"], bytes);
            let snapshot: serde_json::Value = admin(&env, "datausageinfo?view=snapshot").await?;
            assert_eq!(snapshot["snapshot_view"], true);
            assert_eq!(snapshot["buckets_usage"][BUCKET]["objects_count"], count);
            assert_eq!(snapshot["buckets_usage"][BUCKET]["size"], bytes);
            assert!(snapshot["initial_scan_progress"].get(BUCKET).is_none());
            eprintln!(
                "PIDs {first_pid}/{second_pid}, runtime-limited cycles since restart {}, certificate epoch {} cycle {}, S3 and admin {} objects/{} bytes",
                status.metrics.partial_cycles_runtime, certificate.epoch, certificate.cycle, count, bytes
            );
            return Ok(());
        }
        assert!(
            Instant::now() < deadline,
            "no certified bucket after restart: {status:?}, value={:?}",
            usage.buckets_usage.get(BUCKET)
        );
        sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn completes_wide_directory_across_multiple_deadlines_under_live_writes() -> TestResult {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    };

    const LIVE_BUCKET: &str = "wide-directory-live-writes";
    const LIVE_WIDTH: usize = 512;
    const LIVE_SCAN_ENV: &[(&str, &str)] = &[
        (
            "RUST_LOG",
            "warn,rustfs::scanner::io=debug,rustfs::scanner::data_usage=debug,rustfs::scanner::folder=debug",
        ),
        ("RUSTFS_SCANNER_ENABLED", "true"),
        ("RUSTFS_SCANNER_START_DELAY_SECS", "0"),
        ("RUSTFS_SCANNER_CYCLE", "1"),
        ("RUSTFS_SCANNER_CYCLE_MAX_DURATION_SECS", "2"),
        ("RUSTFS_SCANNER_SPEED", "fastest"),
        // Even a full one-second burst plus two seconds of work cannot admit all 512 entries.
        // Leave room to publish the last checkpoint before the cycle deadline.
        ("RUSTFS_SCANNER_DISK_IO_BUDGET_IOPS", "160"),
        ("RUSTFS_SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC", "off"),
    ];

    let mut env = RustFSTestEnvironment::new().await?;
    let temporary_log = tempfile::NamedTempFile::new()?;
    let server_log = env
        .capture_log_path
        .get_or_insert_with(|| temporary_log.path().display().to_string())
        .clone();

    // Seed nested wide directory fake/{i:04}/chunk while the scanner is disabled so
    // the first sweep starts cold under the tight runtime/IOPS budget.
    env.start_rustfs_server_without_cleanup_with_env(&[("RUSTFS_SCANNER_ENABLED", "false")])
        .await?;
    let client = env.create_s3_client();
    client.create_bucket().bucket(LIVE_BUCKET).send().await?;
    stream::iter(0..LIVE_WIDTH)
        .map(Ok)
        .try_for_each_concurrent(16, |i| {
            let client = &client;
            async move {
                client
                    .put_object()
                    .bucket(LIVE_BUCKET)
                    .key(format!("fake/{i:04}/chunk"))
                    .body(ByteStream::from(vec![42; 1 + i % 67]))
                    .send()
                    .await
                    .map(|_| ())
            }
        })
        .await?;

    env.restart_server_preserving_data(vec![], LIVE_SCAN_ENV).await?;

    // Continuously overwrite an object under an existing child prefix fake/0511/live-chunk
    // so every scanner cycle sees a real S3 mutation (invalidating the usage watch) while
    // leaving `fake/`'s own directory stamp stable, exercising odd/even cycle resume.
    let stop_writes = Arc::new(AtomicBool::new(false));
    let writes_done = Arc::new(AtomicU64::new(0));
    let writer_stop = Arc::clone(&stop_writes);
    let writer_count = Arc::clone(&writes_done);
    let writer_client = client.clone();
    let writer = tokio::spawn(async move {
        let mut seq = 0u64;
        while !writer_stop.load(Ordering::Relaxed) {
            writer_client
                .put_object()
                .bucket(LIVE_BUCKET)
                .key("fake/0511/live-chunk")
                .body(ByteStream::from(vec![7; 32 + usize::try_from(seq % 64).unwrap_or(0)]))
                .send()
                .await?;
            seq += 1;
            writer_count.store(seq, Ordering::Relaxed);
            sleep(Duration::from_millis(1000)).await;
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    });

    // Wait for the multi-cycle sweep to cross >= 3 runtime deadlines and reach a
    // completed observational snapshot (`observed_buckets`) despite continuous live writes,
    // verifying the User-Facing API Triad (`datausageinfo?view=snapshot`,
    // `accountinfo?view=snapshot`, and `info`) never regresses to `initial_scan = true`
    // or `"data usage snapshot unavailable"` across subsequent cycle resets (#10810).
    let observed_deadline = Instant::now() + Duration::from_secs(180);
    let (observed_partials, first_observed_count) = loop {
        let status: Status = admin(&env, "scanner/status").await?;
        let snapshot: serde_json::Value = admin(&env, "datausageinfo?view=snapshot").await?;
        if let Some(observed_row) = snapshot["observed_buckets"].get(LIVE_BUCKET)
            && let Some(count) = observed_row["objects"].as_u64()
            && count >= u64::try_from(LIVE_WIDTH).unwrap_or(0)
        {
            assert!(
                snapshot["buckets_usage"].get(LIVE_BUCKET).is_none(),
                "a sweep bridged by live writes must stay observed, never falsely certified: {snapshot}"
            );
            assert!(
                snapshot["initial_scan_progress"].get(LIVE_BUCKET).is_none(),
                "completed full-source observation must clear initial_scan_progress: {snapshot}"
            );
            let account: serde_json::Value = admin(&env, "accountinfo?view=snapshot").await?;
            let row = account["buckets"]
                .as_array()
                .and_then(|buckets| buckets.iter().find(|bucket| bucket["name"] == LIVE_BUCKET))
                .ok_or("accountinfo omitted live bucket")?;
            assert_eq!(row["initial_scan"], false, "accountinfo stayed on initial_scan after sweep: {row}");
            assert_eq!(row["observed_usage"]["objects"], count, "accountinfo missing observed_usage: {row}");
            assert!(
                row["observed_usage"]["completed_at"].as_u64().is_some_and(|ts| ts > 0),
                "accountinfo missing observed_usage.completed_at: {row}"
            );
            assert_eq!(row["scan_progress"]["stage"], "completed", "{row}");
            assert_eq!(row["scan_progress"]["partial"], false, "{row}");
            assert_eq!(row["scan_progress"]["converged"], true, "{row}");
            assert!(row.get("objects").is_none() && row.get("size").is_none(), "{row}");

            let server_info: serde_json::Value = admin(&env, "info").await?;
            let info_body = server_info.get("info").unwrap_or(&server_info);
            assert!(
                info_body["objects"].get("error").is_none_or(serde_json::Value::is_null),
                "admin/v3/info objects still unavailable after full-source sweep: {server_info}"
            );
            assert!(
                info_body["usage"].get("error").is_none_or(serde_json::Value::is_null),
                "admin/v3/info usage still unavailable after full-source sweep: {server_info}"
            );
            assert!(
                info_body["objects"]["count"].as_u64().is_some_and(|total| total >= count),
                "admin/v3/info object total did not reflect verified sweep: {server_info}"
            );
            assert!(
                info_body["usage"]["size"].as_u64().is_some_and(|bytes| bytes > 0),
                "admin/v3/info usage size did not reflect verified sweep: {server_info}"
            );
            assert_eq!(status.metrics.cycle_max_duration_seconds, 2.0, "effective cycle budget");
            assert!(!status.disk_io_budget.is_empty(), "scanner never admitted disk I/O");
            assert!(status.disk_io_budget.iter().all(|disk| disk.iops == Some(160)), "effective disk budget");
            break (status.metrics.partial_cycles_runtime, count);
        }
        assert!(
            Instant::now() < observed_deadline,
            "wide directory under live writes never completed an observed sweep: status={status:?}, snapshot={snapshot}"
        );
        sleep(Duration::from_millis(500)).await;
    };

    // Keep continuous writes active across at least one subsequent runtime-bounded partial
    // cycle reset to prove `accountinfo?view=snapshot` and `admin/v3/info` never revert to
    // `initial_scan: true` ("Initial statistics · Partial") or `"data usage snapshot unavailable"`.
    let reset_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status: Status = admin(&env, "scanner/status").await?;
        let account: serde_json::Value = admin(&env, "accountinfo?view=snapshot").await?;
        let row = account["buckets"]
            .as_array()
            .and_then(|buckets| buckets.iter().find(|bucket| bucket["name"] == LIVE_BUCKET))
            .ok_or("accountinfo omitted live bucket during reset check")?;
        if row["initial_scan"] != false {
            let snapshot_now: serde_json::Value = admin(&env, "datausageinfo?view=snapshot").await?;
            let server_info_now: serde_json::Value = admin(&env, "info").await?;
            let log_tail = tokio::fs::read_to_string(&server_log)
                .await
                .unwrap_or_default()
                .lines()
                .rev()
                .take(80)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect::<Vec<_>>()
                .join("\n");
            panic!(
                "bucket regressed back to initial_scan during subsequent partial scan reset: row={row}\nsnapshot={snapshot_now}\ninfo={server_info_now}\nstatus={status:?}\nlog_tail=\n{log_tail}"
            );
        }
        assert!(
            row["observed_usage"]["objects"]
                .as_u64()
                .is_some_and(|count| count >= first_observed_count),
            "observed_usage dropped to partial checkpoint counts during subsequent scan reset: {row}"
        );
        let server_info: serde_json::Value = admin(&env, "info").await?;
        let info_body = server_info.get("info").unwrap_or(&server_info);
        assert!(
            info_body["objects"].get("error").is_none_or(serde_json::Value::is_null),
            "admin/v3/info regressed to unavailable during subsequent scan reset: {server_info}"
        );
        assert!(
            info_body["objects"]["count"]
                .as_u64()
                .is_some_and(|total| total >= first_observed_count),
            "admin/v3/info object count regressed during subsequent scan reset: {server_info}"
        );
        if status.metrics.partial_cycles_runtime > observed_partials {
            break;
        }
        assert!(
            Instant::now() < reset_deadline,
            "scanner did not cross a subsequent runtime deadline under continuous writes: {status:?}"
        );
        sleep(Duration::from_millis(400)).await;
    }

    stop_writes.store(true, Ordering::Relaxed);
    writer.await??;
    assert!(
        observed_partials >= 3,
        "sweep must cross >= 3 runtime deadlines to cover odd/even watch cycles, got {observed_partials}"
    );
    assert!(
        writes_done.load(Ordering::Relaxed) >= 3,
        "live writer must mutate the bucket across multiple cycles"
    );

    // Inspect JSON logs to confirm mixed_coverage stayed sticky across consecutive
    // resumed cycles without silently dropping resume_position back to false.
    let log = tokio::fs::read_to_string(&server_log).await?;
    let prepared: Vec<serde_json::Value> = log
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|record| record["state"] == "bucket_checkpoint_prepared" && record["bucket"] == LIVE_BUCKET)
        .collect();
    let consecutive_mixed_resumes = prepared
        .windows(2)
        .filter(|pair| {
            pair[0]["resume_position"] == true
                && pair[0]["mixed_coverage"] == true
                && pair[1]["resume_position"] == true
                && pair[1]["mixed_coverage"] == true
        })
        .count();
    assert!(
        consecutive_mixed_resumes >= 1,
        "expected consecutive mixed resumed cycles (odd+even), prepared={prepared:?}"
    );

    // After live writes stop, the scanner must certify the exact S3 inventory.
    let expected = {
        let mut pages = client
            .list_objects_v2()
            .bucket(LIVE_BUCKET)
            .max_keys(100)
            .into_paginator()
            .send();
        let mut sizes = BTreeMap::new();
        while let Some(page) = pages.next().await {
            for object in page?.contents() {
                let key = object.key().ok_or("S3 inventory omitted key")?;
                let size = u64::try_from(object.size().ok_or("S3 inventory omitted size")?)?;
                sizes.insert(key.to_owned(), size);
            }
        }
        sizes
    };
    let expected_count = u64::try_from(expected.len())?;
    let expected_bytes: u64 = expected.values().sum();
    let certify_deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let usage: DataUsageInfo = admin(&env, "datausageinfo").await?;
        if let Some(bucket) = usage.buckets_usage.get(LIVE_BUCKET)
            && bucket.usage_value_state == Some(BucketUsageValueState::Certified)
            && bucket.objects_count == expected_count
            && bucket.size == expected_bytes
        {
            return Ok(());
        }
        assert!(
            Instant::now() < certify_deadline,
            "bucket failed to certify after live writes stopped: expected=({expected_count}, {expected_bytes}), got={:?}",
            usage.buckets_usage.get(LIVE_BUCKET)
        );
        sleep(Duration::from_millis(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn certifies_wide_directory_with_orphan_payload_and_unlimited_cycle_without_foreground_io_degradation() -> TestResult {
    const HDD_BUCKET: &str = "wide-hdd-orphan-10746";
    const HDD_WIDTH: usize = 320;
    const HDD_SCAN_ENV: &[(&str, &str)] = &[
        (
            "RUST_LOG",
            "warn,rustfs::scanner::io=debug,rustfs::scanner::data_usage=debug,rustfs::scanner::folder=debug",
        ),
        ("RUSTFS_SCANNER_ENABLED", "true"),
        ("RUSTFS_SCANNER_START_DELAY_SECS", "0"),
        ("RUSTFS_SCANNER_CYCLE", "1"),
        ("RUSTFS_SCANNER_CYCLE_MAX_DURATION_SECS", "0"),
        ("RUSTFS_SCANNER_CACHE_SAVE_TIMEOUT_SECS", "600"),
        ("RUSTFS_SCANNER_SPEED", "fastest"),
    ];

    let mut env = RustFSTestEnvironment::new().await?;
    let temporary_log = tempfile::NamedTempFile::new()?;
    let server_log = env
        .capture_log_path
        .get_or_insert_with(|| temporary_log.path().display().to_string())
        .clone();
    let bucket_metadata = Path::new(&env.temp_dir)
        .join(RUSTFS_META_BUCKET)
        .join(BUCKET_META_PREFIX)
        .join(HDD_BUCKET);

    env.start_rustfs_server_without_cleanup_with_env(&[("RUSTFS_SCANNER_ENABLED", "false")])
        .await?;
    let client = env.create_s3_client();
    client.create_bucket().bucket(HDD_BUCKET).send().await?;
    stream::iter(0..HDD_WIDTH)
        .map(Ok)
        .try_for_each_concurrent(16, |i| {
            let client = &client;
            async move {
                client
                    .put_object()
                    .bucket(HDD_BUCKET)
                    .key(format!("wide-prefix-{i:04}/entry-{i:064x}"))
                    .body(ByteStream::from(vec![37; 64 + (i % 97)]))
                    .send()
                    .await
                    .map(|_| ())
            }
        })
        .await?;

    // Inject an unhealable orphan UUID payload directory (`part.1` without parent `xl.meta`) on the single disk.
    let orphan_dir = Path::new(&env.temp_dir)
        .join(HDD_BUCKET)
        .join("orphan-without-xl-meta")
        .join("00000000-0000-4000-8000-000010746999");
    tokio::fs::create_dir_all(&orphan_dir).await?;
    tokio::fs::write(orphan_dir.join("part.1"), b"orphan-erasure-payload").await?;

    env.restart_server_preserving_data(vec![], HDD_SCAN_ENV).await?;

    // Measure foreground S3 PUT + GET latencies concurrently while the unlimited fastest scan certifies the bucket.
    let mut fg_latencies = Vec::new();
    for probe in 0..12usize {
        let key = format!("foreground-probe/item-{probe:02}");
        let body = vec![91u8; 512];
        let started = Instant::now();
        client
            .put_object()
            .bucket(HDD_BUCKET)
            .key(&key)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        let fetched = client
            .get_object()
            .bucket(HDD_BUCKET)
            .key(&key)
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        fg_latencies.push(started.elapsed());
        assert_eq!(fetched.as_ref(), body.as_slice());
    }
    fg_latencies.sort();
    let p95 = fg_latencies[(fg_latencies.len() * 95 / 100).min(fg_latencies.len() - 1)];
    assert!(
        p95 < Duration::from_secs(3),
        "foreground S3 PUT+GET p95 latency degraded under fastest background scan: {p95:?}"
    );

    let mut expected = BTreeMap::new();
    let mut pages = client
        .list_objects_v2()
        .bucket(HDD_BUCKET)
        .max_keys(100)
        .into_paginator()
        .send();
    while let Some(page) = pages.next().await {
        for object in page?.contents() {
            let key = object.key().ok_or("S3 inventory omitted key")?;
            let size = u64::try_from(object.size().ok_or("S3 inventory omitted size")?)?;
            expected.insert(key.to_owned(), size);
        }
    }
    let expected_count = u64::try_from(expected.len())?;
    let expected_bytes: u64 = expected.values().sum();
    assert_eq!(expected.len(), HDD_WIDTH + 12);

    let certify_deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let usage: DataUsageInfo = admin(&env, "datausageinfo").await?;
        if let Some(bucket) = usage.buckets_usage.get(HDD_BUCKET)
            && bucket.usage_value_state == Some(BucketUsageValueState::Certified)
            && bucket.objects_count == expected_count
            && bucket.size == expected_bytes
        {
            assert!(
                bucket_metadata.join(".usage-cache.bin").join("xl.meta").is_file()
                    && bucket_metadata.join(".usage-cache.bin.bkp").join("xl.meta").is_file(),
                "both primary and backup usage caches must commit cleanly"
            );
            let log = tokio::fs::read_to_string(&server_log).await?;
            assert!(
                !log.contains("scanner cache backup save timed out"),
                "server log reported `.bkp` save timeout: {log}"
            );
            assert!(
                log.contains("orphan_erasure_data_unhealable"),
                "unhealable orphan payload directory must emit structured diagnostic warning"
            );
            return Ok(());
        }
        assert!(
            Instant::now() < certify_deadline,
            "Issue #10746 scenario failed to certify bucket: expected=({expected_count}, {expected_bytes}), got={:?}",
            usage.buckets_usage.get(HDD_BUCKET)
        );
        sleep(Duration::from_millis(500)).await;
    }
}
