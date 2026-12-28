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
    let url = format!("{}/rustfs/admin/v3/{resource}", env.management_url()?);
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
    // completed observational snapshot (`observed_buckets`) despite continuous live writes.
    let observed_deadline = Instant::now() + Duration::from_secs(180);
    let observed_partials = loop {
        let status: Status = admin(&env, "scanner/status").await?;
        let snapshot: serde_json::Value = admin(&env, "datausageinfo?view=snapshot").await?;
        if let Some(observed_row) = snapshot["observed_buckets"].get(LIVE_BUCKET)
            && observed_row["objects"]
                .as_u64()
                .is_some_and(|count| count >= u64::try_from(LIVE_WIDTH).unwrap_or(0))
        {
            assert!(
                snapshot["buckets_usage"].get(LIVE_BUCKET).is_none(),
                "a sweep bridged by live writes must stay observed, never falsely certified: {snapshot}"
            );
            assert_eq!(status.metrics.cycle_max_duration_seconds, 2.0, "effective cycle budget");
            assert!(!status.disk_io_budget.is_empty(), "scanner never admitted disk I/O");
            assert!(status.disk_io_budget.iter().all(|disk| disk.iops == Some(160)), "effective disk budget");
            break status.metrics.partial_cycles_runtime;
        }
        assert!(
            Instant::now() < observed_deadline,
            "wide directory under live writes never completed an observed sweep: status={status:?}, snapshot={snapshot}"
        );
        sleep(Duration::from_millis(500)).await;
    };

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

#[tokio::test(flavor = "multi_thread")]
async fn retains_hot_bucket_observed_usage_across_new_key_sweeps_and_certifies_when_quiet() -> TestResult {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    };

    const HOT_BUCKET: &str = "hot-new-keys-usage";
    const COLD_BUCKET: &str = "cold-control-usage";
    const SEED_COUNT: usize = 2048;
    const OBJECT_SIZE: usize = 512;
    const HOT_SCAN_ENV: &[(&str, &str)] = &[
        ("RUST_LOG", "warn,rustfs::scanner::io=debug,rustfs::scanner::data_usage=debug"),
        ("RUSTFS_SCANNER_ENABLED", "true"),
        ("RUSTFS_SCANNER_START_DELAY_SECS", "1"),
        ("RUSTFS_SCANNER_CYCLE", "1"),
        ("RUSTFS_SCANNER_CYCLE_MAX_DURATION_SECS", "21600"),
        ("RUSTFS_SCANNER_SPEED", "fastest"),
        ("RUSTFS_SCANNER_DISK_IO_BUDGET_IOPS", "320"),
        ("RUSTFS_SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC", "off"),
    ];

    fn observed_millis(clock: &serde_json::Value) -> Option<u64> {
        let secs = clock.get("secs_since_epoch")?.as_u64()?;
        let nanos = clock.get("nanos_since_epoch")?.as_u64()?;
        if nanos >= 1_000_000_000 {
            return None;
        }
        secs.checked_mul(1000)?.checked_add(nanos / 1_000_000)
    }

    async fn bucket_inventory(client: &Client, bucket: &str) -> TestResult<BTreeMap<String, u64>> {
        let mut pages = client.list_objects_v2().bucket(bucket).max_keys(100).into_paginator().send();
        let mut sizes = BTreeMap::new();
        while let Some(page) = pages.next().await {
            for object in page?.contents() {
                let key = object.key().ok_or("S3 inventory omitted key")?;
                let size = u64::try_from(object.size().ok_or("S3 inventory omitted size")?)?;
                assert!(sizes.insert(key.to_owned(), size).is_none(), "duplicate inventory key {key}");
            }
        }
        Ok(sizes)
    }

    let mut env = RustFSTestEnvironment::new().await?;
    env.start_rustfs_server_without_cleanup_with_env(&[("RUSTFS_SCANNER_ENABLED", "false")])
        .await?;
    let client = env.create_s3_client();
    client.create_bucket().bucket(HOT_BUCKET).send().await?;
    client.create_bucket().bucket(COLD_BUCKET).send().await?;
    client
        .put_object()
        .bucket(COLD_BUCKET)
        .key("control-0")
        .body(ByteStream::from(vec![3u8; OBJECT_SIZE]))
        .send()
        .await?;
    stream::iter(0..SEED_COUNT)
        .map(Ok)
        .try_for_each_concurrent(16, |i| {
            let client = &client;
            async move {
                client
                    .put_object()
                    .bucket(HOT_BUCKET)
                    .key(format!("shard-000/seed-{i:06}"))
                    .body(ByteStream::from(vec![5u8; OBJECT_SIZE]))
                    .send()
                    .await
                    .map(|_| ())
            }
        })
        .await?;

    env.restart_server_preserving_data(vec![], HOT_SCAN_ENV).await?;

    let stop_writes = Arc::new(AtomicBool::new(false));
    let appended = Arc::new(AtomicU64::new(0));
    let writer_stop = Arc::clone(&stop_writes);
    let writer_appended = Arc::clone(&appended);
    let writer_client = client.clone();
    let writer = tokio::spawn(async move {
        let mut seq = 0u64;
        while !writer_stop.load(Ordering::Relaxed) {
            writer_client
                .put_object()
                .bucket(HOT_BUCKET)
                .key(format!("shard-000/live-{seq:06}"))
                .body(ByteStream::from(vec![9u8; OBJECT_SIZE]))
                .send()
                .await?;
            seq += 1;
            writer_appended.store(seq, Ordering::Relaxed);
            sleep(Duration::from_millis(350)).await;
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    });

    // Fit both live and quiet windows comfortably inside nextest's 180s
    // `scanner_wide_directory_test::` slow-timeout budget (90s + 60s = 150s).
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut first_obs: Option<(u64, u64, u64, u64, u64)> = None;
    let mut last_obs: Option<(u64, u64, u64, u64, u64)> = None;
    let mut distinct_cycles = 0u32;
    let mut saw_smaller_progress = false;

    while Instant::now() < deadline {
        let before: serde_json::Value = admin(&env, "datausageinfo?view=snapshot").await?;
        let account: serde_json::Value = admin(&env, "accountinfo?view=snapshot").await?;
        let after: serde_json::Value = admin(&env, "datausageinfo?view=snapshot").await?;

        // Bracket AccountInfo with two DataUsageInfo reads and discard torn samples across a publication.
        if before["scanner_epoch"] != after["scanner_epoch"]
            || before["scanner_cycle"] != after["scanner_cycle"]
            || before["observed_buckets"].get(HOT_BUCKET) != after["observed_buckets"].get(HOT_BUCKET)
            || before["buckets_usage"].get(HOT_BUCKET) != after["buckets_usage"].get(HOT_BUCKET)
        {
            continue;
        }

        let Some(epoch) = before["scanner_epoch"].as_u64() else {
            sleep(Duration::from_millis(250)).await;
            continue;
        };
        let Some(cycle) = before["scanner_cycle"].as_u64() else {
            sleep(Duration::from_millis(250)).await;
            continue;
        };
        let Some(obs_row) = before["observed_buckets"].get(HOT_BUCKET) else {
            sleep(Duration::from_millis(250)).await;
            continue;
        };
        let Some(cold_usage) = before["buckets_usage"].get(COLD_BUCKET) else {
            sleep(Duration::from_millis(250)).await;
            continue;
        };
        if cold_usage["objects_count"].as_u64() != Some(1)
            || cold_usage["size"].as_u64() != Some(OBJECT_SIZE as u64)
            || !matches!(cold_usage["usage_value_state"].as_str(), Some("certified" | "carried"))
        {
            sleep(Duration::from_millis(250)).await;
            continue;
        }

        assert!(
            before["buckets_usage"].get(HOT_BUCKET).is_none(),
            "continuously written hot bucket must stay unmeasured: {before}"
        );
        assert_eq!(before["usage_snapshot_converged"], false);
        assert_eq!(
            (before["objects_total_count"].as_u64(), before["objects_total_size"].as_u64()),
            (Some(1), Some(OBJECT_SIZE as u64)),
            "observed hot bucket must not leak into certified totals"
        );

        let obs_objects = obs_row["objects"].as_u64().ok_or("missing observed objects")?;
        let obs_size = obs_row["size"].as_u64().ok_or("missing observed size")?;
        let obs_ms = observed_millis(&obs_row["completed_at"]).ok_or("invalid observed completed_at")?;
        let current_appended = appended.load(Ordering::Relaxed);
        assert!(
            obs_objects >= SEED_COUNT as u64 && obs_objects <= SEED_COUNT as u64 + current_appended,
            "observed objects {obs_objects} outside [{SEED_COUNT}, {}]",
            SEED_COUNT as u64 + current_appended
        );
        assert_eq!(obs_size, obs_objects * OBJECT_SIZE as u64);

        let hot_account = account["buckets"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["name"] == HOT_BUCKET))
            .ok_or("accountinfo omitted hot bucket")?;
        for absent in ["objects", "size", "usage_value_state", "usage_updated_at"] {
            assert!(
                hot_account.get(absent).is_none(),
                "unmeasured hot bucket promoted {absent} on accountinfo: {hot_account}"
            );
        }
        assert_eq!(
            hot_account["observed_usage"],
            serde_json::json!({
                "objects": obs_objects,
                "size": obs_size,
                "completed_at": obs_ms,
            }),
            "accountinfo observed_usage must match verified datausageinfo observation"
        );

        if let Some(progress) = hot_account.get("scan_progress")
            && progress["partial"] == true
            && progress["objects"].as_u64().is_some_and(|n| n < obs_objects)
            && progress["updated_at"].as_u64().is_some_and(|ts| ts >= obs_ms)
        {
            saw_smaller_progress = true;
        }

        if let Some((prev_epoch, prev_cycle, prev_objects, prev_ms, prev_appended)) = last_obs {
            assert_eq!(epoch, prev_epoch, "expected stable epoch during live sweeps");
            assert!(cycle >= prev_cycle, "cycle regressed");
            assert!(obs_objects >= prev_objects, "append-only observed count regressed");
            assert!(obs_ms >= prev_ms, "observed completion time regressed");
            if cycle > prev_cycle && obs_ms > prev_ms && current_appended > prev_appended {
                distinct_cycles += 1;
                last_obs = Some((epoch, cycle, obs_objects, obs_ms, current_appended));
            }
        } else if current_appended > 0 {
            distinct_cycles = 1;
            first_obs = Some((epoch, cycle, obs_objects, obs_ms, current_appended));
            last_obs = first_obs;
        }

        if distinct_cycles >= 2 && saw_smaller_progress {
            break;
        }
        sleep(Duration::from_millis(250)).await;
    }

    stop_writes.store(true, Ordering::Relaxed);
    writer.await??;
    assert!(
        distinct_cycles >= 2,
        "expected >= 2 distinct completed observations under live new-key writes, got {distinct_cycles} (first={first_obs:?}, last={last_obs:?})"
    );
    assert!(
        saw_smaller_progress,
        "expected to capture a smaller mid-cycle partial progress while observed_usage stayed intact"
    );

    // Verify paginated S3 inventory and exact post-write certification on both Admin views.
    let hot_inv = bucket_inventory(&client, HOT_BUCKET).await?;
    let cold_inv = bucket_inventory(&client, COLD_BUCKET).await?;
    let expected_hot_count = u64::try_from(hot_inv.len())?;
    let expected_hot_bytes: u64 = hot_inv.values().sum();
    assert_eq!(expected_hot_count, SEED_COUNT as u64 + appended.load(Ordering::Relaxed));
    assert_eq!(expected_hot_bytes, expected_hot_count * OBJECT_SIZE as u64);
    assert_eq!(cold_inv.len(), 1);

    let quiet_deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let snapshot: serde_json::Value = admin(&env, "datausageinfo?view=snapshot").await?;
        if let Some(hot_usage) = snapshot["buckets_usage"].get(HOT_BUCKET)
            && matches!(hot_usage["usage_value_state"].as_str(), Some("certified" | "carried"))
            && hot_usage["objects_count"].as_u64() == Some(expected_hot_count)
            && hot_usage["size"].as_u64() == Some(expected_hot_bytes)
        {
            let account: serde_json::Value = admin(&env, "accountinfo?view=snapshot").await?;
            let hot_row = account["buckets"]
                .as_array()
                .and_then(|rows| rows.iter().find(|row| row["name"] == HOT_BUCKET))
                .ok_or("missing quiet hot bucket row")?;
            assert_eq!(hot_row["objects"].as_u64(), Some(expected_hot_count));
            assert_eq!(hot_row["size"].as_u64(), Some(expected_hot_bytes));
            assert_eq!(hot_row["initial_scan"], false);
            assert!(matches!(hot_row["usage_value_state"].as_str(), Some("certified" | "carried")));
            return Ok(());
        }
        assert!(
            Instant::now() < quiet_deadline,
            "hot bucket failed to certify exact S3 inventory after writes stopped: expected=({expected_hot_count}, {expected_hot_bytes}), snapshot={snapshot}"
        );
        sleep(Duration::from_millis(500)).await;
    }
}
