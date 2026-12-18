// Copyright 2026 RustFS Team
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

//! Deterministic Simulation Testing (DST) verification suite for `rustfs-scanner`.
//!
//! Verifies:
//! 1. `DynamicSleeper` virtual-time sleep pacing, per-node isolation, and disk I/O
//!    budget backpressure execute instantaneously in simulated time.
//! 2. Virtual `DiskAPI` (`Disk::Sim(Box<DstSimDisk>)`) directory enumeration cleanly
//!    bypasses host OS `std::fs::read_dir` and `std::fs::metadata`.
//! 3. Deterministic reproducibility across matching seeds and node-scoped RNG streams.

#![cfg(feature = "dst")]

mod storage_api;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rustfs_config::ScannerSpeed;
use rustfs_dst_runtime::clock::SimClock;
use rustfs_dst_runtime::rng::SimRng;
use rustfs_filemeta::FileInfo;
use rustfs_heal_contracts::heal_channel::HealScanMode;
use rustfs_scanner::data_usage_define::{DataUsageCache, DataUsageCacheInfo};
use rustfs_scanner::scanner::randomized_cycle_delay_with_runtime;
use rustfs_scanner::scanner_budget::ScannerCycleBudget;
use rustfs_scanner::scanner_folder::scan_data_folder;
use rustfs_scanner::sleeper::{DynamicSleeper, SCANNER_IDLE_MODE, ScannerDiskIoBudgetLimits, ScannerDiskMedia};
use rustfs_scanner::sys::{DstScannerClock, ScannerClock as _, ScannerRuntime};
use storage_api::dst::{Disk, DiskAPI as _, DstSimDisk};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

const BASE_EPOCH_MS: i64 = 1_700_000_000_000;

async fn settle_tasks() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

async fn advance_virtual(clock: &SimClock, total: Duration, step: Duration) {
    let total_ns = u64::try_from(total.as_nanos()).expect("duration fits u64");
    let step_ns = u64::try_from(step.as_nanos()).expect("step fits u64").max(1);
    let mut advanced = 0_u64;
    while advanced < total_ns {
        let chunk = step_ns.min(total_ns - advanced);
        clock.advance(Duration::from_nanos(chunk));
        advanced += chunk;
        settle_tasks().await;
    }
}

fn node_runtime(clock: &SimClock, node_id: &str, seed: u64) -> ScannerRuntime {
    ScannerRuntime::dst(DstScannerClock::new(clock.clone(), SimRng::from_seed(seed)).for_node(node_id))
}

#[tokio::test]
async fn dynamic_sleeper_virtual_pacing_budget_backpressure_and_node_isolation() {
    let wall_start = std::time::Instant::now();
    let global_idle_before = SCANNER_IDLE_MODE.load(Ordering::Relaxed);

    let sim_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    let rt_a = node_runtime(&sim_clock, "node-a", 101);
    let rt_b = node_runtime(&sim_clock, "node-b", 202);

    // Node A runs with Slowest preset and idle_mode=true; Node B has idle_mode=false.
    // Neither node may mutate process-global SCANNER_IDLE_MODE or interfere with the other.
    let sleeper_a = DynamicSleeper::with_runtime_and_idle(ScannerSpeed::Slowest, rt_a.clone(), true);
    let sleeper_b = DynamicSleeper::with_runtime_and_idle(ScannerSpeed::Slowest, rt_b.clone(), false);
    assert!(sleeper_a.idle_mode());
    assert!(!sleeper_b.idle_mode());
    assert_eq!(
        SCANNER_IDLE_MODE.load(Ordering::Relaxed),
        global_idle_before,
        "DST sleepers must never mutate process-global SCANNER_IDLE_MODE"
    );

    // Node B has idle_mode=false -> sleep_folder completes immediately at t=0.
    let b_t0 = rt_b.now_instant();
    sleeper_b.sleep_folder().await;
    assert_eq!(rt_b.elapsed(b_t0), Duration::ZERO);

    // Node A uses SleepTimer proportional backoff: 200ms simulated work * 100.0 factor -> capped at 15s max_sleep.
    let timer_rt = rt_a.clone();
    let timer_sleeper = sleeper_a.clone();
    let timer_handle = tokio::spawn(async move {
        let timer = timer_sleeper.timer();
        timer_rt.sleep(Duration::from_millis(200)).await;
        let before_sleep = timer_rt.now_instant();
        timer.sleep().await;
        timer_rt.elapsed(before_sleep)
    });

    settle_tasks().await;
    advance_virtual(&sim_clock, Duration::from_millis(200), Duration::from_millis(50)).await;
    assert!(!timer_handle.is_finished(), "timer sleep must block for 15s virtual max_sleep");
    advance_virtual(&sim_clock, Duration::from_secs(14), Duration::from_secs(2)).await;
    assert!(!timer_handle.is_finished(), "timer sleep must still wait before 15s virtual time");
    advance_virtual(&sim_clock, Duration::from_secs(1), Duration::from_millis(250)).await;
    let timer_wait = timer_handle.await.expect("timer sleep task");
    assert_eq!(timer_wait, Duration::from_secs(15));

    // Disk I/O budget backpressure: bind Node A to a virtual disk path with tight limits
    // (2 IOPS, 1000 bytes/sec) while keeping idle_mode=false so only the token bucket paces.
    let disk_path = Path::new("/dst/node-a/virtual-disk-0");
    let budget_sleeper = DynamicSleeper::with_runtime_and_idle(ScannerSpeed::Fastest, rt_a.clone(), false).for_disk_with_limits(
        disk_path,
        ScannerDiskMedia::Rotational,
        ScannerDiskIoBudgetLimits {
            iops: Some(2),
            bytes_per_sec: Some(1_000),
        },
    );
    assert!(budget_sleeper.budgets_disk_io_bytes());

    let budget_rt = rt_a.clone();
    let budget_runner = budget_sleeper.clone();
    let budget_handle = tokio::spawn(async move {
        let t0 = budget_rt.now_instant();
        // 2 burst ops fit immediately at 2 IOPS.
        budget_runner.sleep_folder().await;
        budget_runner.sleep_folder().await;
        let after_burst = budget_rt.elapsed(t0);

        // 3rd op owes 500ms at 2 IOPS.
        budget_runner.sleep_folder().await;
        let after_third = budget_rt.elapsed(t0);

        // Wait 5s for refill, then charge 1500 bytes at 1000 B/s -> owes 500ms on byte axis.
        budget_rt.sleep(Duration::from_secs(5)).await;
        let t_bytes = budget_rt.now_instant();
        budget_runner.admit_disk_io(1, 1_500).await;
        let byte_wait = budget_rt.elapsed(t_bytes);

        (after_burst, after_third, byte_wait)
    });

    settle_tasks().await;
    advance_virtual(&sim_clock, Duration::from_secs(6), Duration::from_millis(100)).await;
    let (after_burst, after_third, byte_wait) = budget_handle.await.expect("budget task");
    assert_eq!(after_burst, Duration::ZERO);
    assert_eq!(after_third, Duration::from_millis(500));
    assert_eq!(byte_wait, Duration::from_millis(500));

    let status = budget_sleeper.disk_io_budget_status();
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].charged_ops, 4);
    assert_eq!(status[0].charged_bytes, 1_500);
    assert_eq!(status[0].wait_events, 2);

    // ScannerCycleBudget runtime deadline also advances strictly in virtual time.
    let parent_ctx = CancellationToken::new();
    let cycle_budget = ScannerCycleBudget::new_for_dst(&parent_ctx, Some(Duration::from_secs(45)), None, rt_a.clone());
    settle_tasks().await;
    assert!(!cycle_budget.is_exhausted());
    advance_virtual(&sim_clock, Duration::from_secs(44), Duration::from_secs(11)).await;
    assert!(!cycle_budget.is_exhausted());
    advance_virtual(&sim_clock, Duration::from_secs(1), Duration::from_millis(250)).await;
    assert!(
        cycle_budget.is_exhausted(),
        "ScannerCycleBudget must expire at exact 45s virtual deadline"
    );

    assert!(
        wall_start.elapsed() < Duration::from_secs(5),
        "66+ seconds of virtual pacing/budget waits must finish without wall-clock sleeps (took {:?})",
        wall_start.elapsed()
    );
}

#[tokio::test]
async fn virtual_disk_api_directory_scan_bypasses_host_filesystem() {
    let wall_start = std::time::Instant::now();
    let sim_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    let runtime = node_runtime(&sim_clock, "node-11", 0xD15C);

    let sim_disk = DstSimDisk::new("dst-scanner-node0", 0, 0, 0, 0x5CA11);
    let bucket = "virtual-dst-bucket";
    sim_disk.make_volume(bucket).await.expect("create virtual bucket");

    let objects = [
        ("alpha.bin", 1_024_i64),
        ("dir-a/beta.bin", 2_048_i64),
        ("dir-a/nested/gamma.bin", 4_096_i64),
        ("dir-b/delta.bin", 512_i64),
    ];

    for (object, size) in objects {
        let mut fi = FileInfo::new(object, 4, 2);
        fi.volume = bucket.to_owned();
        fi.name = object.to_owned();
        fi.size = size;
        fi.mod_time = Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid ts"));
        sim_disk
            .write_metadata(bucket, bucket, object, fi)
            .await
            .expect("write virtual xl.meta");
    }

    let disk = Arc::new(Disk::Sim(Box::new(sim_disk)));
    let virtual_path = disk.path();
    assert!(
        !virtual_path.exists(),
        "virtual disk path {:?} must NOT exist on the host OS",
        virtual_path
    );

    // Enable byte-budgeting so `native_io::file_len_for_disk` is exercised as well
    // as `ReadDir::open_virtual_disk` (proving neither touches `std::fs`).
    let sleeper = DynamicSleeper::with_runtime_and_idle(ScannerSpeed::Fastest, runtime.clone(), false).for_disk_with_limits(
        &virtual_path,
        ScannerDiskMedia::Flash,
        ScannerDiskIoBudgetLimits {
            iops: Some(1_000),
            bytes_per_sec: Some(10_000_000),
        },
    );
    assert!(sleeper.budgets_disk_io_bytes());

    let ctx = CancellationToken::new();
    let budget = ScannerCycleBudget::new_for_dst(&ctx, Some(Duration::from_secs(300)), None, runtime.clone());
    let cache = DataUsageCache {
        info: DataUsageCacheInfo {
            name: bucket.to_owned(),
            next_cycle: 1,
            skip_healing: true,
            ..Default::default()
        },
        ..Default::default()
    };

    let scanned = scan_data_folder(ctx, budget, vec![disk.clone()], disk.clone(), cache, None, HealScanMode::Normal, sleeper)
        .await
        .expect("virtual DiskAPI scan must succeed without host OS directory");

    let root = scanned.root().expect("root data usage entry");
    let totals = scanned.flatten(&root);
    assert_eq!(totals.objects, 4, "all 4 virtual objects across nested prefixes must be counted");
    assert_eq!(
        totals.size,
        1_024 + 2_048 + 4_096 + 512,
        "exact logical byte total across all virtual objects must match"
    );
    assert!(
        !virtual_path.exists(),
        "scanning a virtual disk must never create or require host filesystem paths"
    );
    assert!(
        wall_start.elapsed() < Duration::from_secs(5),
        "virtual disk scan must complete quickly (took {:?})",
        wall_start.elapsed()
    );
}

#[derive(Debug, PartialEq, Eq)]
struct ScannerSeedTrace {
    cycle_delays_ns: Vec<u128>,
    jitter_backoffs_ns: Vec<u128>,
    uuids: Vec<uuid::Uuid>,
}

fn sample_scanner_seed(seed: u64, node_id: &str) -> ScannerSeedTrace {
    let sim_clock = SimClock::with_epoch_ms(BASE_EPOCH_MS);
    let runtime = node_runtime(&sim_clock, node_id, seed);
    let cycle_delays_ns = (0..12)
        .map(|i| {
            let base = Duration::from_secs(10 + i * 5);
            randomized_cycle_delay_with_runtime(base, &runtime).as_nanos()
        })
        .collect();
    let jitter_backoffs_ns = (0..8)
        .map(|attempt| {
            runtime
                .jitter_backoff(Duration::from_millis(100), attempt, Duration::from_secs(15))
                .as_nanos()
        })
        .collect();
    let uuids = (0..4).map(|_| runtime.gen_uuid_v4()).collect();
    ScannerSeedTrace {
        cycle_delays_ns,
        jitter_backoffs_ns,
        uuids,
    }
}

#[test]
fn deterministic_reproducibility_across_matching_seeds() {
    let trace_a = sample_scanner_seed(0x1234_5678_9ABC_DEF0, "node-5");
    let trace_b = sample_scanner_seed(0x1234_5678_9ABC_DEF0, "node-5");
    let trace_other_seed = sample_scanner_seed(0x1234_5678_9ABC_DEF1, "node-5");
    let trace_other_node = sample_scanner_seed(0x1234_5678_9ABC_DEF0, "node-6");

    assert_eq!(
        trace_a, trace_b,
        "matching seeds must produce bit-identical cycle delays, backoffs, and UUIDs"
    );
    assert_ne!(
        trace_a.cycle_delays_ns, trace_other_seed.cycle_delays_ns,
        "different seeds must produce distinct cycle jitter sequences"
    );
    assert_ne!(
        trace_a.uuids, trace_other_node.uuids,
        "different nodes must derive independent RNG streams"
    );

    // Every sampled cycle delay must stay within the ±10% contract of its base interval.
    for (i, delay_ns) in trace_a.cycle_delays_ns.iter().enumerate() {
        let base_secs = 10_u128 + (i as u128) * 5;
        let min_ns = base_secs * 900_000_000;
        let max_ns = base_secs * 1_100_000_000;
        assert!(
            (*delay_ns >= min_ns) && (*delay_ns <= max_ns),
            "delay {delay_ns}ns outside [{min_ns}, {max_ns}] for base {base_secs}s"
        );
    }
}
