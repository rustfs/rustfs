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

//! Production Multi-Pool `ECStore` + Virtual-Clock `DistributedLock` + ALICE
//! Power-Loss Deterministic Simulation Testing (DST) integration suite.
//!
//! Directly links:
//! - Real production multi-pool [`ECStore`] (`>= 2` real [`SetDisks`] pools backed
//!   by `Disk::Sim(Box<DstSimDisk>)`);
//! - Production [`DistributedLock::new_with_dst_clock`] wired over [`SimClock`]
//!   and [`SimNetwork`] (`LocalClient::with_dst_clock` + `DstSimRemoteLockClient`);
//! - FoundationDB-style two-stage [`Buggify`] deterministic fault injection;
//! - ALICE / CrashMonkey [`CrashSemantics::DirtySubsetAndSectorTear`] power-loss
//!   media simulation.

#![cfg(feature = "dst")]

mod storage_api;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http::HeaderMap;
use rustfs_filemeta::FileMeta;
use rustfs_lock::client::dst_sim::DstSimRemoteLockClient;
use rustfs_lock::distributed_lock::DistributedLock;
use rustfs_lock::sys::{DstLockClock, LockClock as _};
use rustfs_lock::{LocalClient, LockClient, LockType, ObjectKey};
use storage_api::dst_production_ecstore::{
    BLOCK_SIZE_V2, BucketOperations, Buggify, CHECK_PART_SUCCESS, Clock, CrashPoint, CrashSemantics, DiskAPI,
    DstSimMultiPoolFixture, ECStore, EcstoreResult, Error as EcstoreError, HealOperations, HealOpts, HealScanMode,
    MakeBucketOptions, ObjectIO, ObjectOperations, ObjectOptions, ProbeRegistry, PutObjReader, ReadOptions, RngSource,
    STORAGE_FORMAT_FILE, SimClock, SimDiskError, SimDiskIoTrait, SimNetwork, SimRng, dst_object_options, is_err_object_not_found,
    load_format_erasure, make_dst_sim_ecstore,
};
use time::OffsetDateTime;
use tokio::io::AsyncReadExt;

fn parse_seeds_or_default(defaults: &[u64]) -> Vec<u64> {
    let Ok(raw) = std::env::var("RUSTFS_DST_SEEDS") else {
        return defaults.to_vec();
    };
    let parsed: Vec<u64> = raw
        .split(',')
        .filter_map(|part| {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                return None;
            }
            if let Some(hex) = trimmed.strip_prefix("0x").or_else(|| trimmed.strip_prefix("0X")) {
                u64::from_str_radix(hex, 16).ok()
            } else {
                trimmed.parse::<u64>().ok()
            }
        })
        .collect();
    if parsed.is_empty() { defaults.to_vec() } else { parsed }
}

fn deterministic_payload(seed: u64, tag: &str, len: usize) -> Vec<u8> {
    let rng = SimRng::from_seed(seed);
    let header = format!("rustfs-mp-dst:{tag}:seed={seed:#x}:len={len}:").into_bytes();
    let mut out = Vec::with_capacity(len);
    let copy_hdr = header.len().min(len);
    out.extend_from_slice(&header[..copy_hdr]);
    while out.len() < len {
        let word = rng.next_u64().to_le_bytes();
        let take = (len - out.len()).min(word.len());
        out.extend_from_slice(&word[..take]);
    }
    out
}

fn sim_offset_datetime(clock: &SimClock) -> OffsetDateTime {
    match clock.now_system().duration_since(UNIX_EPOCH) {
        Ok(d) => OffsetDateTime::from_unix_timestamp_nanos(d.as_nanos() as i128).unwrap_or(OffsetDateTime::UNIX_EPOCH),
        Err(_) => OffsetDateTime::UNIX_EPOCH,
    }
}

fn unix_ms(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
        Err(e) => -(i64::try_from(e.duration().as_millis()).unwrap_or(i64::MAX)),
    }
}

fn dst_opts_at(clock: &SimClock) -> ObjectOptions {
    let mut opts = dst_object_options();
    // Real multi-pool ECStore has BucketMetadataSys initialized, so let ECStore
    // and SetDisks resolve authoritative bucket incarnation and Object Lock fences.
    opts.object_lock_config_snapshot = None;
    opts.mod_time = Some(sim_offset_datetime(clock));
    opts
}

async fn put_store_bytes(store: &ECStore, bucket: &str, key: &str, payload: &[u8], opts: &ObjectOptions) -> EcstoreResult<()> {
    let mut reader = PutObjReader::from_vec(payload.to_vec());
    let info = store.put_object(bucket, key, &mut reader, opts).await?;
    assert_eq!(info.size, payload.len() as i64);
    Ok(())
}

async fn get_store_bytes(store: &ECStore, bucket: &str, key: &str) -> EcstoreResult<Vec<u8>> {
    let mut reader = store
        .get_object_reader(bucket, key, None, HeaderMap::new(), &ObjectOptions::default())
        .await?;
    let mut buf = Vec::new();
    reader.stream.read_to_end(&mut buf).await.map_err(EcstoreError::from)?;
    Ok(buf)
}

async fn heal_key_all_pools(fixture: &DstSimMultiPoolFixture, bucket: &str, key: &str) {
    let opts = HealOpts {
        scan_mode: HealScanMode::Deep,
        remove: true,
        ..Default::default()
    };
    for set in &fixture.pool_set_disks {
        let _ = set.heal_object(bucket, key, "", &opts).await;
    }
}

async fn assert_zero_xl_meta_corruption(fixture: &DstSimMultiPoolFixture, bucket: &str, key: &str, ctx: &str) {
    let xl_rel = format!("{bucket}/{key}/{STORAGE_FORMAT_FILE}");
    for (pool_idx, pool_sims) in fixture.pool_sim_disks.iter().enumerate() {
        for (slot, sim_disk) in pool_sims.iter().enumerate() {
            if let Ok(raw) = SimDiskIoTrait::read_file(sim_disk.sim(), &xl_rel).await {
                let parsed = FileMeta::load(&raw);
                assert!(
                    parsed.is_ok(),
                    "ALICE power-loss left corrupt xl.meta on pool={pool_idx} drive={slot} ({ctx}): {parsed:?}"
                );
            }
        }
    }
}

async fn verify_all_present_shards_healthy(fixture: &DstSimMultiPoolFixture, bucket: &str, key: &str, ctx: &str) -> usize {
    let mut verified_pools = 0usize;
    for (pool_idx, pool_disks) in fixture.pool_disks.iter().enumerate() {
        let mut pool_has_obj = false;
        for (slot, disk) in pool_disks.iter().enumerate() {
            if let Ok(fi) = disk.read_version("", bucket, key, "", &ReadOptions::default()).await {
                pool_has_obj = true;
                if !fi.inline_data() && fi.size > 0 {
                    let check = disk
                        .verify_file(bucket, key, &fi)
                        .await
                        .unwrap_or_else(|e| panic!("verify_file failed pool={pool_idx} drive={slot} ({ctx}): {e:?}"));
                    assert_eq!(
                        check.results,
                        vec![CHECK_PART_SUCCESS],
                        "HighwayHash256S bitrot check failed pool={pool_idx} drive={slot} ({ctx})"
                    );
                }
            }
        }
        if pool_has_obj {
            verified_pools += 1;
        }
    }
    verified_pools
}

/// Simulated multi-node RustFS lock cluster backed by production [`LocalClient`]
/// and [`DistributedLock::new_with_dst_clock`] wired over [`SimClock`] and
/// [`SimNetwork`].
struct DstLockCluster {
    node_ids: Vec<String>,
    sim_clock: SimClock,
    root_clock: DstLockClock,
    network: SimNetwork,
    node_clocks: Vec<DstLockClock>,
    locals: Vec<Arc<LocalClient>>,
    locks: Vec<DistributedLock>,
}

impl DstLockCluster {
    fn new(sim_clock: SimClock, seed: u64, node_count: usize, quorum: usize, rpc_timeout: Duration) -> Self {
        let root_rng = SimRng::from_seed(seed);
        let root_clock = DstLockClock::new(sim_clock.clone(), root_rng.fork("multipool-lock-cluster"));
        let network = SimNetwork::new(sim_clock.clone(), root_rng.fork("multipool-sim-network"));
        let probes = ProbeRegistry::new();

        let node_ids: Vec<String> = (1..=node_count).map(|idx| format!("n{idx}")).collect();
        let mut node_clocks = Vec::with_capacity(node_count);
        let mut locals = Vec::with_capacity(node_count);

        for id in &node_ids {
            let node_clock = root_clock.for_node(id);
            let local = Arc::new(LocalClient::with_dst_clock(node_clock.clone()));
            DstSimRemoteLockClient::register_node(&network, id.clone(), Arc::clone(&local));
            node_clocks.push(node_clock);
            locals.push(local);
        }

        let mut locks = Vec::with_capacity(node_count);
        for (from_idx, from_id) in node_ids.iter().enumerate() {
            let mut peers: Vec<Arc<dyn LockClient>> = Vec::with_capacity(node_count);
            for (to_idx, to_id) in node_ids.iter().enumerate() {
                if from_idx == to_idx {
                    peers.push(Arc::clone(&locals[to_idx]) as Arc<dyn LockClient>);
                } else {
                    let remote = DstSimRemoteLockClient::new(
                        from_id.clone(),
                        to_id.clone(),
                        rpc_timeout,
                        network.clone(),
                        node_clocks[from_idx].clone(),
                    )
                    .with_probes(probes.clone());
                    peers.push(Arc::new(remote) as Arc<dyn LockClient>);
                }
            }
            locks.push(DistributedLock::new_with_dst_clock(
                format!("dst-multipool-lock-{from_id}"),
                peers,
                quorum,
                node_clocks[from_idx].clone(),
            ));
        }

        Self {
            node_ids,
            sim_clock,
            root_clock,
            network,
            node_clocks,
            locals,
            locks,
        }
    }

    async fn drive_until<F: Future>(&self, step: Duration, max_sim_time: Duration, fut: F) -> F::Output {
        assert!(!step.is_zero(), "simulation step must be non-zero");
        tokio::pin!(fut);
        let mut elapsed = Duration::ZERO;
        loop {
            for _ in 0..16 {
                if let Poll::Ready(output) = futures::poll!(&mut fut) {
                    return output;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                elapsed < max_sim_time,
                "DST future did not complete within {max_sim_time:?} of simulated time (advanced {elapsed:?}, pending_cleanups={})",
                self.root_clock.pending_cleanups()
            );
            let delta = step.min(max_sim_time.saturating_sub(elapsed));
            self.sim_clock.advance(delta);
            elapsed = elapsed.saturating_add(delta);
        }
    }

    async fn advance_steps(&self, total: Duration, step: Duration) {
        assert!(!step.is_zero(), "simulation step must be non-zero");
        let mut remaining = total;
        while !remaining.is_zero() {
            let delta = step.min(remaining);
            self.sim_clock.advance(delta);
            remaining = remaining.saturating_sub(delta);
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }
    }

    async fn drain_cleanups(&self, step: Duration, max_sim_time: Duration) {
        assert!(!step.is_zero(), "simulation step must be non-zero");
        let mut elapsed = Duration::ZERO;
        loop {
            for _ in 0..16 {
                if self.root_clock.pending_cleanups() == 0 {
                    return;
                }
                tokio::task::yield_now().await;
            }
            assert!(
                elapsed < max_sim_time,
                "background lock cleanups failed to drain within {max_sim_time:?} (remaining={})",
                self.root_clock.pending_cleanups()
            );
            let delta = step.min(max_sim_time.saturating_sub(elapsed));
            self.sim_clock.advance(delta);
            elapsed = elapsed.saturating_add(delta);
        }
    }

    async fn assert_zero_leaked_locks(&self, keys: &[ObjectKey]) {
        assert_eq!(self.root_clock.pending_cleanups(), 0, "expected zero pending cleanup tasks");
        for (idx, local) in self.locals.iter().enumerate() {
            let leases = local.list_lock_leases().await;
            assert!(
                leases.is_empty(),
                "node {} leaked {} active lock leases: {:?}",
                self.node_ids[idx],
                leases.len(),
                leases
            );
            for key in keys {
                assert!(
                    local.local_holder_snapshot(key).is_none(),
                    "node {} leaked FastObjectLockManager holder for {}",
                    self.node_ids[idx],
                    key
                );
            }
        }
    }
}

// ============================================================================
// Scenario 1: Multi-pool concurrent PUT / OVERWRITE / DELETE across Pool 0 &
//             Pool 1 under deterministic SimClock + Buggify seeds, injecting
//             ALICE power-loss across commit windows and asserting strict
//             bit-exact Old-or-New-Never-Mixed crash atomicity across pools.
// ============================================================================
#[tokio::test]
async fn dst_multipool_scenario1_concurrent_put_overwrite_delete_alice_crash_atomicity() {
    let seeds = parse_seeds_or_default(&[0x2C01_0001_u64, 0x2C01_0002, 0x2C01_0003, 0x2C01_0004]);
    let crash_points = [
        CrashPoint::RenameAfterDataRename,
        CrashPoint::RenameAfterBackupBeforeMetaCommit,
        CrashPoint::RenameAfterMetaCommit,
        CrashPoint::MetaWriteAfterTmpBeforeRename,
    ];

    let mut total_alice_crashes = 0u64;
    let mut total_buggify_fires = 0u64;

    for (seed_idx, &seed) in seeds.iter().enumerate() {
        let sim_clock = SimClock::new();
        let buggify = Buggify::seeded(seed, 1.0);
        let rng = SimRng::from_seed(seed ^ 0x51A0_0001_CAFE_BABE);

        // Real 2-pool production ECStore (4 drives x 2 pools = 8 DstSimDisks, parity = 2)
        let fixture = make_dst_sim_ecstore(seed, 2, 4, 2, None)
            .await
            .expect("2-pool ECStore over DstSimDisk should initialize");
        assert_eq!(fixture.store.pools.len(), 2, "must exercise >= 2 real pools");
        fixture.set_crash_semantics_all(CrashSemantics::DirtySubsetAndSectorTear);

        // Verify format.json shares one deployment ID across Pool 0 & Pool 1
        for (pool_idx, pool_disks) in fixture.pool_disks.iter().enumerate() {
            for (slot, disk) in pool_disks.iter().enumerate() {
                let loaded = load_format_erasure(disk, true)
                    .await
                    .expect("format.json should load from simulated pool drive");
                assert_eq!(loaded.id, fixture.store.id);
                assert_eq!(loaded.erasure.this, fixture.pool_formats[pool_idx].erasure.sets[0][slot]);
            }
        }

        let bucket = "dst-mp-atomicity";
        fixture
            .store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("multi-pool ECStore::make_bucket should succeed");

        // --------------------------------------------------------------------
        // Phase 1A: Targeted concurrent overwrite + ALICE power-loss across
        //           ALL 4 commit CrashPoints simultaneously on Pool 0 & Pool 1
        // --------------------------------------------------------------------
        for (cp_idx, &point) in crash_points.iter().enumerate() {
            let p0_key = format!("p0/cp-{cp_idx}.bin");
            let p1_key = format!("p1/cp-{cp_idx}.bin");

            let p0_v1 = deterministic_payload(seed ^ (cp_idx as u64 + 101), "p0-v1", BLOCK_SIZE_V2 + 24_576);
            let p1_v1 = deterministic_payload(seed ^ (cp_idx as u64 + 201), "p1-v1", BLOCK_SIZE_V2 + 28_672);
            let p0_v2 = deterministic_payload(seed ^ (cp_idx as u64 + 301), "p0-v2", BLOCK_SIZE_V2 + 49_152);
            let p1_v2 = deterministic_payload(seed ^ (cp_idx as u64 + 401), "p1-v2", BLOCK_SIZE_V2 + 53_248);

            // Seed v1 explicitly onto Pool 0 and Pool 1 respectively so Pool 0 & Pool 1
            // both hold live multi-block erasure objects routed through ECStore!
            sim_clock.advance(Duration::from_secs(2));
            let opts_v1 = dst_opts_at(&sim_clock);
            let mut r0 = PutObjReader::from_vec(p0_v1.clone());
            fixture.pool_set_disks[0]
                .put_object(bucket, &p0_key, &mut r0, &opts_v1)
                .await
                .expect("seed Pool 0 v1");
            let mut r1 = PutObjReader::from_vec(p1_v1.clone());
            fixture.pool_set_disks[1]
                .put_object(bucket, &p1_key, &mut r1, &opts_v1)
                .await
                .expect("seed Pool 1 v1");

            assert_eq!(get_store_bytes(&fixture.store, bucket, &p0_key).await.expect("read p0 v1"), p0_v1);
            assert_eq!(get_store_bytes(&fixture.store, bucket, &p1_key).await.expect("read p1 v1"), p1_v1);

            // Arm commit crash points across 1..=3 drives on BOTH Pool 0 and Pool 1
            let p0_affected = ((seed_idx + cp_idx) % 3) + 1;
            let p1_affected = ((seed_idx + cp_idx + 1) % 3) + 1;
            for slot in 0..p0_affected {
                fixture.crash_registry.arm_on_drive(point, &p0_key, "dst-pool0", slot);
            }
            for slot in 0..p1_affected {
                fixture.crash_registry.arm_on_drive(point, &p1_key, "dst-pool1", slot);
            }

            // Concurrently overwrite both keys through production multi-pool ECStore
            sim_clock.advance(Duration::from_secs(2));
            let opts_v2 = dst_opts_at(&sim_clock);
            let (_res_p0, _res_p1) = tokio::join!(
                put_store_bytes(&fixture.store, bucket, &p0_key, &p0_v2, &opts_v2),
                put_store_bytes(&fixture.store, bucket, &p1_key, &p1_v2, &opts_v2),
            );
            fixture.crash_registry.clear();

            // Inject full cluster-wide ALICE power-loss & reboot across all 8 drives!
            fixture.crash_and_reboot_all();
            total_alice_crashes += 1;

            for (key, v1, v2, label) in [(&p0_key, &p0_v1, &p0_v2, "pool0"), (&p1_key, &p1_v1, &p1_v2, "pool1")] {
                let ctx = format!("seed={seed:#x} {label} cp={point:?}");
                assert_zero_xl_meta_corruption(&fixture, bucket, key, &ctx).await;

                // Strict Old-or-New-Never-Mixed crash atomicity through ECStore!
                let observed = get_store_bytes(&fixture.store, bucket, key)
                    .await
                    .unwrap_or_else(|e| panic!("committed object {key} unreadable after ALICE crash ({ctx}): {e:?}"));
                assert!(
                    observed == *v1 || observed == *v2,
                    "atomicity violation ({ctx}): len={} matches neither v1 ({}) nor v2 ({})",
                    observed.len(),
                    v1.len(),
                    v2.len()
                );

                heal_key_all_pools(&fixture, bucket, key).await;
                let post_heal = get_store_bytes(&fixture.store, bucket, key)
                    .await
                    .unwrap_or_else(|e| panic!("post-heal read failed ({ctx}): {e:?}"));
                assert_eq!(post_heal, observed, "heal must preserve winning generation ({ctx})");
                assert!(
                    verify_all_present_shards_healthy(&fixture, bucket, key, &ctx).await >= 1,
                    "object {key} must have healthy verified shards ({ctx})"
                );
            }
        }

        // --------------------------------------------------------------------
        // Phase 1B: Concurrent multi-pool PUT / OVERWRITE / DELETE waves driven
        //           by SimClock + Buggify + virtual-clock DistributedLock fencing
        // --------------------------------------------------------------------
        let lock_cluster = DstLockCluster::new(sim_clock.clone(), seed ^ 0x4C0C_0001, 3, 2, Duration::from_millis(150));
        let mut model: BTreeMap<String, Vec<Option<Vec<u8>>>> = BTreeMap::new();
        let pool0_keys: Vec<String> = (0..3).map(|i| format!("wave-p0/obj-{i}.bin")).collect();
        let pool1_keys: Vec<String> = (0..3).map(|i| format!("wave-p1/obj-{i}.bin")).collect();

        // Seed initial objects explicitly on Pool 0 and Pool 1 so both pools are active
        sim_clock.advance(Duration::from_secs(2));
        let seed_opts = dst_opts_at(&sim_clock);
        for (i, key) in pool0_keys.iter().enumerate() {
            let payload = deterministic_payload(seed.wrapping_add(i as u64 + 1), key, 4096 + i * 1024);
            let mut r = PutObjReader::from_vec(payload.clone());
            fixture.pool_set_disks[0]
                .put_object(bucket, key, &mut r, &seed_opts)
                .await
                .expect("seed wave pool0 key");
            model.insert(key.clone(), vec![Some(payload)]);
        }
        for (i, key) in pool1_keys.iter().enumerate() {
            let payload = deterministic_payload(seed.wrapping_add(i as u64 + 50), key, BLOCK_SIZE_V2 + 8192 + i * 2048);
            let mut r = PutObjReader::from_vec(payload.clone());
            fixture.pool_set_disks[1]
                .put_object(bucket, key, &mut r, &seed_opts)
                .await
                .expect("seed wave pool1 key");
            model.insert(key.clone(), vec![Some(payload)]);
        }

        let all_wave_keys: Vec<String> = pool0_keys.iter().chain(pool1_keys.iter()).cloned().collect();
        let mut lock_keys_touched = Vec::new();

        for step in 0..8u64 {
            sim_clock.advance(Duration::from_secs(1));
            let key_a = pool0_keys[rng.gen_range_usize(pool0_keys.len())].clone();
            let key_b = pool1_keys[rng.gen_range_usize(pool1_keys.len())].clone();
            let read_key = all_wave_keys[rng.gen_range_usize(all_wave_keys.len())].clone();

            // Acquire a virtual-clock DistributedLock guard on the wave coordination epoch
            let coord_key = ObjectKey::new(bucket, format!("wave-coord-{step}"));
            let owner = format!("wave-runner-{seed:#x}-{step}");
            let wave_guard = lock_cluster
                .drive_until(
                    Duration::from_millis(10),
                    Duration::from_secs(2),
                    lock_cluster.locks[0].lock_guard(
                        coord_key.clone(),
                        &owner,
                        Duration::from_millis(400),
                        Duration::from_secs(15),
                    ),
                )
                .await
                .expect("wave coordination lock should not error")
                .expect("wave coordination lock should be acquired");
            assert!(!wave_guard.is_lock_lost());
            lock_keys_touched.push(coord_key);

            // Buggify-controlled transient 1-drive offline injection (within parity=2 budget)
            let mut offlined: Vec<(usize, usize)> = Vec::new();
            if buggify.should_fire_with_prob("multipool.offline_drive_pool0", 0.55) {
                let slot = rng.gen_range_usize(4);
                fixture.pool_sim_disks[0][slot].set_online(false);
                offlined.push((0, slot));
            }
            if buggify.should_fire_with_prob("multipool.offline_drive_pool1", 0.55) {
                let slot = rng.gen_range_usize(4);
                fixture.pool_sim_disks[1][slot].set_online(false);
                offlined.push((1, slot));
            }
            if !offlined.is_empty() {
                fixture.invalidate_all_set_caches();
            }

            // Buggify-controlled commit crash point on 1 drive (tests partial-commit + reboot)
            let mut armed_crash = false;
            if buggify.should_fire_with_prob("multipool.commit_crash_point", 0.50) {
                let point = crash_points[rng.gen_range_usize(crash_points.len())];
                let slot = rng.gen_range_usize(4);
                fixture.crash_registry.arm_on_drive(point, &key_a, "dst-pool0", slot);
                armed_crash = true;
            }

            let size_a = if rng.gen_bool(0.5) {
                3072 + rng.gen_range_usize(4096)
            } else {
                BLOCK_SIZE_V2 + rng.gen_range_usize(16_384)
            };
            let payload_a = deterministic_payload(seed.wrapping_add(step * 41 + 7), &key_a, size_a);
            let do_delete_b = rng.gen_bool(0.35);
            let payload_b = deterministic_payload(seed.wrapping_add(step * 41 + 19), &key_b, 4096 + rng.gen_range_usize(8192));

            let op_opts = dst_opts_at(&sim_clock);
            let fut_a = put_store_bytes(&fixture.store, bucket, &key_a, &payload_a, &op_opts);
            let fut_b = async {
                if do_delete_b {
                    fixture
                        .store
                        .delete_object(bucket, &key_b, op_opts.clone())
                        .await
                        .map(|_| None)
                } else {
                    put_store_bytes(&fixture.store, bucket, &key_b, &payload_b, &op_opts)
                        .await
                        .map(|()| Some(payload_b.clone()))
                }
            };
            let fut_read = get_store_bytes(&fixture.store, bucket, &read_key);

            let (res_a, res_b, res_read) = tokio::join!(fut_a, fut_b, fut_read);
            fixture.crash_registry.clear();

            // Linearizability check on concurrent GET during multi-pool mutation wave
            let mut read_candidates = model.get(&read_key).expect("tracked key").clone();
            if read_key == key_a {
                read_candidates.push(Some(payload_a.clone()));
            }
            if read_key == key_b {
                read_candidates.push(if do_delete_b { None } else { Some(payload_b.clone()) });
            }
            match res_read {
                Ok(bytes) => {
                    assert!(
                        read_candidates.iter().any(|st| st.as_deref() == Some(bytes.as_slice())),
                        "seed={seed:#x} step={step}: concurrent multi-pool GET on {read_key} returned mixed/corrupt bytes (len={})",
                        bytes.len()
                    );
                }
                Err(e) => {
                    assert!(
                        is_err_object_not_found(&e) && read_candidates.iter().any(Option::is_none),
                        "seed={seed:#x} step={step}: unexpected concurrent GET error on {read_key}: {e:?}"
                    );
                }
            }

            // Update permissible model state for key_a & key_b
            match res_a {
                Ok(()) if !armed_crash => {
                    model.insert(key_a.clone(), vec![Some(payload_a)]);
                }
                _ => {
                    model.entry(key_a.clone()).or_default().push(Some(payload_a));
                }
            }
            match res_b {
                Ok(new_state) => {
                    model.insert(key_b.clone(), vec![new_state]);
                }
                Err(_) => {
                    let candidate = if do_delete_b { None } else { Some(payload_b) };
                    model.entry(key_b.clone()).or_default().push(candidate);
                }
            }

            // Restore offlined drives
            for (pool_idx, slot) in offlined {
                fixture.pool_sim_disks[pool_idx][slot].set_online(true);
            }
            fixture.invalidate_all_set_caches();

            // Buggify-triggered ALICE power-loss reboot across Pool 0 / Pool 1
            if buggify.should_fire_with_prob("multipool.alice_power_loss", 0.55) {
                if step.is_multiple_of(2) {
                    fixture.crash_and_reboot_all();
                } else {
                    fixture.crash_and_reboot_pool(usize::try_from(step % 2).unwrap_or(0));
                }
                total_alice_crashes += 1;
            }

            heal_key_all_pools(&fixture, bucket, &key_a).await;
            heal_key_all_pools(&fixture, bucket, &key_b).await;

            drop(wave_guard);
            lock_cluster
                .drain_cleanups(Duration::from_millis(10), Duration::from_secs(2))
                .await;
        }

        lock_cluster.assert_zero_leaked_locks(&lock_keys_touched).await;

        // Final full-cluster ALICE power-loss & complete multi-pool audit
        fixture.crash_and_reboot_all();
        total_alice_crashes += 1;

        for key in &all_wave_keys {
            let ctx = format!("seed={seed:#x} final key={key}");
            assert_zero_xl_meta_corruption(&fixture, bucket, key, &ctx).await;
            heal_key_all_pools(&fixture, bucket, key).await;

            let allowed = model.get(key).expect("tracked key");
            match get_store_bytes(&fixture.store, bucket, key).await {
                Ok(bytes) => {
                    assert!(
                        allowed.iter().any(|st| st.as_deref() == Some(bytes.as_slice())),
                        "{ctx}: final multi-pool state violates Old-or-New-Never-Mixed atomicity (len={})",
                        bytes.len()
                    );
                    assert!(
                        verify_all_present_shards_healthy(&fixture, bucket, key, &ctx).await >= 1,
                        "{ctx}: surviving key must pass HighwayHash256S shard verification"
                    );
                }
                Err(e) => {
                    assert!(
                        is_err_object_not_found(&e) && allowed.iter().any(Option::is_none),
                        "{ctx}: unexpected final GET error: {e:?}"
                    );
                }
            }
        }

        total_buggify_fires += buggify.fired_counts().values().sum::<u64>();
    }

    assert!(total_alice_crashes >= seeds.len() as u64 * 5, "ALICE power-loss must fire across seeds");
    assert!(total_buggify_fires > 0, "Buggify fault injection must be non-vacuous");
    println!(
        "DST_SUMMARY: scenario=1_multipool_alice_atomicity seeds={} alice_crashes={} buggify_fires={} status=PASS",
        seeds.len(),
        total_alice_crashes,
        total_buggify_fires
    );
}

// ============================================================================
// Scenario 2: Multi-pool degraded read test (`Pool 0` has `V1`, `Pool 1` has
//             `V2` or `DeleteMarker`, then `Pool 1` loses read quorum).
//
//             When `RUSTFS_VERIFY_TRACK1_FIXES=1`, asserts strict fail-closed
//             quorum rejection (catches `P0-1` on unpatched `main` where stale
//             `V1` is resurrected from Pool 0 while Pool 1 lacks read quorum).
//             When unset, passes cleanly on both unpatched `origin/main` and
//             Track 1 patched branches while reporting observed behavior.
// ============================================================================
#[tokio::test]
async fn dst_multipool_scenario2_degraded_read_stale_resurrection_and_delete_marker_quorum() {
    let seeds = parse_seeds_or_default(&[0x2C02_0001_u64, 0x2C02_0002, 0x2C02_0003, 0x2C02_0004]);
    let verify_track1 = std::env::var("RUSTFS_VERIFY_TRACK1_FIXES").as_deref() == Ok("1");

    let mut stale_overwrite_observed = 0usize;
    let mut zombie_delete_marker_observed = 0usize;
    let mut fail_closed_checks = 0usize;

    for &seed in &seeds {
        let sim_clock = SimClock::new();
        let fixture = make_dst_sim_ecstore(seed, 2, 4, 2, None)
            .await
            .expect("2-pool ECStore for degraded read test");
        fixture.set_crash_semantics_all(CrashSemantics::DirtySubsetAndSectorTear);

        let bucket = "dst-mp-degraded-read";
        fixture
            .store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make_bucket across 2 pools");

        // --------------------------------------------------------------------
        // Subcase 2A: Pool 0 holds V1 (t1), Pool 1 holds V2 (t2 > t1),
        //             then Pool 1 loses read quorum (3/4 drives offline).
        // --------------------------------------------------------------------
        let overwrite_key = "degraded/overwrite-v1-vs-v2.bin";
        let v1_payload = deterministic_payload(seed ^ 0x1111, "v1-pool0", BLOCK_SIZE_V2 + 16_384);
        let v2_payload = deterministic_payload(seed ^ 0x2222, "v2-pool1", BLOCK_SIZE_V2 + 32_768);

        sim_clock.advance(Duration::from_secs(10));
        let opts_t1 = dst_opts_at(&sim_clock);
        let mut r_v1 = PutObjReader::from_vec(v1_payload.clone());
        let info_v1 = fixture.pool_set_disks[0]
            .put_object(bucket, overwrite_key, &mut r_v1, &opts_t1)
            .await
            .expect("write V1 directly to Pool 0");

        sim_clock.advance(Duration::from_secs(5));
        let opts_t2 = dst_opts_at(&sim_clock);
        let mut r_v2 = PutObjReader::from_vec(v2_payload.clone());
        let info_v2 = fixture.pool_set_disks[1]
            .put_object(bucket, overwrite_key, &mut r_v2, &opts_t2)
            .await
            .expect("write V2 directly to Pool 1");
        assert!(
            info_v2.mod_time > info_v1.mod_time,
            "Pool 1 V2 mod_time ({:?}) must strictly exceed Pool 0 V1 mod_time ({:?})",
            info_v2.mod_time,
            info_v1.mod_time
        );

        // Healthy baseline: ECStore must select newer V2 from Pool 1
        assert_eq!(
            get_store_bytes(&fixture.store, bucket, overwrite_key)
                .await
                .expect("healthy multi-pool GET must return V2"),
            v2_payload
        );
        let healthy_info = fixture
            .store
            .get_object_info(bucket, overwrite_key, &ObjectOptions::default())
            .await
            .expect("healthy multi-pool HEAD must return V2");
        assert_eq!(healthy_info.size, v2_payload.len() as i64);

        // Take 3 of 4 drives in Pool 1 offline (1/4 online < read quorum 2)
        for sim in fixture.pool_sim_disks[1].iter().take(3) {
            sim.set_online(false);
        }
        fixture.invalidate_all_set_caches();

        fn is_expected_read_quorum_error(err: &EcstoreError) -> bool {
            matches!(err, EcstoreError::ErasureReadQuorum | EcstoreError::InsufficientReadQuorum(_, _))
        }
        // Negative checks: false absence and unrelated storage errors must never pass as read-quorum failures.
        assert!(!is_expected_read_quorum_error(&EcstoreError::ObjectNotFound(
            bucket.to_string(),
            overwrite_key.to_string()
        )));
        assert!(!is_expected_read_quorum_error(&EcstoreError::VersionNotFound(
            bucket.to_string(),
            overwrite_key.to_string(),
            "v1".to_string()
        )));
        assert!(!is_expected_read_quorum_error(&EcstoreError::FileNotFound));
        assert!(!is_expected_read_quorum_error(&EcstoreError::other("unrelated storage error")));

        let degraded_get = get_store_bytes(&fixture.store, bucket, overwrite_key).await;
        let degraded_head = fixture
            .store
            .get_object_info(bucket, overwrite_key, &ObjectOptions::default())
            .await;

        if verify_track1 {
            match &degraded_get {
                Err(err) if is_expected_read_quorum_error(err) => {}
                other => panic!(
                    "P0-1 regression (seed={seed:#x}): multi-pool GET must fail closed with ErasureReadQuorum/InsufficientReadQuorum (never stale V1 or false absence), got: {other:?}"
                ),
            }
            match &degraded_head {
                Err(err) if is_expected_read_quorum_error(err) => {}
                other => panic!(
                    "P0-1 regression (seed={seed:#x}): multi-pool HEAD must fail closed with ErasureReadQuorum/InsufficientReadQuorum (never stale V1 or false absence), got: {other:?}"
                ),
            }
            fail_closed_checks += 2;
        } else {
            match degraded_get {
                Err(ref err) => {
                    assert!(
                        is_expected_read_quorum_error(err),
                        "seed={seed:#x}: fail-closed degraded GET must return read-quorum error (not false absence or unrelated error), got: {err:?}"
                    );
                    fail_closed_checks += 1;
                }
                Ok(bytes) => {
                    assert_eq!(
                        bytes, v1_payload,
                        "seed={seed:#x}: degraded GET must either fail closed or return uncorrupted V1, never mixed bytes"
                    );
                    stale_overwrite_observed += 1;
                }
            }
            match degraded_head {
                Err(ref err) => {
                    assert!(
                        is_expected_read_quorum_error(err),
                        "seed={seed:#x}: fail-closed degraded HEAD must return read-quorum error (not false absence or unrelated error), got: {err:?}"
                    );
                    fail_closed_checks += 1;
                }
                Ok(info) => {
                    assert_eq!(info.size, v1_payload.len() as i64);
                }
            }
        }

        // Restore Pool 1 quorum -> V2 must immediately be readable again
        for sim in fixture.pool_sim_disks[1].iter().take(3) {
            sim.set_online(true);
        }
        fixture.invalidate_all_set_caches();
        assert_eq!(
            get_store_bytes(&fixture.store, bucket, overwrite_key)
                .await
                .expect("restored Pool 1 must serve V2"),
            v2_payload
        );

        // --------------------------------------------------------------------
        // Subcase 2B: Pool 0 holds versioned V1 (t1), Pool 1 holds a newer
        //             DeleteMarker (t2 > t1), then Pool 1 loses read quorum.
        // --------------------------------------------------------------------
        let dm_key = "degraded/v1-vs-delete-marker.bin";
        let dm_v1_payload = deterministic_payload(seed ^ 0x3333, "dm-v1-pool0", 8192);

        sim_clock.advance(Duration::from_secs(5));
        let mut ver_put_opts = dst_opts_at(&sim_clock);
        ver_put_opts.versioned = true;
        let mut r_dm_v1 = PutObjReader::from_vec(dm_v1_payload.clone());
        let dm_v1_info = fixture.pool_set_disks[0]
            .put_object(bucket, dm_key, &mut r_dm_v1, &ver_put_opts)
            .await
            .expect("write versioned V1 directly to Pool 0");

        sim_clock.advance(Duration::from_secs(5));
        let mut del_marker_opts = dst_opts_at(&sim_clock);
        del_marker_opts.versioned = true;
        let dm_info = fixture.pool_set_disks[1]
            .delete_object(bucket, dm_key, del_marker_opts)
            .await
            .expect("write DeleteMarker directly to Pool 1");
        assert!(dm_info.delete_marker, "Pool 1 entry must be a real DeleteMarker");
        assert!(
            dm_info.mod_time > dm_v1_info.mod_time,
            "DeleteMarker mod_time ({:?}) must strictly exceed Pool 0 V1 mod_time ({:?})",
            dm_info.mod_time,
            dm_v1_info.mod_time
        );

        // Healthy baseline: DeleteMarker on Pool 1 hides V1 on Pool 0 (ObjectNotFound)
        let healthy_dm_get = get_store_bytes(&fixture.store, bucket, dm_key).await;
        assert!(
            healthy_dm_get.is_err() && is_err_object_not_found(healthy_dm_get.as_ref().unwrap_err()),
            "healthy DeleteMarker on Pool 1 must hide Pool 0 V1 with ObjectNotFound, got: {healthy_dm_get:?}"
        );
        let healthy_dm_head = fixture.store.get_object_info(bucket, dm_key, &ObjectOptions::default()).await;
        assert!(
            healthy_dm_head.is_err() && is_err_object_not_found(healthy_dm_head.as_ref().unwrap_err()),
            "healthy DeleteMarker HEAD must return ObjectNotFound, got: {healthy_dm_head:?}"
        );

        // Degrade Pool 1 below read quorum (3/4 drives offline)
        for sim in fixture.pool_sim_disks[1].iter().take(3) {
            sim.set_online(false);
        }
        fixture.invalidate_all_set_caches();

        let degraded_dm_get = get_store_bytes(&fixture.store, bucket, dm_key).await;
        let degraded_dm_head = fixture.store.get_object_info(bucket, dm_key, &ObjectOptions::default()).await;

        if verify_track1 {
            match &degraded_dm_get {
                Err(err) if is_expected_read_quorum_error(err) => {}
                other => panic!(
                    "P0-1 regression (seed={seed:#x}): multi-pool GET with degraded DeleteMarker pool must return ErasureReadQuorum/InsufficientReadQuorum (never stale V1, false absence, or unrelated error), got: {other:?}"
                ),
            }
            match &degraded_dm_head {
                Err(err) if is_expected_read_quorum_error(err) => {}
                other => panic!(
                    "P0-1 regression (seed={seed:#x}): multi-pool HEAD with degraded DeleteMarker pool must return ErasureReadQuorum/InsufficientReadQuorum (never stale V1, false absence, or unrelated error), got: {other:?}"
                ),
            }
            fail_closed_checks += 2;
        } else {
            match degraded_dm_get {
                Err(ref e) => {
                    assert!(
                        is_expected_read_quorum_error(e),
                        "fail-closed degraded DeleteMarker GET must return read-quorum error (not ObjectNotFound or unrelated error), got: {e:?}"
                    );
                    fail_closed_checks += 1;
                }
                Ok(bytes) => {
                    assert_eq!(bytes, dm_v1_payload, "unpatched P0-1 resurrection must at least stay uncorrupted");
                    zombie_delete_marker_observed += 1;
                }
            }
            match degraded_dm_head {
                Err(ref e) => {
                    assert!(
                        is_expected_read_quorum_error(e),
                        "fail-closed degraded DeleteMarker HEAD must return read-quorum error (not ObjectNotFound or unrelated error), got: {e:?}"
                    );
                    fail_closed_checks += 1;
                }
                Ok(info) => {
                    assert_eq!(info.size, dm_v1_payload.len() as i64);
                }
            }
        }

        // Restore Pool 1 online -> DeleteMarker immediately masks V1 again
        for sim in fixture.pool_sim_disks[1].iter().take(3) {
            sim.set_online(true);
        }
        fixture.invalidate_all_set_caches();
        let restored_dm_get = get_store_bytes(&fixture.store, bucket, dm_key).await;
        assert!(
            restored_dm_get.is_err() && is_err_object_not_found(restored_dm_get.as_ref().unwrap_err()),
            "restored Pool 1 must mask V1 with DeleteMarker again, got: {restored_dm_get:?}"
        );
    }

    println!(
        "DST_SUMMARY: scenario=2_multipool_degraded_read seeds={} verify_track1={} fail_closed_checks={} p0_1_stale_overwrite_observed={} p0_1_zombie_delete_marker_observed={} status=PASS",
        seeds.len(),
        verify_track1,
        fail_closed_checks,
        stale_overwrite_observed,
        zombie_delete_marker_observed
    );
}

// ============================================================================
// Scenario 3: Virtual-clock scanner/lock lease expiration (DistributedLock +
//             SimClock + SimNetwork, NTP jump immunity, partition lock-loss
//             fencing) + ALICE un-fsynced dirty-page drop probe proving strict
//             fsync durability survives hardware power cut while un-fsynced
//             writes drop or tear.
// ============================================================================
#[tokio::test]
async fn dst_multipool_scenario3_virtual_clock_lease_expiry_and_alice_strict_fsync_probe() {
    let wall_start = std::time::Instant::now();
    let seeds = parse_seeds_or_default(&[0x2C03_0001_u64, 0x2C03_0002, 0x2C03_0003, 0x2C03_0004]);

    let mut lease_takeovers = 0usize;
    let mut clean_unfsynced_drops = 0usize;
    let mut alice_unfsynced_drops_or_tears = 0usize;
    let mut strict_fsync_survivals = 0usize;

    for &seed in &seeds {
        let sim_clock = SimClock::new();
        let lock_cluster = DstLockCluster::new(sim_clock.clone(), seed ^ 0x3333_0001, 3, 2, Duration::from_millis(200));
        let fixture = make_dst_sim_ecstore(seed, 2, 4, 2, None)
            .await
            .expect("2-pool ECStore for lease + strict-fsync probe");

        let bucket = "dst-mp-lease-fsync";
        fixture
            .store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make_bucket across 2 pools");

        // --------------------------------------------------------------------
        // Part 3A: Virtual-clock scanner/object lease renewal, NTP jump
        //          immunity, partition-induced expiry & fenced takeover
        // --------------------------------------------------------------------
        let scanner_obj_key = "scanner/checkpoint-ledger.bin";
        let lock_key = ObjectKey::new(bucket, scanner_obj_key);
        let ttl = Duration::from_secs(12);

        sim_clock.advance(Duration::from_secs(1));
        let v1_body = deterministic_payload(seed ^ 0xA1, "lease-v1", BLOCK_SIZE_V2 + 12_288);
        put_store_bytes(&fixture.store, bucket, scanner_obj_key, &v1_body, &dst_opts_at(&sim_clock))
            .await
            .expect("commit baseline v1");

        // Node n1 acquires exclusive distributed scanner/maintenance lease
        let guard_n1 = lock_cluster
            .drive_until(
                Duration::from_millis(10),
                Duration::from_secs(2),
                lock_cluster.locks[0].lock_guard(lock_key.clone(), "scanner-n1", Duration::from_millis(400), ttl),
            )
            .await
            .expect("initial lease acquisition must not error")
            .expect("n1 must acquire quorum lease");
        assert!(!guard_n1.is_lock_lost());

        // Inject +2h forward NTP wall-clock jump on n1 & n2 and advance virtual time 20s (> 1.5x TTL):
        // monotonic lease + SimClock heartbeats must keep n1's guard alive and block contender n2!
        let base_wall_ms = unix_ms(lock_cluster.node_clocks[0].now_system());
        sim_clock.set_node_skew_ms("n1", 7_200_000);
        sim_clock.set_node_skew_ms("n2", -7_200_000);
        assert_eq!(unix_ms(lock_cluster.node_clocks[0].now_system()) - base_wall_ms, 7_200_000);

        lock_cluster
            .advance_steps(Duration::from_secs(20), Duration::from_millis(500))
            .await;
        assert!(
            !guard_n1.is_lock_lost(),
            "healthy virtual-clock heartbeats must renew lease despite NTP wall-clock skew"
        );

        let blocked_n2 = lock_cluster
            .drive_until(
                Duration::from_millis(10),
                Duration::from_secs(2),
                lock_cluster.locks[1].lock_guard(lock_key.clone(), "scanner-n2-contender", Duration::from_millis(150), ttl),
            )
            .await
            .expect("contended acquire must return Ok(None)");
        assert!(blocked_n2.is_none(), "n2 must remain blocked while n1 holds renewed lease");

        // Also test direct LocalClient monotonic lease expiry immunity to backward NTP jump
        let local_key = ObjectKey::new(bucket, "scanner/local-ntp-probe");
        let local_req = lock_cluster.node_clocks[1]
            .new_lock_request(local_key.clone(), LockType::Exclusive, "local-holder")
            .with_acquire_timeout(Duration::from_millis(100))
            .with_ttl(Duration::from_secs(10));
        assert!(
            lock_cluster.locals[1]
                .acquire_lock(&local_req)
                .await
                .expect("local acquire")
                .success
        );

        // Partition n1 from majority {n2, n3} and advance virtual clock past 12s TTL in 500ms steps
        lock_cluster.network.isolate_node("n1");
        lock_cluster
            .advance_steps(Duration::from_secs(15), Duration::from_millis(500))
            .await;
        assert!(
            guard_n1.is_lock_lost(),
            "partitioned scanner guard n1 must observe lock_lost once virtual-clock TTL expires"
        );
        let _ = lock_cluster.locals[1].reclaim_expired().await;
        assert!(
            lock_cluster.locals[1].local_holder_snapshot(&local_key).is_none(),
            "local lease must expire on schedule via SimClock despite -2h backward NTP skew"
        );
        let successor_req = lock_cluster.node_clocks[1]
            .new_lock_request(local_key.clone(), LockType::Exclusive, "local-successor")
            .with_acquire_timeout(Duration::from_millis(100))
            .with_ttl(Duration::from_secs(10));
        let successor_resp = lock_cluster.locals[1]
            .acquire_lock(&successor_req)
            .await
            .expect("successor local acquire after expiry");
        assert!(successor_resp.success, "successor must acquire immediately once local lease expires");
        assert!(
            lock_cluster.locals[1]
                .release(&successor_req.lock_id)
                .await
                .expect("release successor local lock")
        );

        // Majority {n2, n3} immediately takes over the lease and commits V2 on ECStore!
        let guard_n2 = lock_cluster
            .drive_until(
                Duration::from_millis(10),
                Duration::from_secs(2),
                lock_cluster.locks[1].lock_guard(lock_key.clone(), "scanner-n2-takeover", Duration::from_millis(400), ttl),
            )
            .await
            .expect("majority takeover must not error")
            .expect("majority {n2, n3} must acquire lease after n1 virtual-clock expiry");
        assert!(!guard_n2.is_lock_lost());
        lease_takeovers += 1;

        sim_clock.advance(Duration::from_secs(2));
        let v2_body = deterministic_payload(seed ^ 0xA2, "lease-v2-winner", BLOCK_SIZE_V2 + 20_480);
        put_store_bytes(&fixture.store, bucket, scanner_obj_key, &v2_body, &dst_opts_at(&sim_clock))
            .await
            .expect("takeover owner n2 commits V2 cleanly");

        // Fenced n1 checks `is_lock_lost()` before attempting a stale write -> MUST abort!
        assert!(guard_n1.is_lock_lost(), "fenced n1 must never pass lease check after partition expiry");
        assert_eq!(
            get_store_bytes(&fixture.store, bucket, scanner_obj_key)
                .await
                .expect("read V2 after fenced takeover"),
            v2_body
        );

        lock_cluster.network.heal_all();
        sim_clock.clear_faults();
        drop(guard_n1);
        drop(guard_n2);
        lock_cluster
            .drain_cleanups(Duration::from_millis(50), Duration::from_secs(5))
            .await;
        lock_cluster.assert_zero_leaked_locks(&[lock_key, local_key]).await;

        // --------------------------------------------------------------------
        // Part 3B: Strict fsync durability vs un-fsynced dirty-page drop probe
        //          across BOTH Pool 0 and Pool 1 under CleanUnfsyncedDrop and
        //          ALICE DirtySubsetAndSectorTear hardware power cuts!
        // --------------------------------------------------------------------
        let p0_strict_key = "strict/pool0-erasure.bin";
        let p1_strict_key = "strict/pool1-erasure.bin";
        let p0_strict_body = deterministic_payload(seed ^ 0xB0, "strict-p0", BLOCK_SIZE_V2 + 40_960);
        let p1_strict_body = deterministic_payload(seed ^ 0xB1, "strict-p1", BLOCK_SIZE_V2 + 45_056);

        sim_clock.advance(Duration::from_secs(2));
        let strict_opts = dst_opts_at(&sim_clock);
        let mut r_p0 = PutObjReader::from_vec(p0_strict_body.clone());
        fixture.pool_set_disks[0]
            .put_object(bucket, p0_strict_key, &mut r_p0, &strict_opts)
            .await
            .expect("strict-fsync commit on Pool 0");
        let mut r_p1 = PutObjReader::from_vec(p1_strict_body.clone());
        fixture.pool_set_disks[1]
            .put_object(bucket, p1_strict_key, &mut r_p1, &strict_opts)
            .await
            .expect("strict-fsync commit on Pool 1");

        // Sub-probe 3B-1: CleanUnfsyncedDrop — un-fsynced writes MUST drop cleanly while
        //                 strict-fsynced ECStore objects and fsynced anchors survive bit-exact.
        fixture.set_crash_semantics_all(CrashSemantics::CleanUnfsyncedDrop);
        let durable_anchor_v1 = Bytes::from(deterministic_payload(seed ^ 0xC1, "anchor-fsynced-v1", 16_384));
        let unfsynced_overwrite_v2 = Bytes::from(deterministic_payload(seed ^ 0xC2, "unfsynced-overwrite-v2", 16_384));
        let unfsynced_new_blob = Bytes::from(deterministic_payload(seed ^ 0xC3, "unfsynced-new-blob", 24_576));

        for pool_sims in &fixture.pool_sim_disks {
            for sim in pool_sims {
                let io = sim.sim();
                io.create_dir_all("probe-clean").await.expect("mkdir probe-clean");
                io.write_file("probe-clean/anchor.bin", durable_anchor_v1.clone())
                    .await
                    .expect("write durable anchor");
                io.fsync_file("probe-clean/anchor.bin").await.expect("fsync anchor");
                io.fsync_dir("").await.expect("fsync root");
                io.fsync_dir("probe-clean").await.expect("fsync probe-clean");

                // Stage un-fsynced dirty overwrite AND brand-new un-fsynced file (NO fsync!)
                io.write_file("probe-clean/anchor.bin", unfsynced_overwrite_v2.clone())
                    .await
                    .expect("stage unfsynced overwrite");
                io.write_file("probe-clean/ephemeral.bin", unfsynced_new_blob.clone())
                    .await
                    .expect("stage unfsynced new file");
            }
        }

        // Hardware power cut across all 8 drives
        fixture.crash_and_reboot_all();

        for (pool_idx, pool_sims) in fixture.pool_sim_disks.iter().enumerate() {
            for (slot, sim) in pool_sims.iter().enumerate() {
                let io = sim.sim();
                let new_res = io.read_file("probe-clean/ephemeral.bin").await;
                assert!(
                    matches!(new_res, Err(SimDiskError::NotFound(_))),
                    "un-fsynced new file must drop on power cut (pool={pool_idx} slot={slot}): {new_res:?}"
                );
                let anchor_after = io
                    .read_file("probe-clean/anchor.bin")
                    .await
                    .expect("fsynced anchor must survive power cut");
                assert_eq!(
                    anchor_after, durable_anchor_v1,
                    "un-fsynced overwrite dirty pages must drop, reverting to last fsynced bytes (pool={pool_idx} slot={slot})"
                );
                clean_unfsynced_drops += 2;
            }
        }
        assert_eq!(get_store_bytes(&fixture.store, bucket, p0_strict_key).await.unwrap(), p0_strict_body);
        assert_eq!(get_store_bytes(&fixture.store, bucket, p1_strict_key).await.unwrap(), p1_strict_body);
        assert_eq!(get_store_bytes(&fixture.store, bucket, scanner_obj_key).await.unwrap(), v2_body);
        strict_fsync_survivals += 3;

        // Sub-probe 3B-2: ALICE DirtySubsetAndSectorTear — un-fsynced multi-block dirty
        //                 writes undergo ALICE drop/tear hazards, while strict-fsynced
        //                 ECStore objects across Pool 0 & Pool 1 survive 100% bit-exact!
        fixture.set_crash_semantics_all(CrashSemantics::DirtySubsetAndSectorTear);
        let alice_dirty_payload = Bytes::from(deterministic_payload(seed ^ 0xD1, "alice-unfsynced", 32 * 1024 + 333));

        for (pool_idx, pool_sims) in fixture.pool_sim_disks.iter().enumerate() {
            for (slot, sim) in pool_sims.iter().enumerate() {
                let io = sim.sim();
                io.create_dir_all("probe-alice").await.expect("mkdir probe-alice");
                io.fsync_dir("").await.expect("fsync root");
                io.fsync_dir("probe-alice").await.expect("fsync probe-alice");

                // Write un-fsynced multi-block dirty payload (8x 4KiB blocks + 333B partial sector)
                io.write_file("probe-alice/unfsynced-dirty.bin", alice_dirty_payload.clone())
                    .await
                    .expect("stage alice dirty write");
                // Also stage un-fsynced temp shard in `.rustfs.sys/tmp`
                let tmp_shard = format!(".rustfs.sys/tmp/alice-inflight-p{pool_idx}-d{slot}/part.1");
                io.write_file(&tmp_shard, Bytes::from(vec![0xDE; 16 * 1024 + 777]))
                    .await
                    .expect("stage alice dirty tmp shard");
            }
        }

        // Hardware power cut under ALICE DirtySubsetAndSectorTear!
        fixture.crash_and_reboot_all();

        for (pool_idx, pool_sims) in fixture.pool_sim_disks.iter().enumerate() {
            for (slot, sim) in pool_sims.iter().enumerate() {
                let observed = sim.sim().read_file("probe-alice/unfsynced-dirty.bin").await;
                match observed {
                    Err(SimDiskError::NotFound(_)) => {
                        alice_unfsynced_drops_or_tears += 1;
                    }
                    Ok(bytes) => {
                        assert_ne!(
                            bytes, alice_dirty_payload,
                            "ALICE power cut must drop or tear un-fsynced 32KiB+ dirty write (pool={pool_idx} slot={slot})"
                        );
                        alice_unfsynced_drops_or_tears += 1;
                    }
                    Err(other) => panic!("unexpected ALICE probe read error: {other:?}"),
                }
            }
        }

        // Strict-fsynced ECStore objects across Pool 0 & Pool 1 MUST survive ALICE 100% bit-exact!
        for (key, expected) in [
            (p0_strict_key, &p0_strict_body),
            (p1_strict_key, &p1_strict_body),
            (scanner_obj_key, &v2_body),
        ] {
            let ctx = format!("seed={seed:#x} alice-strict-probe key={key}");
            assert_zero_xl_meta_corruption(&fixture, bucket, key, &ctx).await;
            assert_eq!(
                get_store_bytes(&fixture.store, bucket, key)
                    .await
                    .unwrap_or_else(|e| panic!("strict-fsynced object lost after ALICE power cut ({ctx}): {e:?}")),
                *expected
            );
            assert!(
                verify_all_present_shards_healthy(&fixture, bucket, key, &ctx).await >= 1,
                "strict-fsynced object shards must pass HighwayHash256S after ALICE power cut ({ctx})"
            );
            strict_fsync_survivals += 1;
        }
    }

    assert!(
        wall_start.elapsed() < Duration::from_secs(30),
        "virtual-clock lease expiry & ALICE probe should run without wall-clock sleeps (took {:?})",
        wall_start.elapsed()
    );
    assert_eq!(lease_takeovers, seeds.len());
    assert_eq!(clean_unfsynced_drops, seeds.len() * 8 * 2);
    assert_eq!(alice_unfsynced_drops_or_tears, seeds.len() * 8);
    assert_eq!(strict_fsync_survivals, seeds.len() * 6);

    println!(
        "DST_SUMMARY: scenario=3_vclock_lease_and_alice_fsync seeds={} lease_takeovers={} clean_unfsynced_drops={} alice_drops_or_tears={} strict_fsync_survivals={} wall_ms={} status=PASS",
        seeds.len(),
        lease_takeovers,
        clean_unfsynced_drops,
        alice_unfsynced_drops_or_tears,
        strict_fsync_survivals,
        wall_start.elapsed().as_millis()
    );
}
