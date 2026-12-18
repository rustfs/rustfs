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

//! Production Deterministic Simulation Testing (DST) integration suite for `rustfs-ecstore`.
//!
//! Exercises REAL `SetDisks` erasure coding, SIMD Reed-Solomon, HighwayHash256S bitrot
//! framing, `FileMeta` (`xl.meta`), recoverable deletes, and `HealOperations::heal_object`
//! directly on top of `rustfs_dst_runtime::disk::SimDiskIo` (`Disk::Sim(Box<DstSimDisk>)`).

#![cfg(feature = "dst")]

mod storage_api;

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use http::HeaderMap;
use rustfs_filemeta::FileMeta;
use sha2::{Digest, Sha256};
use storage_api::dst_production_ecstore::{
    BLOCK_SIZE_V2, BucketOperations, CHECK_PART_FILE_CORRUPT, CHECK_PART_SUCCESS, CompletePart, CrashPoint, CrashSemantics,
    DiskAPI, DstSimSetFixture, EcstoreResult, Error as EcstoreError, HealOperations, HealOpts, HealScanMode, MakeBucketOptions,
    MultipartOperations, ObjectIO, ObjectOperations, ObjectOptions, ObjectToDelete, PutObjReader, ReadOptions, RngSource,
    STORAGE_FORMAT_FILE, SimDiskIoTrait, SimRng, dst_object_options, is_err_object_not_found, is_err_version_not_found,
    load_format_erasure, make_dst_sim_set_disks,
};
use tokio::io::AsyncReadExt;

fn deterministic_payload(seed: u64, tag: &str, len: usize) -> Vec<u8> {
    let rng = SimRng::from_seed(seed);
    let mut header = format!("rustfs-dst:{tag}:seed={seed}:len={len}:").into_bytes();
    let mut out = Vec::with_capacity(len);
    let copy_hdr = header.len().min(len);
    out.extend_from_slice(&header[..copy_hdr]);
    header.clear();
    while out.len() < len {
        let word = rng.next_u64().to_le_bytes();
        let take = (len - out.len()).min(word.len());
        out.extend_from_slice(&word[..take]);
    }
    out
}

fn tail_drained_opts() -> ObjectOptions {
    dst_object_options()
}

async fn put_bytes(fixture: &DstSimSetFixture, bucket: &str, key: &str, payload: &[u8]) -> EcstoreResult<()> {
    let mut reader = PutObjReader::from_vec(payload.to_vec());
    let info = fixture
        .set_disks
        .put_object(bucket, key, &mut reader, &tail_drained_opts())
        .await?;
    assert_eq!(info.size, payload.len() as i64);
    Ok(())
}

async fn get_bytes(fixture: &DstSimSetFixture, bucket: &str, key: &str) -> EcstoreResult<Vec<u8>> {
    let mut reader = fixture
        .set_disks
        .get_object_reader(bucket, key, None, HeaderMap::new(), &ObjectOptions::default())
        .await?;
    let mut buf = Vec::new();
    reader.stream.read_to_end(&mut buf).await.map_err(EcstoreError::from)?;
    Ok(buf)
}

/// Locate `<bucket>/<key>/<data_dir>/part.1` on simulated drive `disk_idx`.
fn find_part1_rel_path(fixture: &DstSimSetFixture, disk_idx: usize, bucket: &str, key: &str) -> Option<String> {
    let prefix = format!("{bucket}/{key}/");
    fixture.sim_disks[disk_idx]
        .sim()
        .all_files()
        .into_iter()
        .find(|p| p.starts_with(&prefix) && p.ends_with("/part.1"))
}

// ============================================================================
// Test 1: Real production put_object / get_object / delete_object + degraded
//         quorum read/write when drives go offline + ENOSPC handling
// ============================================================================
#[tokio::test]
async fn dst_prod_test1_quorum_put_get_delete_offline_and_enospc() {
    for &seed in &[0x000A_11CE_0001_u64, 0x000A_11CE_0002_u64, 0x000A_11CE_0003_u64] {
        let fixture = make_dst_sim_set_disks(seed, 4, 2, None)
            .await
            .expect("dst sim 4-drive SetDisks should initialize");

        // Verify real `format.json` (`FormatV3`) persisted and readable on every drive
        for (slot, disk) in fixture.disks.iter().enumerate() {
            let loaded = load_format_erasure(disk, true)
                .await
                .expect("format.json should load from DstSimDisk");
            assert_eq!(loaded.id, fixture.format.id);
            assert_eq!(loaded.erasure.this, fixture.format.erasure.sets[0][slot]);
            assert!(loaded.disk_info.expect("heal disk_info").fresh_capacity);
        }

        let bucket = "dst-prod-quorum";
        fixture
            .set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make_bucket should succeed across 4 Sim drives");

        // Exercise BOTH inline small object AND multi-block (>1 MiB) erasure-coded object
        let small_key = "inline/small.bin";
        let small_payload = deterministic_payload(seed, "small", 4096);
        let large_key = "erasure/multi-block.bin";
        let large_payload = deterministic_payload(seed, "large", BLOCK_SIZE_V2 + 98_304);

        put_bytes(&fixture, bucket, small_key, &small_payload)
            .await
            .expect("put small inline object");
        put_bytes(&fixture, bucket, large_key, &large_payload)
            .await
            .expect("put large Reed-Solomon object");

        // Verify real physical shards (`part.1`) exist on all 4 drives for the large object
        for slot in 0..4 {
            assert!(
                find_part1_rel_path(&fixture, slot, bucket, large_key).is_some(),
                "drive {slot} must store physical bitrot-framed part.1 shard"
            );
        }

        assert_eq!(get_bytes(&fixture, bucket, small_key).await.expect("get small"), small_payload);
        assert_eq!(get_bytes(&fixture, bucket, large_key).await.expect("get large"), large_payload);

        // Take 2 drives offline (equals parity = 2 on a 2+2 set): degraded read AND write must work!
        fixture.sim_disks[0].set_online(false);
        fixture.sim_disks[2].set_online(false);
        fixture.invalidate_set_caches();

        assert_eq!(
            get_bytes(&fixture, bucket, small_key)
                .await
                .expect("degraded read small with 2 drives offline"),
            small_payload
        );
        assert_eq!(
            get_bytes(&fixture, bucket, large_key)
                .await
                .expect("degraded Reed-Solomon reconstruct read with 2 drives offline"),
            large_payload
        );

        // Degraded quorum write while 1 drive is offline (3 online >= write quorum)
        fixture.sim_disks[2].set_online(true);
        fixture.invalidate_set_caches();
        let degraded_key = "erasure/written-while-d0-offline.bin";
        let degraded_payload = deterministic_payload(seed ^ 0x55, "degraded-put", BLOCK_SIZE_V2 + 16_384);
        put_bytes(&fixture, bucket, degraded_key, &degraded_payload)
            .await
            .expect("degraded put_object with 1 drive offline should succeed at quorum");
        assert_eq!(
            get_bytes(&fixture, bucket, degraded_key).await.expect("read degraded-put"),
            degraded_payload
        );

        // Take 3 drives offline (only 1 online < read/write quorum): operations must fail closed!
        fixture.sim_disks[1].set_online(false);
        fixture.sim_disks[2].set_online(false);
        fixture.invalidate_set_caches();

        assert!(
            get_bytes(&fixture, bucket, large_key).await.is_err(),
            "read below quorum (3/4 drives offline) must fail closed"
        );
        assert!(
            put_bytes(&fixture, bucket, "below-quorum.bin", b"must-not-commit")
                .await
                .is_err(),
            "write below quorum (3/4 drives offline) must fail closed"
        );

        // Bring all drives back online, heal the object written while drive 0 was offline,
        // and verify real recoverable delete_object!
        for sim in &fixture.sim_disks {
            sim.set_online(true);
        }
        fixture.invalidate_set_caches();

        let (heal_res, heal_err) = fixture
            .set_disks
            .heal_object(
                bucket,
                degraded_key,
                "",
                &HealOpts {
                    scan_mode: HealScanMode::Deep,
                    remove: true,
                    ..Default::default()
                },
            )
            .await
            .expect("heal_object on degraded_key should succeed");
        assert!(heal_err.is_none(), "heal_object error should be None: {heal_err:?}");
        assert!(find_part1_rel_path(&fixture, 0, bucket, degraded_key).is_some());
        let _ = heal_res;

        // Delete object through production recoverable-delete protocol
        fixture
            .set_disks
            .delete_object(bucket, small_key, dst_object_options())
            .await
            .expect("delete_object small_key");
        let after_del = get_bytes(&fixture, bucket, small_key).await;
        assert!(
            after_del.is_err() && is_err_object_not_found(after_del.as_ref().unwrap_err()),
            "deleted object must return ObjectNotFound, got: {after_del:?}"
        );

        // ENOSPC quota enforcement on 3 drives -> write must fail without corrupting existing objects
        for slot in [0, 1, 2] {
            let current_used = fixture.sim_disks[slot].sim().used_bytes();
            fixture.sim_disks[slot].set_capacity_bytes(Some(current_used + 1024));
        }
        let enospc_payload = vec![0xAB; BLOCK_SIZE_V2];
        assert!(
            put_bytes(&fixture, bucket, "enospc-denied.bin", &enospc_payload)
                .await
                .is_err(),
            "put_object exceeding drive capacity across quorum must fail with ENOSPC"
        );
        // Existing large_key remains 100% intact!
        fixture.invalidate_set_caches();
        assert_eq!(get_bytes(&fixture, bucket, large_key).await.expect("get after enospc"), large_payload);
    }
}

// ============================================================================
// Test 2: Real physical shard silent bitrot + tail truncation detected by
//         production HighwayHash256S and reconstructed + healed by ecstore
// ============================================================================
#[tokio::test]
async fn dst_prod_test2_physical_bitrot_highwayhash_detect_reconstruct_and_heal() {
    // Test across BOTH 4-drive (2+2) and 8-drive (4+4) production erasure topologies!
    for &(seed, drives, parity, rot_slots) in &[
        (0xB172_0701_u64, 4usize, 2usize, &[0usize, 2usize][..]),
        (0xB172_0702_u64, 4usize, 2usize, &[1usize, 3usize][..]),
        (0xB172_0703_u64, 8usize, 4usize, &[0usize, 2usize, 5usize, 7usize][..]),
    ] {
        let fixture = make_dst_sim_set_disks(seed, drives, parity, None)
            .await
            .expect("dst sim SetDisks should initialize");
        let bucket = "dst-prod-bitrot";
        fixture
            .set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make_bucket");

        let key = "critical/ledger-stripe.bin";
        let payload = deterministic_payload(seed, "bitrot-target", BLOCK_SIZE_V2 * 2 + 77_777);
        put_bytes(&fixture, bucket, key, &payload)
            .await
            .expect("put multi-stripe object");

        // 1. Pre-fault verification: every drive passes production HighwayHash256S `verify_file`
        for disk in fixture.disks.iter().take(drives) {
            let fi = disk
                .read_version("", bucket, key, "", &ReadOptions::default())
                .await
                .expect("read_version on healthy drive");
            let check = disk
                .verify_file(bucket, key, &fi)
                .await
                .expect("verify_file on healthy drive");
            assert_eq!(check.results, vec![CHECK_PART_SUCCESS]);
        }

        // 2. Inject silent physical bitrot (and tail truncation on the last corrupted slot)
        //    directly into the underlying `SimDiskIo` `part.1` files!
        for (idx, &slot) in rot_slots.iter().enumerate() {
            let part_rel = find_part1_rel_path(&fixture, slot, bucket, key).expect("part.1 path");
            if idx + 1 == rot_slots.len() && rot_slots.len() > 1 {
                assert!(
                    fixture.sim_disks[slot].inject_tail_truncate(&part_rel, 19),
                    "tail truncation must shrink part.1 on drive {slot}"
                );
            } else {
                assert!(
                    fixture.sim_disks[slot].inject_bitrot(&part_rel),
                    "bitrot injection must flip a byte in part.1 on drive {slot}"
                );
            }

            // Confirm production `verify_file` immediately flags `CHECK_PART_FILE_CORRUPT`
            let fi = fixture.disks[slot]
                .read_version("", bucket, key, "", &ReadOptions::default())
                .await
                .expect("xl.meta still readable");
            let check = fixture.disks[slot]
                .verify_file(bucket, key, &fi)
                .await
                .expect("verify_file must classify corruption");
            assert_eq!(
                check.results,
                vec![CHECK_PART_FILE_CORRUPT],
                "HighwayHash256S verify_file must detect silent corruption on drive {slot}"
            );
        }

        // 3. Transparent Reed-Solomon reconstruction on GET: corrupt shards are rejected by
        //    `BitrotReader` and exact plaintext is reconstructed from surviving shards!
        fixture.invalidate_set_caches();
        let reconstructed = get_bytes(&fixture, bucket, key)
            .await
            .expect("GET must transparently reconstruct despite silent bitrot on parity-many drives");
        assert_eq!(reconstructed, payload);

        // 4. Execute REAL production `HealOperations::heal_object` with `HealScanMode::Deep`!
        let (_heal_item, heal_err) = fixture
            .set_disks
            .heal_object(
                bucket,
                key,
                "",
                &HealOpts {
                    scan_mode: HealScanMode::Deep,
                    remove: true,
                    ..Default::default()
                },
            )
            .await
            .expect("production deep heal_object must succeed");
        assert!(heal_err.is_none(), "deep heal_object returned unexpected err: {heal_err:?}");

        // 5. Post-heal proof: ALL drives now pass HighwayHash256S `verify_file` (`CHECK_PART_SUCCESS`),
        //    AND taking the untouched drives offline proves the healed shards serve valid data!
        for (slot, disk) in fixture.disks.iter().enumerate().take(drives) {
            let fi = disk
                .read_version("", bucket, key, "", &ReadOptions::default())
                .await
                .expect("post-heal read_version");
            let check = disk.verify_file(bucket, key, &fi).await.expect("post-heal verify_file");
            assert_eq!(
                check.results,
                vec![CHECK_PART_SUCCESS],
                "drive {slot} shard must be 100% healed and verified on disk"
            );
        }

        // Take `parity` previously-healthy drives offline so GET is forced to read the healed drives!
        let mut offlined = 0;
        for (slot, sim_disk) in fixture.sim_disks.iter().enumerate().take(drives) {
            if !rot_slots.contains(&slot) && offlined < parity {
                sim_disk.set_online(false);
                offlined += 1;
            }
        }
        fixture.invalidate_set_caches();
        let post_heal_degraded = get_bytes(&fixture, bucket, key)
            .await
            .expect("GET reading directly from healed shards must succeed");
        assert_eq!(post_heal_degraded, payload);
    }
}

// ============================================================================
// Test 3: ALICE power-loss crash (`CrashSemantics::DirtySubsetAndSectorTear` +
//         `crash_and_reboot`) across multiple drives & CrashPoints — proving
//         old-or-new-never-mixed atomicity and zero FileMeta corruption!
// ============================================================================
#[tokio::test]
async fn dst_prod_test3_alice_power_loss_crash_consistency_old_or_new_never_mixed() {
    let crash_points = [
        CrashPoint::RenameAfterDataRename,
        CrashPoint::RenameAfterBackupBeforeMetaCommit,
        CrashPoint::RenameAfterMetaCommit,
        CrashPoint::MetaWriteAfterTmpBeforeRename,
    ];

    for (seed_idx, &seed) in [0xC2A5_4001_u64, 0xC2A5_4002_u64, 0xC2A5_4003_u64, 0xC2A5_4004_u64]
        .iter()
        .enumerate()
    {
        let fixture = make_dst_sim_set_disks(seed, 4, 2, None)
            .await
            .expect("dst sim SetDisks should initialize");

        // Enable ALICE / CrashMonkey `DirtySubsetAndSectorTear` on every drive!
        for sim in &fixture.sim_disks {
            sim.set_crash_semantics(CrashSemantics::DirtySubsetAndSectorTear);
        }

        let bucket = "dst-alice-powerloss";
        fixture
            .set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make_bucket");

        // Commit baseline anchor objects (inline + multi-block Reed-Solomon)
        let anchor_small_key = "anchor/small.bin";
        let anchor_small_v1 = deterministic_payload(seed, "anchor-small-v1", 6144);
        let anchor_large_key = "anchor/large.bin";
        let anchor_large_v1 = deterministic_payload(seed, "anchor-large-v1", BLOCK_SIZE_V2 + 65_536);

        put_bytes(&fixture, bucket, anchor_small_key, &anchor_small_v1)
            .await
            .expect("put anchor small");
        put_bytes(&fixture, bucket, anchor_large_key, &anchor_large_v1)
            .await
            .expect("put anchor large");

        // Stage dirty un-fsynced files directly in `.rustfs.sys/tmp` to trigger ALICE dirty-page
        // subset & 512B sector-tear reconstruction during power loss, then crash all 4 drives!
        for (slot, sim) in fixture.sim_disks.iter().enumerate() {
            let dirty_tmp = format!(".rustfs.sys/tmp/inflight-unfsynced-{slot}/part.1");
            SimDiskIoTrait::write_file(sim.sim(), &dirty_tmp, Bytes::from(vec![0xEE; 16 * 1024 + 333]))
                .await
                .expect("stage dirty temp file");
        }

        fixture.crash_and_reboot_all();

        // Anchor objects MUST survive abrupt ALICE power loss 100% bit-exact!
        assert_eq!(
            get_bytes(&fixture, bucket, anchor_small_key)
                .await
                .expect("anchor small after ALICE crash"),
            anchor_small_v1
        );
        assert_eq!(
            get_bytes(&fixture, bucket, anchor_large_key)
                .await
                .expect("anchor large after ALICE crash"),
            anchor_large_v1
        );

        // Now test overwriting an existing multi-block object `v1 -> v2` while arming each
        // commit `CrashPoint` across 1, 2, or 3 drives, followed by full-cluster ALICE power loss!
        for (cp_idx, &point) in crash_points.iter().enumerate() {
            let key = format!("overwrite/cp-{cp_idx}.bin");
            let v1 = deterministic_payload(seed ^ (cp_idx as u64 + 10), "v1", BLOCK_SIZE_V2 + 24_576);
            let v2 = deterministic_payload(seed ^ (cp_idx as u64 + 99), "v2", BLOCK_SIZE_V2 + 49_152);

            put_bytes(&fixture, bucket, &key, &v1).await.expect("commit v1 before crash");
            assert_eq!(get_bytes(&fixture, bucket, &key).await.expect("verify v1"), v1);

            // Arm crash point on `(seed_idx + cp_idx) % 3 + 1` drives (1, 2, or 3 drives)
            let affected_drives = ((seed_idx + cp_idx) % 3) + 1;
            for slot in 0..affected_drives {
                fixture.crash_registry.arm_on_drive(point, &key, "dst-node0", slot);
            }

            // Attempt overwrite `v2` (may succeed at quorum if only 1 drive crashed, or fail if >=2 crashed)
            let _overwrite_outcome = put_bytes(&fixture, bucket, &key, &v2).await;
            fixture.crash_registry.clear();

            // Simulate simultaneous cluster-wide power outage & ALICE reboot!
            fixture.crash_and_reboot_all();

            // INVARIANT 1: Zero `xl.meta` (`FileMeta`) structural corruption on ANY drive!
            for (slot, sim_disk) in fixture.sim_disks.iter().enumerate().take(4) {
                let xl_rel = format!("{bucket}/{key}/{STORAGE_FORMAT_FILE}");
                if let Ok(raw) = SimDiskIoTrait::read_file(sim_disk.sim(), &xl_rel).await {
                    let parsed = FileMeta::load(&raw);
                    assert!(
                        parsed.is_ok(),
                        "ALICE power-loss left corrupt xl.meta on drive {slot} at {point:?} (seed={seed:#x}): {parsed:?}"
                    );
                }
            }

            // INVARIANT 2: Old-or-New-Never-Mixed! Reading `key` must return 100% bit-exact `v1`
            //              OR 100% bit-exact `v2` — NEVER partial, zeroed, or mixed bytes!
            let observed = get_bytes(&fixture, bucket, &key)
                .await
                .unwrap_or_else(|e| panic!("committed object {key} unreadable after ALICE crash at {point:?}: {e:?}"));
            assert!(
                observed == v1 || observed == v2,
                "atomicity violation after ALICE crash at {point:?} (seed={seed:#x}): payloadlen={} matches neither v1 ({}) nor v2 ({})",
                observed.len(),
                v1.len(),
                v2.len()
            );

            // INVARIANT 3: Production `heal_object` converges all 4 drives back to unanimous health,
            //              and previously untouched anchor objects remain 100% bit-exact!
            let (_, heal_err) = fixture
                .set_disks
                .heal_object(
                    bucket,
                    &key,
                    "",
                    &HealOpts {
                        scan_mode: HealScanMode::Deep,
                        remove: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("post-crash heal_object should succeed");
            assert!(heal_err.is_none());

            let post_heal = get_bytes(&fixture, bucket, &key)
                .await
                .expect("readable after post-crash heal");
            assert_eq!(post_heal, observed, "heal must preserve the winning committed generation");
            assert_eq!(get_bytes(&fixture, bucket, anchor_large_key).await.unwrap(), anchor_large_v1);
        }
    }
}

// ============================================================================
// Test 4: Deterministic multi-seed chaos loop driving concurrent `tokio::join!`
//         operations against real production `SetDisks` + deterministic replay
// ============================================================================
async fn execute_chaos_seed(seed: u64) -> [u8; 32] {
    let fixture = make_dst_sim_set_disks(seed, 4, 2, None)
        .await
        .expect("dst sim SetDisks should initialize");
    for sim in &fixture.sim_disks {
        sim.set_crash_semantics(CrashSemantics::DirtySubsetAndSectorTear);
    }

    let bucket = "dst-chaos-bucket";
    fixture
        .set_disks
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("make_bucket");

    let rng = SimRng::from_seed(seed ^ 0xCAFE_BABE_1234_5678);
    // Reference state per key: set of permissible payloads (None = deleted/absent, Some(bytes) = valid generation).
    // When an operation runs under fault/crash and returns Err, either old or new state is legal;
    // when an operation returns Ok with all drives healthy, it narrows to the exact committed state!
    let mut model: BTreeMap<String, Vec<Option<Vec<u8>>>> = BTreeMap::new();
    let keys: Vec<String> = (0..6).map(|i| format!("chaos/obj-{i}.bin")).collect();
    for k in &keys {
        model.insert(k.clone(), vec![None]);
    }

    for step in 0..12u64 {
        // Pick two distinct keys for concurrent `tokio::join!` operations so the two tasks
        // contend on real `SetDisks` drives, bitrot verifiers, and namespace locks deterministically!
        let idx_a = rng.gen_range_usize(keys.len());
        let idx_b = (idx_a + 1 + rng.gen_range_usize(keys.len() - 1)) % keys.len();
        let key_a = keys[idx_a].clone();
        let key_b = keys[idx_b].clone();

        // Optionally offline 1 random drive during this wave (within parity = 2 budget)
        let offline_slot = if rng.gen_bool(0.45) {
            let s = rng.gen_range_usize(4);
            fixture.sim_disks[s].set_online(false);
            fixture.invalidate_set_caches();
            Some(s)
        } else {
            None
        };

        let size_a = if rng.gen_bool(0.5) {
            2048 + rng.gen_range_usize(4096)
        } else {
            BLOCK_SIZE_V2 + rng.gen_range_usize(32_768)
        };
        let payload_a = deterministic_payload(seed.wrapping_add(step * 31 + 1), &key_a, size_a);

        let do_delete_b = rng.gen_bool(0.35);
        let payload_b = deterministic_payload(seed.wrapping_add(step * 31 + 2), &key_b, 3072 + rng.gen_range_usize(8192));

        let fut_a = put_bytes(&fixture, bucket, &key_a, &payload_a);
        let fut_b = async {
            if do_delete_b {
                fixture
                    .set_disks
                    .delete_object(bucket, &key_b, dst_object_options())
                    .await
                    .map(|_| None)
            } else {
                put_bytes(&fixture, bucket, &key_b, &payload_b)
                    .await
                    .map(|()| Some(payload_b.clone()))
            }
        };
        let read_key = keys[(idx_b + 1) % keys.len()].clone();
        let fut_read = get_bytes(&fixture, bucket, &read_key);

        let (res_a, res_b, res_read) = tokio::join!(fut_a, fut_b, fut_read);

        // Build linearizable candidate set for `fut_read`: any state permissible
        // before the wave PLUS any concurrent mutation targeting `read_key` in this wave!
        let mut linearizable_read_states: Vec<Option<Vec<u8>>> = model.get(&read_key).expect("tracked key").clone();
        if read_key == key_a {
            linearizable_read_states.push(Some(payload_a.clone()));
        }
        if read_key == key_b {
            linearizable_read_states.push(if do_delete_b { None } else { Some(payload_b.clone()) });
        }
        match res_read {
            Ok(bytes) => {
                assert!(
                    linearizable_read_states
                        .iter()
                        .any(|st| st.as_deref() == Some(bytes.as_slice())),
                    "seed={seed:#x} step={step}: concurrent GET on {read_key} returned unexpected bytes (len={})",
                    bytes.len()
                );
            }
            Err(e) => {
                assert!(
                    is_err_object_not_found(&e) && linearizable_read_states.iter().any(Option::is_none),
                    "seed={seed:#x} step={step}: concurrent GET on {read_key} failed unexpectedly: {e:?}"
                );
            }
        }

        match res_a {
            Ok(()) => {
                model.insert(key_a.clone(), vec![Some(payload_a)]);
            }
            Err(_) => {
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

        // Restore any offlined drive
        if let Some(s) = offline_slot {
            fixture.sim_disks[s].set_online(true);
            fixture.invalidate_set_caches();
        }

        // Periodically inject physical bitrot on one random drive OR trigger ALICE power-loss crash,
        // then heal affected keys!
        if step % 3 == 1 {
            let rot_drive = rng.gen_range_usize(4);
            if let Some(part_rel) = find_part1_rel_path(&fixture, rot_drive, bucket, &key_a) {
                fixture.sim_disks[rot_drive].inject_bitrot(&part_rel);
            }
        }
        if step % 4 == 3 {
            fixture.crash_and_reboot_all();
        }

        // Heal touched keys so degraded/bitrotted shards converge before next chaos wave
        for k in [&key_a, &key_b] {
            let _ = fixture
                .set_disks
                .heal_object(
                    bucket,
                    k,
                    "",
                    &HealOpts {
                        scan_mode: HealScanMode::Deep,
                        remove: true,
                        ..Default::default()
                    },
                )
                .await;
        }
    }

    // Final convergence & full-audit pass across all keys and all 4 drives!
    fixture.invalidate_set_caches();
    let mut final_hasher = Sha256::new();
    let mut live_keys = BTreeSet::new();

    for key in &keys {
        let _ = fixture
            .set_disks
            .heal_object(
                bucket,
                key,
                "",
                &HealOpts {
                    scan_mode: HealScanMode::Deep,
                    remove: true,
                    ..Default::default()
                },
            )
            .await;

        let allowed = model.get(key).expect("tracked key");
        match get_bytes(&fixture, bucket, key).await {
            Ok(bytes) => {
                assert!(
                    allowed.iter().any(|st| st.as_deref() == Some(bytes.as_slice())),
                    "seed={seed:#x}: final state of {key} violates linearizable/crash-safe model"
                );
                live_keys.insert(key.clone());
                final_hasher.update(key.as_bytes());
                final_hasher.update((bytes.len() as u64).to_le_bytes());
                final_hasher.update(&bytes);

                // Every drive's xl.meta must parse cleanly, and non-inline parts must pass verify_file!
                for disk in fixture.disks.iter().take(4) {
                    let fi = disk
                        .read_version("", bucket, key, "", &ReadOptions::default())
                        .await
                        .expect("healthy xl.meta on every drive after final heal");
                    if !fi.inline_data() && fi.size > 0 {
                        let check = disk
                            .verify_file(bucket, key, &fi)
                            .await
                            .expect("verify_file after final heal");
                        assert_eq!(check.results, vec![CHECK_PART_SUCCESS]);
                    }
                }
            }
            Err(e) => {
                assert!(
                    is_err_object_not_found(&e) && allowed.iter().any(Option::is_none),
                    "seed={seed:#x}: unexpected final GET error on {key}: {e:?}"
                );
                final_hasher.update(key.as_bytes());
                final_hasher.update(b"<ABSENT>");
            }
        }
    }
    assert!(!live_keys.is_empty(), "chaos run should leave at least one live object");
    final_hasher.finalize().into()
}

#[tokio::test(flavor = "current_thread")]
async fn dst_prod_test4_deterministic_multiseed_concurrent_chaos_and_replay_equivalence() {
    for &seed in &[0xD57_0001_u64, 0xD57_0002_u64, 0xD57_0003_u64, 0xD57_0004_u64] {
        let digest_run1 = execute_chaos_seed(seed).await;
        let digest_run2 = execute_chaos_seed(seed).await;
        assert_eq!(digest_run1, digest_run2, "deterministic replay invariant violated for seed {seed:#x}");
    }
}

// ============================================================================
// Test 5: Real ECStore multipart commit crash cutpoints (backlog#3390 P0-5):
//         - `fault.multipart_crashed_before_commit_rename`
//           (`CrashPoint::MultipartBeforeCommitRename`)
//         - `fault.multipart_crashed_before_cleanup`
//           (`CrashPoint::MultipartAfterCommitBeforeCleanup`)
// ============================================================================
#[tokio::test]
async fn dst_prod_test5_multipart_commit_crash_cutpoints_before_rename_and_before_cleanup() {
    let opts = ObjectOptions::default();

    // ------------------------------------------------------------------------
    // Cutpoint A: `fault.multipart_crashed_before_commit_rename` (4 seeds)
    // Pre-commit crash after parts are staged/locked, before rename_data commit:
    //   1. Real cutpoint fires and consumes its one-shot arm.
    //   2. After ALICE power-loss reboot, prior object v1 stays 100% intact
    //      (and a brand-new key remains absent — zero partial visibility).
    //   3. Retrying `complete_multipart_upload` commits cleanly and reads back
    //      100% bit-exact concatenated multipart bytes.
    // ------------------------------------------------------------------------
    let mut before_rename_hits = 0usize;
    for &seed in &[0x4D50_0001_u64, 0x4D50_0002_u64, 0x4D50_0003_u64, 0x4D50_0004_u64] {
        let fixture = make_dst_sim_set_disks(seed, 4, 2, None)
            .await
            .expect("dst sim SetDisks for multipart pre-rename cutpoint");
        for sim in &fixture.sim_disks {
            sim.set_crash_semantics(CrashSemantics::DirtySubsetAndSectorTear);
        }
        let bucket = "dst-mp-before-rename";
        fixture
            .set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make_bucket");

        let overwrite_key = format!("mp/overwrite-before-rename-{seed:x}.bin");
        let fresh_key = format!("mp/fresh-before-rename-{seed:x}.bin");
        let v1_payload = deterministic_payload(seed, "mp-v1", BLOCK_SIZE_V2 + 12_288);
        put_bytes(&fixture, bucket, &overwrite_key, &v1_payload)
            .await
            .expect("commit baseline v1");

        for (key, prior) in [(&overwrite_key, Some(&v1_payload)), (&fresh_key, None)] {
            let part1 = deterministic_payload(seed ^ 0x11, key, 5 * 1024 * 1024);
            let part2 = deterministic_payload(seed ^ 0x22, key, 65_536);
            let mut expected = Vec::with_capacity(part1.len() + part2.len());
            expected.extend_from_slice(&part1);
            expected.extend_from_slice(&part2);

            let upload = fixture
                .set_disks
                .new_multipart_upload(bucket, key, &opts)
                .await
                .expect("new_multipart_upload");
            let mut r1 = PutObjReader::from_vec(part1);
            let p1 = fixture
                .set_disks
                .put_object_part(bucket, key, &upload.upload_id, 1, &mut r1, &opts)
                .await
                .expect("put part 1");
            let mut r2 = PutObjReader::from_vec(part2);
            let p2 = fixture
                .set_disks
                .put_object_part(bucket, key, &upload.upload_id, 2, &mut r2, &opts)
                .await
                .expect("put part 2");
            let parts = vec![
                CompletePart {
                    part_num: 1,
                    etag: p1.etag,
                    ..Default::default()
                },
                CompletePart {
                    part_num: 2,
                    etag: p2.etag,
                    ..Default::default()
                },
            ];

            // Arm REAL ECStore cutpoint `MultipartBeforeCommitRename`.
            fixture.crash_registry.arm(CrashPoint::MultipartBeforeCommitRename, key);
            let crashed = fixture
                .set_disks
                .clone()
                .complete_multipart_upload(bucket, key, &upload.upload_id, parts.clone(), &opts)
                .await;
            assert!(
                crashed.is_err(),
                "seed={seed:#x} key={key}: MultipartBeforeCommitRename must abort complete_multipart_upload"
            );
            assert!(
                !fixture
                    .crash_registry
                    .take_if_armed(CrashPoint::MultipartBeforeCommitRename, key),
                "seed={seed:#x} key={key}: real ECStore MultipartBeforeCommitRename cutpoint must have fired"
            );
            before_rename_hits += 1;

            // Simulate abrupt ALICE power loss right at the cutpoint.
            fixture.crash_and_reboot_all();

            // Verify zero corrupt xl.meta and zero partial visibility.
            for (slot, sim_disk) in fixture.sim_disks.iter().enumerate() {
                let xl_rel = format!("{bucket}/{key}/{STORAGE_FORMAT_FILE}");
                if let Ok(raw) = SimDiskIoTrait::read_file(sim_disk.sim(), &xl_rel).await {
                    assert!(
                        FileMeta::load(&raw).is_ok(),
                        "corrupt xl.meta on drive {slot} after MultipartBeforeCommitRename"
                    );
                }
            }
            match prior {
                Some(v1) => {
                    assert_eq!(
                        get_bytes(&fixture, bucket, key).await.expect("prior v1 must remain intact"),
                        *v1,
                        "pre-rename crash must leave prior object v1 bit-exact"
                    );
                }
                None => {
                    let res = get_bytes(&fixture, bucket, key).await;
                    assert!(
                        res.is_err() && is_err_object_not_found(res.as_ref().unwrap_err()),
                        "pre-rename crash on fresh key must not expose partial object: {res:?}"
                    );
                }
            }

            // Retrying completion after reboot must succeed cleanly and commit full multipart payload!
            fixture
                .set_disks
                .clone()
                .complete_multipart_upload(bucket, key, &upload.upload_id, parts, &opts)
                .await
                .expect("retry complete_multipart_upload after pre-rename crash must succeed");
            assert_eq!(
                get_bytes(&fixture, bucket, key).await.expect("read retried multipart object"),
                expected,
                "retried multipart object bytes must match part1 || part2"
            );
        }
    }
    assert_eq!(
        before_rename_hits, 8,
        "fault.multipart_crashed_before_commit_rename must hit across all 4 seeds (overwrite + fresh)"
    );

    // ------------------------------------------------------------------------
    // Cutpoint B: `fault.multipart_crashed_before_cleanup` (4 seeds)
    // Post-commit crash after authoritative `rename_data` commit succeeds,
    // before stale part staging cleanup:
    //   1. Real cutpoint fires and consumes its one-shot arm.
    //   2. After ALICE power-loss reboot, newly committed multipart payload is
    //      100% durably readable (zero data loss!).
    //   3. All 4 drives have valid xl.meta and pass HighwayHash256S `verify_file`
    //      after post-crash heal.
    // ------------------------------------------------------------------------
    let mut before_cleanup_hits = 0usize;
    for &seed in &[0x4D50_0101_u64, 0x4D50_0102_u64, 0x4D50_0103_u64, 0x4D50_0104_u64] {
        let fixture = make_dst_sim_set_disks(seed, 4, 2, None)
            .await
            .expect("dst sim SetDisks for multipart pre-cleanup cutpoint");
        for sim in &fixture.sim_disks {
            sim.set_crash_semantics(CrashSemantics::DirtySubsetAndSectorTear);
        }
        let bucket = "dst-mp-before-cleanup";
        fixture
            .set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make_bucket");

        let key = format!("mp/committed-before-cleanup-{seed:x}.bin");
        let part1 = deterministic_payload(seed ^ 0x33, &key, 5 * 1024 * 1024);
        let part2 = deterministic_payload(seed ^ 0x44, &key, 98_304);
        let mut expected = Vec::with_capacity(part1.len() + part2.len());
        expected.extend_from_slice(&part1);
        expected.extend_from_slice(&part2);

        let upload = fixture
            .set_disks
            .new_multipart_upload(bucket, &key, &opts)
            .await
            .expect("new_multipart_upload");
        let mut r1 = PutObjReader::from_vec(part1);
        let p1 = fixture
            .set_disks
            .put_object_part(bucket, &key, &upload.upload_id, 1, &mut r1, &opts)
            .await
            .expect("put part 1");
        let mut r2 = PutObjReader::from_vec(part2);
        let p2 = fixture
            .set_disks
            .put_object_part(bucket, &key, &upload.upload_id, 2, &mut r2, &opts)
            .await
            .expect("put part 2");
        let parts = vec![
            CompletePart {
                part_num: 1,
                etag: p1.etag,
                ..Default::default()
            },
            CompletePart {
                part_num: 2,
                etag: p2.etag,
                ..Default::default()
            },
        ];

        // Arm REAL ECStore cutpoint `MultipartAfterCommitBeforeCleanup`.
        fixture
            .crash_registry
            .arm(CrashPoint::MultipartAfterCommitBeforeCleanup, &key);
        let crashed = fixture
            .set_disks
            .clone()
            .complete_multipart_upload(bucket, &key, &upload.upload_id, parts, &opts)
            .await;
        assert!(
            crashed.is_err(),
            "seed={seed:#x}: MultipartAfterCommitBeforeCleanup must interrupt complete_multipart_upload"
        );
        assert!(
            !fixture
                .crash_registry
                .take_if_armed(CrashPoint::MultipartAfterCommitBeforeCleanup, &key),
            "seed={seed:#x}: real ECStore MultipartAfterCommitBeforeCleanup cutpoint must have fired"
        );
        before_cleanup_hits += 1;

        // Simulate abrupt ALICE power loss right after commit before cleanup.
        fixture.crash_and_reboot_all();

        // Newly committed multipart object MUST survive power loss 100% bit-exact!
        assert_eq!(
            get_bytes(&fixture, bucket, &key)
                .await
                .expect("committed multipart object must survive pre-cleanup power loss"),
            expected,
            "seed={seed:#x}: committed multipart payload must be bit-exact after pre-cleanup crash"
        );

        // Post-crash heal converges cleanly and every drive verifies both parts!
        let (_heal_item, heal_err) = fixture
            .set_disks
            .heal_object(
                bucket,
                &key,
                "",
                &HealOpts {
                    scan_mode: HealScanMode::Deep,
                    remove: true,
                    ..Default::default()
                },
            )
            .await
            .expect("post-crash heal_object");
        assert!(heal_err.is_none(), "post-crash heal error: {heal_err:?}");

        for (slot, disk) in fixture.disks.iter().enumerate() {
            let fi = disk
                .read_version("", bucket, &key, "", &ReadOptions::default())
                .await
                .expect("xl.meta readable on all drives after pre-cleanup crash");
            let check = disk
                .verify_file(bucket, &key, &fi)
                .await
                .expect("verify_file on committed multipart object");
            assert_eq!(
                check.results,
                vec![CHECK_PART_SUCCESS, CHECK_PART_SUCCESS],
                "drive {slot} must pass HighwayHash256S verification for both parts"
            );
        }
    }
    assert_eq!(
        before_cleanup_hits, 4,
        "fault.multipart_crashed_before_cleanup must hit across all 4 seeds"
    );
}

// ============================================================================
// Test 6: 4-drive EC:2 2+2 split generation resolution + versioned PUTs with
//         `x-amz-tagging` metadata surviving `crash_and_reboot_all()`
//         (PR #9892 Items 6 & 7)
// ============================================================================
#[tokio::test]
async fn dst_prod_test6_ec2_split_generation_and_versioned_tagging_across_reboot() {
    use rustfs_utils::http::headers::AMZ_OBJECT_TAGGING;
    use std::collections::HashMap;

    for &seed in &[0xEC20_0001_u64, 0xEC20_0002_u64, 0xEC20_0003_u64] {
        let fixture = make_dst_sim_set_disks(seed, 4, 2, None)
            .await
            .expect("dst sim 4-drive EC:2 SetDisks should initialize");
        for sim in &fixture.sim_disks {
            sim.set_crash_semantics(CrashSemantics::DirtySubsetAndSectorTear);
        }

        let bucket = "dst-ec2-split-tagging";
        fixture
            .set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make_bucket");

        // Part A: 4-drive EC:2 2+2 split generation (`drives 0,1 = V1`, `drives 2,3 = V2`)
        // across both inline and multi-block non-inline objects.
        for (label, key, v1_len, v2_len) in [
            ("inline", "split/inline.bin", 6144usize, 6201usize),
            ("non-inline", "split/erasure.bin", BLOCK_SIZE_V2 + 16_384, BLOCK_SIZE_V2 + 24_576),
        ] {
            let v1 = deterministic_payload(seed ^ 0x101, key, v1_len);
            let v2 = deterministic_payload(seed ^ 0x202, key, v2_len);

            put_bytes(&fixture, bucket, key, &v1).await.expect("put V1");
            let xl_rel = format!("{bucket}/{key}/{STORAGE_FORMAT_FILE}");
            let mut v1_snapshots = Vec::with_capacity(2);
            for slot in 0..2 {
                let xl = SimDiskIoTrait::read_file(fixture.sim_disks[slot].sim(), &xl_rel)
                    .await
                    .expect("read V1 xl.meta");
                let part = if let Some(part_rel) = find_part1_rel_path(&fixture, slot, bucket, key) {
                    let bytes = SimDiskIoTrait::read_file(fixture.sim_disks[slot].sim(), &part_rel)
                        .await
                        .expect("read V1 part.1");
                    Some((part_rel, bytes))
                } else {
                    None
                };
                v1_snapshots.push((xl, part));
            }

            // Ensure strictly newer modification timestamp for V2.
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            put_bytes(&fixture, bucket, key, &v2).await.expect("put V2");

            // Restore V1 on drives 0..2 while keeping V2 on drives 2..4 (exact 2+2 split).
            for (slot, (xl, part)) in v1_snapshots.into_iter().enumerate() {
                let sim = fixture.sim_disks[slot].sim();
                SimDiskIoTrait::write_file(sim, &xl_rel, xl)
                    .await
                    .expect("restore V1 xl.meta");
                SimDiskIoTrait::fsync_file(sim, &xl_rel).await.expect("fsync V1 xl.meta");
                if let Some((part_rel, part_bytes)) = part {
                    if let Some((parent, _)) = part_rel.rsplit_once('/') {
                        SimDiskIoTrait::create_dir_all(sim, parent)
                            .await
                            .expect("recreate V1 part dir");
                    }
                    SimDiskIoTrait::write_file(sim, &part_rel, part_bytes)
                        .await
                        .expect("restore V1 part.1");
                    SimDiskIoTrait::fsync_file(sim, &part_rel).await.expect("fsync V1 part.1");
                }
                let obj_dir = format!("{bucket}/{key}");
                SimDiskIoTrait::fsync_dir(sim, &obj_dir).await.expect("fsync obj dir");
            }

            // Full ALICE power-loss reboot clears caches and exercises cold 2+2 quorum resolution.
            fixture.crash_and_reboot_all();

            let observed = get_bytes(&fixture, bucket, key)
                .await
                .unwrap_or_else(|e| panic!("seed={seed:#x} {label}: 2+2 split GET failed: {e:?}"));
            assert_eq!(
                observed, v2,
                "seed={seed:#x} {label}: EC:2 2+2 split must serve newer generation V2, not stale V1"
            );
            let info = fixture
                .set_disks
                .get_object_info(bucket, key, &ObjectOptions::default())
                .await
                .expect("HEAD on 2+2 split");
            assert_eq!(info.size as usize, v2.len());

            // Heal converges drives 0..2 to V2 so taking drives 2..4 offline still serves V2.
            let (_, heal_err) = fixture
                .set_disks
                .heal_object(
                    bucket,
                    key,
                    "",
                    &HealOpts {
                        scan_mode: HealScanMode::Deep,
                        remove: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("heal 2+2 split");
            assert!(heal_err.is_none(), "heal 2+2 split error: {heal_err:?}");

            fixture.sim_disks[2].set_online(false);
            fixture.sim_disks[3].set_online(false);
            fixture.invalidate_set_caches();
            assert_eq!(
                get_bytes(&fixture, bucket, key)
                    .await
                    .expect("degraded read from healed drives 0..2"),
                v2
            );
            fixture.sim_disks[2].set_online(true);
            fixture.sim_disks[3].set_online(true);
            fixture.invalidate_set_caches();
        }

        // Part B: Versioned PUTs carrying `X-Amz-Tagging` metadata survive `crash_and_reboot_all()`.
        let tagged_key = "tagged/versioned-report.bin";
        let v1_body = deterministic_payload(seed ^ 0x303, "tagged-v1", 8192);
        let v2_body = deterministic_payload(seed ^ 0x404, "tagged-v2", BLOCK_SIZE_V2 + 8192);
        let v1_tags = "env=prod&tier=gold";
        let v2_tags = "env=staging";

        let mut v1_opts = tail_drained_opts();
        v1_opts.versioned = true;
        v1_opts.user_defined = HashMap::from([(AMZ_OBJECT_TAGGING.to_string(), v1_tags.to_string())]);
        let mut r1 = PutObjReader::from_vec(v1_body.clone());
        let v1_info = fixture
            .set_disks
            .put_object(bucket, tagged_key, &mut r1, &v1_opts)
            .await
            .expect("put tagged v1");
        let v1_id = v1_info.version_id.expect("versioned v1 must have a UUID").to_string();

        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let mut v2_opts = tail_drained_opts();
        v2_opts.versioned = true;
        v2_opts.user_defined = HashMap::from([(AMZ_OBJECT_TAGGING.to_string(), v2_tags.to_string())]);
        let mut r2 = PutObjReader::from_vec(v2_body.clone());
        let v2_info = fixture
            .set_disks
            .put_object(bucket, tagged_key, &mut r2, &v2_opts)
            .await
            .expect("put tagged v2");
        let v2_id = v2_info.version_id.expect("versioned v2 must have a UUID").to_string();
        assert_ne!(v1_id, v2_id);

        // Trigger full-cluster ALICE power-loss reboot!
        fixture.crash_and_reboot_all();

        for (phase, offline_pair) in [
            ("post-reboot-all-online", None),
            ("post-reboot-degraded-ec2", Some((0usize, 2usize))),
        ] {
            if let Some((d0, d1)) = offline_pair {
                fixture.sim_disks[d0].set_online(false);
                fixture.sim_disks[d1].set_online(false);
                fixture.invalidate_set_caches();
            }

            for (vid, expected_tags, expected_body) in [
                (Some(v1_id.as_str()), v1_tags, &v1_body),
                (Some(v2_id.as_str()), v2_tags, &v2_body),
                (None, v2_tags, &v2_body),
            ] {
                let read_opts = ObjectOptions {
                    version_id: vid.map(str::to_string),
                    versioned: true,
                    ..Default::default()
                };
                let mut reader = fixture
                    .set_disks
                    .get_object_reader(bucket, tagged_key, None, HeaderMap::new(), &read_opts)
                    .await
                    .unwrap_or_else(|e| panic!("seed={seed:#x} {phase} vid={vid:?}: get_object_reader failed: {e:?}"));
                assert_eq!(
                    reader.object_info.user_tags.as_str(),
                    expected_tags,
                    "seed={seed:#x} {phase} vid={vid:?}: GET reader lost x-amz-tagging metadata after reboot"
                );
                let mut got_body = Vec::new();
                reader.stream.read_to_end(&mut got_body).await.expect("read tagged stream");
                assert_eq!(&got_body, expected_body);

                let head = fixture
                    .set_disks
                    .get_object_info(bucket, tagged_key, &read_opts)
                    .await
                    .expect("versioned HEAD after reboot");
                assert_eq!(
                    head.user_tags.as_str(),
                    expected_tags,
                    "seed={seed:#x} {phase} vid={vid:?}: HEAD lost x-amz-tagging metadata after reboot"
                );

                let fetched_tags = fixture
                    .set_disks
                    .get_object_tags(bucket, tagged_key, &read_opts)
                    .await
                    .expect("get_object_tags after reboot");
                assert_eq!(fetched_tags, expected_tags);
            }

            if let Some((d0, d1)) = offline_pair {
                fixture.sim_disks[d0].set_online(true);
                fixture.sim_disks[d1].set_online(true);
                fixture.invalidate_set_caches();
            }
        }
    }
}

// ============================================================================
// Test 7: Deterministic multi-seed `SetDisks::delete_objects` exercising
//         duplicate keys, Object-Lock / degraded `< W` error preservation,
//         warm metadata cache coherence, and post-reboot consistency
//         (PRs #9892-B4, #9707-B5, #9893-B2)
// ============================================================================
#[tokio::test]
async fn dst_prod_test7_degraded_bulk_delete_duplicate_keys_and_cache_coherence() {
    use rustfs_filemeta::metadata_keys;
    use std::collections::HashMap;
    use time::OffsetDateTime;

    for &seed in &[0xDE1E_0001_u64, 0xDE1E_0002_u64, 0xDE1E_0003_u64] {
        let fixture = make_dst_sim_set_disks(seed, 4, 2, None)
            .await
            .expect("dst sim 4-drive SetDisks should initialize");
        for sim in &fixture.sim_disks {
            sim.set_crash_semantics(CrashSemantics::DirtySubsetAndSectorTear);
        }

        let bucket = "dst-bulk-delete-coherence";
        fixture
            .set_disks
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make_bucket");

        let retain_until = (OffsetDateTime::now_utc() + time::Duration::days(30))
            .format(&time::format_description::well_known::Rfc3339)
            .expect("format future retain-until");
        let compliance_meta = || {
            HashMap::from([
                (metadata_keys::OBJECT_LOCK_MODE.to_string(), "COMPLIANCE".to_string()),
                (metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(), retain_until.clone()),
            ])
        };

        // Seed COMPLIANCE-retained + unlocked objects across versioned and unversioned shapes.
        let locked_key = "lock/compliance.bin";
        let locked_body = deterministic_payload(seed ^ 0x11, locked_key, 4096);
        let mut locked_put_opts = tail_drained_opts();
        locked_put_opts.versioned = true;
        locked_put_opts.user_defined = compliance_meta();
        let locked_vid = fixture
            .set_disks
            .put_object(bucket, locked_key, &mut PutObjReader::from_vec(locked_body.clone()), &locked_put_opts)
            .await
            .expect("put locked object")
            .version_id
            .expect("versioned locked object must have a UUID");

        let plain_key = "lock/plain.bin";
        let plain_body = deterministic_payload(seed ^ 0x22, plain_key, 4096);
        let mut ver_put_opts = tail_drained_opts();
        ver_put_opts.versioned = true;
        let plain_vid = fixture
            .set_disks
            .put_object(bucket, plain_key, &mut PutObjReader::from_vec(plain_body.clone()), &ver_put_opts)
            .await
            .expect("put plain object")
            .version_id
            .expect("versioned plain object must have a UUID");

        let mixed_key = "lock/mixed.bin";
        let mixed_v1_body = deterministic_payload(seed ^ 0x33, "mixed-v1", 6144);
        let mixed_v2_body = deterministic_payload(seed ^ 0x44, "mixed-v2", 6144);
        let mixed_locked_v1 = fixture
            .set_disks
            .put_object(bucket, mixed_key, &mut PutObjReader::from_vec(mixed_v1_body.clone()), &locked_put_opts)
            .await
            .expect("put mixed locked v1")
            .version_id
            .expect("mixed locked v1 UUID");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let mixed_unlocked_v2 = fixture
            .set_disks
            .put_object(bucket, mixed_key, &mut PutObjReader::from_vec(mixed_v2_body.clone()), &ver_put_opts)
            .await
            .expect("put mixed unlocked v2")
            .version_id
            .expect("mixed unlocked v2 UUID");

        let batch_delete_opts = dst_object_options;

        // Phase A: Take 2 of 4 drives offline (`2 online >= R=2, < W=3`).
        // Object-Lock COMPLIANCE rejection MUST remain `PrefixAccessDenied` and NEVER be clobbered
        // to `ErasureWriteQuorum` / `InsufficientWriteQuorum`.
        fixture.sim_disks[0].set_online(false);
        fixture.sim_disks[1].set_online(false);
        fixture.invalidate_set_caches();

        let degraded_targets = vec![
            ObjectToDelete {
                object_name: locked_key.to_string(),
                version_id: Some(locked_vid),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: plain_key.to_string(),
                version_id: Some(plain_vid),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: mixed_key.to_string(),
                version_id: Some(mixed_locked_v1),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: mixed_key.to_string(),
                version_id: Some(mixed_unlocked_v2),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: mixed_key.to_string(),
                version_id: Some(mixed_locked_v1),
                ..Default::default()
            },
        ];
        let (_deleted_degraded, degraded_errs) = fixture
            .set_disks
            .delete_objects(bucket, degraded_targets, batch_delete_opts())
            .await;

        for locked_slot in [0usize, 2, 4] {
            assert!(
                matches!(degraded_errs[locked_slot], Some(EcstoreError::PrefixAccessDenied(_, _))),
                "seed={seed:#x} slot {locked_slot}: COMPLIANCE-retained object below write quorum must preserve PrefixAccessDenied, got: {:?}",
                degraded_errs[locked_slot]
            );
        }
        for unlocked_slot in [1usize, 3] {
            let err = degraded_errs[unlocked_slot]
                .as_ref()
                .expect("unlocked entry cannot commit below write quorum (2/4 online)");
            assert!(
                !matches!(err, EcstoreError::PrefixAccessDenied(_, _)),
                "seed={seed:#x} slot {unlocked_slot}: unlocked entry must report quorum error, not PrefixAccessDenied: {err:?}"
            );
        }

        // All objects remain readable at degraded read quorum R=2.
        let mut locked_reader = fixture
            .set_disks
            .get_object_reader(
                bucket,
                locked_key,
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    version_id: Some(locked_vid.to_string()),
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("locked object must stay readable at R=2");
        let mut got_locked = Vec::new();
        locked_reader.stream.read_to_end(&mut got_locked).await.expect("read locked");
        assert_eq!(got_locked, locked_body);

        // Phase B: Bring drives back online; verify mixed locked/unlocked batch on a fresh key
        // deletes ONLY unlocked v2 while preserving locked v1, AND verify duplicate-key bulk
        // delete invalidates warm metadata caches immediately.
        fixture.sim_disks[0].set_online(true);
        fixture.sim_disks[1].set_online(true);
        fixture.invalidate_set_caches();

        let mixed_healthy_key = "lock/mixed-healthy.bin";
        let healthy_v1_body = deterministic_payload(seed ^ 0x35, "healthy-mixed-v1", 6144);
        let healthy_v2_body = deterministic_payload(seed ^ 0x45, "healthy-mixed-v2", 6144);
        let healthy_locked_v1 = fixture
            .set_disks
            .put_object(
                bucket,
                mixed_healthy_key,
                &mut PutObjReader::from_vec(healthy_v1_body.clone()),
                &locked_put_opts,
            )
            .await
            .expect("put healthy mixed locked v1")
            .version_id
            .expect("healthy mixed locked v1 UUID");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let healthy_unlocked_v2 = fixture
            .set_disks
            .put_object(bucket, mixed_healthy_key, &mut PutObjReader::from_vec(healthy_v2_body), &ver_put_opts)
            .await
            .expect("put healthy mixed unlocked v2")
            .version_id
            .expect("healthy mixed unlocked v2 UUID");

        let mixed_targets = vec![
            ObjectToDelete {
                object_name: mixed_healthy_key.to_string(),
                version_id: Some(healthy_locked_v1),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: mixed_healthy_key.to_string(),
                version_id: Some(healthy_unlocked_v2),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: mixed_healthy_key.to_string(),
                version_id: Some(healthy_locked_v1),
                ..Default::default()
            },
        ];
        let (_mixed_deleted, mixed_errs) = fixture
            .set_disks
            .delete_objects(bucket, mixed_targets, batch_delete_opts())
            .await;
        assert!(matches!(mixed_errs[0], Some(EcstoreError::PrefixAccessDenied(_, _))));
        assert!(mixed_errs[1].is_none(), "unlocked v2 must delete cleanly: {:?}", mixed_errs[1]);
        assert!(matches!(mixed_errs[2], Some(EcstoreError::PrefixAccessDenied(_, _))));

        let v2_after = fixture
            .set_disks
            .get_object_info(
                bucket,
                mixed_healthy_key,
                &ObjectOptions {
                    version_id: Some(healthy_unlocked_v2.to_string()),
                    versioned: true,
                    ..Default::default()
                },
            )
            .await;
        assert!(
            v2_after.is_err()
                && (is_err_object_not_found(v2_after.as_ref().unwrap_err())
                    || is_err_version_not_found(v2_after.as_ref().unwrap_err())),
            "deleted unlocked v2 must be immediately absent: {v2_after:?}"
        );
        let mut healthy_v1_reader = fixture
            .set_disks
            .get_object_reader(
                bucket,
                mixed_healthy_key,
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    version_id: Some(healthy_locked_v1.to_string()),
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("COMPLIANCE-locked v1 must survive sibling unlocked v2 deletion");
        let mut got_healthy_v1 = Vec::new();
        healthy_v1_reader
            .stream
            .read_to_end(&mut got_healthy_v1)
            .await
            .expect("read healthy locked v1");
        assert_eq!(got_healthy_v1, healthy_v1_body);

        // Warm metadata cache for duplicate-key bulk delete targets (inline + erasure-coded + versioned).
        let dup_inline_key = "dup/inline-hotkey.bin";
        let dup_erasure_key = "dup/erasure-hotkey.bin";
        put_bytes(
            &fixture,
            bucket,
            dup_inline_key,
            &deterministic_payload(seed ^ 0x55, dup_inline_key, 4096),
        )
        .await
        .expect("put dup inline");
        put_bytes(
            &fixture,
            bucket,
            dup_erasure_key,
            &deterministic_payload(seed ^ 0x66, dup_erasure_key, BLOCK_SIZE_V2 + 8192),
        )
        .await
        .expect("put dup erasure");
        assert!(get_bytes(&fixture, bucket, dup_inline_key).await.is_ok());
        assert!(get_bytes(&fixture, bucket, dup_erasure_key).await.is_ok());

        let mut dup_targets = Vec::with_capacity(12);
        for _ in 0..8 {
            dup_targets.push(ObjectToDelete {
                object_name: dup_inline_key.to_string(),
                ..Default::default()
            });
        }
        for _ in 0..4 {
            dup_targets.push(ObjectToDelete {
                object_name: dup_erasure_key.to_string(),
                ..Default::default()
            });
        }
        let (_dup_deleted, dup_errs) = fixture
            .set_disks
            .delete_objects(bucket, dup_targets, batch_delete_opts())
            .await;
        assert!(
            dup_errs.iter().all(Option::is_none),
            "duplicate-key bulk delete must succeed cleanly: {dup_errs:?}"
        );

        // Immediate cache coherence WITHOUT calling `invalidate_set_caches()`!
        for deleted_key in [dup_inline_key, dup_erasure_key] {
            let res = get_bytes(&fixture, bucket, deleted_key).await;
            assert!(
                res.is_err() && is_err_object_not_found(res.as_ref().unwrap_err()),
                "seed={seed:#x}: warm metadata cache must be invalidated immediately after duplicate bulk delete for {deleted_key}, got: {res:?}"
            );
        }

        // Versioned duplicate explicit-version + delete-marker removal cache coherence.
        let ver_key = "dup/versioned-hotkey.bin";
        let ver_v1_body = deterministic_payload(seed ^ 0x77, "ver-v1", 4096);
        let ver_v2_body = deterministic_payload(seed ^ 0x88, "ver-v2", BLOCK_SIZE_V2 + 4096);
        let ver_v1 = fixture
            .set_disks
            .put_object(bucket, ver_key, &mut PutObjReader::from_vec(ver_v1_body), &ver_put_opts)
            .await
            .expect("put ver v1")
            .version_id
            .expect("ver v1 UUID");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let ver_v2 = fixture
            .set_disks
            .put_object(bucket, ver_key, &mut PutObjReader::from_vec(ver_v2_body.clone()), &ver_put_opts)
            .await
            .expect("put ver v2")
            .version_id
            .expect("ver v2 UUID");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let mut marker_del_opts = dst_object_options();
        marker_del_opts.versioned = true;
        let marker_info = fixture
            .set_disks
            .delete_object(bucket, ver_key, marker_del_opts)
            .await
            .expect("create delete marker");
        assert!(marker_info.delete_marker);
        let marker_vid = marker_info.version_id.expect("delete marker UUID");

        let ver_batch = vec![
            ObjectToDelete {
                object_name: ver_key.to_string(),
                version_id: Some(ver_v1),
                ..Default::default()
            },
            ObjectToDelete {
                object_name: ver_key.to_string(),
                version_id: Some(marker_vid),
                ..Default::default()
            },
        ];
        let (_ver_deleted, ver_errs) = fixture.set_disks.delete_objects(bucket, ver_batch, batch_delete_opts()).await;
        assert!(
            ver_errs.iter().all(Option::is_none),
            "version + delete-marker batch delete must succeed: {ver_errs:?}"
        );
        // Immediate visibility WITHOUT cache invalidation: removing marker exposes v2 as latest.
        assert_eq!(get_bytes(&fixture, bucket, ver_key).await.expect("v2 exposed immediately"), ver_v2_body);

        // Phase C: Full ALICE power-loss reboot & post-reboot physical integrity audit!
        fixture.crash_and_reboot_all();

        let post_locked = fixture
            .set_disks
            .get_object_reader(
                bucket,
                locked_key,
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    version_id: Some(locked_vid.to_string()),
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("locked object must survive ALICE reboot");
        let mut post_locked_buf = Vec::new();
        post_locked
            .stream
            .take(u64::MAX)
            .read_to_end(&mut post_locked_buf)
            .await
            .expect("read post-reboot locked object");
        assert_eq!(post_locked_buf, locked_body);

        assert_eq!(
            get_bytes(&fixture, bucket, ver_key)
                .await
                .expect("surviving v2 must remain bit-exact after ALICE reboot"),
            ver_v2_body
        );
        let post_v1 = fixture
            .set_disks
            .get_object_info(
                bucket,
                ver_key,
                &ObjectOptions {
                    version_id: Some(ver_v1.to_string()),
                    versioned: true,
                    ..Default::default()
                },
            )
            .await;
        assert!(
            post_v1.is_err()
                && (is_err_object_not_found(post_v1.as_ref().unwrap_err())
                    || is_err_version_not_found(post_v1.as_ref().unwrap_err())),
            "purged v1 must remain absent after ALICE reboot"
        );
        for deleted_key in [dup_inline_key, dup_erasure_key] {
            let res = get_bytes(&fixture, bucket, deleted_key).await;
            assert!(
                res.is_err() && is_err_object_not_found(res.as_ref().unwrap_err()),
                "deleted key {deleted_key} must stay absent after ALICE reboot"
            );
        }

        // Audit every drive's `xl.meta` and physical shards for surviving objects.
        for (slot, disk) in fixture.disks.iter().enumerate() {
            let xl_rel = format!("{bucket}/{ver_key}/{STORAGE_FORMAT_FILE}");
            let raw = SimDiskIoTrait::read_file(fixture.sim_disks[slot].sim(), &xl_rel)
                .await
                .expect("xl.meta must exist on every drive for surviving ver_key");
            assert!(FileMeta::load(&raw).is_ok(), "corrupt xl.meta on drive {slot}");

            let fi = disk
                .read_version("", bucket, ver_key, &ver_v2.to_string(), &ReadOptions::default())
                .await
                .expect("read_version for surviving v2");
            let check = disk.verify_file(bucket, ver_key, &fi).await.expect("verify_file");
            assert_eq!(check.results, vec![CHECK_PART_SUCCESS]);
        }
    }
}
