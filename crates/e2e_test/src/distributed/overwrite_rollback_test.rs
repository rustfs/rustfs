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

//! Distributed `3x2` (6-drive, `EC:3`, `R=3, W=4`) E2E coverage for unversioned
//! overwrite rollback, multi-node incarnation-scoped admin heal, and
//! linearizability fail-closed guards (PR #9892-B1 / #9892-B2).

use super::harness::{
    TestResult, get_object_bytes, payload_for, put_object, s3_probe_client, s3_probe_error_code, unique_bucket, wait_for_ready,
    wait_until,
};
use crate::chaos::{census_object_version_on_disk, start_root_heal_when_control_ready};
use crate::common::{ClusterTopology, RustFSTestClusterEnvironment, init_logging};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::Duration;
use uuid::Uuid;

const XL_META_FILE: &str = "xl.meta";
const XL_META_BACKUP_FILE: &str = "xl.meta.bkp";
const OVERWRITE_ABORT_RECEIPT_FILE: &str = "xl.meta.overwrite-aborted";

struct ThreeByTwoCluster {
    cluster: RustFSTestClusterEnvironment,
}

impl ThreeByTwoCluster {
    async fn start() -> TestResult<Self> {
        let mut cluster = RustFSTestClusterEnvironment::with_topology(ClusterTopology::single_pool_multidrive(3, 2)).await?;
        for (key, value) in [
            ("NO_PROXY", "127.0.0.1,localhost"),
            ("HTTP_PROXY", ""),
            ("HTTPS_PROXY", ""),
            ("RUSTFS_STORAGE_CLASS_STANDARD", "EC:3"),
            ("RUSTFS_HEAL_ENABLED", "true"),
            ("RUSTFS_HEAL_AUTO_HEAL_ENABLE", "false"),
            ("RUSTFS_HEAL_MRF_ENABLE", "false"),
            ("RUSTFS_SCANNER_ENABLED", "false"),
        ] {
            cluster.set_env(key, value);
        }
        cluster.start().await?;
        wait_for_ready(&cluster).await?;
        Ok(Self { cluster })
    }

    fn drive_paths(&self) -> Vec<PathBuf> {
        self.cluster
            .nodes
            .iter()
            .flat_map(|node| node.data_dirs.iter().map(PathBuf::from))
            .collect()
    }

    async fn stop_all_gracefully(&mut self) -> TestResult {
        for node_idx in 0..self.cluster.nodes.len() {
            self.cluster.stop_node_gracefully(node_idx).await?;
        }
        Ok(())
    }

    async fn restart_all(&mut self) -> TestResult {
        self.cluster.start().await?;
        wait_for_ready(&self.cluster).await?;
        Ok(())
    }
}

impl Drop for ThreeByTwoCluster {
    fn drop(&mut self) {
        self.cluster.stop();
    }
}

#[derive(Clone)]
struct DriveGenSnapshot {
    xl_meta: Vec<u8>,
    data_dir: Uuid,
    part1: Vec<u8>,
}

fn snapshot_generation(drives: &[PathBuf], bucket: &str, key: &str) -> TestResult<Vec<DriveGenSnapshot>> {
    let mut out = Vec::with_capacity(drives.len());
    for (idx, drive) in drives.iter().enumerate() {
        let obj_dir = drive.join(bucket).join(key);
        let xl_meta = std::fs::read(obj_dir.join(XL_META_FILE))
            .map_err(|err| format!("drive {idx}: failed to read {XL_META_FILE} for {bucket}/{key}: {err}"))?;
        let fm = rustfs_filemeta::FileMeta::load(&xl_meta)?;
        let data_dir = fm
            .find_unshared_data_dir_for_version(Some(Uuid::nil()))
            .ok_or_else(|| format!("drive {idx}: expected non-inline data_dir for {bucket}/{key}"))?;
        let part1 = std::fs::read(obj_dir.join(data_dir.to_string()).join("part.1"))
            .map_err(|err| format!("drive {idx}: failed to read {data_dir}/part.1 for {bucket}/{key}: {err}"))?;
        out.push(DriveGenSnapshot {
            xl_meta,
            data_dir,
            part1,
        });
    }
    Ok(out)
}

fn write_live_snapshot(drive: &Path, bucket: &str, key: &str, snap: &DriveGenSnapshot) -> TestResult {
    let obj_dir = drive.join(bucket).join(key);
    if obj_dir.exists() {
        std::fs::remove_dir_all(&obj_dir)?;
    }
    let part_dir = obj_dir.join(snap.data_dir.to_string());
    std::fs::create_dir_all(&part_dir)?;
    std::fs::write(obj_dir.join(XL_META_FILE), &snap.xl_meta)?;
    std::fs::write(part_dir.join("part.1"), &snap.part1)?;
    Ok(())
}

fn overwrite_abort_receipt(live_xl_meta: &[u8], backup_xl_meta: &[u8]) -> [u8; 64] {
    let mut receipt = [0u8; 64];
    receipt[..32].copy_from_slice(&Sha256::digest(live_xl_meta));
    receipt[32..].copy_from_slice(&Sha256::digest(backup_xl_meta));
    receipt
}

fn stage_backup_snapshot(
    drive: &Path,
    bucket: &str,
    key: &str,
    snap: &DriveGenSnapshot,
    live_xl_meta_for_receipt: Option<&[u8]>,
) -> TestResult<(PathBuf, Option<PathBuf>)> {
    let obj_dir = drive.join(bucket).join(key);
    let rollback_dir = obj_dir.join(snap.data_dir.to_string());
    std::fs::create_dir_all(&rollback_dir)?;
    std::fs::write(rollback_dir.join("part.1"), &snap.part1)?;
    let bkp_path = rollback_dir.join(XL_META_BACKUP_FILE);
    std::fs::write(&bkp_path, &snap.xl_meta)?;
    let receipt_path = if let Some(live_xl_meta) = live_xl_meta_for_receipt {
        let path = rollback_dir.join(OVERWRITE_ABORT_RECEIPT_FILE);
        std::fs::write(&path, overwrite_abort_receipt(live_xl_meta, &snap.xl_meta))?;
        Some(path)
    } else {
        None
    };
    Ok((bkp_path, receipt_path))
}

fn assert_read_quorum_fail_closed(error: &(dyn std::error::Error + Send + Sync + 'static), context: &str) {
    let code = s3_probe_error_code(error);
    assert!(
        matches!(code, Some("ServiceUnavailable" | "SlowDown" | "SlowDownRead" | "InternalError")),
        "{context}: expected fail-closed read-quorum/availability error, got code={code:?} err={error:?}"
    );
}

#[tokio::test]
async fn three_by_two_unversioned_overwrite_split_admin_heal_and_linearizability_fencing() -> TestResult {
    init_logging();

    let mut env = ThreeByTwoCluster::start().await?;
    let drives = env.drive_paths();
    assert_eq!(drives.len(), 6, "3x2 topology must expose 6 physical drives");

    let bucket = unique_bucket("overwrite-rollback-3x2");
    env.cluster.create_test_bucket(&bucket).await?;
    let writer = s3_probe_client(&env.cluster.create_s3_client(0)?);

    // ------------------------------------------------------------------------
    // (a) Multi-node incarnation-scoped admin heal on a 3x2 interrupted
    //     overwrite split (`9892-B2`):
    //     Node 0 (drives 0..2): V2 (2 live witnesses)
    //     Node 1 (drives 2..4): uncommitted V3 (< W=4) + preserved V2 xl.meta.bkp
    //     Node 2 (drives 4..6): stale V1
    //     GET resolves V2 immediately; admin heal converges all 6 drives to V2
    //     and consumes all preserved rollback backups across nodes.
    // ------------------------------------------------------------------------
    let key_a = "split/admin-heal-v2.bin";
    // 600 KiB ensures each data shard exceeds the 128 KiB inline block threshold
    // (on both EC:3 with 3 data shards and EC:2 with 4 data shards), producing
    // external data_dir directories without requiring environment overrides.
    let a_v1 = payload_for("a-v1", 600 * 1024 + 137);
    let a_v2 = payload_for("a-v2", 600 * 1024 + 151);
    let a_v3 = payload_for("a-v3", 600 * 1024 + 173);

    put_object(&writer, &bucket, key_a, a_v1).await?;
    let a_v1_snaps = snapshot_generation(&drives, &bucket, key_a)?;

    tokio::time::sleep(Duration::from_millis(25)).await;
    put_object(&writer, &bucket, key_a, a_v2.clone()).await?;
    let a_v2_snaps = snapshot_generation(&drives, &bucket, key_a)?;

    tokio::time::sleep(Duration::from_millis(25)).await;
    put_object(&writer, &bucket, key_a, a_v3).await?;
    let a_v3_snaps = snapshot_generation(&drives, &bucket, key_a)?;

    // Stage snapshots for subcases (b) and (c) while the cluster is running so
    // all three splits can be installed cleanly during one coordinated stop/start cycle.
    //
    // (b) Clock-skew unwitnessed backup fail-closed (`9892-B1`):
    //     Timestamps satisfy T1 < T_skew < T2.
    //     Node 0 (drives 0..2): live V_skew (T_skew) + backup V2 (T2 > T_skew, backward clock skew)
    //     Node 1 (drives 2..4): live V2 (T2, max live mod_time, count 2 < W=4) + stale backup V1 (T1)
    //     Node 2 (drives 4..6): live V1 (T1)
    //     V2 could have committed on drives 0..4 before clock-skewed V_skew overwrote 0..2;
    //     neither GET nor heal may roll back V2 to stale V1.
    let key_b = "split/clock-skew-unwitnessed-bkp.bin";
    let b_v1 = payload_for("b-v1", 600 * 1024 + 193);
    let b_vskew = payload_for("b-vskew", 600 * 1024 + 211);
    let b_v2 = payload_for("b-v2", 600 * 1024 + 229);

    put_object(&writer, &bucket, key_b, b_v1).await?;
    let b_v1_snaps = snapshot_generation(&drives, &bucket, key_b)?;

    tokio::time::sleep(Duration::from_millis(25)).await;
    put_object(&writer, &bucket, key_b, b_vskew).await?;
    let b_vskew_snaps = snapshot_generation(&drives, &bucket, key_b)?;

    tokio::time::sleep(Duration::from_millis(25)).await;
    put_object(&writer, &bucket, key_b, b_v2).await?;
    let b_v2_snaps = snapshot_generation(&drives, &bucket, key_b)?;

    // (c) Consecutive failed overwrite sub-W V3 fail-closed (`9892-B1`):
    //     Timestamps satisfy T1 < T2 < T3 < T4.
    //     Node 0 (drives 0..2): live V3 (T3) + stale backup V2 (T2, 0 live witnesses!)
    //     Node 1 (drives 2..4): live V4 (T4) + backup V2 (T2, 0 live witnesses!)
    //     Node 2 (drives 4..6): live V1 (T1)
    //     Multi-step rollback of V4 and V3 to unwitnessed V2 would violate linearizability
    //     if V3 had committed on drives 0..4 before V4 landed on 2..4. Must fail closed.
    let key_c = "split/consecutive-sub-w-v3.bin";
    let c_v1 = payload_for("c-v1", 600 * 1024 + 257);
    let c_v2 = payload_for("c-v2", 600 * 1024 + 269);
    let c_v3 = payload_for("c-v3", 600 * 1024 + 281);
    let c_v4 = payload_for("c-v4", 600 * 1024 + 293);

    put_object(&writer, &bucket, key_c, c_v1).await?;
    let c_v1_snaps = snapshot_generation(&drives, &bucket, key_c)?;

    tokio::time::sleep(Duration::from_millis(25)).await;
    put_object(&writer, &bucket, key_c, c_v2).await?;
    let c_v2_snaps = snapshot_generation(&drives, &bucket, key_c)?;

    tokio::time::sleep(Duration::from_millis(25)).await;
    put_object(&writer, &bucket, key_c, c_v3).await?;
    let c_v3_snaps = snapshot_generation(&drives, &bucket, key_c)?;

    tokio::time::sleep(Duration::from_millis(25)).await;
    put_object(&writer, &bucket, key_c, c_v4).await?;
    let c_v4_snaps = snapshot_generation(&drives, &bucket, key_c)?;

    // Stop all 3 nodes and install exact on-disk split states with cold caches.
    env.stop_all_gracefully().await?;

    // Install (a): witnessed rollback backups with valid 64-byte abort receipts
    for idx in 0..2 {
        write_live_snapshot(&drives[idx], &bucket, key_a, &a_v2_snaps[idx])?;
    }
    let mut a_backup_paths = Vec::new();
    let mut a_receipt_paths = Vec::new();
    for idx in 2..4 {
        write_live_snapshot(&drives[idx], &bucket, key_a, &a_v3_snaps[idx])?;
        let (bkp_path, receipt_path) =
            stage_backup_snapshot(&drives[idx], &bucket, key_a, &a_v2_snaps[idx], Some(&a_v3_snaps[idx].xl_meta))?;
        a_backup_paths.push(bkp_path);
        a_receipt_paths.push(receipt_path.expect("witnessed subcase (a) must stage abort receipt"));
    }
    for idx in 4..6 {
        write_live_snapshot(&drives[idx], &bucket, key_a, &a_v1_snaps[idx])?;
    }

    // Install (b): unwitnessed clock-skew backups (no abort receipts)
    for idx in 0..2 {
        write_live_snapshot(&drives[idx], &bucket, key_b, &b_vskew_snaps[idx])?;
        let _ = stage_backup_snapshot(&drives[idx], &bucket, key_b, &b_v2_snaps[idx], None)?;
    }
    let mut b_v1_backup_paths = Vec::new();
    for idx in 2..4 {
        write_live_snapshot(&drives[idx], &bucket, key_b, &b_v2_snaps[idx])?;
        let (bkp_path, _) = stage_backup_snapshot(&drives[idx], &bucket, key_b, &b_v1_snaps[idx], None)?;
        b_v1_backup_paths.push(bkp_path);
    }
    for idx in 4..6 {
        write_live_snapshot(&drives[idx], &bucket, key_b, &b_v1_snaps[idx])?;
    }

    // Install (c): unwitnessed consecutive sub-W backups (no abort receipts)
    let mut c_v2_backup_paths = Vec::new();
    for idx in 0..2 {
        write_live_snapshot(&drives[idx], &bucket, key_c, &c_v3_snaps[idx])?;
        let (bkp_path, _) = stage_backup_snapshot(&drives[idx], &bucket, key_c, &c_v2_snaps[idx], None)?;
        c_v2_backup_paths.push(bkp_path);
    }
    for idx in 2..4 {
        write_live_snapshot(&drives[idx], &bucket, key_c, &c_v4_snaps[idx])?;
        let (bkp_path, _) = stage_backup_snapshot(&drives[idx], &bucket, key_c, &c_v2_snaps[idx], None)?;
        c_v2_backup_paths.push(bkp_path);
    }
    for idx in 4..6 {
        write_live_snapshot(&drives[idx], &bucket, key_c, &c_v1_snaps[idx])?;
    }

    env.restart_all().await?;

    let clients: Vec<_> = (0..3)
        .map(|i| env.cluster.create_s3_client(i).map(|c| s3_probe_client(&c)))
        .collect::<Result<_, _>>()?;

    // Verify (a): GET resolves committed V2 across nodes, then incarnation-scoped admin heal
    // converges all 6 drives to V2 and consumes all rollback backups and abort receipts.
    let pre_heal_a = get_object_bytes(&clients[2], &bucket, key_a).await?;
    assert_eq!(pre_heal_a, a_v2, "(a): GET before admin heal must serve committed V2");

    let heal_body =
        r#"{"recursive":true,"dryRun":false,"remove":false,"recreate":false,"scanMode":1,"updateParity":false,"nolock":false}"#;
    let heal_url_a = format!("{}/rustfs/admin/v3/heal/{bucket}/{key_a}?forceStart=true", env.cluster.nodes[0].url);
    start_root_heal_when_control_ready(&heal_url_a, heal_body, &env.cluster.access_key, &env.cluster.secret_key).await?;

    wait_until(
        Duration::from_secs(60),
        || async {
            if a_backup_paths.iter().any(|bkp| bkp.exists()) || a_receipt_paths.iter().any(|rcpt| rcpt.exists()) {
                return Ok(false);
            }
            for (idx, drive) in drives.iter().enumerate() {
                let census = census_object_version_on_disk(drive, &bucket, key_a, None)?;
                let expected_dir = a_v2_snaps[idx].data_dir.to_string();
                if !census.is_complete() || census.data_dir.as_deref() != Some(expected_dir.as_str()) {
                    return Ok(false);
                }
            }
            Ok(true)
        },
        "(a): multi-node incarnation-scoped admin heal converges all 6 drives to V2 and consumes backups",
    )
    .await?;

    for (node_idx, client) in clients.iter().enumerate() {
        let got = get_object_bytes(client, &bucket, key_a).await?;
        assert_eq!(got, a_v2, "(a): node {node_idx} post-heal GET must serve V2");
    }

    // Verify (b): clock-skew unwitnessed backup MUST fail closed (never resurrect stale V1).
    let read_b = get_object_bytes(&clients[2], &bucket, key_b)
        .await
        .expect_err("(b): clock-skew split must fail closed rather than rolling back V2 to V1");
    assert_read_quorum_fail_closed(read_b.as_ref(), "(b) clock-skew GET");

    for (offset, idx) in (2..4).enumerate() {
        let current_xl = std::fs::read(drives[idx].join(&bucket).join(key_b).join(XL_META_FILE))?;
        assert_eq!(
            current_xl, b_v2_snaps[idx].xl_meta,
            "(b): fail-closed read must never roll back V2 xl.meta on drive {idx}"
        );
        assert!(
            b_v1_backup_paths[offset].exists(),
            "(b): fail-closed read must leave backup untouched on drive {idx}"
        );
    }

    // Verify (c): consecutive failed overwrite sub-W V3 MUST fail closed (never resurrect unwitnessed V2).
    let read_c = get_object_bytes(&clients[2], &bucket, key_c)
        .await
        .expect_err("(c): consecutive sub-W split with unwitnessed V2 backup must fail closed");
    assert_read_quorum_fail_closed(read_c.as_ref(), "(c) consecutive sub-W V3 GET");

    for idx in 0..2 {
        let current_xl = std::fs::read(drives[idx].join(&bucket).join(key_c).join(XL_META_FILE))?;
        assert_eq!(
            current_xl, c_v3_snaps[idx].xl_meta,
            "(c): fail-closed read must never roll back V3 xl.meta on drive {idx}"
        );
    }
    for idx in 2..4 {
        let current_xl = std::fs::read(drives[idx].join(&bucket).join(key_c).join(XL_META_FILE))?;
        assert_eq!(
            current_xl, c_v4_snaps[idx].xl_meta,
            "(c): fail-closed read must never roll back V4 xl.meta on drive {idx}"
        );
    }
    for bkp in &c_v2_backup_paths {
        assert!(bkp.exists(), "(c): fail-closed read must leave backup {bkp:?} untouched");
    }

    Ok(())
}
