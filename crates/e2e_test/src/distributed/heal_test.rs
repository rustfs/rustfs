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

use super::harness::{
    DistCluster, DistLayout, TestResult, assert_inventory, assert_object_bytes, get_object_bytes, payload_for, put_object,
    s3_probe_client, s3_probe_error_code, sha256_hex, unique_bucket, wait_until,
};
use crate::chaos::{VersionShardCensus, census_object_version_on_disk, start_root_heal_when_control_ready};
use crate::common::{init_logging, local_http_client};
use aws_sdk_s3::Client;
use aws_sdk_s3::primitives::ByteStream;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

const EC84_NODE_COUNT: usize = 3;
const EC84_DRIVES_PER_NODE: usize = 4;
const EC84_DATA_BLOCKS: usize = 8;
const EC84_PARITY_BLOCKS: usize = 4;
const EC84_ERASURE_SET_DRIVE_COUNT: usize = EC84_DATA_BLOCKS + EC84_PARITY_BLOCKS;
const EC84_TARGET_DRIVE_RESTART_CASE: &str = "ec84-target-drive-restart";
const EC84_TARGET_DRIVE_RESTART_ORACLE: &str = "ec84-target-drive-restart.json";

#[tokio::test]
async fn degraded_put_parity_survives_node_loss_and_heals() -> TestResult {
    init_logging();
    let mut dist = DistCluster::start_with_env(
        DistLayout::ThreeByFourEc84,
        &[
            ("RUSTFS_STORAGE_CLASS_STANDARD", "EC:4"),
            ("RUSTFS_STORAGE_CLASS_OPTIMIZE", "capacity"),
            ("RUSTFS_HEAL_ENABLED", "true"),
            ("RUSTFS_HEAL_AUTO_HEAL_ENABLE", "true"),
            ("RUSTFS_HEAL_MRF_ENABLE", "true"),
            ("RUSTFS_HEAL_OBJECT_SELECT_PROB", "1"),
            ("RUSTFS_SCANNER_ENABLED", "true"),
            ("RUSTFS_SCANNER_CYCLE", "1"),
            ("RUSTFS_SCANNER_START_DELAY_SECS", "0"),
        ],
    )
    .await?;
    let bucket = unique_bucket("degraded-parity");
    dist.create_bucket(&bucket).await?;
    let writer = s3_probe_client(&dist.client(0)?);
    let control_url = format!("{}/health/ready", dist.cluster.nodes[0].url);
    let drive_paths: Vec<PathBuf> = dist
        .cluster
        .nodes
        .iter()
        .flat_map(|node| node.data_dirs.iter().map(PathBuf::from))
        .collect();
    // The harness uses a node's first drive as its process working directory.
    let missing = &drive_paths[1];
    let present: Vec<_> = drive_paths.iter().filter(|drive| *drive != missing).collect();
    let detached = missing.with_extension("detached");
    let http = local_http_client();
    let wait_for_slots = |missing_count: usize, unavailable_count: usize, phase: &'static str| {
        let http = &http;
        let control_url = &control_url;
        async move {
            wait_until(
                Duration::from_secs(60),
                || async {
                    let response = match http.get(control_url).timeout(Duration::from_secs(3)).send().await {
                        Ok(response) => response,
                        Err(error) if error.is_connect() || error.is_timeout() => return Ok(false),
                        Err(error) => return Err(error.into()),
                    };
                    let ready = response.status().is_success();
                    let body: Value = response.json().await?;
                    let storage = &body["details"]["storage"];
                    Ok((ready || unavailable_count > 0)
                        && storage["source"] == "local_runtime"
                        && storage["missingDrives"]
                            .as_array()
                            .is_some_and(|drives| drives.len() == missing_count)
                        && storage["unavailableDrives"]
                            .as_array()
                            .is_some_and(|drives| drives.len() == unavailable_count))
                },
                phase,
            )
            .await
        }
    };

    dist.cluster.stop_node_gracefully(0).await?;
    std::fs::rename(missing, &detached)?;
    // The missing drive prevents full peer re-admission. Exercise the normal
    // bounded startup fallback without spending the production wait twice.
    dist.cluster.set_node_env(0, "RUSTFS_STARTUP_READINESS_MAX_WAIT_SECS", "30")?;
    dist.cluster.start_node(0).await?;
    wait_for_slots(1, 0, "fixed writer sees exactly one missing drive").await?;
    let payload = payload_for("degraded-parity-streamed", 2 * 1024 * 1024);
    put_object(&writer, &bucket, "fixed.bin", payload.clone()).await?;

    dist.cluster.stop_node_gracefully(0).await?;
    dist.cluster
        .set_node_env(0, "RUSTFS_STORAGE_CLASS_OPTIMIZE", "degraded_put_parity")?;
    dist.cluster.start_node(0).await?;
    wait_for_slots(1, 0, "opt-in writer sees exactly one missing drive").await?;
    let small = payload_for("degraded-parity-inline", 4096);
    put_object(&writer, &bucket, "adaptive.bin", payload.clone()).await?;
    put_object(&writer, &bucket, "inline.bin", small.clone()).await?;

    let mut manifests = Vec::new();
    for (key, data, parity, inline) in [
        ("fixed.bin", 8, 4, false),
        ("adaptive.bin", 7, 5, false),
        ("inline.bin", 7, 5, true),
    ] {
        assert!(
            !census_object_version_on_disk(missing, &bucket, key, None)?.has_xl_meta,
            "{key} must omit the missing slot"
        );
        let mut shards = Vec::new();
        for drive in &present {
            let shard = census_object_version_on_disk(drive, &bucket, key, None)?;
            assert!(shard.is_complete(), "{key} must have a complete shard on each available drive");
            assert_eq!((shard.data_blocks, shard.parity_blocks), (Some(data), Some(parity)), "{key}");
            assert_eq!(shard.inline_data_fingerprint.is_some(), inline, "{key}");
            assert_eq!(shard.present_part_fingerprints.contains_key(&1), !inline, "{key}");
            shards.push(shard);
        }
        manifests.push((key, shards));
    }

    dist.cluster.stop_node(2)?;
    wait_for_slots(1, 4, "writer sees the missing drive and a four-drive peer outage").await?;
    let fixed_error = get_object_bytes(&writer, &bucket, "fixed.bin")
        .await
        .expect_err("seven shards cannot read 8+4");
    assert!(matches!(
        s3_probe_error_code(fixed_error.as_ref()),
        Some("SlowDown" | "SlowDownRead" | "ServiceUnavailable")
    ));
    assert_object_bytes(&writer, &bucket, "adaptive.bin", &payload).await?;
    assert_object_bytes(&writer, &bucket, "inline.bin", &small).await?;
    let midpoint = 1024 * 1024;
    let range = writer
        .get_object()
        .bucket(&bucket)
        .key("adaptive.bin")
        .range(format!("bytes={}-{}", midpoint - 9, midpoint + 9))
        .send()
        .await?;
    assert_eq!(range.body.collect().await?.into_bytes().as_ref(), &payload[midpoint - 9..=midpoint + 9]);
    let rejected = put_object(&writer, &bucket, "rejected.bin", payload.clone())
        .await
        .expect_err("seven drives cannot satisfy the original PUT commit floor");
    assert!(matches!(s3_probe_error_code(rejected.as_ref()), Some("SlowDown" | "ServiceUnavailable")));

    std::fs::rename(&detached, missing)?;
    dist.cluster.start_node(2).await?;
    wait_for_slots(0, 0, "all twelve drives return to the writer").await?;
    wait_until(
        Duration::from_secs(120),
        || async {
            for (key, shards) in &manifests {
                let rebuilt = census_object_version_on_disk(missing, &bucket, key, None)?;
                if !rebuilt.is_complete() {
                    return Ok(false);
                }
                let reference = &shards[0];
                assert_eq!(rebuilt.data_blocks, reference.data_blocks, "{key}");
                assert_eq!(rebuilt.parity_blocks, reference.parity_blocks, "{key}");
                assert_eq!(rebuilt.data_dir, reference.data_dir, "{key}");
                assert_eq!(rebuilt.erasure_distribution, reference.erasure_distribution, "{key}");
                assert_eq!(
                    rebuilt.inline_data_fingerprint.is_some(),
                    reference.inline_data_fingerprint.is_some(),
                    "{key}"
                );
                assert_eq!(rebuilt.expected_part_numbers, reference.expected_part_numbers, "{key}");
                let indices = shards
                    .iter()
                    .chain(std::iter::once(&rebuilt))
                    .map(|shard| shard.erasure_index)
                    .collect::<HashSet<_>>();
                assert_eq!(indices, (1..=12).map(Some).collect(), "{key} must have all twelve distinct shard indices");
            }
            Ok(true)
        },
        "automatic heal rebuilds the missing shard at its original geometry",
    )
    .await?;
    for (key, shards) in &manifests {
        for (drive, original) in present.iter().zip(shards) {
            assert!(
                census_object_version_on_disk(drive, &bucket, key, None)?.matches_manifest(original),
                "{key} changed an original shard"
            );
        }
    }
    for drive in &drive_paths {
        assert!(!census_object_version_on_disk(drive, &bucket, "rejected.bin", None)?.has_xl_meta);
    }
    assert_object_bytes(&writer, &bucket, "fixed.bin", &payload).await?;
    assert_object_bytes(&writer, &bucket, "adaptive.bin", &payload).await?;
    assert_object_bytes(&writer, &bucket, "inline.bin", &small).await?;
    Ok(())
}

#[derive(Clone)]
struct ExpectedShard {
    key: String,
    body: Vec<u8>,
    baseline: VersionShardCensus,
}

struct ScannerHealEvidenceContext {
    directory: PathBuf,
    run: Value,
}

struct ScannerHealEvidencePayload<'a> {
    dist: &'a DistCluster,
    bucket: &'a str,
    expected: &'a [ExpectedShard],
    outage_key: &'a str,
    outage_body: &'a [u8],
    replaced_drive: &'a Path,
    pid_before: u32,
    pid_after: u32,
    node_listings: Vec<Vec<String>>,
}

fn file_sha256(path: &Path) -> TestResult<String> {
    let mut file = std::fs::File::open(path)?;
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(digest.finalize().iter().map(|byte| format!("{byte:02x}")).collect())
}

fn compiled_test_identity() -> Value {
    serde_json::json!({
        "source_revision": env!("RUSTFS_E2E_BUILD_COMMIT"),
        "dirty": env!("RUSTFS_E2E_BUILD_DIRTY") != "false",
        "lock_blob": env!("RUSTFS_E2E_BUILD_LOCK"),
        "features": env!("RUSTFS_E2E_BUILD_FEATURES"),
        "target": env!("RUSTFS_E2E_BUILD_TARGET"),
        "profile": env!("RUSTFS_E2E_BUILD_PROFILE"),
        "rustflags_hex": env!("RUSTFS_E2E_BUILD_RUSTFLAGS_HEX"),
    })
}

fn string_field<'a>(value: &'a Value, path: &str) -> TestResult<&'a str> {
    let mut current = value;
    for segment in path.split('.') {
        current = current
            .get(segment)
            .ok_or_else(|| format!("scanner/heal run receipt missing {path}"))?;
    }
    current
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(|| format!("scanner/heal run receipt has invalid {path}").into())
}

fn scanner_heal_evidence_context() -> TestResult<Option<ScannerHealEvidenceContext>> {
    let Some(directory) = std::env::var_os("RUSTFS_SCANNER_HEAL_RUN_DIR") else {
        return Ok(None);
    };
    let directory = PathBuf::from(directory);
    let receipt = directory.join("run.json");
    if receipt.metadata()?.len() > 1024 * 1024 {
        return Err("oversized scanner/heal execution receipt".into());
    }
    let run: Value = serde_json::from_slice(&std::fs::read(receipt)?)?;
    let built = compiled_test_identity();
    for key in ["source_revision", "dirty", "lock_blob", "features"] {
        if built[key] != run["test_build"][key] {
            return Err(format!("compiled test identity differs for {key}").into());
        }
    }
    let binary_path = PathBuf::from(string_field(&run, "binary.path")?);
    if file_sha256(&binary_path)? != string_field(&run, "binary.sha256")? {
        return Err("server binary must match the run receipt".into());
    }
    if file_sha256(&std::env::current_exe()?)? != string_field(&run, "test_binary.sha256")? {
        return Err("test executable must match the run receipt".into());
    }
    if directory.join(EC84_TARGET_DRIVE_RESTART_ORACLE).exists() {
        return Err("scanner/heal oracle already exists; create a new execution receipt".into());
    }
    Ok(Some(ScannerHealEvidenceContext { directory, run }))
}

fn assert_ec84_geometry(census: &VersionShardCensus, key: &str) -> TestResult {
    if census.data_blocks != Some(EC84_DATA_BLOCKS) || census.parity_blocks != Some(EC84_PARITY_BLOCKS) {
        return Err(format!("object {key} did not use EC8+4 geometry: {census:?}").into());
    }
    let erasure_index = census
        .erasure_index
        .ok_or_else(|| format!("object {key} did not record an erasure index: {census:?}"))?;
    if !(1..=EC84_DATA_BLOCKS + EC84_PARITY_BLOCKS).contains(&erasure_index) {
        return Err(format!("object {key} has out-of-range erasure index {erasure_index}: {census:?}").into());
    }
    if !census.is_complete() || census.expected_part_numbers.is_empty() {
        return Err(format!("object {key} does not have complete physical shard evidence: {census:?}").into());
    }
    Ok(())
}

async fn write_scanner_heal_evidence(context: ScannerHealEvidenceContext, payload: ScannerHealEvidencePayload<'_>) -> TestResult {
    let verifier = payload.dist.client(0)?;
    let mut objects = Vec::new();
    for item in payload.expected {
        let actual = get_object_bytes(&verifier, payload.bucket, &item.key).await?;
        let physical = census_object_version_on_disk(payload.replaced_drive, payload.bucket, &item.key, None)?;
        objects.push(serde_json::json!({
            "key": item.key,
            "version_id": null,
            "expected_bytes": item.body.len(),
            "actual_bytes": actual.len(),
            "expected_sha256": sha256_hex(&item.body),
            "actual_sha256": sha256_hex(&actual),
            "expected_physical": item.baseline,
            "physical": physical,
        }));
    }
    let actual = get_object_bytes(&verifier, payload.bucket, payload.outage_key).await?;
    let physical = census_object_version_on_disk(payload.replaced_drive, payload.bucket, payload.outage_key, None)?;
    objects.push(serde_json::json!({
        "key": payload.outage_key,
        "version_id": null,
        "expected_bytes": payload.outage_body.len(),
        "actual_bytes": actual.len(),
        "expected_sha256": sha256_hex(payload.outage_body),
        "actual_sha256": sha256_hex(&actual),
        "expected_physical": null,
        "physical": physical,
    }));

    let evidence = serde_json::json!({
        "schema": 1,
        "case": EC84_TARGET_DRIVE_RESTART_CASE,
        "evidence": "process-restart",
        "run_id": string_field(&context.run, "run_id")?,
        "source_revision": string_field(&context.run, "source_revision")?,
        "test_build": compiled_test_identity(),
        "binary_sha256": string_field(&context.run, "binary.sha256")?,
        "test_binary_sha256": string_field(&context.run, "test_binary.sha256")?,
        "topology": {"nodes": EC84_NODE_COUNT, "drives_per_node": EC84_DRIVES_PER_NODE},
        "erasure_set_drive_count": EC84_ERASURE_SET_DRIVE_COUNT,
        "pid_before": payload.pid_before,
        "pid_after": payload.pid_after,
        "unclean_shutdown_marker": false,
        "objects": objects,
        "node_listings": payload.node_listings,
    });
    let data = serde_json::to_vec(&evidence)?;
    if data.len() > 1024 * 1024 {
        return Err("scanner/heal oracle exceeds the 1 MiB artifact budget".into());
    }
    let mut output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(context.directory.join(EC84_TARGET_DRIVE_RESTART_ORACLE))?;
    output.write_all(&data)?;
    output.sync_all()?;
    Ok(())
}

fn assert_replaced_drive_empty(drive: &Path, bucket: &str, keys: &[String]) -> TestResult {
    for key in keys {
        let census = census_object_version_on_disk(drive, bucket, key, None)?;
        if census.has_xl_meta {
            return Err(format!("replacement drive unexpectedly retained {bucket}/{key}: {census:?}").into());
        }
    }
    Ok(())
}

async fn put_large_inventory(client: &Client, bucket: &str) -> TestResult<Vec<ExpectedShard>> {
    let mut expected = Vec::new();
    for index in 0..4 {
        let key = format!("ec84/prefix-{}/object-{index:04}.bin", index % 2);
        let body = payload_for(&key, 10 * 1024 * 1024);
        put_object(client, bucket, &key, body.clone()).await?;
        expected.push(ExpectedShard {
            key,
            body,
            baseline: VersionShardCensus {
                version_id: None,
                has_xl_meta: false,
                data_dir: None,
                erasure_index: None,
                erasure_distribution: None,
                data_blocks: None,
                parity_blocks: None,
                expected_part_numbers: Default::default(),
                present_part_fingerprints: Default::default(),
                inline_data_fingerprint: None,
            },
        });
    }
    Ok(expected)
}

#[tokio::test]
async fn three_node_four_drive_ec8_4_root_heal_rebuilds_replaced_drive_after_restart() -> TestResult {
    init_logging();
    let evidence_context = scanner_heal_evidence_context()?;
    let mut dist = DistCluster::start_with_management(
        DistLayout::ThreeByFourEc84,
        &[
            ("RUSTFS_STORAGE_CLASS_STANDARD", "EC:4"),
            ("RUSTFS_HEAL_ENABLED", "true"),
            ("RUSTFS_HEAL_AUTO_HEAL_ENABLE", "false"),
            ("RUSTFS_HEAL_MRF_ENABLE", "false"),
            ("RUSTFS_SCANNER_ENABLED", "false"),
        ],
    )
    .await?;
    assert_eq!(dist.cluster.nodes.len(), EC84_NODE_COUNT);
    assert_eq!(dist.cluster.topology.drives_per_node, EC84_DRIVES_PER_NODE);

    let bucket = unique_bucket("healec84");
    dist.create_bucket(&bucket).await?;
    let writer = dist.client(0)?;
    let mut expected = put_large_inventory(&writer, &bucket).await?;
    let replaced_node = 1;
    let replaced_drive_index = 2;
    let replaced_drive = PathBuf::from(&dist.cluster.nodes[replaced_node].data_dirs[replaced_drive_index]);

    for item in &mut expected {
        item.baseline = census_object_version_on_disk(&replaced_drive, &bucket, &item.key, None)?;
        assert_ec84_geometry(&item.baseline, &item.key)?;
    }

    let format_path = replaced_drive.join(".rustfs.sys").join("format.json");
    let format_json = std::fs::read(&format_path)?;
    let target_pid_before = dist.cluster.nodes[replaced_node]
        .process
        .as_ref()
        .ok_or("target process is absent before graceful restart")?
        .id();
    dist.cluster.stop_node_gracefully(replaced_node).await?;
    let retired_drive = PathBuf::from(format!("{}.retired", replaced_drive.display()));
    std::fs::rename(&replaced_drive, &retired_drive)?;
    std::fs::create_dir_all(format_path.parent().ok_or("replacement format path has no parent")?)?;
    std::fs::write(&format_path, format_json)?;
    assert_replaced_drive_empty(
        &replaced_drive,
        &bucket,
        &expected.iter().map(|item| item.key.clone()).collect::<Vec<_>>(),
    )?;

    let outage_key = "ec84/written-while-node-restarting.bin";
    let outage_body = payload_for(outage_key, 10 * 1024 * 1024);
    writer
        .put_object()
        .bucket(&bucket)
        .key(outage_key)
        .body(ByteStream::from(outage_body.clone()))
        .send()
        .await?;

    dist.cluster.start_node(replaced_node).await?;
    let target_pid_after = dist.cluster.nodes[replaced_node]
        .process
        .as_ref()
        .ok_or("target process is absent after restart")?
        .id();
    let heal_body =
        r#"{"recursive":true,"dryRun":false,"remove":false,"recreate":true,"scanMode":2,"updateParity":false,"nolock":false}"#;
    let heal_url = format!("{}/rustfs/admin/v3/heal/{bucket}?forceStart=true", dist.cluster.nodes[0].admin_url());
    start_root_heal_when_control_ready(&heal_url, heal_body, &dist.cluster.access_key, &dist.cluster.secret_key).await?;

    wait_until(
        Duration::from_secs(120),
        || async {
            for item in &expected {
                let current = census_object_version_on_disk(&replaced_drive, &bucket, &item.key, None)?;
                if !current.matches_manifest(&item.baseline) {
                    return Ok(false);
                }
            }
            let outage = census_object_version_on_disk(&replaced_drive, &bucket, outage_key, None)?;
            Ok(outage.is_complete()
                && outage.data_blocks == Some(EC84_DATA_BLOCKS)
                && outage.parity_blocks == Some(EC84_PARITY_BLOCKS))
        },
        "EC8+4 replacement drive rebuilt baseline and outage shards",
    )
    .await?;

    let inventory = expected
        .iter()
        .map(|item| (item.key.clone(), item.body.clone()))
        .chain(std::iter::once((outage_key.to_string(), outage_body.clone())))
        .collect::<BTreeMap<_, _>>();
    let expected_keys = inventory.keys().cloned().collect::<HashSet<_>>();
    let mut node_listings = Vec::new();
    for node_index in 0..dist.cluster.nodes.len() {
        let client = dist.client(node_index)?;
        assert_inventory(&client, &bucket, &inventory).await?;
        let listing = client.list_objects_v2().bucket(&bucket).send().await?;
        let observed = listing
            .contents()
            .iter()
            .filter_map(|object| object.key().map(str::to_owned))
            .collect::<HashSet<_>>();
        assert_eq!(observed, expected_keys, "node {node_index} listing diverged after EC8+4 heal");
        let mut observed = observed.into_iter().collect::<Vec<_>>();
        observed.sort();
        node_listings.push(observed);
    }
    if let Some(context) = evidence_context {
        write_scanner_heal_evidence(
            context,
            ScannerHealEvidencePayload {
                dist: &dist,
                bucket: &bucket,
                expected: &expected,
                outage_key,
                outage_body: &outage_body,
                replaced_drive: &replaced_drive,
                pid_before: target_pid_before,
                pid_after: target_pid_after,
                node_listings,
            },
        )
        .await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chaos::is_cluster_heal_coordination_unavailable;

    #[test]
    fn cluster_heal_coordination_retry_is_exact() {
        let retryable: Box<dyn std::error::Error + Send + Sync> =
            "admin POST failed: 500 Internal Server Error cluster heal coordination unavailable".into();
        assert!(is_cluster_heal_coordination_unavailable(retryable.as_ref()));

        let other_internal: Box<dyn std::error::Error + Send + Sync> =
            "admin POST failed: 500 Internal Server Error unrelated".into();
        assert!(!is_cluster_heal_coordination_unavailable(other_internal.as_ref()));

        let wrong_status: Box<dyn std::error::Error + Send + Sync> =
            "admin POST failed: 503 Service Unavailable cluster heal coordination unavailable".into();
        assert!(!is_cluster_heal_coordination_unavailable(wrong_status.as_ref()));
    }

    #[test]
    fn ec84_drive_restart_evidence_shape_matches_registry() {
        assert_eq!(EC84_ERASURE_SET_DRIVE_COUNT, EC84_NODE_COUNT * EC84_DRIVES_PER_NODE);

        let registry: Value = serde_json::from_str(include_str!("../../../../.config/scanner-heal-required-tests.json"))
            .expect("scanner/heal registry is valid JSON");
        let case = &registry["cases"][EC84_TARGET_DRIVE_RESTART_CASE];
        assert_eq!(case["erasure_set_drive_count"], EC84_ERASURE_SET_DRIVE_COUNT);
        assert_eq!(case["topology"]["nodes"], EC84_NODE_COUNT);
        assert_eq!(case["topology"]["drives_per_node"], EC84_DRIVES_PER_NODE);
    }
}
