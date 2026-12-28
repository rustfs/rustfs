// Copyright 2024 RustFS Team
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

//! Smoke tests for the multi-drive / multi-pool cluster harness.
//!
//! These belong to the nightly 4-node cluster lane (they spin up real RustFS
//! processes, so they are excluded from the merge-gate `e2e-full` profile in
//! `.config/nextest.toml`). They assert that:
//!
//! * `drivesPerNode > 1` produces a bootable single-pool cluster whose
//!   `RUSTFS_VOLUMES` string enumerates every drive, and that a PUT/GET
//!   round-trips through the multi-drive erasure layout.
//! * A two-pool topology (one node per pool, `drivesPerNode` drives each) boots
//!   with the ellipses `RUSTFS_VOLUMES` form and round-trips a PUT/GET.
//!
//! Readiness is established by the harness's `start()` handshake (TCP reachability
//! plus an S3 `ListBuckets` poll) — there are no fixed sleeps.
//!
//! The volume-proxy smoke below also proves that the socket-level fault proxy
//! can be installed before startup without changing the client-facing node URL.
//! A full lock-plane partition matrix and 5GiB large-object budget remain
//! tracked separately.

use crate::chaos::{signed_admin_post, start_root_heal_when_control_ready};
use crate::common::{ClusterTopology, RustFSTestClusterEnvironment};
use crate::fault_proxy::FaultMode;
use aws_sdk_s3::Client;
use rustfs_filemeta::{FileInfo, FileMeta};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::{Instant, timeout};

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

const BUCKET: &str = "cluster-multidrive-pool-bucket";

/// PUT an object then GET it back and assert the bytes round-trip.
async fn put_get_roundtrip(cluster: &RustFSTestClusterEnvironment, key: &str, payload: &[u8]) -> TestResult {
    let writer = cluster.create_s3_client(0)?;
    writer
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .body(bytes::Bytes::copy_from_slice(payload).into())
        .send()
        .await?;

    // Read back from the last node to exercise the cross-node/cross-pool path.
    let reader = cluster.create_s3_client(cluster.nodes.len() - 1)?;
    let got = reader.get_object().bucket(BUCKET).key(key).send().await?;
    let body = got.body.collect().await?.into_bytes();
    assert_eq!(body.as_ref(), payload, "round-tripped object bytes must match");
    Ok(())
}

/// 4 nodes x 2 drives, single pool: the multi-drive layout boots and round-trips.
#[tokio::test]
async fn cluster_multidrive_single_pool_smoke() -> TestResult {
    crate::common::init_logging();

    let mut cluster = RustFSTestClusterEnvironment::with_topology(ClusterTopology::single_pool_multidrive(4, 2)).await?;

    // The single-pool multi-drive layout must list every (node, drive) endpoint
    // explicitly (8 endpoints, no ellipses) so the server keeps one legacy pool.
    let volumes = cluster.rustfs_volumes_arg();
    assert_eq!(volumes.split(' ').count(), 8, "expected 8 explicit endpoints, got: {volumes}");
    assert!(!volumes.contains('{'), "single-pool layout must not use ellipses: {volumes}");

    cluster.start().await?;
    cluster.create_test_bucket(BUCKET).await?;

    let payload = vec![0xA5u8; 512 * 1024];
    put_get_roundtrip(&cluster, "multidrive/object", &payload).await?;
    Ok(())
}

/// 4 nodes x 4 drives, single pool: exercise the maximum local erasure layout
/// supported by the cluster harness. This remains in the nightly lane because
/// it starts four real server processes and sixteen data directories.
#[tokio::test]
async fn cluster_four_node_four_drive_single_pool_smoke() -> TestResult {
    crate::common::init_logging();

    let mut cluster = RustFSTestClusterEnvironment::with_topology(ClusterTopology::single_pool_multidrive(4, 4)).await?;

    let volumes = cluster.rustfs_volumes_arg();
    assert_eq!(volumes.split(' ').count(), 16, "expected 16 explicit endpoints, got: {volumes}");
    assert!(!volumes.contains('{'), "single-pool layout must not use ellipses: {volumes}");
    assert!(cluster.nodes.iter().all(|node| node.data_dirs.len() == 4));

    cluster.start().await?;
    cluster.create_test_bucket(BUCKET).await?;

    let payload = vec![0x3Cu8; 1024 * 1024];
    put_get_roundtrip(&cluster, "multidrive-4/object", &payload).await?;
    Ok(())
}

const HISTORICAL_BUCKET: &str = "historical-delete-metadata";
const SPLIT_KEY: &str = "split-live-marker";
const INLINE_KEY: &str = "inline-legacy-backups";

fn historical_evidence(paths: &[PathBuf]) -> std::io::Result<Vec<Option<Vec<u8>>>> {
    paths
        .iter()
        .map(|path| match fs::read(path) {
            Ok(data) => Ok(Some(data)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        })
        .collect()
}

async fn assert_historical_head_responses(cluster: &RustFSTestClusterEnvironment) -> TestResult {
    for (node, client) in cluster.create_all_clients()?.into_iter().enumerate() {
        for (key, expected) in [(SPLIT_KEY, 503), (INLINE_KEY, 404)] {
            let error = client
                .head_object()
                .bucket(HISTORICAL_BUCKET)
                .key(key)
                .send()
                .await
                .expect_err("historical fixture has no authoritative current object");
            assert_eq!(
                error.raw_response().map(|response| response.status().as_u16()),
                Some(expected),
                "HEAD for {key} from node {node}: {error:?}"
            );
        }
    }
    Ok(())
}

async fn assert_historical_heal_result(cluster: &RustFSTestClusterEnvironment, key: &str, expected_detail: &str) -> TestResult {
    let path = format!("{}/rustfs/admin/v3/heal/{HISTORICAL_BUCKET}/{key}", cluster.nodes[0].admin_url());
    let options =
        r#"{"recursive":false,"dryRun":false,"remove":true,"recreate":false,"scanMode":1,"updateParity":false,"nolock":false}"#;
    let response =
        start_root_heal_when_control_ready(&format!("{path}?forceStart=true"), options, &cluster.access_key, &cluster.secret_key)
            .await?;
    let started: serde_json::Value = serde_json::from_str(&response)?;
    let token = started["clientToken"]
        .as_str()
        .ok_or("keyed heal did not return a task token")?;
    let status_url = format!("{path}?clientToken={token}");
    let status = timeout(Duration::from_secs(75), async {
        loop {
            let body = signed_admin_post(&status_url, None, &cluster.access_key, &cluster.secret_key).await?;
            let status: serde_json::Value = serde_json::from_str(&body)?;
            if matches!(status["summary"].as_str(), Some("finished" | "stopped" | "failed")) {
                return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(status);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await??;
    assert!(status.to_string().contains(expected_detail), "{key}: unexpected heal result {status}");
    Ok(())
}

#[tokio::test]
async fn cluster_historical_delete_metadata_preserves_evidence_across_heal_and_restart() -> TestResult {
    let mut cluster = RustFSTestClusterEnvironment::with_topology(ClusterTopology::single_pool_multidrive(4, 4)).await?;
    for (key, value) in [
        ("RUSTFS_STORAGE_CLASS_STANDARD", "EC:4"),
        ("RUSTFS_HEAL_ENABLED", "true"),
        ("RUSTFS_HEAL_AUTO_HEAL_ENABLE", "false"),
        ("RUSTFS_HEAL_MRF_ENABLE", "false"),
        ("RUSTFS_SCANNER_ENABLED", "false"),
    ] {
        cluster.set_env(key, value);
    }
    cluster.start().await?;
    cluster.create_test_bucket(HISTORICAL_BUCKET).await?;
    let writer = cluster.create_s3_client(0)?;
    for (key, payload) in [
        (SPLIT_KEY, bytes::Bytes::from(vec![0x41; 4 * 1024 * 1024])),
        (INLINE_KEY, bytes::Bytes::from_static(b"historical inline object")),
    ] {
        writer
            .put_object()
            .bucket(HISTORICAL_BUCKET)
            .key(key)
            .body(payload.into())
            .send()
            .await?;
    }
    // PUT can finish at write quorum while healthy trailing replicas settle.
    timeout(Duration::from_secs(30), async {
        while !cluster.nodes.iter().flat_map(|node| &node.data_dirs).all(|drive| {
            let bucket = Path::new(drive).join(HISTORICAL_BUCKET);
            [SPLIT_KEY, INLINE_KEY]
                .into_iter()
                .all(|key| bucket.join(key).join("xl.meta").is_file())
        }) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| "the healthy seed objects did not reach all 16 drives")?;
    cluster.stop();

    let mut paths = Vec::new();
    let backup_id = uuid::Uuid::new_v4().to_string();
    for (slot, drive) in cluster.nodes.iter().flat_map(|node| &node.data_dirs).enumerate() {
        let bucket = Path::new(drive).join(HISTORICAL_BUCKET);
        let split_root = bucket.join(SPLIT_KEY);
        let split_meta = split_root.join("xl.meta");
        let source =
            FileMeta::load(&fs::read(&split_meta)?)?.into_fileinfo(HISTORICAL_BUCKET, SPLIT_KEY, "", false, false, true)?;
        assert_eq!((source.erasure.data_blocks, source.erasure.parity_blocks), (12, 4));
        assert!(!source.inline_data());
        let part = split_root
            .join(source.data_dir.ok_or("external fixture lacks a data directory")?.to_string())
            .join("part.1");
        assert!(part.is_file());
        if slot == 11 {
            let marker = FileInfo {
                name: SPLIT_KEY.to_owned(),
                deleted: true,
                mark_deleted: true,
                mod_time: source.mod_time.map(|mtime| mtime + Duration::from_secs(1)),
                ..Default::default()
            };
            let mut meta = FileMeta::new();
            meta.delete_version(&marker)?;
            fs::write(&split_meta, meta.marshal_msg()?)?;
        } else if slot >= 12 {
            fs::remove_dir_all(split_root)?;
        }
        paths.extend([split_meta, part]);

        let inline_root = bucket.join(INLINE_KEY);
        let inline_meta = inline_root.join("xl.meta");
        let mut inline =
            FileMeta::load(&fs::read(&inline_meta)?)?.into_fileinfo(HISTORICAL_BUCKET, INLINE_KEY, "", true, false, true)?;
        assert_eq!((inline.erasure.data_blocks, inline.erasure.parity_blocks), (12, 4));
        assert!(inline.inline_data() && inline.data.is_some());
        let backup_dir = inline_root.join(&backup_id);
        let backup_meta = backup_dir.join("xl.meta.bkp");
        if slot >= 8 {
            inline.metadata.insert("x-amz-object-lock-legal-hold".into(), "ON".into());
            let mut backup = FileMeta::new();
            backup.add_version(inline)?;
            fs::create_dir(backup_dir)?;
            fs::write(&backup_meta, backup.marshal_msg()?)?;
        }
        if slot >= 10 {
            fs::remove_file(&inline_meta)?;
        }
        paths.extend([inline_meta, backup_meta]);
    }
    assert_eq!(paths.len(), 16 * 4);
    let seeded = historical_evidence(&paths)?;
    let (drive_files, trailing) = seeded.as_chunks::<4>();
    assert!(trailing.is_empty());
    assert_eq!(drive_files.iter().filter(|files| files[1].is_some()).count(), 12);
    assert_eq!(drive_files.iter().filter(|files| files[3].is_some()).count(), 8);

    cluster.start().await?;
    assert_historical_head_responses(&cluster).await?;
    assert_historical_heal_result(&cluster, SPLIT_KEY, "Live object metadata and null delete markers disagree").await?;
    assert_historical_heal_result(&cluster, INLINE_KEY, "ambiguous legacy residue").await?;
    assert!(historical_evidence(&paths)? == seeded, "heal changed historical object bytes");

    cluster.stop();
    cluster.start().await?;
    assert_historical_head_responses(&cluster).await?;
    assert!(historical_evidence(&paths)? == seeded, "restart changed historical object bytes");
    Ok(())
}

/// Two single-node pools, 2 drives each: the multi-pool layout boots and
/// round-trips. Every pool is a distinct erasure pool (`pool_idx` 0 and 1).
#[tokio::test]
async fn cluster_two_pool_smoke() -> TestResult {
    crate::common::init_logging();

    let mut cluster =
        RustFSTestClusterEnvironment::with_topology(ClusterTopology::per_node_pools(2, vec![vec![0], vec![1]])).await?;

    // The two-pool layout must emit one ellipses argument per pool.
    let volumes = cluster.rustfs_volumes_arg();
    let args: Vec<&str> = volumes.split(' ').collect();
    assert_eq!(args.len(), 2, "expected two pool arguments, got: {volumes}");
    assert!(
        args.iter().all(|a| a.contains("/drive{0...1}")),
        "each pool arg must use the drive ellipses form: {volumes}"
    );
    assert_eq!(cluster.nodes[0].pool_idx, 0);
    assert_eq!(cluster.nodes[1].pool_idx, 1);

    cluster.start().await?;
    cluster.create_test_bucket(BUCKET).await?;

    let payload = vec![0x5Au8; 256 * 1024];
    put_get_roundtrip(&cluster, "twopool/object", &payload).await?;
    Ok(())
}

/// A real cluster smoke for the volume FaultProxy wiring. The proxy target is
/// not listening yet when it is created; cluster startup must still converge
/// once the target node starts, and peer disk/RPC traffic must traverse it.
#[tokio::test]
async fn cluster_volume_fault_proxy_pass_smoke() -> TestResult {
    crate::common::init_logging();

    let mut cluster = RustFSTestClusterEnvironment::with_topology(ClusterTopology::single_pool_multidrive(2, 2)).await?;
    // A single blackholed RPC can otherwise use the full 30s allowed for the S3 response.
    cluster.set_env(rustfs_config::ENV_INTERNODE_RPC_TIMEOUT_SECS, "3");
    let proxy = cluster.start_volume_proxy_for_node(0).await?;
    let proxied = proxy.local_addr().to_string();
    assert!(cluster.rustfs_volumes_arg().contains(&proxied));

    let result: TestResult = async {
        cluster.start().await?;
        cluster.create_test_bucket(BUCKET).await?;
        let payload = vec![0x6Du8; 256 * 1024];
        put_get_roundtrip(&cluster, "volume-proxy/object", &payload).await?;

        // Node 1 owns only two disks; a successful three-vote write must
        // authenticate at least one disk mutation through node 0's proxy.
        let client = cluster.create_s3_client(1)?;
        let client = Client::from_conf(
            client
                .config()
                .to_builder()
                .retry_config(aws_sdk_s3::config::retry::RetryConfig::standard().with_max_attempts(1))
                .build(),
        );
        let forwarded_before = proxy.forwarded_bytes();
        client
            .put_object()
            .bucket(BUCKET)
            .key("volume-proxy/authenticated")
            .body(bytes::Bytes::copy_from_slice(&payload).into())
            .send()
            .await?;
        assert!(
            proxy.forwarded_bytes() > forwarded_before,
            "successful peer-disk publication must traverse the proxy"
        );

        let dropped_before = proxy.dropped_bytes();
        proxy.set_mode(FaultMode::Blackhole);
        assert_eq!(proxy.mode(), FaultMode::Blackhole);
        let error = timeout(
            Duration::from_secs(30),
            client
                .put_object()
                .bucket(BUCKET)
                .key("volume-proxy/rejected")
                .body(bytes::Bytes::copy_from_slice(&payload).into())
                .send(),
        )
        .await?
        .expect_err("two local disks cannot commit a write while the peer is blackholed");
        assert_eq!(error.raw_response().map(|response| response.status().as_u16()), Some(503));
        assert_eq!(error.as_service_error().and_then(|error| error.meta().code()), Some("ServiceUnavailable"));
        assert!(
            proxy.dropped_bytes() > dropped_before,
            "the injected blackhole must discard actual peer traffic"
        );

        proxy.set_mode(FaultMode::Pass);
        assert_eq!(proxy.mode(), FaultMode::Pass);
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()?;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let response = http.get(format!("{}/health/ready", cluster.nodes[1].url)).send().await?;
            let status = response.status();
            let body: serde_json::Value = response.json().await?;
            // Reachable peers can still have Returning disk handles that reject
            // writes. Wait for this node's live writer inventory to be Online.
            if status.as_u16() == 200
                && body["details"]["storage"]["source"] == "local_runtime"
                && body["details"]["storage"]["writeQuorum"] == true
                && body["details"]["storage"]["unavailableDrives"]
                    .as_array()
                    .is_some_and(Vec::is_empty)
                && body["details"]["lock"]["ready"] == true
            {
                break;
            }
            assert!(Instant::now() < deadline, "peer write quorum did not recover: HTTP {status}, {body}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        client
            .put_object()
            .bucket(BUCKET)
            .key("volume-proxy/recovered")
            .body(bytes::Bytes::copy_from_slice(&payload).into())
            .send()
            .await?;
        for key in ["volume-proxy/object", "volume-proxy/authenticated", "volume-proxy/recovered"] {
            let got = client.get_object().bucket(BUCKET).key(key).send().await?;
            let body = got.body.collect().await?.into_bytes();
            assert_eq!(body.as_ref(), payload, "proxy recovery must preserve the full object body for {key}");
        }
        let rejected = client
            .head_object()
            .bucket(BUCKET)
            .key("volume-proxy/rejected")
            .send()
            .await
            .expect_err("a rejected proxied write must never become visible after recovery");
        assert_eq!(rejected.raw_response().map(|response| response.status().as_u16()), Some(404));
        Ok(())
    }
    .await;

    proxy.shutdown().await;
    result
}

/// On a two-pool cluster (`pool_idx` 0 and 1), non-marker bulk deletes
/// (both unversioned batches and explicit-version batches) must not acquire
/// a blocking cross-pool capacity/mutation fence that starves concurrent PUTs
/// arriving on the peer pool.
#[tokio::test]
async fn cluster_two_pool_non_marker_bulk_delete_does_not_starve_peer_pool_puts() -> TestResult {
    use aws_sdk_s3::types::{BucketVersioningStatus, Delete, ObjectIdentifier, VersioningConfiguration};
    use futures::stream::{self, StreamExt, TryStreamExt};

    crate::common::init_logging();

    let mut cluster =
        RustFSTestClusterEnvironment::with_topology(ClusterTopology::per_node_pools(2, vec![vec![0], vec![1]])).await?;
    assert_eq!(cluster.nodes[0].pool_idx, 0);
    assert_eq!(cluster.nodes[1].pool_idx, 1);

    cluster.start().await?;

    let unv_bucket = "twopool-non-marker-bulk-unv";
    let ver_bucket = "twopool-non-marker-bulk-ver";
    cluster.create_test_bucket(unv_bucket).await?;
    cluster.create_test_bucket(ver_bucket).await?;

    let pool0 = cluster.create_s3_client(0)?;
    let pool1 = cluster.create_s3_client(1)?;

    // Phase 1: Unversioned bulk delete (64 live keys + 32 clean-absent keys) on pool 0
    // concurrently with 24 PUTs on peer pool 1.
    let unv_live_keys: Vec<String> = (0..64).map(|i| format!("bulk-unv/live-{i:03}.bin")).collect();
    let seed_payload = vec![0x42u8; 32 * 1024];
    stream::iter(unv_live_keys.iter().cloned())
        .map(|key| {
            let client = pool0.clone();
            let payload = seed_payload.clone();
            async move {
                client
                    .put_object()
                    .bucket(unv_bucket)
                    .key(&key)
                    .body(payload.into())
                    .send()
                    .await?;
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            }
        })
        .buffer_unordered(8)
        .try_collect::<Vec<_>>()
        .await?;

    let mut unv_delete_ids = Vec::with_capacity(96);
    for key in &unv_live_keys {
        unv_delete_ids.push(ObjectIdentifier::builder().key(key).build()?);
    }
    for i in 0..32 {
        unv_delete_ids.push(
            ObjectIdentifier::builder()
                .key(format!("bulk-unv/absent-{i:03}.bin"))
                .build()?,
        );
    }

    let peer_unv_keys: Vec<(String, Vec<u8>)> = (0..24)
        .map(|i| (format!("peer-put-unv/obj-{i:02}.bin"), vec![(i as u8).wrapping_add(1); 32 * 1024]))
        .collect();

    let unv_del_fut = timeout(
        Duration::from_secs(30),
        pool0
            .delete_objects()
            .bucket(unv_bucket)
            .delete(Delete::builder().set_objects(Some(unv_delete_ids)).build()?)
            .send(),
    );
    let peer_unv_put_fut = timeout(Duration::from_secs(30), async {
        for (key, body) in &peer_unv_keys {
            pool1
                .put_object()
                .bucket(unv_bucket)
                .key(key)
                .body(bytes::Bytes::copy_from_slice(body).into())
                .send()
                .await?;
        }
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    });

    let (unv_del_res, peer_unv_put_res) = tokio::join!(unv_del_fut, peer_unv_put_fut);
    let unv_del_out = unv_del_res.map_err(|_| "unversioned two-pool DeleteObjects timed out")??;
    peer_unv_put_res.map_err(|_| "concurrent peer-pool PUTs starved during unversioned bulk delete")??;
    assert!(
        unv_del_out.errors().is_empty(),
        "unversioned two-pool bulk delete returned errors: {:?}",
        unv_del_out.errors()
    );
    assert_eq!(unv_del_out.deleted().len(), 96);

    for (key, expected_body) in &peer_unv_keys {
        for (idx, client) in [&pool0, &pool1].iter().enumerate() {
            let got = client.get_object().bucket(unv_bucket).key(key).send().await?;
            assert_eq!(
                got.body.collect().await?.into_bytes().as_ref(),
                expected_body.as_slice(),
                "node {idx}: peer-pool unversioned PUT {key} corrupted"
            );
        }
    }
    for key in unv_live_keys.iter().take(8) {
        assert!(
            pool1.head_object().bucket(unv_bucket).key(key).send().await.is_err(),
            "deleted unversioned key {key} must be absent on peer pool"
        );
    }

    // Phase 2: Explicit-version (non-marker) bulk delete (48 explicit versions) on pool 0
    // concurrently with 24 versioned PUTs on peer pool 1.
    pool0
        .put_bucket_versioning()
        .bucket(ver_bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Enabled)
                .build(),
        )
        .send()
        .await?;

    let ver_targets: Vec<(String, String)> = stream::iter(0..48usize)
        .map(|i| {
            let client = pool0.clone();
            let payload = seed_payload.clone();
            async move {
                let key = format!("bulk-ver/obj-{i:03}.bin");
                let put = client
                    .put_object()
                    .bucket(ver_bucket)
                    .key(&key)
                    .body(payload.into())
                    .send()
                    .await?;
                let vid = put.version_id().ok_or("versioned PUT omitted version_id")?.to_string();
                Ok::<(String, String), Box<dyn std::error::Error + Send + Sync>>((key, vid))
            }
        })
        .buffer_unordered(8)
        .try_collect()
        .await?;

    let ver_delete_ids: Vec<ObjectIdentifier> = ver_targets
        .iter()
        .map(|(k, vid)| ObjectIdentifier::builder().key(k).version_id(vid).build())
        .collect::<Result<Vec<_>, _>>()?;

    let peer_ver_keys: Vec<(String, Vec<u8>)> = (0..24)
        .map(|i| (format!("peer-put-ver/obj-{i:02}.bin"), vec![(i as u8).wrapping_add(0x80); 32 * 1024]))
        .collect();

    let ver_del_fut = timeout(
        Duration::from_secs(30),
        pool0
            .delete_objects()
            .bucket(ver_bucket)
            .delete(Delete::builder().set_objects(Some(ver_delete_ids)).build()?)
            .send(),
    );
    let peer_ver_put_fut = timeout(Duration::from_secs(30), async {
        for (key, body) in &peer_ver_keys {
            pool1
                .put_object()
                .bucket(ver_bucket)
                .key(key)
                .body(bytes::Bytes::copy_from_slice(body).into())
                .send()
                .await?;
        }
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    });

    let (ver_del_res, peer_ver_put_res) = tokio::join!(ver_del_fut, peer_ver_put_fut);
    let ver_del_out = ver_del_res.map_err(|_| "explicit-version two-pool DeleteObjects timed out")??;
    peer_ver_put_res.map_err(|_| "concurrent peer-pool PUTs starved during explicit-version bulk delete")??;
    assert!(
        ver_del_out.errors().is_empty(),
        "explicit-version two-pool bulk delete returned errors: {:?}",
        ver_del_out.errors()
    );
    assert_eq!(ver_del_out.deleted().len(), 48);
    assert!(
        ver_del_out.deleted().iter().all(|d| d.delete_marker() != Some(true)),
        "explicit-version deletes must not create delete markers"
    );

    let remaining_bulk = pool1
        .list_object_versions()
        .bucket(ver_bucket)
        .prefix("bulk-ver/")
        .send()
        .await?;
    assert!(
        remaining_bulk.versions().is_empty() && remaining_bulk.delete_markers().is_empty(),
        "all 48 explicit versions must be purged cleanly: {remaining_bulk:?}"
    );

    for (key, expected_body) in &peer_ver_keys {
        let got = pool0.get_object().bucket(ver_bucket).key(key).send().await?;
        assert_eq!(
            got.body.collect().await?.into_bytes().as_ref(),
            expected_body.as_slice(),
            "peer-pool versioned PUT {key} corrupted"
        );
    }

    cluster.stop();
    Ok(())
}
