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

//! Multi-node E2E regression for BUG-NEW-2:
//! When OTLP observability metrics are enabled on a multi-node cluster, graceful
//! cluster shutdown / restart must NOT trigger `.rustfs.sys/buckets/.compression.json`
//! lock acquisition timeouts or `NamespaceLockQuorumUnavailable` errors, and
//! concurrent compressed writes across multiple nodes must survive graceful
//! restart without corrupting or losing objects.

use super::harness::{DistCluster, DistLayout, TestResult, assert_object_bytes, unique_bucket, wait_for_ready};
use crate::common::init_logging;
use aws_sdk_s3::primitives::ByteStream;
use std::fs;
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

struct SinkCollector {
    endpoint: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl SinkCollector {
    async fn start() -> TestResult<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((mut stream, _)) = accepted else { break };
                        tokio::spawn(async move {
                            let mut buf = [0u8; 8192];
                            let _ = stream.read(&mut buf).await;
                            let _ = stream
                                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .await;
                        });
                    }
                }
            }
        });
        Ok(Self {
            endpoint: format!("http://{addr}"),
            shutdown_tx: Some(shutdown_tx),
            handle: Some(handle),
        })
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.handle.take() {
            let _ = h.await;
        }
    }
}

fn scan_logs_for_compression_lock_errors(log_dir: &Path) -> TestResult<Vec<String>> {
    let mut violations = Vec::new();
    for entry in fs::read_dir(log_dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let content = fs::read_to_string(&path)?;
        for (line_no, line) in content.lines().enumerate() {
            let is_compression_error = (line.contains(".compression.json")
                && (line.contains("Lock acquisition timeout")
                    || line.contains("NamespaceLockQuorumUnavailable")
                    || line.contains("save_config_with_opts: err:")))
                || line.contains("Failed to persist compression total to backend")
                || line.contains("Skipping compression total persist");
            if is_compression_error {
                violations.push(format!("{}:{}: {}", path.display(), line_no + 1, line));
            }
        }
    }
    Ok(violations)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LoadedCompressionTotal {
    original: u64,
    compressed: u64,
    operations: u64,
}

fn parse_loaded_compression_totals(log_dir: &Path) -> TestResult<Vec<LoadedCompressionTotal>> {
    let mut totals = Vec::new();
    for entry in fs::read_dir(log_dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let content = fs::read_to_string(&path)?;
        for line in content.lines() {
            const PREFIX: &str = "Loaded compression total info: ";
            if !line.contains(PREFIX) {
                continue;
            }
            let event = serde_json::from_str::<serde_json::Value>(line).ok();
            let message = event.as_ref().and_then(|value| value["message"].as_str()).unwrap_or(line);
            let Some((_, rest)) = message.split_once(PREFIX) else {
                continue;
            };
            let mut original = None;
            let mut compressed = None;
            let mut operations = None;
            for part in rest.split(',') {
                let trimmed = part.trim();
                if let Some(v) = trimmed.strip_prefix("original=") {
                    original = v.split_whitespace().next().and_then(|n| n.parse::<u64>().ok());
                } else if let Some(v) = trimmed.strip_prefix("compressed=") {
                    compressed = v.split_whitespace().next().and_then(|n| n.parse::<u64>().ok());
                } else if let Some(v) = trimmed.strip_prefix("operations=") {
                    operations = v.split_whitespace().next().and_then(|n| n.parse::<u64>().ok());
                }
            }
            if let (Some(original), Some(compressed), Some(operations)) = (original, compressed, operations) {
                totals.push(LoadedCompressionTotal {
                    original,
                    compressed,
                    operations,
                });
            }
        }
    }
    Ok(totals)
}

#[tokio::test]
async fn multi_node_otlp_graceful_restart_avoids_compression_json_lock_stampede() -> TestResult {
    init_logging();
    let collector = SinkCollector::start().await?;
    let metric_ep = format!("{}/v1/metrics", collector.endpoint);
    let log_dir = tempfile::tempdir()?;

    let mut dist = DistCluster::new_stopped_with_env(
        DistLayout::FourNodeFourDisk,
        &[
            ("RUSTFS_COMPRESSION_ENABLED", "true"),
            ("RUSTFS_OBS_ENDPOINT", collector.endpoint.as_str()),
            ("RUSTFS_OBS_METRIC_ENDPOINT", metric_ep.as_str()),
            ("RUSTFS_OBS_METER_INTERVAL", "2"),
            ("RUSTFS_OBS_LOG_STDOUT_ENABLED", "true"),
        ],
    )
    .await?;
    dist.capture_logs_under(log_dir.path())?;
    dist.cluster.start().await?;
    wait_for_ready(&dist.cluster).await?;

    let bucket = unique_bucket("ephyra-comp-shutdown");
    dist.create_bucket(&bucket).await?;

    // Phase 1: Clean graceful restart with OTLP metrics initialized on all 4 nodes
    // and zero compressed objects written — must take zero-IO shutdown fast-exit.
    dist.restart_current_binary_gracefully().await?;
    let phase1_violations = scan_logs_for_compression_lock_errors(log_dir.path())?;
    assert!(
        phase1_violations.is_empty(),
        "BUG-NEW-2 regression on clean multi-node restart: {phase1_violations:#?}"
    );

    // Phase 2: Write compressible payloads concurrently across all 4 nodes so each node
    // accumulates dirty compression totals, then perform a rolling graceful restart across
    // all 4 nodes (preserving write quorum as each node flushes its delta under the exclusive
    // `.compression.json` write lock) followed by a verification restart on node 0 to confirm
    // the accumulated totals survive restart.
    let clients = dist.clients()?;
    let compressible_payload = b"RustFS-Ephyra-Compressible-Block-0123456789abcdef\n".repeat(400);
    let expected_ops_per_node = 4usize;
    let total_phase2_ops = (clients.len() * expected_ops_per_node) as u64;
    let expected_phase2_original = total_phase2_ops * compressible_payload.len() as u64;
    let mut put_tasks = tokio::task::JoinSet::new();
    for (node_idx, client) in clients.iter().cloned().enumerate() {
        let bkt = bucket.clone();
        let data = compressible_payload.clone();
        put_tasks.spawn(async move {
            for obj_idx in 0..expected_ops_per_node {
                let key = format!("node-{node_idx}/obj-{obj_idx}.txt");
                client
                    .put_object()
                    .bucket(&bkt)
                    .key(&key)
                    .body(ByteStream::from(data.clone()))
                    .send()
                    .await
                    .expect("compressed multi-node PutObject must succeed");
            }
        });
    }
    while let Some(res) = put_tasks.join_next().await {
        res?;
    }

    for node_idx in 0..clients.len() {
        dist.cluster.stop_node_gracefully(node_idx).await?;
        dist.cluster.start_node(node_idx).await?;
        wait_for_ready(&dist.cluster).await?;
    }
    // Restart node 0 once more so it reloads the final merged `.compression.json` written by all 4 nodes.
    dist.cluster.stop_node_gracefully(0).await?;
    dist.cluster.start_node(0).await?;
    wait_for_ready(&dist.cluster).await?;

    let phase2_violations = scan_logs_for_compression_lock_errors(log_dir.path())?;
    assert!(
        phase2_violations.is_empty(),
        "BUG-NEW-2 regression after dirty multi-node compressed writes + rolling restart: {phase2_violations:#?}"
    );

    let loaded_totals = parse_loaded_compression_totals(log_dir.path())?;
    assert!(
        loaded_totals.iter().any(|t| {
            t.operations == total_phase2_ops
                && t.original == expected_phase2_original
                && t.compressed > 0
                && t.compressed < t.original
        }),
        "persisted `.compression.json` totals must accumulate all {total_phase2_ops} multi-node compressed writes and survive restart; observed startup loads: {loaded_totals:#?}"
    );

    // Verify all compressed objects remain byte-exact after restart across nodes.
    let verify_client = dist.client(0)?;
    for node_idx in 0..clients.len() {
        for obj_idx in 0..expected_ops_per_node {
            let key = format!("node-{node_idx}/obj-{obj_idx}.txt");
            assert_object_bytes(&verify_client, &bucket, &key, &compressible_payload).await?;
        }
    }

    drop(dist);
    collector.stop().await;
    Ok(())
}
