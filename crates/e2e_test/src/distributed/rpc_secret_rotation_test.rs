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

//! Replacing the internode RPC secret on a running four-node cluster.
//!
//! The unit tests of `http_auth.rs` show that each verifier accepts a MAC made
//! under the signing secret or under the accept-only secret. They cannot show
//! that deployed servers, each reading its own RPC secret file, keep working
//! while their signing secrets differ. This test takes real `rustfs` processes
//! through the three files of `docs/operations/internode-rpc-secret.md`, one
//! node at a time, and checks every node against every peer after each restart.
//!
//! # Why a successful write is not enough
//!
//! The layout is four nodes with one drive each in one erasure set. A write
//! succeeds at quorum, which three drives satisfy, so a peer that rejected the
//! writer would go unnoticed. The check is therefore that the object is on all
//! four drives: every peer accepted the calls the writer signed. A small object
//! is stored inline and travels in control RPCs. A large one is stored in part
//! files: the writer sends them to its peers as data streams that end in a
//! signed trailer, and a reader takes them from its peers as framed streams. A
//! read needs more shards than one drive holds, so each read also crosses nodes.
//!
//! # Both directions while the signing values differ
//!
//! After the first node has the step 2 file it signs with the new value and the
//! others still sign with the old one. Its writes reach them signed with the
//! new value, and theirs reach it signed with the old value.
//!
//! # The rejection is checked too
//!
//! Every acceptance above would also hold if nothing were verified. So after
//! step 3 one node goes back to the step 1 file, with which it was a working
//! member during step 1: it signs with the old value. The one thing that has
//! changed is that its peers no longer accept that value. Each of them must
//! log that it rejected the node's signature, and a write through the node
//! must not succeed.

use super::harness::{
    DistCluster, DistLayout, TestResult, assert_object_bytes, payload_for, put_object, s3_probe_client, unique_bucket,
    wait_for_ready,
};
use crate::common::init_logging;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};
use uuid::Uuid;

pub(super) const OLD_SECRET: &str = "rotation-test-old-rpc-secret";
pub(super) const NEW_SECRET: &str = "rotation-test-new-rpc-secret";
/// Stored inline with the object metadata.
const SMALL_OBJECT: usize = 1024;
/// Stored in part files, which a writer sends to its peers as data streams.
const LARGE_OBJECT: usize = 2 * 1024 * 1024 + 17;
const CONVERGENCE_TIMEOUT: Duration = Duration::from_secs(60);
/// Logged at error level by a server that rejects the signature of an internode call.
pub(super) const REJECTED_SIGNATURE_LOG: &str = "RPC signature verification failed";

pub(super) fn secret_file(signing: &str, accept_only: Option<&str>) -> String {
    match accept_only {
        Some(accept_only) => format!(r#"{{"version":1,"signing":"{signing}","accept_only":"{accept_only}"}}"#),
        None => format!(r#"{{"version":1,"signing":"{signing}"}}"#),
    }
}

struct RotatingCluster {
    dist: DistCluster,
    secret_files: Vec<PathBuf>,
    log_dir: PathBuf,
    bucket: String,
}

impl RotatingCluster {
    /// Start four nodes that each read the old value from their own RPC secret file.
    async fn start() -> TestResult<Self> {
        let mut dist = DistCluster::new_stopped(DistLayout::FourNodeFourDisk).await?;
        let root = PathBuf::from(&dist.cluster.temp_dir);
        std::fs::create_dir_all(&root)?;
        let log_dir = root.join("rpc-secret-rotation-logs");
        dist.capture_logs_under(&log_dir)?;
        let mut secret_files = Vec::new();
        for node in 0..dist.cluster.nodes.len() {
            let path = root.join(format!("rpc-secret-node-{node}.json"));
            std::fs::write(&path, secret_file(OLD_SECRET, None))?;
            dist.cluster
                .set_node_env(node, rustfs_credentials::ENV_RPC_SECRET_FILE, path.to_string_lossy().into_owned())?;
            secret_files.push(path);
        }
        dist.cluster.start().await?;
        wait_for_ready(&dist.cluster).await?;
        let bucket = unique_bucket("rpc-secret-rotation");
        dist.create_bucket(&bucket).await?;
        Ok(Self {
            dist,
            secret_files,
            log_dir,
            bucket,
        })
    }

    fn nodes(&self) -> usize {
        self.dist.cluster.nodes.len()
    }

    /// Give one node another RPC secret file the way an operator does: stop the
    /// server, replace the file, start the server.
    async fn apply(&mut self, node: usize, file: &str) -> TestResult {
        self.dist.cluster.stop_node(node)?;
        std::fs::write(&self.secret_files[node], file)?;
        self.dist.cluster.start_node(node).await?;
        wait_for_ready(&self.dist.cluster).await
    }

    fn drive_holds(&self, node: usize, key: &str) -> bool {
        Path::new(&self.dist.cluster.nodes[node].data_dir)
            .join(&self.bucket)
            .join(key)
            .join("xl.meta")
            .is_file()
    }

    /// Whether `key` is on the drive of each of `nodes`, allowing a moment for
    /// a write that returned at quorum to finish on the last drive.
    async fn drives_hold(&self, nodes: &[usize], key: &str) -> bool {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if nodes.iter().all(|&node| self.drive_holds(node, key)) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// Write through `writer` until one object is on the drive of each of
    /// `nodes`, and return it.
    ///
    /// A write that misses a drive is tried again under a new key: a writer
    /// does not write to a peer that has just restarted until it has
    /// reconnected to it. A peer that keeps rejecting the writer never gets
    /// the object, and the attempts end at the timeout.
    async fn write_reaching(&self, stage: &str, writer: usize, size: usize, nodes: &[usize]) -> TestResult<(String, Vec<u8>)> {
        let client = s3_probe_client(&self.dist.client(writer)?);
        let deadline = Instant::now() + CONVERGENCE_TIMEOUT;
        loop {
            let key = format!("{stage}-node{writer}-{size}-{}", Uuid::new_v4().simple());
            let body = payload_for(&key, size);
            if put_object(&client, &self.bucket, &key, body.clone()).await.is_ok() && self.drives_hold(nodes, &key).await {
                return Ok((key, body));
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "{stage}: no {size}-byte write through node {writer} reached the drives of nodes {nodes:?} within {CONVERGENCE_TIMEOUT:?}"
                )
                .into());
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    /// Every node writes a small and a large object that reach every drive,
    /// every node reads them back, and no node has logged a rejected signature.
    async fn assert_every_node_reaches_every_peer(&self, stage: &str) -> TestResult {
        let every_node: Vec<usize> = (0..self.nodes()).collect();
        for writer in 0..self.nodes() {
            for size in [SMALL_OBJECT, LARGE_OBJECT] {
                let (key, body) = self.write_reaching(stage, writer, size, &every_node).await?;
                for reader in 0..self.nodes() {
                    assert_object_bytes(&self.dist.client(reader)?, &self.bucket, &key, &body)
                        .await
                        .map_err(|err| {
                            format!("{stage}: read through node {reader} of an object written through node {writer}: {err}")
                        })?;
                }
            }
        }
        self.assert_no_rejected_signature_logged(stage)
    }

    fn node_log(&self, node: usize) -> TestResult<String> {
        Ok(std::fs::read_to_string(self.log_dir.join(format!("node-{node}.log")))?)
    }

    fn assert_no_rejected_signature_logged(&self, stage: &str) -> TestResult {
        for node in 0..self.nodes() {
            if self.node_log(node)?.contains(REJECTED_SIGNATURE_LOG) {
                return Err(format!("{stage}: node {node} logged a rejected internode signature").into());
            }
        }
        Ok(())
    }

    /// The servers took their secrets from the files, not from another source.
    fn assert_every_node_loaded_its_file(&self) -> TestResult {
        for node in 0..self.nodes() {
            if !self.node_log(node)?.contains("rpc_secret_file_loaded") {
                return Err(format!("node {node} did not report loading its RPC secret file").into());
            }
        }
        Ok(())
    }

    /// With step 3 in place on its peers, put one node back on the step 1 file.
    ///
    /// The node signs with the old value, which its peers no longer accept:
    /// every peer logs a rejected signature, and a write through the node does
    /// not succeed. Back on the step 3 file the node is a full member again.
    async fn assert_old_signing_value_is_rejected(&mut self) -> TestResult {
        let straggler = self.nodes() - 1;
        let peers: Vec<usize> = (0..straggler).collect();
        let mut logged_before = Vec::with_capacity(peers.len());
        for &node in &peers {
            logged_before.push(self.node_log(node)?.len());
        }

        self.dist.cluster.stop_node(straggler)?;
        std::fs::write(&self.secret_files[straggler], secret_file(OLD_SECRET, Some(NEW_SECRET)))?;
        // The node cannot join its peers, so wait for its listener only.
        self.dist.cluster.start_node_process(straggler).await?;

        let deadline = Instant::now() + CONVERGENCE_TIMEOUT;
        loop {
            let mut rejecting = 0;
            for (&node, &before) in peers.iter().zip(&logged_before) {
                let log = self.node_log(node)?;
                if log.get(before..).unwrap_or(&log).contains(REJECTED_SIGNATURE_LOG) {
                    rejecting += 1;
                }
            }
            if rejecting == peers.len() {
                break;
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "{rejecting} of {} peers logged a rejected signature from the node that signs with the retired value",
                    peers.len()
                )
                .into());
            }
            sleep(Duration::from_millis(500)).await;
        }

        let client = s3_probe_client(&self.dist.client(straggler)?);
        let key = format!("straggler-signs-old-{}", Uuid::new_v4().simple());
        let written = timeout(
            Duration::from_secs(20),
            put_object(&client, &self.bucket, &key, payload_for(&key, SMALL_OBJECT)),
        )
        .await;
        if matches!(written, Ok(Ok(()))) {
            return Err("a write through a node that signs with the retired value succeeded".into());
        }
        if (0..self.nodes()).any(|node| self.drive_holds(node, &key)) {
            return Err("a drive stored an object written through a node that signs with the retired value".into());
        }

        self.apply(straggler, &secret_file(NEW_SECRET, None)).await?;
        let every_node: Vec<usize> = (0..self.nodes()).collect();
        for writer in 0..self.nodes() {
            self.write_reaching("straggler-restored", writer, SMALL_OBJECT, &every_node)
                .await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn four_node_rpc_secret_replacement_keeps_every_node_reachable_and_retires_the_old_value() -> TestResult {
    init_logging();
    let mut cluster = RotatingCluster::start().await?;
    cluster.assert_every_node_loaded_its_file()?;
    cluster.assert_every_node_reaches_every_peer("old-value-only").await?;

    let steps = [
        ("step1", secret_file(OLD_SECRET, Some(NEW_SECRET))),
        ("step2", secret_file(NEW_SECRET, Some(OLD_SECRET))),
        ("step3", secret_file(NEW_SECRET, None)),
    ];
    for (step, file) in &steps {
        for node in 0..cluster.nodes() {
            cluster.apply(node, file).await?;
            // The nodes up to this one have this step's file and the others the previous one.
            cluster
                .assert_every_node_reaches_every_peer(&format!("{step}-after-node{node}"))
                .await?;
        }
    }

    cluster.assert_old_signing_value_is_rejected().await
}
