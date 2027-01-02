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

//! End-to-end distributed regression tests for bidirectional HTTP <-> HTTPS
//! cluster endpoint protocol transitions across single-pool and multi-pool deployments.

use super::harness::{DistCluster, DistLayout, TestResult, unique_bucket};
use crate::tls_gen;
use aws_sdk_s3::primitives::ByteStream;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::PathBuf;

fn deterministic_payload(seed: u8, len: usize) -> (Vec<u8>, String) {
    let mut buf = Vec::with_capacity(len);
    let mut state = u64::from(seed).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (len as u64);
    for _ in 0..len {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        buf.push((state >> 33) as u8);
    }
    let sha = hex_simd::encode_to_string(Sha256::digest(&buf), hex_simd::AsciiCase::Lower);
    (buf, sha)
}

async fn verify_all_objects_across_all_nodes(
    dist: &DistCluster,
    bucket: &str,
    ledger: &BTreeMap<String, (usize, String)>,
) -> TestResult {
    let clients = dist.clients()?;
    for (node_idx, client) in clients.iter().enumerate() {
        for (key, (expected_len, expected_sha)) in ledger {
            let mut out = client.get_object().bucket(bucket).key(key).send().await?;
            assert_eq!(
                out.content_length(),
                Some(i64::try_from(*expected_len)?),
                "node {node_idx} content-length mismatch for {key}"
            );
            let mut hasher = Sha256::new();
            let mut total = 0usize;
            while let Some(chunk) = out.body.next().await {
                let chunk = chunk?;
                total += chunk.len();
                hasher.update(&chunk);
            }
            let got_sha = hex_simd::encode_to_string(hasher.finalize(), hex_simd::AsciiCase::Lower);
            assert_eq!(total, *expected_len, "node {node_idx} byte length mismatch for {key}");
            assert_eq!(&got_sha, expected_sha, "node {node_idx} sha256 mismatch for {key}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_node_bidirectional_http_https_protocol_switch_preserves_data() -> TestResult {
    let mut dist = DistCluster::new_stopped(DistLayout::FourByFour).await?;
    dist.cluster.start().await?;
    let temp_root = PathBuf::from(&dist.cluster.temp_dir);
    let tls_dir = temp_root.join("tls-switch");
    tls_gen::run(tls_gen::Args {
        out_dir: tls_dir.clone(),
        days: 2,
        force: false,
    })?;

    let bucket = unique_bucket("proto-switch");
    let mut ledger = BTreeMap::new();

    // Stage 1: Initial HTTP deployment — create bucket and write inline + multi-stripe objects.
    {
        let clients = dist.clients()?;
        assert!(dist.cluster.nodes.iter().all(|n| n.url.starts_with("http://")));
        clients[0].create_bucket().bucket(&bucket).send().await?;
        for (idx, size) in [(1u8, 17 * 1024usize), (2u8, 2 * 1024 * 1024 + 321)] {
            let key = format!("http-era/obj-{idx}");
            let (payload, sha) = deterministic_payload(idx, size);
            clients[usize::from(idx) % clients.len()]
                .put_object()
                .bucket(&bucket)
                .key(&key)
                .body(ByteStream::from(payload))
                .send()
                .await?;
            ledger.insert(key, (size, sha));
        }
    }
    verify_all_objects_across_all_nodes(&dist, &bucket, &ledger).await?;

    // Stage 2: Stop HTTP cluster, switch endpoints to HTTPS, restart, and verify + write new objects.
    dist.cluster.stop();
    dist.cluster.enable_tls(&tls_dir).await?;
    assert!(dist.cluster.nodes.iter().all(|n| n.url.starts_with("https://")));
    dist.cluster.start().await?;
    verify_all_objects_across_all_nodes(&dist, &bucket, &ledger).await?;
    {
        let clients = dist.clients()?;
        let key = "https-era/obj-3".to_string();
        let size = 1024 * 1024 + 777;
        let (payload, sha) = deterministic_payload(3, size);
        clients[2]
            .put_object()
            .bucket(&bucket)
            .key(&key)
            .body(ByteStream::from(payload))
            .send()
            .await?;
        ledger.insert(key, (size, sha));
    }
    verify_all_objects_across_all_nodes(&dist, &bucket, &ledger).await?;

    // Stage 3: Switch back from HTTPS to HTTP, restart, verify historical HTTP + HTTPS objects, and write again.
    dist.cluster.stop();
    dist.cluster.disable_tls()?;
    assert!(dist.cluster.nodes.iter().all(|n| n.url.starts_with("http://")));
    dist.cluster.start().await?;
    verify_all_objects_across_all_nodes(&dist, &bucket, &ledger).await?;
    {
        let clients = dist.clients()?;
        let key = "http-round2/obj-4".to_string();
        let size = 512 * 1024 + 19;
        let (payload, sha) = deterministic_payload(4, size);
        clients[3]
            .put_object()
            .bucket(&bucket)
            .key(&key)
            .body(ByteStream::from(payload))
            .send()
            .await?;
        ledger.insert(key, (size, sha));
    }

    // Stage 4: Switch HTTP -> HTTPS once more to confirm multi-cycle PoolMeta V3 convergence.
    dist.cluster.stop();
    dist.cluster.enable_tls(&tls_dir).await?;
    dist.cluster.start().await?;
    verify_all_objects_across_all_nodes(&dist, &bucket, &ledger).await?;

    Ok(())
}
