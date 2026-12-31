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

//! End-to-end real-binary regression tests for startup and transition
//! transient-error latch recovery (`rustfs/rustfs#10949` and sibling subsystems).
//!
//! Exercises the real compiled `rustfs` binary across:
//! 1. Degraded 3/4 disk startup followed by live disk rejoin without server
//!    restart, verifying S3 data integrity, background heal convergence, and
//!    `/health/ready` liveness.
//! 2. SIGKILL restart with a freshly replaced empty disk, verifying admin
//!    info, audit target inventory, notification target inventory, root/bucket
//!    heal convergence, and second-restart durability.

#[cfg(test)]
mod tests {
    use crate::chaos::{DiskFaultHarness, start_root_heal_when_control_ready};
    use crate::common::{admin_request, init_logging, local_http_client};
    use aws_sdk_s3::Client;
    use aws_sdk_s3::primitives::ByteStream;
    use reqwest::StatusCode;
    use sha2::{Digest, Sha256};
    use std::collections::HashSet;
    use std::error::Error;
    use tokio::time::{Duration, Instant, interval, timeout};
    use tracing::info;

    type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

    const IO_TIMEOUT: Duration = Duration::from_secs(60);

    fn sha256_hex(data: &[u8]) -> String {
        let digest = Sha256::digest(data);
        digest.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn deterministic_payload(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| (i as u64).wrapping_mul(2_654_435_761).wrapping_add(u64::from(seed)) as u8)
            .collect()
    }

    async fn put_and_record(
        client: &Client,
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        manifest: &mut Vec<(String, String)>,
    ) -> TestResult {
        let digest = sha256_hex(&body);
        timeout(
            IO_TIMEOUT,
            client
                .put_object()
                .bucket(bucket)
                .key(key)
                .body(ByteStream::from(body))
                .send(),
        )
        .await
        .map_err(|_| format!("PUT {key} timed out"))??;
        manifest.push((key.to_string(), digest));
        Ok(())
    }

    async fn verify_manifest(client: &Client, bucket: &str, manifest: &[(String, String)], phase: &str) -> TestResult {
        for (key, expected_sha) in manifest {
            let resp = timeout(IO_TIMEOUT, client.get_object().bucket(bucket).key(key).send())
                .await
                .map_err(|_| format!("GET {key} timed out during {phase}"))?
                .map_err(|err| format!("GET {key} failed during {phase}: {err}"))?;
            let bytes = resp
                .body
                .collect()
                .await
                .map_err(|err| format!("GET {key} body collect failed during {phase}: {err}"))?
                .into_bytes();
            let actual_sha = sha256_hex(&bytes);
            if actual_sha != *expected_sha {
                return Err(
                    format!("SHA256 mismatch for {key} during {phase}: expected {expected_sha}, got {actual_sha}").into(),
                );
            }
        }
        Ok(())
    }

    async fn assert_ready_and_admin_endpoints(harness: &DiskFaultHarness, phase: &str) -> TestResult {
        let ready = local_http_client()
            .get(format!("{}/health/ready", harness.env.url))
            .send()
            .await?;
        assert_eq!(ready.status(), StatusCode::OK, "/health/ready must return 200 during {phase}");

        for path in [
            "/rustfs/admin/v3/info",
            "/rustfs/admin/v3/audit/target/list",
            "/rustfs/admin/v3/target/list",
        ] {
            let (status, body) = admin_request(
                &harness.env.management_url()?,
                http::Method::GET,
                path,
                None,
                &harness.env.access_key,
                &harness.env.secret_key,
            )
            .await?;
            assert_eq!(
                status,
                StatusCode::OK,
                "admin endpoint {path} must return 200 during {phase}, body: {body}"
            );
        }
        Ok(())
    }

    /// Boot degraded (disk0 offline), write objects under degraded quorum, bring
    /// disk0 back online WITHOUT restarting the server, and verify heal rebuilds
    /// disk0 without any startup/MRF latch.
    #[tokio::test]
    async fn test_degraded_boot_then_live_disk_rejoin_heals_without_restart() -> TestResult {
        init_logging();
        info!("E2E: degraded 3/4 boot -> live disk rejoin -> heal without restart");

        let mut harness = DiskFaultHarness::new(4).await?;
        harness.set_env("RUSTFS_SCANNER_CYCLE", "1");
        harness.set_env("RUSTFS_SCANNER_START_DELAY_SECS", "0");
        harness.start_server().await?;

        let client = harness.env.create_s3_client();
        let bucket = "startup-latch-degraded-boot";
        client.create_bucket().bucket(bucket).send().await?;

        let mut manifest = Vec::new();
        put_and_record(&client, bucket, "before/inline.bin", deterministic_payload(4 * 1024, 11), &mut manifest).await?;
        put_and_record(
            &client,
            bucket,
            "before/sharded.bin",
            deterministic_payload(256 * 1024, 12),
            &mut manifest,
        )
        .await?;

        // Crash server, unplug disk0, and boot degraded (3/4 quorum).
        harness.kill_server();
        harness.take_disk_offline(0)?;
        harness.start_server().await?;
        assert_ready_and_admin_endpoints(&harness, "degraded boot with disk0 offline").await?;

        // Write objects while booted degraded so MRF/dirty-journal/heal record missing disk0.
        put_and_record(
            &client,
            bucket,
            "degraded-boot/inline.bin",
            deterministic_payload(6 * 1024, 21),
            &mut manifest,
        )
        .await?;
        put_and_record(
            &client,
            bucket,
            "degraded-boot/sharded.bin",
            deterministic_payload(300 * 1024, 22),
            &mut manifest,
        )
        .await?;
        verify_manifest(&client, bucket, &manifest, "during degraded boot").await?;

        // Reattach disk0 WITHOUT restarting the server and verify recovery converges.
        harness.bring_disk_online(0)?;
        put_and_record(
            &client,
            bucket,
            "post-rejoin/sharded.bin",
            deterministic_payload(192 * 1024, 31),
            &mut manifest,
        )
        .await?;

        let heal_body = r#"{"recursive":true,"dryRun":false,"remove":false,"recreate":true,"scanMode":2,"updateParity":false,"nolock":false}"#;
        let heal_url = format!("{}/rustfs/admin/v3/heal/{}?forceStart=true", harness.env.management_url()?, bucket);
        start_root_heal_when_control_ready(&heal_url, heal_body, &harness.env.access_key, &harness.env.secret_key).await?;

        let keys_to_verify: Vec<String> = manifest.iter().map(|(k, _)| k.clone()).collect();
        let mut remaining: HashSet<String> = keys_to_verify.iter().cloned().collect();
        let deadline = Instant::now() + Duration::from_secs(90);
        let mut tick = interval(Duration::from_secs(1));

        loop {
            remaining.retain(|key| {
                let Some(peer) = harness.census_object_version(1, bucket, key, None).ok() else {
                    return true;
                };
                match harness.census_object_version(0, bucket, key, None) {
                    Ok(rejoined) => !(rejoined.is_complete() && rejoined.expected_part_numbers == peer.expected_part_numbers),
                    Err(_) => true,
                }
            });
            if remaining.is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                return Err(format!("disk0 did not converge after live rejoin without restart; remaining={remaining:?}").into());
            }
            tick.tick().await;
        }

        assert_ready_and_admin_endpoints(&harness, "after live disk rejoin and heal").await?;
        verify_manifest(&client, bucket, &manifest, "after live disk rejoin and heal").await?;
        Ok(())
    }

    /// SIGKILL restart with a replaced empty disk must self-heal cleanly, keep
    /// admin/audit/notify endpoints responsive, and survive a second restart.
    #[tokio::test]
    async fn test_replaced_disk_restart_and_admin_subsystems_stay_unlatched() -> TestResult {
        init_logging();
        info!("E2E: SIGKILL + replaced empty disk + admin subsystems unlatched + second restart");

        let mut harness = DiskFaultHarness::new(4).await?;
        harness.set_env("RUSTFS_SCANNER_CYCLE", "1");
        harness.set_env("RUSTFS_SCANNER_START_DELAY_SECS", "0");
        harness.start_server().await?;

        let client = harness.env.create_s3_client();
        let bucket = "startup-latch-replaced-disk";
        client.create_bucket().bucket(bucket).send().await?;

        let mut manifest = Vec::new();
        for idx in 0u8..3 {
            put_and_record(
                &client,
                bucket,
                &format!("objects/item-{idx}.bin"),
                deterministic_payload(160 * 1024 + usize::from(idx) * 4096, 40 + idx),
                &mut manifest,
            )
            .await?;
        }

        // Replace disk1 with an empty directory across SIGKILL restart.
        harness.kill_server();
        harness.replace_disk_with_empty(1)?;
        harness.restart_server().await?;

        assert_ready_and_admin_endpoints(&harness, "after replaced-disk restart").await?;

        let heal_body = r#"{"recursive":true,"dryRun":false,"remove":false,"recreate":true,"scanMode":2,"updateParity":false,"nolock":false}"#;
        let heal_url = format!("{}/rustfs/admin/v3/heal/{}?forceStart=true", harness.env.management_url()?, bucket);
        start_root_heal_when_control_ready(&heal_url, heal_body, &harness.env.access_key, &harness.env.secret_key).await?;

        let mut remaining: HashSet<String> = manifest.iter().map(|(k, _)| k.clone()).collect();
        let deadline = Instant::now() + Duration::from_secs(90);
        let mut tick = interval(Duration::from_secs(1));

        loop {
            remaining.retain(|key| {
                let Some(peer) = harness.census_object_version(0, bucket, key, None).ok() else {
                    return true;
                };
                match harness.census_object_version(1, bucket, key, None) {
                    Ok(rebuilt) => !(rebuilt.is_complete() && rebuilt.expected_part_numbers == peer.expected_part_numbers),
                    Err(_) => true,
                }
            });
            if remaining.is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                return Err(format!("replaced disk1 did not finish rebuilding within 90s; remaining={remaining:?}").into());
            }
            tick.tick().await;
        }

        // Write one more object after rebuild, then SIGKILL and restart again.
        put_and_record(
            &client,
            bucket,
            "objects/post-heal.bin",
            deterministic_payload(200 * 1024, 99),
            &mut manifest,
        )
        .await?;
        harness.kill_server();
        harness.restart_server().await?;

        assert_ready_and_admin_endpoints(&harness, "after second restart").await?;
        verify_manifest(&client, bucket, &manifest, "after second restart").await?;
        Ok(())
    }
}
