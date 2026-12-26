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

#![recursion_limit = "256"]

use reqwest::{Client, Method, StatusCode};
use rustfs::embedded::{RustFSServerBuilder, find_available_port};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

mod common;

const ACCESS_KEY: &str = "hot-reload-e2e-admin";
const SECRET_KEY: &str = "hot-reload-e2e-secret";
const REGION: &str = "us-east-1";

fn find_distinct_port(used_ports: &[u16]) -> u16 {
    loop {
        let port = find_available_port().expect("available loopback port");
        if used_ports.iter().all(|used| port.abs_diff(*used) > 1) {
            return port;
        }
    }
}

async fn assert_node_listeners(client: &Client, data: &str, management: &str) {
    assert_ne!(data, management);
    for endpoint in [data, management] {
        for probe in ["/health", "/health/ready"] {
            let url = format!("{endpoint}{probe}");
            let response = client.get(&url).send().await.expect("probe node listener");
            assert_eq!(response.status(), StatusCode::OK, "{url}");
        }
    }
    let (status, _) = signed_http(client, data, Method::GET, "/rustfs/admin/v3/pools/maintenance/status", Vec::new()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    faster_hex::hex_string(digest.as_slice())
}

async fn signed_http(
    client: &Client,
    endpoint: &str,
    method: Method,
    path_and_query: &str,
    body: Vec<u8>,
) -> (StatusCode, bytes::Bytes) {
    let host = endpoint.strip_prefix("http://").expect("local HTTP endpoint");
    let url = format!("{endpoint}{path_and_query}");
    let payload_hash = sha256_hex(&body);
    let mut builder = http::Request::builder()
        .method(method.as_str())
        .uri(&url)
        .header(http::header::HOST, host)
        .header("x-amz-content-sha256", &payload_hash);
    if !body.is_empty() {
        builder = builder.header(http::header::CONTENT_TYPE, "application/json");
    }
    let request = builder.body(()).expect("build signed request");
    let signed =
        rustfs_signer::try_sign_v4_headers(request.into_parts().0, body.len() as i64, ACCESS_KEY, SECRET_KEY, "", REGION)
            .expect("sign v4 headers");

    let response = client
        .request(method, url)
        .headers(signed)
        .body(body)
        .send()
        .await
        .expect("send signed request");
    let status = response.status();
    let bytes = response.bytes().await.expect("read response body");
    (status, bytes)
}

async fn signed_json_post(
    client: &Client,
    endpoint: &str,
    path_and_query: &str,
    payload: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let raw = serde_json::to_vec(&payload).expect("serialize request json");
    let (status, bytes) = signed_http(client, endpoint, Method::POST, path_and_query, raw).await;
    let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| serde_json::json!({ "raw": String::from_utf8_lossy(&bytes) }));
    (status, parsed)
}

// Completion is durable before the worker releases its movement slot. Only
// that exclusion may delay a valid removal within the original drain deadline.
async fn removal_preflight(client: &Client, endpoint: &str, deadline: Instant) -> serde_json::Value {
    loop {
        let (status, report) =
            signed_json_post(client, endpoint, "/rustfs/admin/v3/pools/preflight", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK, "decommission preflight failed: {report}");
        let Some([error]) = report["errors"].as_array().map(Vec::as_slice) else {
            return report;
        };
        let draining = report["checks"].as_array().is_some_and(|checks| {
            checks
                .iter()
                .any(|check| check["id"] == "movement_exclusion" && check["status"] == "fail" && check["summary"] == *error)
        });
        if !draining || Instant::now() >= deadline {
            return report;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn signed_json_get(client: &Client, endpoint: &str, path_and_query: &str) -> (StatusCode, serde_json::Value) {
    let (status, bytes) = signed_http(client, endpoint, Method::GET, path_and_query, Vec::new()).await;
    let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| serde_json::json!({ "raw": String::from_utf8_lossy(&bytes) }));
    (status, parsed)
}

fn spawn_configured_test_child(test_name: &str, root: &Path, config_file: &Path, fault_file: &Path) -> std::process::Output {
    Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", test_name, "--nocapture"])
        .env("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true")
        .env("RUSTFS_E2E_CHILD_ACTIVE", "1")
        .env("RUSTFS_E2E_ROOT_DIR", root)
        .env("RUSTFS_CONFIG_FILE", config_file)
        .env("RUSTFS_TEST_POOL_RELOAD_FAULT_FILE", fault_file)
        .output()
        .expect("run configured hot-reload child test")
}

struct PeerDaemonGuard {
    child: Child,
    stop_file: PathBuf,
}

impl PeerDaemonGuard {
    async fn shutdown(mut self) {
        let _ = std::fs::write(&self.stop_file, b"stop\n");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                _ => {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    return;
                }
            }
        }
    }
}

impl Drop for PeerDaemonGuard {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.stop_file, b"stop\n");
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[test]
fn e2e_peer_node_daemon_helper() {
    if std::env::var("RUSTFS_E2E_PEER_DAEMON").as_deref() != Ok("1") {
        return;
    }
    common::run_embedded_test(|| async {
        let addr = std::env::var("RUSTFS_E2E_PEER_ADDR").expect("RUSTFS_E2E_PEER_ADDR");
        let management_addr = std::env::var("RUSTFS_E2E_PEER_MANAGEMENT_ADDR").expect("RUSTFS_E2E_PEER_MANAGEMENT_ADDR");
        let vols_raw = std::env::var("RUSTFS_E2E_PEER_VOLUMES_JSON").expect("RUSTFS_E2E_PEER_VOLUMES_JSON");
        let ready_file = PathBuf::from(std::env::var("RUSTFS_E2E_PEER_READY_FILE").expect("RUSTFS_E2E_PEER_READY_FILE"));
        let stop_file = PathBuf::from(std::env::var("RUSTFS_E2E_PEER_STOP_FILE").expect("RUSTFS_E2E_PEER_STOP_FILE"));
        let volumes: Vec<String> = serde_json::from_str(&vols_raw).expect("parse peer volumes json");

        let server = RustFSServerBuilder::new()
            .address(addr)
            .management_address(management_addr)
            .access_key(ACCESS_KEY)
            .secret_key(SECRET_KEY)
            .region(REGION)
            .volumes(volumes)
            .build()
            .await
            .expect("start distributed peer RustFSServer");

        std::fs::write(&ready_file, b"ready\n").expect("write peer ready marker");
        while !stop_file.exists() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        server.shutdown().await;
    });
}

#[test]
fn pool_maintenance_config_check_preflight_and_zero_downtime_hot_reload_e2e() {
    if std::env::var("RUSTFS_E2E_CHILD_ACTIVE").as_deref() != Ok("1") {
        let root = tempfile::tempdir().expect("tempdir for hot-reload E2E");
        let pool0_dir = root.path().join("pool0");
        let config_file = root.path().join("rustfs.env");
        let fault_file = root.path().join("fault.inject");
        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{}/d{{1...4}}\"\n", pool0_dir.display()))
            .expect("seed initial env file");
        std::fs::write(&fault_file, b"").expect("seed empty fault file");

        let output = spawn_configured_test_child(
            "pool_maintenance_config_check_preflight_and_zero_downtime_hot_reload_e2e",
            root.path(),
            &config_file,
            &fault_file,
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("test result: ok. 1 passed;"),
            "pool hot-reload E2E child must pass:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    common::run_embedded_test(|| async {
        let root_path = PathBuf::from(std::env::var("RUSTFS_E2E_ROOT_DIR").expect("RUSTFS_E2E_ROOT_DIR"));
        let config_file = PathBuf::from(std::env::var("RUSTFS_CONFIG_FILE").expect("RUSTFS_CONFIG_FILE"));
        let fault_file =
            PathBuf::from(std::env::var("RUSTFS_TEST_POOL_RELOAD_FAULT_FILE").expect("RUSTFS_TEST_POOL_RELOAD_FAULT_FILE"));

        let pool0_dir = root_path.join("pool0");
        let pool1_dir = root_path.join("pool1");
        let bad_pool_dir = root_path.join("badpool");

        for idx in 1..=4 {
            std::fs::create_dir_all(pool0_dir.join(format!("d{idx}"))).expect("create pool0 drive dir");
            std::fs::create_dir_all(pool1_dir.join(format!("d{idx}"))).expect("create pool1 drive dir");
        }
        for idx in 1..=2 {
            std::fs::create_dir_all(bad_pool_dir.join(format!("d{idx}"))).expect("create bad pool drive dir");
        }

        let pool0_spec = format!("{}/d{{1...4}}", pool0_dir.display());
        let pool1_spec = format!("{}/d{{1...4}}", pool1_dir.display());
        let bad_pool_spec = format!("{}/d{{1...2}}", bad_pool_dir.display());
        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{pool0_spec}\"\n")).expect("write initial env config");

        let port = find_available_port().expect("find available port");
        let server = RustFSServerBuilder::new()
            .address(format!("127.0.0.1:{port}"))
            .management_address(format!("127.0.0.1:{}", find_distinct_port(&[port])))
            .access_key(ACCESS_KEY)
            .secret_key(SECRET_KEY)
            .region(REGION)
            .volumes(vec![pool0_spec.clone()])
            .build()
            .await
            .expect("start embedded RustFS server with 4-drive erasure pool");
        let endpoint = server.endpoint();
        let management = server.management_endpoint().expect("management listener");
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(60))
            .build()
            .expect("http client");

        // 1. Seed a bucket and object before entering maintenance mode.
        let (status, _) = signed_http(&client, &endpoint, Method::PUT, "/hot-reload-bucket", Vec::new()).await;
        assert_eq!(status, StatusCode::OK, "create test bucket must succeed");

        let before_payload = b"payload-before-expansion-zero-downtime".to_vec();
        let (status, _) = signed_http(
            &client,
            &endpoint,
            Method::PUT,
            "/hot-reload-bucket/before-expand.txt",
            before_payload.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "PUT before expansion must succeed");

        // 2. Security check (`R-P0-2`): custom `configFilePath` override MUST be rejected with 400.
        for path in [
            "/rustfs/admin/v3/pools/maintenance/enter",
            "/rustfs/admin/v3/pools/config/check",
            "/rustfs/admin/v3/pools/preflight",
        ] {
            let (status, body) = signed_json_post(
                &client,
                &management,
                path,
                serde_json::json!({
                    "mode": "expand",
                    "configFilePath": "/tmp/forbidden-custom-config-override.env",
                }),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "custom configFilePath override on `{path}` must return 400: {body}"
            );
        }

        // 3. Inspect baseline maintenance status.
        assert_node_listeners(&client, &endpoint, &management).await;
        let (status, baseline) = signed_json_get(&client, &management, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK, "maintenance status should return 200: {baseline}");
        assert_eq!(baseline["active"], false);
        assert_eq!(baseline["activePoolCount"], 1);
        let pid_before = baseline["processPid"].as_u64().expect("processPid");
        let gen_before = baseline["topologyGeneration"].as_u64().expect("topologyGeneration");

        // 4. Enter expand maintenance mode (passing exact configured `configFilePath` is allowed seamlessly).
        let (status, entered) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/enter",
            serde_json::json!({
                "mode": "expand",
                "reason": "e2e pool expansion",
                "configFilePath": config_file.display().to_string(),
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "enter maintenance should succeed: {entered}");
        assert_eq!(entered["active"], true);
        assert_eq!(entered["mode"], "expand");
        assert_eq!(entered["configLocked"], true);
        assert_eq!(entered["configFileExists"], true);
        assert_eq!(entered["configFileChanged"], false);

        // 5. Verify live S3 traffic continues uninterrupted while maintenance lock is active.
        let during_payload = b"payload-during-maintenance-lock".to_vec();
        let (status, _) = signed_http(
            &client,
            &endpoint,
            Method::PUT,
            "/hot-reload-bucket/during-maintenance.txt",
            during_payload.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "S3 PUT during maintenance must succeed");
        let (status, fetched) =
            signed_http(&client, &endpoint, Method::GET, "/hot-reload-bucket/before-expand.txt", Vec::new()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(fetched.as_ref(), before_payload.as_slice());

        // 6. Negative checks: invalid syntax, duplicate endpoints, and undersized stripe must fail closed.
        let (status, bad_syntax) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({ "mode": "expand", "volumesSpec": "\"unclosed-quote" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bad_syntax["valid"], false);
        assert_eq!(bad_syntax["canExitMaintenance"], false);

        let (status, bad_dup) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({ "mode": "expand", "volumes": [pool0_spec.clone(), pool0_spec.clone()] }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bad_dup["valid"], false);

        let (status, bad_stripe) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({ "mode": "expand", "volumes": [pool0_spec.clone(), bad_pool_spec] }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bad_stripe["valid"], false);

        // Attempting exit+reload with invalid volumes must fail closed (412) without mutating live pools.
        let (status, _) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true, "mode": "expand", "volumes": [pool0_spec.clone(), pool0_spec.clone()] }),
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);

        // 7. Maintainer Test #2 E2E: simulated persistence failure on abort (`apply=false`)
        // MUST return 500, keep maintenance active, and once persistence succeeds, MUST NOT
        // resurrect the stale active record on subsequent status reads!
        std::fs::write(&fault_file, b"fail_persist_maintenance\n").expect("arm persist fault");
        let (status, abort_failed) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": false }),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::INTERNAL_SERVER_ERROR,
            "abort must fail closed when durable tombstone write fails: {abort_failed}"
        );
        let (status, still_active) = signed_json_get(&client, &management, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(still_active["active"], true, "failed abort must leave maintenance active");
        assert_eq!(still_active["configFileLocked"], true);

        std::fs::write(&fault_file, b"").expect("clear persist fault");
        let (status, aborted) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": false }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "abort maintenance should succeed: {aborted}");
        assert_eq!(aborted["aborted"], true);
        assert_eq!(aborted["maintenanceExited"], true);
        assert_eq!(aborted["reloaded"], false);
        assert_eq!(aborted["newPoolCount"], 1);
        assert_eq!(aborted["newGeneration"], gen_before);

        let (status, post_abort_status) =
            signed_json_get(&client, &management, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            post_abort_status["active"], false,
            "tombstone epoch must prevent resurrecting aborted maintenance record: {post_abort_status}"
        );

        // 8. Re-enter expand maintenance, edit config file via atomic rename, verify drift + read-only preflight + live hot-reload!
        let (status, _) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/enter",
            serde_json::json!({ "mode": "expand" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let tmp_cfg = root_path.join("rustfs.env.tmp");
        std::fs::write(&tmp_cfg, format!("RUSTFS_VOLUMES=\"{pool0_spec} {pool1_spec}\" # atomic expand\n"))
            .expect("write tmp env config");
        std::fs::rename(&tmp_cfg, &config_file).expect("atomic rename env config");

        let (status, drift_status) = signed_json_get(&client, &management, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(drift_status["configFileChanged"], true, "status must detect atomic-renamed config");
        assert_eq!(drift_status["configFileLocked"], true, "sidecar lock must survive atomic rename");

        let (status, check_ok) =
            signed_json_post(&client, &management, "/rustfs/admin/v3/pools/config/check", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK, "config check failed: {check_ok}");
        assert_eq!(check_ok["valid"], true, "config check should pass: {check_ok}");
        assert_eq!(check_ok["canExitMaintenance"], true);
        assert_eq!(check_ok["transitionKind"], "expand");

        let (status, preflight_ok) =
            signed_json_post(&client, &management, "/rustfs/admin/v3/pools/preflight", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK, "preflight failed: {preflight_ok}");
        assert_eq!(preflight_ok["ready"], true, "preflight should pass: {preflight_ok}");
        assert_eq!(preflight_ok["readyForHotReload"], true);

        // Security check (`R-P0-3`): preflight probe MUST NOT create `.rustfs.sys/` on candidate pool drives!
        for idx in 1..=4 {
            assert!(
                !pool1_dir.join(format!("d{idx}")).join(".rustfs.sys").exists(),
                "read-only preflight probe MUST NOT create .rustfs.sys on candidate drive d{idx}"
            );
        }

        let (status, expanded) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "zero-downtime expand hot-reload failed: {expanded}");
        assert_eq!(expanded["reloaded"], true);
        assert_eq!(expanded["maintenanceExited"], true);
        assert_eq!(expanded["zeroDowntime"], true);
        assert_eq!(expanded["processPid"], pid_before);
        assert_eq!(expanded["previousPoolCount"], 1);
        assert_eq!(expanded["newPoolCount"], 2);
        let gen_after_expand = expanded["newGeneration"].as_u64().expect("newGeneration");
        assert!(gen_after_expand > gen_before);

        // Verify /pools/list reflects 2 pools and both old & new S3 objects are intact.
        let (status, pools_list) = signed_json_get(&client, &management, "/rustfs/admin/v3/pools/list").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pools_list.as_array().map(Vec::len), Some(2), "pools/list must show 2 pools: {pools_list}");

        let after_expand_payload = b"payload-after-zero-downtime-expansion".to_vec();
        let (status, _) = signed_http(
            &client,
            &endpoint,
            Method::PUT,
            "/hot-reload-bucket/after-expand.txt",
            after_expand_payload.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, body) =
            signed_http(&client, &endpoint, Method::GET, "/hot-reload-bucket/before-expand.txt", Vec::new()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), before_payload.as_slice());

        // 9. Verify rebalance is blocked during maintenance mode.
        let (status, _) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/enter",
            serde_json::json!({ "mode": "decommission" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = signed_http(&client, &management, Method::POST, "/rustfs/admin/v3/rebalance/start", Vec::new()).await;
        assert_eq!(status, StatusCode::CONFLICT, "rebalance start must be blocked during maintenance mode");

        // Removing Pool 0 BEFORE decommission completes must be rejected by config/check!
        let (status, undrained_check) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({ "mode": "decommission", "volumes": [pool1_spec.clone()] }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(undrained_check["valid"], false, "removing undrained pool must fail: {undrained_check}");

        // 10. Drain Pool 0 via decommission, then hot-reload to remove Pool 0 with zero downtime!
        let (status, _) = signed_http(
            &client,
            &management,
            Method::POST,
            "/rustfs/admin/v3/pools/decommission?pool=0&by-id=true",
            Vec::new(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "starting decommission of pool 0 must succeed");

        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (status, dec) =
                signed_json_get(&client, &management, "/rustfs/admin/v3/decommission/status?pool=0&by-id=true").await;
            assert_eq!(status, StatusCode::OK, "decommission status poll failed: {dec}");
            if dec["decommissionInfo"]["complete"] == true || dec["complete"] == true {
                break;
            }
            assert!(Instant::now() < deadline, "decommission did not complete in time: {dec}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }

        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{pool1_spec}\"\n"))
            .expect("update env config file for decommission removal");

        let dec_preflight = removal_preflight(&client, &management, deadline).await;
        assert_eq!(dec_preflight["ready"], true, "decommission preflight should pass: {dec_preflight}");
        assert_eq!(dec_preflight["readyForHotReload"], true);

        let (status, retired) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "zero-downtime decommission hot-reload failed: {retired}");
        assert_eq!(retired["reloaded"], true);
        assert_eq!(retired["maintenanceExited"], true);
        assert_eq!(retired["zeroDowntime"], true);
        assert_eq!(retired["processPid"], pid_before);
        assert_eq!(retired["previousPoolCount"], 2);
        assert_eq!(retired["newPoolCount"], 1);
        assert!(retired["newGeneration"].as_u64().unwrap_or(0) > gen_after_expand);

        let (status, final_pools) = signed_json_get(&client, &management, "/rustfs/admin/v3/pools/list").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            final_pools.as_array().map(Vec::len),
            Some(1),
            "pools/list must show 1 surviving pool: {final_pools}"
        );

        for (key, expected) in [
            ("before-expand.txt", before_payload.as_slice()),
            ("during-maintenance.txt", during_payload.as_slice()),
            ("after-expand.txt", after_expand_payload.as_slice()),
        ] {
            let (key_status, body) =
                signed_http(&client, &endpoint, Method::GET, &format!("/hot-reload-bucket/{key}"), Vec::new()).await;
            assert_eq!(key_status, StatusCode::OK, "reading migrated object `{key}` failed");
            assert_eq!(body.as_ref(), expected, "migrated object `{key}` content mismatch");
        }

        let after_decom_payload = b"payload-after-zero-downtime-decommission".to_vec();
        let (status, _) = signed_http(
            &client,
            &endpoint,
            Method::PUT,
            "/hot-reload-bucket/after-decom.txt",
            after_decom_payload.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, body) = signed_http(&client, &endpoint, Method::GET, "/hot-reload-bucket/after-decom.txt", Vec::new()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), after_decom_payload.as_slice());

        server.shutdown().await;
    });
}

#[test]
fn distributed_multi_node_partial_peer_commit_failure_and_retry_convergence_e2e() {
    if std::env::var("RUSTFS_E2E_CHILD_ACTIVE").as_deref() != Ok("1") {
        let root = tempfile::tempdir().expect("tempdir for distributed hot-reload E2E");
        let node1_cfg = root.path().join("node1.env");
        let node1_fault = root.path().join("node1.fault");
        std::fs::write(&node1_cfg, "").expect("seed node1 env");
        std::fs::write(&node1_fault, "").expect("seed node1 fault");

        let output = spawn_configured_test_child(
            "distributed_multi_node_partial_peer_commit_failure_and_retry_convergence_e2e",
            root.path(),
            &node1_cfg,
            &node1_fault,
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("test result: ok. 1 passed;"),
            "distributed partial peer commit convergence E2E child must pass:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    common::run_embedded_test(|| async {
        let root_path = PathBuf::from(std::env::var("RUSTFS_E2E_ROOT_DIR").expect("RUSTFS_E2E_ROOT_DIR"));
        let node1_cfg = PathBuf::from(std::env::var("RUSTFS_CONFIG_FILE").expect("RUSTFS_CONFIG_FILE"));
        let node2_cfg = root_path.join("node2.env");
        let node2_fault = root_path.join("node2.fault");
        let node2_ready = root_path.join("node2.ready");
        let node2_stop = root_path.join("node2.stop");
        std::fs::write(&node2_fault, b"").expect("seed node2 fault");

        let p0_dir = root_path.join("p0");
        let p1_dir = root_path.join("p1");
        let p2_dir = root_path.join("p2");
        for idx in 1..=4 {
            std::fs::create_dir_all(p0_dir.join(format!("d{idx}"))).expect("p0 dir");
            std::fs::create_dir_all(p1_dir.join(format!("d{idx}"))).expect("p1 dir");
            std::fs::create_dir_all(p2_dir.join(format!("d{idx}"))).expect("p2 dir");
        }

        let port1 = find_available_port().expect("port1");
        let port2 = find_distinct_port(&[port1]);
        let management_port1 = find_distinct_port(&[port1, port2]);
        let management_port2 = find_distinct_port(&[port1, port2, management_port1]);

        let pool0_spec = format!("http://127.0.0.1:{port1}{}/d{{1...4}}", p0_dir.display());
        let pool1_spec = format!("http://127.0.0.1:{port2}{}/d{{1...4}}", p1_dir.display());
        let pool2_spec = format!("http://127.0.0.1:{port1}{}/d{{1...4}}", p2_dir.display());

        let initial_vols = vec![pool0_spec.clone(), pool1_spec.clone()];
        let initial_env = format!("RUSTFS_VOLUMES=\"{pool0_spec} {pool1_spec}\"\n");
        std::fs::write(&node1_cfg, &initial_env).expect("write node1 initial env");
        std::fs::write(&node2_cfg, &initial_env).expect("write node2 initial env");

        // Spawn Node 2 in a separate OS process with its own config & fault-injection file.
        let peer_child = Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", "e2e_peer_node_daemon_helper", "--nocapture"])
            .env("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true")
            .env("RUSTFS_E2E_PEER_DAEMON", "1")
            .env("RUSTFS_E2E_PEER_ADDR", format!("127.0.0.1:{port2}"))
            .env("RUSTFS_E2E_PEER_MANAGEMENT_ADDR", format!("127.0.0.1:{management_port2}"))
            .env(
                "RUSTFS_E2E_PEER_VOLUMES_JSON",
                serde_json::to_string(&initial_vols).expect("serialize initial vols"),
            )
            .env("RUSTFS_E2E_PEER_READY_FILE", &node2_ready)
            .env("RUSTFS_E2E_PEER_STOP_FILE", &node2_stop)
            .env("RUSTFS_CONFIG_FILE", &node2_cfg)
            .env("RUSTFS_TEST_POOL_RELOAD_FAULT_FILE", &node2_fault)
            .spawn()
            .expect("spawn peer node2 daemon");
        let peer_guard = PeerDaemonGuard {
            child: peer_child,
            stop_file: node2_stop,
        };

        // Start Node 1 concurrently so both nodes form distributed quorum.
        let server1 = RustFSServerBuilder::new()
            .address(format!("127.0.0.1:{port1}"))
            .management_address(format!("127.0.0.1:{management_port1}"))
            .access_key(ACCESS_KEY)
            .secret_key(SECRET_KEY)
            .region(REGION)
            .volumes(initial_vols)
            .build()
            .await
            .expect("start distributed node1 RustFSServer");

        let ready_deadline = Instant::now() + Duration::from_secs(45);
        while !node2_ready.exists() {
            assert!(Instant::now() < ready_deadline, "node2 did not become ready in time");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let ep1 = server1.endpoint();
        let ep2 = format!("http://127.0.0.1:{port2}");
        let management1 = server1.management_endpoint().expect("node1 management listener");
        let management2 = format!("http://127.0.0.1:{management_port2}");
        let node2_host_port = format!("127.0.0.1:{port2}");
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(90))
            .build()
            .expect("http client");

        assert_node_listeners(&client, &ep1, &management1).await;
        assert_node_listeners(&client, &ep2, &management2).await;

        // Seed a bucket + object on the 2-node distributed cluster.
        let (status, _) = signed_http(&client, &ep1, Method::PUT, "/dist-reload-bucket", Vec::new()).await;
        assert_eq!(status, StatusCode::OK, "create distributed bucket");
        let seed_payload = b"distributed-seed-object-before-partial-commit".to_vec();
        let (status, _) = signed_http(&client, &ep1, Method::PUT, "/dist-reload-bucket/seed.txt", seed_payload.clone()).await;
        assert_eq!(status, StatusCode::OK, "put seed object");

        // 1. Enter `expand` maintenance mode on Node 1 and verify peer sync to Node 2.
        let (status, entered) = signed_json_post(
            &client,
            &management1,
            "/rustfs/admin/v3/pools/maintenance/enter",
            serde_json::json!({ "mode": "expand", "reason": "maintainer blocker #1 e2e" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "enter maintenance on node1: {entered}");
        assert_eq!(entered["active"], true);

        let (status, status_node2) = signed_json_get(&client, &management2, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK, "status on node2: {status_node2}");
        assert_eq!(status_node2["active"], true, "maintenance state must sync to peer node2");

        // 2. Stage identical 3-pool config on both Node 1 and Node 2 and run distributed preflight.
        let expanded_env = format!("RUSTFS_VOLUMES=\"{pool0_spec} {pool1_spec} {pool2_spec}\"\n");
        std::fs::write(&node1_cfg, &expanded_env).expect("stage node1 3-pool env");
        std::fs::write(&node2_cfg, &expanded_env).expect("stage node2 3-pool env");

        let (status, preflight) =
            signed_json_post(&client, &management1, "/rustfs/admin/v3/pools/preflight", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK, "distributed preflight http status: {preflight}");
        assert_eq!(preflight["ready"], true, "distributed preflight must pass: {preflight}");
        assert_eq!(preflight["nodes"].as_array().map(Vec::len), Some(2));

        // 3. Inject deterministic `PEER_OP_COMMIT` failure on Node 2 AFTER preflight!
        std::fs::write(&node2_fault, b"fail_peer_commit\n").expect("arm fail_peer_commit on node2");

        let (status, partial) = signed_json_post(
            &client,
            &management1,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "partial commit response: {partial}");
        assert_eq!(partial["reloaded"], true);
        assert_eq!(
            partial["maintenanceExited"], false,
            "partial peer failure MUST keep maintenance active: {partial}"
        );
        assert_eq!(
            partial["zeroDowntime"], false,
            "partial peer failure MUST NOT claim clean convergence: {partial}"
        );
        let target_gen = partial["newGeneration"].as_u64().expect("target generation");
        assert!(target_gen >= 1);

        // Verify Node 1 exposes durable `pendingCommit` listing Node 2 in `unacknowledgedPeers`.
        let (status, pending_status) = signed_json_get(&client, &management1, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pending_status["active"], true);
        assert_eq!(pending_status["pendingCommit"]["targetGeneration"], target_gen);
        assert_eq!(
            pending_status["pendingCommit"]["unacknowledgedPeers"],
            serde_json::json!([node2_host_port]),
            "pendingCommit must track unacknowledged node2: {pending_status}"
        );

        // Non-forced abort while `pendingCommit` is active must return 409 Conflict.
        let (abort_status, _) = signed_json_post(
            &client,
            &management1,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": false }),
        )
        .await;
        assert_eq!(abort_status, StatusCode::CONFLICT);

        // Node 2 has not yet switched pools (still at 2 pools).
        let (status, n2_before_retry) = signed_json_get(&client, &management2, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(n2_before_retry["activePoolCount"], 2);

        // 4. Clear Node 2's commit fault and retry `exit_maintenance(apply=true)` on Node 1!
        std::fs::write(&node2_fault, b"").expect("clear fail_peer_commit on node2");
        let (status, converged) = signed_json_post(
            &client,
            &management1,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "retry convergence failed: {converged}");
        assert_eq!(converged["reloaded"], true);
        assert_eq!(converged["maintenanceExited"], true, "retry must exit maintenance: {converged}");
        assert_eq!(converged["zeroDowntime"], true);
        assert_eq!(converged["newGeneration"], target_gen);

        // 5. Confirm BOTH Node 1 and Node 2 converged to identical `topologyGeneration` and 3 active pools!
        let (status, n1_final) = signed_json_get(&client, &management1, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(n1_final["active"], false);
        assert!(n1_final.get("pendingCommit").is_none_or(serde_json::Value::is_null));
        assert_eq!(n1_final["activePoolCount"], 3);
        assert_eq!(n1_final["topologyGeneration"], target_gen);

        let (status, n2_final) = signed_json_get(&client, &management2, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(n2_final["active"], false);
        assert_eq!(n2_final["activePoolCount"], 3);
        assert_eq!(
            n2_final["topologyGeneration"], target_gen,
            "node2 must converge onto exact targetGeneration: {n2_final}"
        );

        assert_node_listeners(&client, &ep1, &management1).await;
        assert_node_listeners(&client, &ep2, &management2).await;

        // Verify cross-node S3 GET & PUT after convergence.
        let (status, got_seed) = signed_http(&client, &ep2, Method::GET, "/dist-reload-bucket/seed.txt", Vec::new()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(got_seed.as_ref(), seed_payload.as_slice());

        let post_payload = b"distributed-object-after-convergence".to_vec();
        let (status, _) =
            signed_http(&client, &ep1, Method::PUT, "/dist-reload-bucket/after-converge.txt", post_payload.clone()).await;
        assert_eq!(status, StatusCode::OK);
        let (status, got_post) =
            signed_http(&client, &ep2, Method::GET, "/dist-reload-bucket/after-converge.txt", Vec::new()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(got_post.as_ref(), post_payload.as_slice());

        peer_guard.shutdown().await;
        server1.shutdown().await;
    });
}

#[test]
fn multi_pool_1_to_2_to_3_expand_and_3_to_2_pool0_removal_with_concurrent_s3_io_e2e() {
    if std::env::var("RUSTFS_E2E_CHILD_ACTIVE").as_deref() != Ok("1") {
        let root = tempfile::tempdir().expect("tempdir for 3->2 pool0 removal E2E");
        let config_file = root.path().join("rustfs.env");
        let fault_file = root.path().join("fault.inject");
        std::fs::write(&config_file, "").expect("seed config");
        std::fs::write(&fault_file, "").expect("seed fault");

        let output = spawn_configured_test_child(
            "multi_pool_1_to_2_to_3_expand_and_3_to_2_pool0_removal_with_concurrent_s3_io_e2e",
            root.path(),
            &config_file,
            &fault_file,
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("test result: ok. 1 passed;"),
            "1->2->3->2 Pool-0 removal + concurrent S3 E2E child must pass:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    common::run_embedded_test(|| async {
        let root_path = PathBuf::from(std::env::var("RUSTFS_E2E_ROOT_DIR").expect("RUSTFS_E2E_ROOT_DIR"));
        let config_file = PathBuf::from(std::env::var("RUSTFS_CONFIG_FILE").expect("RUSTFS_CONFIG_FILE"));

        let pool0_dir = root_path.join("pool0");
        let pool1_dir = root_path.join("pool1");
        let pool2_dir = root_path.join("pool2");
        for idx in 1..=4 {
            std::fs::create_dir_all(pool0_dir.join(format!("d{idx}"))).expect("pool0 dir");
            std::fs::create_dir_all(pool1_dir.join(format!("d{idx}"))).expect("pool1 dir");
            std::fs::create_dir_all(pool2_dir.join(format!("d{idx}"))).expect("pool2 dir");
        }

        let pool0_spec = format!("{}/d{{1...4}}", pool0_dir.display());
        let pool1_spec = format!("{}/d{{1...4}}", pool1_dir.display());
        let pool2_spec = format!("{}/d{{1...4}}", pool2_dir.display());
        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{pool0_spec}\"\n")).expect("write 1-pool config");

        let port = find_available_port().expect("port");
        let server = RustFSServerBuilder::new()
            .address(format!("127.0.0.1:{port}"))
            .management_address(format!("127.0.0.1:{}", find_distinct_port(&[port])))
            .access_key(ACCESS_KEY)
            .secret_key(SECRET_KEY)
            .region(REGION)
            .volumes(vec![pool0_spec.clone()])
            .build()
            .await
            .expect("start 1-pool server");
        let endpoint = server.endpoint();
        let management = server.management_endpoint().expect("management listener");
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(60))
            .build()
            .expect("http client");

        assert_node_listeners(&client, &endpoint, &management).await;
        let (status, baseline) = signed_json_get(&client, &management, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK);
        let pid_initial = baseline["processPid"].as_u64().expect("processPid");

        let (status, _) = signed_http(&client, &endpoint, Method::PUT, "/steady-bucket", Vec::new()).await;
        assert_eq!(status, StatusCode::OK);

        // Spawn continuous concurrent S3 I/O + CreateBucket load across 1 -> 2 -> 3 expansions!
        let stop_io = Arc::new(AtomicBool::new(false));
        let stop_io_bg = stop_io.clone();
        let bg_client = client.clone();
        let bg_endpoint = endpoint.clone();
        let io_task = tokio::spawn(async move {
            let mut written_objects: Vec<(String, String, Vec<u8>)> = Vec::new();
            let mut step = 0usize;
            while !stop_io_bg.load(Ordering::Relaxed) {
                step += 1;
                let key = format!("concurrent-obj-{step}.bin");
                let payload = format!("concurrent-payload-step-{step}-zero-downtime").into_bytes();
                let (put_status, put_raw) =
                    signed_http(&bg_client, &bg_endpoint, Method::PUT, &format!("/steady-bucket/{key}"), payload.clone()).await;
                assert_eq!(
                    put_status,
                    StatusCode::OK,
                    "concurrent PUT `/steady-bucket/{key}` failed during hot-reload: {}",
                    String::from_utf8_lossy(&put_raw)
                );
                let (get_status, get_raw) =
                    signed_http(&bg_client, &bg_endpoint, Method::GET, &format!("/steady-bucket/{key}"), Vec::new()).await;
                assert_eq!(get_status, StatusCode::OK, "concurrent GET `/steady-bucket/{key}` failed");
                assert_eq!(get_raw.as_ref(), payload.as_slice());
                written_objects.push(("steady-bucket".to_string(), key, payload));

                if step.is_multiple_of(3) {
                    let dyn_bucket = format!("concurrent-bkt-{step}");
                    let (bkt_status, bkt_raw) =
                        signed_http(&bg_client, &bg_endpoint, Method::PUT, &format!("/{dyn_bucket}"), Vec::new()).await;
                    assert_eq!(
                        bkt_status,
                        StatusCode::OK,
                        "concurrent CreateBucket `{dyn_bucket}` failed: {}",
                        String::from_utf8_lossy(&bkt_raw)
                    );
                    let bkt_payload = format!("dyn-bucket-payload-{step}").into_bytes();
                    let (p_st, p_raw) = signed_http(
                        &bg_client,
                        &bg_endpoint,
                        Method::PUT,
                        &format!("/{dyn_bucket}/item.txt"),
                        bkt_payload.clone(),
                    )
                    .await;
                    assert_eq!(
                        p_st,
                        StatusCode::OK,
                        "PUT into newly created `{dyn_bucket}` failed: {}",
                        String::from_utf8_lossy(&p_raw)
                    );
                    written_objects.push((dyn_bucket, "item.txt".to_string(), bkt_payload));
                }

                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            written_objects
        });

        // Give background S3 workload a head start so objects land on Pool 0.
        tokio::time::sleep(Duration::from_millis(120)).await;

        // Expand 1 -> 2 pools while concurrent S3 PUT/GET/CreateBucket runs!
        let (status, _) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/enter",
            serde_json::json!({ "mode": "expand" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{pool0_spec} {pool1_spec}\"\n")).expect("write 2-pool config");
        let (status, pf_1_to_2) =
            signed_json_post(&client, &management, "/rustfs/admin/v3/pools/preflight", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pf_1_to_2["ready"], true, "1->2 preflight: {pf_1_to_2}");
        let (status, ex_1_to_2) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "1->2 hot-reload: {ex_1_to_2}");
        assert_eq!(ex_1_to_2["newPoolCount"], 2);
        assert_eq!(ex_1_to_2["processPid"], pid_initial);

        tokio::time::sleep(Duration::from_millis(120)).await;

        // Expand 2 -> 3 pools while concurrent S3 PUT/GET/CreateBucket runs!
        let (status, _) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/enter",
            serde_json::json!({ "mode": "expand" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{pool0_spec} {pool1_spec} {pool2_spec}\"\n"))
            .expect("write 3-pool config");
        let (status, pf_2_to_3) =
            signed_json_post(&client, &management, "/rustfs/admin/v3/pools/preflight", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pf_2_to_3["ready"], true, "2->3 preflight: {pf_2_to_3}");
        let (status, ex_2_to_3) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "2->3 hot-reload: {ex_2_to_3}");
        assert_eq!(ex_2_to_3["newPoolCount"], 3);
        assert_eq!(ex_2_to_3["processPid"], pid_initial);

        // Pause new writes before starting Pool 0 decommission drain so Pool 0 drains deterministically,
        // then resume read/write verification across the 3 -> 2 Pool-0 removal cutover!
        stop_io.store(true, Ordering::Relaxed);
        let mut recorded_objects = io_task.await.expect("concurrent S3 workload must succeed without panicking");
        assert!(!recorded_objects.is_empty(), "concurrent S3 task must have written objects");

        // Decommission Pool 0 on the 3-pool cluster (`[Pool 0, Pool 1, Pool 2]`)!
        let (status, _) = signed_http(
            &client,
            &management,
            Method::POST,
            "/rustfs/admin/v3/pools/decommission?pool=0&by-id=true",
            Vec::new(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "start decommission of pool 0 on 3-pool cluster");

        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            let (status, dec) =
                signed_json_get(&client, &management, "/rustfs/admin/v3/decommission/status?pool=0&by-id=true").await;
            assert_eq!(status, StatusCode::OK);
            if dec["decommissionInfo"]["complete"] == true || dec["complete"] == true {
                break;
            }
            assert!(Instant::now() < deadline, "3->2 pool 0 decommission timed out: {dec}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }

        // Verify completed-decommission pool blocks `expand` before Pool 0 is removed (`R-P1-9`).
        let (status, blocked_expand) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({
                "mode": "expand",
                "volumes": [pool0_spec.clone(), pool1_spec.clone(), pool2_spec.clone(), format!("{}/extra/d{{1...4}}", root_path.display())],
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            blocked_expand["valid"], false,
            "expanding while completed-decommission pool remains must be rejected: {blocked_expand}"
        );

        // Enter `decommission` maintenance mode for 3 -> 2 Pool-0 removal (surviving Pool 1 & Pool 2 shift indices `1->0`, `2->1`!).
        let (status, _) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/enter",
            serde_json::json!({ "mode": "decommission" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        // Surviving pool reordering (`[Pool 2, Pool 1]`) MUST be rejected!
        let (status, reordered_check) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({ "mode": "decommission", "volumes": [pool2_spec.clone(), pool1_spec.clone()] }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            reordered_check["valid"], false,
            "surviving pool reordering must be rejected: {reordered_check}"
        );

        // Run concurrent S3 traffic across the 3 -> 2 Pool-0 removal cutover (`R-P0-4` handle reuse + pool_idx shift)!
        let stop_cutover_io = Arc::new(AtomicBool::new(false));
        let stop_cutover_bg = stop_cutover_io.clone();
        let bg_client2 = client.clone();
        let bg_ep2 = endpoint.clone();
        let cutover_io_task = tokio::spawn(async move {
            let mut extra = Vec::new();
            let mut idx = 0usize;
            while !stop_cutover_bg.load(Ordering::Relaxed) {
                idx += 1;
                let key = format!("during-3to2-cutover-{idx}.bin");
                let payload = format!("payload-during-3to2-shift-{idx}").into_bytes();
                let (st, raw) =
                    signed_http(&bg_client2, &bg_ep2, Method::PUT, &format!("/steady-bucket/{key}"), payload.clone()).await;
                assert_eq!(
                    st,
                    StatusCode::OK,
                    "PUT during 3->2 Pool-0 removal cutover failed (no DiskNotFound allowed!): {}",
                    String::from_utf8_lossy(&raw)
                );
                extra.push(("steady-bucket".to_string(), key, payload));
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            extra
        });

        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{pool1_spec} {pool2_spec}\"\n"))
            .expect("write 3->2 decommission config");
        let pf_3_to_2 = removal_preflight(&client, &management, deadline).await;
        assert_eq!(pf_3_to_2["ready"], true, "3->2 preflight failed: {pf_3_to_2}");

        let (status, ex_3_to_2) = signed_json_post(
            &client,
            &management,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "3->2 Pool-0 removal hot-reload failed: {ex_3_to_2}");
        assert_eq!(ex_3_to_2["reloaded"], true);
        assert_eq!(ex_3_to_2["maintenanceExited"], true);
        assert_eq!(ex_3_to_2["zeroDowntime"], true);
        assert_eq!(ex_3_to_2["previousPoolCount"], 3);
        assert_eq!(ex_3_to_2["newPoolCount"], 2);
        assert_eq!(ex_3_to_2["processPid"], pid_initial);

        tokio::time::sleep(Duration::from_millis(80)).await;
        stop_cutover_io.store(true, Ordering::Relaxed);
        let cutover_written = cutover_io_task.await.expect("3->2 cutover S3 I/O must succeed cleanly");
        recorded_objects.extend(cutover_written);

        // Verify surviving pools list (`[pool1, pool2]` shifted to indices 0 and 1).
        let (status, pools_after) = signed_json_get(&client, &management, "/rustfs/admin/v3/pools/list").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pools_after.as_array().map(Vec::len), Some(2), "pools/list after 3->2: {pools_after}");

        // Verify ALL objects written across 1->2->3->2 read back intact!
        for (bucket, key, expected) in &recorded_objects {
            let (st, got) = signed_http(&client, &endpoint, Method::GET, &format!("/{bucket}/{key}"), Vec::new()).await;
            assert_eq!(st, StatusCode::OK, "GET `/{bucket}/{key}` after 3->2 shift failed");
            assert_eq!(got.as_ref(), expected.as_slice(), "payload mismatch for `/{bucket}/{key}`");
        }

        // Verify post-shift CreateBucket + PutObject + GetObject + Admin ServerInfo health!
        let (status, _) = signed_http(&client, &endpoint, Method::PUT, "/post-shift-bucket", Vec::new()).await;
        assert_eq!(status, StatusCode::OK, "CreateBucket after 3->2 Pool-0 removal must succeed");
        for idx in 1..=8 {
            let key = format!("post-shift-{idx}.txt");
            let payload = format!("post-shift-payload-{idx}").into_bytes();
            let (st, _) =
                signed_http(&client, &endpoint, Method::PUT, &format!("/post-shift-bucket/{key}"), payload.clone()).await;
            assert_eq!(st, StatusCode::OK, "PUT `/post-shift-bucket/{key}` must succeed");
            let (st, got) = signed_http(&client, &endpoint, Method::GET, &format!("/post-shift-bucket/{key}"), Vec::new()).await;
            assert_eq!(st, StatusCode::OK);
            assert_eq!(got.as_ref(), payload.as_slice());
        }

        let (info_status, info_json) = signed_json_get(&client, &management, "/rustfs/admin/v3/info").await;
        assert_eq!(
            info_status,
            StatusCode::OK,
            "admin /v3/info must stay healthy after 3->2 shift: {info_json}"
        );

        server.shutdown().await;
    });
}
