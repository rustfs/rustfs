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
use std::time::{Duration, Instant};

mod common;

const ACCESS_KEY: &str = "hot-reload-e2e-admin";
const SECRET_KEY: &str = "hot-reload-e2e-secret";
const REGION: &str = "us-east-1";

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

async fn signed_json_get(client: &Client, endpoint: &str, path_and_query: &str) -> (StatusCode, serde_json::Value) {
    let (status, bytes) = signed_http(client, endpoint, Method::GET, path_and_query, Vec::new()).await;
    let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| serde_json::json!({ "raw": String::from_utf8_lossy(&bytes) }));
    (status, parsed)
}

#[test]
fn pool_maintenance_config_check_preflight_and_zero_downtime_hot_reload_e2e() {
    if std::env::var("RUSTFS_UNSAFE_BYPASS_DISK_CHECK").as_deref() != Ok("true") {
        let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "pool_maintenance_config_check_preflight_and_zero_downtime_hot_reload_e2e",
                "--nocapture",
            ])
            .env("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true")
            .output()
            .expect("run multi-pool hot-reload child");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("test result: ok. 1 passed;"),
            "pool hot-reload E2E child must pass:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    common::run_embedded_test(|| async {
        let root = tempfile::tempdir().expect("tempdir for hot-reload E2E");
        let pool0_dir = root.path().join("pool0");
        let pool1_dir = root.path().join("pool1");
        let bad_pool_dir = root.path().join("badpool");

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
        let config_file = root.path().join("rustfs.env");
        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{pool0_spec}\"\n")).expect("write initial env config");

        let port = find_available_port().expect("find available port");
        let server = RustFSServerBuilder::new()
            .address(format!("127.0.0.1:{port}"))
            .access_key(ACCESS_KEY)
            .secret_key(SECRET_KEY)
            .region(REGION)
            .volumes(vec![pool0_spec.clone()])
            .build()
            .await
            .expect("start embedded RustFS server with 4-drive erasure pool");
        let endpoint = server.endpoint();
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

        // 2. Inspect baseline maintenance status.
        let (status, baseline) = signed_json_get(&client, &endpoint, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK, "maintenance status should return 200: {baseline}");
        assert_eq!(baseline["active"], false);
        assert_eq!(baseline["activePoolCount"], 1);
        let pid_before = baseline["processPid"].as_u64().expect("processPid");
        let gen_before = baseline["topologyGeneration"].as_u64().expect("topologyGeneration");

        // 3. Enter expand maintenance mode pinning the on-disk config file.
        let (status, entered) = signed_json_post(
            &client,
            &endpoint,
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

        // 4. Verify live S3 traffic continues uninterrupted while maintenance lock is active.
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

        // 5. Negative checks: invalid syntax, duplicate endpoints, and undersized stripe must fail closed.
        let (status, bad_syntax) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({ "mode": "expand", "volumesSpec": "\"unclosed-quote" }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bad_syntax["valid"], false);
        assert_eq!(bad_syntax["canExitMaintenance"], false);

        let (status, bad_dup) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({ "mode": "expand", "volumes": [pool0_spec.clone(), pool0_spec.clone()] }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bad_dup["valid"], false);

        let (status, bad_stripe) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({ "mode": "expand", "volumes": [pool0_spec.clone(), bad_pool_spec] }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bad_stripe["valid"], false);

        // Attempting exit+reload with invalid volumes must fail closed (412) without mutating live pools.
        let (status, _) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true, "mode": "expand", "volumes": [pool0_spec.clone(), pool0_spec.clone()] }),
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);

        // 6. Abort maintenance cleanly and confirm locked topology is untouched.
        let (status, aborted) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": false }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "abort maintenance should succeed: {aborted}");
        assert_eq!(aborted["aborted"], true);
        assert_eq!(aborted["reloaded"], false);
        assert_eq!(aborted["newPoolCount"], 1);
        assert_eq!(aborted["newGeneration"], gen_before);

        // 7. Re-enter expand maintenance, edit config file on disk, verify drift + check + preflight + live hot-reload!
        let (status, _) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/maintenance/enter",
            serde_json::json!({
                "mode": "expand",
                "configFilePath": config_file.display().to_string(),
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{pool0_spec} {pool1_spec}\"\n"))
            .expect("update env config file for expansion");

        let (status, drift_status) = signed_json_get(&client, &endpoint, "/rustfs/admin/v3/pools/maintenance/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(drift_status["configFileChanged"], true, "status must detect edited config file");

        let (status, check_ok) =
            signed_json_post(&client, &endpoint, "/rustfs/admin/v3/pools/config/check", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK, "config check failed: {check_ok}");
        assert_eq!(check_ok["valid"], true, "config check should pass: {check_ok}");
        assert_eq!(check_ok["canExitMaintenance"], true);
        assert_eq!(check_ok["transitionKind"], "expand");

        let (status, preflight_ok) =
            signed_json_post(&client, &endpoint, "/rustfs/admin/v3/pools/preflight", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK, "preflight failed: {preflight_ok}");
        assert_eq!(preflight_ok["ready"], true, "preflight should pass: {preflight_ok}");
        assert_eq!(preflight_ok["readyForHotReload"], true);

        let (status, expanded) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "zero-downtime expand hot-reload failed: {expanded}");
        assert_eq!(expanded["reloaded"], true);
        assert_eq!(expanded["zeroDowntime"], true);
        assert_eq!(expanded["processPid"], pid_before);
        assert_eq!(expanded["previousPoolCount"], 1);
        assert_eq!(expanded["newPoolCount"], 2);
        let gen_after_expand = expanded["newGeneration"].as_u64().expect("newGeneration");
        assert!(gen_after_expand > gen_before);

        // Verify /pools/list reflects 2 pools and both old & new S3 objects are intact.
        let (status, pools_list) = signed_json_get(&client, &endpoint, "/rustfs/admin/v3/pools/list").await;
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

        // 8. Verify rebalance is blocked during maintenance mode.
        let (status, _) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/maintenance/enter",
            serde_json::json!({ "mode": "decommission", "configFilePath": config_file.display().to_string() }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = signed_http(&client, &endpoint, Method::POST, "/rustfs/admin/v3/rebalance/start", Vec::new()).await;
        assert_eq!(status, StatusCode::CONFLICT, "rebalance start must be blocked during maintenance mode");

        // Removing Pool 0 BEFORE decommission completes must be rejected by config/check!
        let (status, undrained_check) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/config/check",
            serde_json::json!({ "mode": "decommission", "volumes": [pool1_spec.clone()] }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(undrained_check["valid"], false, "removing undrained pool must fail: {undrained_check}");

        // 9. Drain Pool 0 via decommission, then hot-reload to remove Pool 0 with zero downtime!
        let (status, _) = signed_http(
            &client,
            &endpoint,
            Method::POST,
            "/rustfs/admin/v3/pools/decommission?pool=0&by-id=true",
            Vec::new(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "starting decommission of pool 0 must succeed");

        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (status, dec) =
                signed_json_get(&client, &endpoint, "/rustfs/admin/v3/decommission/status?pool=0&by-id=true").await;
            assert_eq!(status, StatusCode::OK, "decommission status poll failed: {dec}");
            if dec["decommissionInfo"]["complete"] == true || dec["complete"] == true {
                break;
            }
            assert!(Instant::now() < deadline, "decommission did not complete in time: {dec}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }

        std::fs::write(&config_file, format!("RUSTFS_VOLUMES=\"{pool1_spec}\"\n"))
            .expect("update env config file for decommission removal");

        let (status, dec_preflight) =
            signed_json_post(&client, &endpoint, "/rustfs/admin/v3/pools/preflight", serde_json::json!({})).await;
        assert_eq!(status, StatusCode::OK, "decommission preflight failed: {dec_preflight}");
        assert_eq!(dec_preflight["ready"], true, "decommission preflight should pass: {dec_preflight}");
        assert_eq!(dec_preflight["readyForHotReload"], true);

        let (status, retired) = signed_json_post(
            &client,
            &endpoint,
            "/rustfs/admin/v3/pools/maintenance/exit",
            serde_json::json!({ "apply": true }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "zero-downtime decommission hot-reload failed: {retired}");
        assert_eq!(retired["reloaded"], true);
        assert_eq!(retired["zeroDowntime"], true);
        assert_eq!(retired["processPid"], pid_before);
        assert_eq!(retired["previousPoolCount"], 2);
        assert_eq!(retired["newPoolCount"], 1);
        assert!(retired["newGeneration"].as_u64().unwrap_or(0) > gen_after_expand);

        let (status, final_pools) = signed_json_get(&client, &endpoint, "/rustfs/admin/v3/pools/list").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            final_pools.as_array().map(Vec::len),
            Some(1),
            "pools/list must show 1 surviving pool: {final_pools}"
        );

        // Verify all objects migrated cleanly and remain readable after pool 0 removal without restart!
        for (key, expected) in [
            ("before-expand.txt", before_payload.as_slice()),
            ("during-maintenance.txt", during_payload.as_slice()),
            ("after-expand.txt", after_expand_payload.as_slice()),
        ] {
            let (status, body) =
                signed_http(&client, &endpoint, Method::GET, &format!("/hot-reload-bucket/{key}"), Vec::new()).await;
            assert_eq!(status, StatusCode::OK, "reading migrated object `{key}` failed");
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
