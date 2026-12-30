// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Exercise the management listeners and peer RPCs in separate server processes.

use super::*;
use http::{Method, Request, header};
use serde_json::{Value, json};
use std::net::TcpListener;
use std::process::{Child, Command};
use uuid::Uuid;

const CHILD: &str = "RUSTFS_TEST_ENGINE_PEER";
const TEST: &str = "startup_entrypoint::admin_v5_engines::admin_v5_bucket_engine_two_management_nodes";
const GET: &str = "GetBucketEngine";
const LIST: &str = "ListBucketEngines";

fn start_node(mode: &str) -> Result<()> {
    let previous = mode == "previous";
    run_on_startup_thread(move || {
        let (runtime, _guard) = crate::server::build_tokio_runtime().map_err(Error::other)?;
        runtime.block_on(async {
            let compatibility = bootstrap_external_prefix_compat()?;
            let CommandResult::Server(config) = Opt::parse_command(vec!["rustfs".to_owned()]).map_err(Error::other)? else {
                return Err(Error::other("expected server configuration"));
            };
            init_startup_server_preflight(&config, &compatibility)
                .await
                .map_err(Error::other)?;
            if !previous {
                return run(
                    *config,
                    #[cfg(feature = "internode-transport")]
                    None,
                )
                .await;
            }
            let instance = bootstrap_instance_ctx();
            let listen = init_startup_listen_context(&config, &instance).await?;
            let endpoints = init_startup_storage_foundation(&listen.server_address, &config.volumes, &instance).await?;
            let slot = ServerContextSlot::with_instance_context(instance.clone());
            // Model the previous OpenAPI revision on the wire. Keep the same
            // method names so only the revision can prevent negotiation.
            use crate::admin::handlers::admin_v5::{cluster_methods, peer_capabilities};
            let mut advertised = peer_capabilities(&cluster_methods(&[]));
            advertised.contract_revision = "cd1e13bf0f77600073fee9c56899a4aa09336599fdb0bdbba3c04b07ccbc561e".into();
            slot.admin_v5_peer_capabilities.set(advertised).unwrap();
            run_server(
                *config,
                listen,
                endpoints,
                instance,
                slot,
                #[cfg(feature = "internode-transport")]
                &mut None,
            )
            .await
        })
    })
}

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Client {
    http: reqwest::Client,
    access: String,
    secret: String,
}

impl Client {
    async fn request(&self, address: &str, method: Method, path: &str) -> Result<reqwest::Response> {
        let url = format!("http://{address}{path}");
        let request = Request::builder()
            .method(method.clone())
            .uri(&url)
            .header(header::HOST, address)
            .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
            .body(())
            .map_err(Error::other)?;
        let signed = rustfs_signer::try_sign_v4(request, 0, &self.access, &self.secret, "", "us-east-1").map_err(Error::other)?;
        self.http
            .request(method, url)
            .headers(signed.into_parts().0.headers)
            .send()
            .await
            .map_err(Error::other)
    }

    async fn read(&self, address: &str, suffix: &str) -> Result<Value> {
        self.request(address, Method::GET, &format!("/rustfs/admin/v5/{suffix}"))
            .await?
            .error_for_status()
            .map_err(Error::other)?
            .json()
            .await
            .map_err(Error::other)
    }
}

async fn check_pair(mode: &str) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let reservations = (0..4).map(|_| TcpListener::bind("127.0.0.1:0")).collect::<Result<Vec<_>>>()?;
    let addresses = reservations
        .iter()
        .map(|s| s.local_addr().map(|a| a.to_string()))
        .collect::<Result<Vec<_>>>()?;
    let (s3, admin) = addresses.split_at(2);
    let mut volumes = Vec::new();
    for (node, address) in s3.iter().enumerate() {
        for drive in 0..2 {
            let volume = dir.path().join(format!("drive-{node}-{drive}"));
            std::fs::create_dir(&volume)?;
            volumes.push(format!("http://{address}{}", volume.display()));
        }
    }
    let client = Client {
        http: reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(Error::other)?,
        access: format!("test{}", Uuid::new_v4().simple()),
        secret: Uuid::new_v4().to_string(),
    };
    drop(reservations);
    let mut nodes = Vec::new();
    for (i, peer) in ["current", mode].into_iter().enumerate() {
        let mut command = Command::new(std::env::current_exe()?);
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("RUSTFS_") {
                command.env_remove(key);
            }
        }
        if peer == "disabled" {
            command.env("RUSTFS_ADMIN_V5_DISABLED_METHODS", GET);
        }
        let child = command
            .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
            .env(CHILD, peer)
            .env("RUSTFS_ADDRESS", &s3[i])
            .env("RUSTFS_CONSOLE_ADDRESS", &admin[i])
            .env("RUSTFS_ACCESS_KEY", &client.access)
            .env("RUSTFS_SECRET_KEY", &client.secret)
            .env("RUSTFS_VOLUMES", volumes.join(" "))
            .env("RUSTFS_CONSOLE_ENABLE", "true")
            .env("RUSTFS_ADMIN_LEGACY_ON_S3", "false")
            .env("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "true")
            .env("RUSTFS_KMS_ENABLE", "false")
            .env("NO_PROXY", "127.0.0.1,localhost,::1")
            .env("no_proxy", "127.0.0.1,localhost,::1")
            .current_dir(dir.path())
            .spawn()?;
        nodes.push(Node(child));
    }

    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        for node in &mut nodes {
            if let Some(status) = node.0.try_wait()? {
                return Err(Error::other(format!("management node exited with {status}")));
            }
        }
        // The second listener must have successfully fetched its peer's methods.
        // This rules out two empty responses due to disconnected nodes at startup.
        if let Ok(caps) = client.read(&admin[1], "apiCapabilities").await
            && caps["methods"]
                .as_array()
                .is_some_and(|methods| methods.contains(&json!(LIST)))
        {
            break;
        }
        if Instant::now() >= deadline {
            return Err(Error::other(format!("management peers did not become ready for {mode}")));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    client
        .request(&s3[0], Method::PUT, "/engine-cluster")
        .await?
        .error_for_status()
        .map_err(Error::other)?;
    for (i, address) in admin.iter().enumerate() {
        let caps = client.read(address, "apiCapabilities").await?;
        let methods = caps["methods"].as_array().unwrap();
        for existing in ["GetBucketSettings", "ListBucketSummaries"] {
            assert!(!methods.contains(&json!(existing)), "{mode} node {i}");
            assert!(
                !caps["supportedViews"]
                    .as_array()
                    .is_some_and(|views| views.iter().any(|v| v["method"] == existing))
            );
        }
        assert!(
            !caps["features"]
                .as_array()
                .is_some_and(|f| f.contains(&json!("BUCKET_SETTINGS_NAVIGATION")))
        );
        if mode == "previous" && i == 0 {
            assert!(methods.is_empty(), "{caps}");
            continue;
        }
        assert!(methods.contains(&json!(LIST)), "{caps}");
        assert_eq!(methods.contains(&json!(GET)), mode != "disabled");
        let page = client.read(address, "bucketEngines?engine=object").await?;
        assert_eq!(page["bucketEngines"][0]["bucket"], "engine-cluster");
        if mode == "current" {
            let known = client.read(address, "buckets/engine-cluster/engine").await?;
            assert_eq!(known, page["bucketEngines"][0]);
        }
    }
    eprintln!("Admin v5 two-node case passed: {mode}");
    Ok(())
}

#[test]
fn admin_v5_bucket_engine_two_management_nodes() -> Result<()> {
    if let Ok(mode) = std::env::var(CHILD) {
        return start_node(&mode);
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            for mode in ["current", "disabled", "previous"] {
                check_pair(mode).await?;
            }
            Ok(())
        })
}
