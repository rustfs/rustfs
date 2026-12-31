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

//! Shared 4-node distributed e2e helpers.
//!
//! Two localhost-expressible layouts cover the suite:
//!
//! * **4×4 single pool** (`four_by_four`) — four processes, four drives each,
//!   one `DistErasure` pool (16 explicit volume endpoints). This is the
//!   default S3 / lock / versioning / chaos topology.
//! * **4×4 four pool** — start one durable single-node pool, then append three
//!   single-node pools one at a time. Required for decommission/rebalance/expand,
//!   which the server rejects on a single pool. Cold-starting multiple empty
//!   pools races their bootstrap identities on localhost DistErasure.
//!
//! Genuine multi-node *striped* pools still need multi-host CI (backlog
//! #1313 / #1314). Site replication uses two 4-node 1-drive clusters so the
//! process count stays at eight rather than sixteen.

use crate::common::{
    ClusterTopology, FAST_DATA_USAGE_SCANNER_ENV, RustFSTestClusterEnvironment, admin_request, build_test_s3_config,
    local_http_client, replication_fast_env, signed_request,
};
use crate::replication_extension_test::LOOPBACK_REPLICATION_TARGET_ENV;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::{Credentials, retry::RetryConfig};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::{get_object::GetObjectError, put_object::PutObjectError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{BucketVersioningStatus, VersioningConfiguration};
use futures::future::try_join_all;
use http::{Method, StatusCode};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout_at};
use uuid::Uuid;

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub(crate) const NODE_COUNT: usize = 4;
pub(crate) const DRIVES_PER_NODE: usize = 4;
/// Retire the seed pool after test data is written there, proving that user
/// objects—not only internal metadata—move to the expansion pools.
pub(crate) const DECOMMISSION_POOL_ID: usize = 0;
const POOL_ROOTS_ENV: &str = "RUSTFS_E2E_POOL_ROOTS";
const POOL_META_V3_ENV: [(&str, &str); 2] = [
    ("RUSTFS_POOL_META_V3_WRITE", "true"),
    ("RUSTFS_POOL_META_V3_FLEET_CONFIRMED", "true"),
];

#[derive(Clone, Copy, Debug)]
pub(crate) enum DistLayout {
    /// 3 nodes × 4 drives, one erasure pool. With `EC:4` this is the
    /// release-evidence EC8+4 geometry.
    ThreeByFourEc84,
    /// 4 nodes × 4 drives, one erasure pool spanning every endpoint.
    FourByFour,
    /// 4 nodes × 1 drive, one erasure pool (minimum 4-node 4-disk layout).
    FourNodeFourDisk,
    /// 1 node × 4 drives, used only as the durable seed for pool expansion.
    SingleNodeFourDrive,
}

pub(crate) struct DistCluster {
    pub cluster: RustFSTestClusterEnvironment,
    pool_storage_roots: Option<Vec<PathBuf>>,
    owned_pool_dirs: Vec<PathBuf>,
    capture_log_dir: Option<PathBuf>,
}

impl DistCluster {
    pub async fn start(layout: DistLayout) -> TestResult<Self> {
        Self::start_with_management(layout, &[]).await
    }

    pub async fn start_with_env(layout: DistLayout, extra_env: &[(&str, &str)]) -> TestResult<Self> {
        Self::start_with_management(layout, extra_env).await
    }

    pub async fn start_with_management(layout: DistLayout, extra_env: &[(&str, &str)]) -> TestResult<Self> {
        let mut dist = Self::new_stopped_with_env(layout, extra_env).await?;
        dist.cluster.enable_management_listeners().await?;
        dist.cluster.start().await?;
        wait_for_ready(&dist.cluster).await?;
        Ok(dist)
    }

    /// Allocate ports and data dirs without spawning processes.
    ///
    /// Upgrade tests configure capture logs, then start a pinned previous
    /// binary against the same directories.
    pub async fn new_stopped(layout: DistLayout) -> TestResult<Self> {
        Self::new_stopped_with_env(layout, &[]).await
    }

    pub async fn new_stopped_with_env(layout: DistLayout, extra_env: &[(&str, &str)]) -> TestResult<Self> {
        let topology = match layout {
            DistLayout::ThreeByFourEc84 => ClusterTopology::single_pool_multidrive(3, DRIVES_PER_NODE),
            DistLayout::FourByFour => ClusterTopology::single_pool_multidrive(NODE_COUNT, DRIVES_PER_NODE),
            DistLayout::FourNodeFourDisk => ClusterTopology::single_pool(NODE_COUNT),
            DistLayout::SingleNodeFourDrive => ClusterTopology::per_node_pools(DRIVES_PER_NODE, vec![vec![0]]),
        };
        let mut cluster = RustFSTestClusterEnvironment::with_topology(topology).await?;
        let pool_storage_roots = match layout {
            DistLayout::SingleNodeFourDrive => Some(configured_pool_storage_roots()?),
            DistLayout::ThreeByFourEc84 | DistLayout::FourByFour | DistLayout::FourNodeFourDisk => None,
        };
        let mut owned_pool_dirs = Vec::new();
        if let Some(roots) = pool_storage_roots.as_deref() {
            owned_pool_dirs.push(relocate_pool_storage(&mut cluster, 0, roots)?);
        }
        cluster.set_env("NO_PROXY", "127.0.0.1,localhost");
        cluster.set_env("HTTP_PROXY", "");
        cluster.set_env("HTTPS_PROXY", "");
        if matches!(layout, DistLayout::SingleNodeFourDrive) {
            // This fresh, same-version fleet is safe to initialize at V3. The
            // durable generation protocol is required for concurrent
            // decommission progress updates and crash-recoverable movement.
            for (key, value) in POOL_META_V3_ENV {
                cluster.set_env(key, value);
            }
        }
        for &(key, value) in extra_env {
            cluster.set_env(key, value);
        }
        configure_node_logs(&mut cluster, None)?;
        Ok(Self {
            cluster,
            pool_storage_roots,
            owned_pool_dirs,
            capture_log_dir: None,
        })
    }

    /// Start every node with a specific `rustfs` binary, keeping the allocated
    /// data directories. Used to seed an old on-disk format before upgrading.
    pub async fn start_from_binary(&mut self, binary: &Path) -> TestResult {
        #[cfg(windows)]
        self.cluster.use_upgrade_volume_paths();
        self.cluster.start_with_binary(binary).await?;
        wait_for_ready(&self.cluster).await?;
        Ok(())
    }

    /// Stop every node and bring the same data directories up on the workspace
    /// binary (direct upgrade).
    pub async fn restart_with_current_binary(&mut self) -> TestResult {
        self.cluster.stop();
        self.cluster.start().await?;
        wait_for_ready(&self.cluster).await?;
        Ok(())
    }

    /// Planned topology changes use graceful shutdown. Crash semantics are
    /// exercised separately by the chaos cases.
    pub async fn restart_current_binary_gracefully(&mut self) -> TestResult {
        self.stop_all_gracefully().await?;
        self.cluster.start().await?;
        wait_for_ready(&self.cluster).await?;
        Ok(())
    }

    /// Replace one running node with the workspace binary (rolling upgrade).
    pub async fn replace_node_with_current_binary(&mut self, node_idx: usize) -> TestResult {
        self.cluster.stop_node(node_idx)?;
        self.cluster.start_node(node_idx).await?;
        wait_for_ready(&self.cluster).await?;
        Ok(())
    }

    /// Append every node's stdout/stderr to `directory/node-<idx>.log`, including
    /// nodes added by later pool expansion. Call before the first start so startup
    /// events such as the resolved durability mode are captured.
    pub fn capture_logs_under(&mut self, directory: &Path) -> TestResult {
        self.capture_log_dir = Some(directory.to_path_buf());
        configure_node_logs(&mut self.cluster, Some(directory))
    }

    pub fn client_with_credentials(&self, node_idx: usize, access_key: &str, secret_key: &str) -> TestResult<Client> {
        if node_idx >= self.cluster.nodes.len() {
            return Err("node_idx is invalid".into());
        }
        let config = self.cluster.create_s3_client(node_idx)?.config().to_builder();
        Ok(Client::from_conf(
            config
                .credentials_provider(Credentials::new(access_key, secret_key, None, None, "cluster-iam-test"))
                .build(),
        ))
    }

    /// Stop the fleet, drop retired pools from the command line, and restart
    /// the remaining pools, which are renumbered from zero.
    pub async fn remove_retired_pools_and_restart(&mut self, retired: &[usize]) -> TestResult {
        self.stop_all_gracefully().await?;
        self.cluster.remove_single_node_pools(retired)?;
        self.cluster.start().await?;
        wait_for_ready(&self.cluster).await?;
        Ok(())
    }

    pub async fn append_pool_and_restart(&mut self) -> TestResult<usize> {
        self.stop_all_gracefully().await?;
        let node_idx = self.cluster.append_single_node_pool().await?;
        let roots = self
            .pool_storage_roots
            .as_deref()
            .ok_or("pool expansion requires configured isolated pool filesystems")?;
        self.owned_pool_dirs
            .push(relocate_pool_storage(&mut self.cluster, node_idx, roots)?);
        configure_node_logs(&mut self.cluster, self.capture_log_dir.as_deref())?;
        self.cluster.start().await?;
        wait_for_ready(&self.cluster).await?;
        Ok(node_idx)
    }

    async fn stop_all_gracefully(&mut self) -> TestResult {
        for node_idx in 0..self.cluster.nodes.len() {
            self.cluster.stop_node_gracefully(node_idx).await?;
        }
        Ok(())
    }

    /// Expand the durable seed into four single-node pools through three
    /// serialized additions. Callers can seed objects before this step so a
    /// later pool-0 decommission proves that user data crosses pool boundaries.
    pub async fn expand_to_four_pools(&mut self) -> TestResult {
        for _ in 0..3 {
            self.append_pool_and_restart().await?;
        }
        self.restart_current_binary_gracefully().await?;
        Ok(())
    }

    pub async fn start_replication_pair() -> TestResult<(Self, Self)> {
        let mut extra: Vec<(&str, &str)> = replication_fast_env();
        extra.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
        extra.extend_from_slice(FAST_DATA_USAGE_SCANNER_ENV);
        let source = Self::start_with_management(DistLayout::FourNodeFourDisk, &extra).await?;
        let target = Self::start_with_management(DistLayout::FourNodeFourDisk, &extra).await?;
        Ok((source, target))
    }

    pub fn client(&self, node_idx: usize) -> TestResult<Client> {
        self.cluster.create_s3_client(node_idx)
    }

    pub fn clients(&self) -> TestResult<Vec<Client>> {
        self.cluster.create_all_clients()
    }

    pub async fn create_bucket(&self, bucket: &str) -> TestResult {
        self.cluster.create_test_bucket(bucket).await
    }
}

impl Drop for DistCluster {
    fn drop(&mut self) {
        self.cluster.stop();
        if !self.cluster.all_stopped() {
            return;
        }
        for path in &self.owned_pool_dirs {
            if let Err(error) = std::fs::remove_dir_all(path) {
                eprintln!("failed to clean up isolated distributed E2E pool directory {}: {error}", path.display());
            }
        }
    }
}

fn configured_pool_storage_roots() -> TestResult<Vec<PathBuf>> {
    let raw = std::env::var_os(POOL_ROOTS_ENV).ok_or_else(|| {
        format!(
            "{POOL_ROOTS_ENV} must name {NODE_COUNT} isolated filesystems for pool expansion, decommission, and rebalance tests"
        )
    })?;
    validate_pool_storage_roots(&raw)
}

fn validate_pool_storage_roots(raw: &std::ffi::OsStr) -> TestResult<Vec<PathBuf>> {
    let roots: Vec<PathBuf> = std::env::split_paths(raw).collect();
    if roots.len() != NODE_COUNT {
        return Err(format!("{POOL_ROOTS_ENV} must contain exactly {NODE_COUNT} paths, got {}", roots.len()).into());
    }

    let mut canonical_roots = Vec::with_capacity(roots.len());
    for root in roots {
        if !root.is_absolute() {
            return Err(format!("{POOL_ROOTS_ENV} path must be absolute: {}", root.display()).into());
        }
        let canonical = root
            .canonicalize()
            .map_err(|error| format!("{POOL_ROOTS_ENV} path {} is unavailable: {error}", root.display()))?;
        if !canonical.is_dir() {
            return Err(format!("{POOL_ROOTS_ENV} path is not a directory: {}", canonical.display()).into());
        }
        if canonical_roots.contains(&canonical) {
            return Err(format!("{POOL_ROOTS_ENV} contains a duplicate path: {}", canonical.display()).into());
        }
        canonical_roots.push(canonical);
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;

        let devices: std::collections::BTreeSet<u64> = canonical_roots
            .iter()
            .map(|root| std::fs::metadata(root).map(|metadata| metadata.dev()))
            .collect::<Result<_, _>>()?;
        if devices.len() != canonical_roots.len() {
            return Err(format!(
                "{POOL_ROOTS_ENV} paths must be backed by distinct filesystems; found {} devices for {} paths",
                devices.len(),
                canonical_roots.len()
            )
            .into());
        }
    }

    Ok(canonical_roots)
}

fn relocate_pool_storage(cluster: &mut RustFSTestClusterEnvironment, node_idx: usize, roots: &[PathBuf]) -> TestResult<PathBuf> {
    let root = roots
        .get(node_idx)
        .ok_or_else(|| format!("no isolated pool filesystem configured for node {node_idx}"))?;
    let cluster_name = Path::new(&cluster.temp_dir)
        .file_name()
        .ok_or("cluster temp directory omitted a basename")?;
    let pool_run_root = root.join(cluster_name);
    let node_root = pool_run_root.join(format!("node{node_idx}"));
    let data_dirs: Vec<String> = (0..cluster.topology.drives_per_node)
        .map(|drive| node_root.join(format!("drive{drive}")).to_string_lossy().into_owned())
        .collect();
    for data_dir in &data_dirs {
        std::fs::create_dir_all(data_dir)?;
    }
    let node = cluster
        .nodes
        .get_mut(node_idx)
        .ok_or_else(|| format!("cannot relocate missing cluster node {node_idx}"))?;
    node.data_dir = data_dirs[0].clone();
    node.data_dirs = data_dirs;
    Ok(pool_run_root)
}

pub(super) fn configure_node_logs(cluster: &mut RustFSTestClusterEnvironment, capture_dir: Option<&Path>) -> TestResult {
    if let Ok(filter) = std::env::var("RUSTFS_E2E_LOG_FILTER") {
        cluster.set_env("RUST_LOG", filter);
    }
    if let Some(directory) = capture_dir {
        std::fs::create_dir_all(directory)?;
        for node_idx in 0..cluster.nodes.len() {
            // Overrides a path assigned from RUSTFS_E2E_LOG_DIR so every node of
            // the run, including the seed node, logs into the same directory.
            let path = directory.join(format!("node-{node_idx}.log"));
            if cluster.node_capture_log_paths[node_idx].as_deref() != Some(path.to_string_lossy().as_ref()) {
                cluster.set_node_capture_log_path(node_idx, path.to_string_lossy().into_owned())?;
            }
        }
        return Ok(());
    }
    let Some(log_dir) = std::env::var_os("RUSTFS_E2E_LOG_DIR") else {
        return Ok(());
    };
    std::fs::create_dir_all(&log_dir)?;
    let cluster_id = Uuid::new_v4().simple().to_string();
    for node_idx in 0..cluster.nodes.len() {
        let path = Path::new(&log_dir).join(format!("cluster-{cluster_id}-node-{node_idx}.log"));
        cluster.set_node_capture_log_path(node_idx, path.to_string_lossy().into_owned())?;
    }
    Ok(())
}

pub(crate) fn unique_bucket(prefix: &str) -> String {
    let id = Uuid::new_v4().simple().to_string();
    format!("{prefix}-{}", &id[..12])
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(crate) fn payload_for(key: &str, size: usize) -> Vec<u8> {
    let seed = key.as_bytes();
    (0..size)
        .map(|idx| seed.get(idx % seed.len()).copied().unwrap_or(0) ^ (idx as u8))
        .collect()
}

pub(crate) async fn put_object(client: &Client, bucket: &str, key: &str, body: Vec<u8>) -> TestResult {
    client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(ByteStream::from(body))
        .send()
        .await?;
    Ok(())
}

pub(crate) async fn get_object_bytes(client: &Client, bucket: &str, key: &str) -> TestResult<Vec<u8>> {
    let output = client.get_object().bucket(bucket).key(key).send().await?;
    Ok(output.body.collect().await?.into_bytes().to_vec())
}

pub(crate) async fn assert_object_bytes(client: &Client, bucket: &str, key: &str, expected: &[u8]) -> TestResult {
    let got = get_object_bytes(client, bucket, key).await?;
    if got.as_slice() != expected {
        return Err(format!(
            "object {bucket}/{key} bytes mismatch: expected {} bytes sha256={} got {} bytes sha256={}",
            expected.len(),
            sha256_hex(expected),
            got.len(),
            sha256_hex(&got)
        )
        .into());
    }
    Ok(())
}

pub(crate) async fn put_inventory(
    client: &Client,
    bucket: &str,
    count: usize,
    size: usize,
) -> TestResult<BTreeMap<String, Vec<u8>>> {
    let mut inventory = BTreeMap::new();
    for idx in 0..count {
        let key = format!("obj-{idx:04}");
        let body = payload_for(&key, size);
        put_object(client, bucket, &key, body.clone()).await?;
        inventory.insert(key, body);
    }
    Ok(inventory)
}

/// Retry only explicit S3 availability responses while a data movement
/// operation changes the pool map. Transport failures and InternalError
/// responses remain fatal because callers already require a ready endpoint.
pub(crate) async fn put_inventory_retrying(
    client: &Client,
    bucket: &str,
    count: usize,
    size: usize,
    timeout: Duration,
) -> TestResult<BTreeMap<String, Vec<u8>>> {
    let mut inventory = BTreeMap::new();
    for idx in 0..count {
        let key = format!("obj-{idx:04}");
        let body = payload_for(&key, size);
        retrying_put(client, bucket, &key, body.clone(), timeout).await?;
        inventory.insert(key, body);
    }
    Ok(inventory)
}

pub(crate) async fn assert_inventory(client: &Client, bucket: &str, inventory: &BTreeMap<String, Vec<u8>>) -> TestResult {
    for (key, expected) in inventory {
        assert_object_bytes(client, bucket, key, expected).await?;
    }
    Ok(())
}

pub(crate) async fn enable_versioning(client: &Client, bucket: &str) -> TestResult {
    client
        .put_bucket_versioning()
        .bucket(bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Enabled)
                .build(),
        )
        .send()
        .await?;
    Ok(())
}

pub(crate) async fn wait_until<F, Fut>(timeout: Duration, mut probe: F, label: &str) -> TestResult
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = TestResult<bool>>,
{
    let deadline = Instant::now() + timeout;
    let mut delay = Duration::from_millis(50);
    loop {
        if Instant::now() >= deadline {
            return Err(format!("{label} did not become true within {timeout:?}").into());
        }
        // A pending request must consume the same budget as unsuccessful probes.
        match timeout_at(deadline, probe()).await {
            Err(_) => return Err(format!("{label} did not become true within {timeout:?}").into()),
            Ok(Err(error)) => return Err(error),
            Ok(Ok(true)) => return Ok(()),
            Ok(Ok(false)) => {}
        }
        tokio::time::sleep_until((Instant::now() + delay).min(deadline)).await;
        delay = (delay * 2).min(Duration::from_secs(1));
    }
}

// Boxed SDK errors retain the operation's service code; Display only says
// "service error" and cannot distinguish convergence from a server defect.
pub(crate) fn s3_probe_error_code<'a>(error: &'a (dyn std::error::Error + Send + Sync + 'static)) -> Option<&'a str> {
    error
        .downcast_ref::<SdkError<GetObjectError>>()
        .and_then(|error| error.as_service_error())
        .and_then(ProvideErrorMetadata::code)
        .or_else(|| {
            error
                .downcast_ref::<SdkError<PutObjectError>>()
                .and_then(|error| error.as_service_error())
                .and_then(ProvideErrorMetadata::code)
        })
}

pub(crate) fn s3_probe_client(client: &Client) -> Client {
    // The probe owns the retry policy. SDK retries must not hide a response
    // that the probe would classify as fatal.
    Client::from_conf(
        client
            .config()
            .to_builder()
            .retry_config(RetryConfig::standard().with_max_attempts(1))
            .build(),
    )
}

pub(crate) async fn cluster_admin(
    cluster: &RustFSTestClusterEnvironment,
    method: Method,
    path_and_query: &str,
    body: Option<String>,
) -> TestResult<(StatusCode, String)> {
    admin_request(
        &cluster.nodes[0].admin_url(),
        method,
        path_and_query,
        body,
        &cluster.access_key,
        &cluster.secret_key,
    )
    .await
}

pub(crate) async fn cluster_admin_ok(
    cluster: &RustFSTestClusterEnvironment,
    method: Method,
    path_and_query: &str,
    body: Option<String>,
) -> TestResult<String> {
    let (status, response) = cluster_admin(cluster, method.clone(), path_and_query, body).await?;
    if !status.is_success() {
        return Err(format!("{method} {path_and_query} failed: {status} {response}").into());
    }
    Ok(response)
}

pub(crate) async fn wait_for_ready(cluster: &RustFSTestClusterEnvironment) -> TestResult {
    let client = local_http_client();
    for node in &cluster.nodes {
        let management = node.admin_url();
        let mut endpoints = vec![node.url.as_str()];
        if management != node.url {
            endpoints.push(&management);
        }
        for endpoint in endpoints {
            for probe in ["/health", "/health/ready"] {
                let url = format!("{endpoint}{probe}");
                wait_until(
                    Duration::from_secs(30),
                    || async {
                        Ok(client
                            .get(&url)
                            .send()
                            .await
                            .is_ok_and(|response| response.status() == StatusCode::OK))
                    },
                    &url,
                )
                .await?;
            }
        }
    }
    Ok(())
}

pub(crate) async fn set_remote_target(
    source: &RustFSTestClusterEnvironment,
    source_bucket: &str,
    target: &RustFSTestClusterEnvironment,
    target_bucket: &str,
) -> TestResult<String> {
    let collection = format!("buckets/{source_bucket}/replicationTargets");
    let body = serde_json::json!({
        "source": {"provider":"S3","endpoint":target.nodes[0].url,"bucket":target_bucket},
        "credentials": {"accessKey":target.access_key,"secretKey":target.secret_key},
    });
    let response =
        cluster_admin_ok(source, Method::POST, &format!("/rustfs/admin/v5/{collection}"), Some(body.to_string())).await?;
    let value: serde_json::Value = serde_json::from_str(&response)?;
    let arn = value["arn"]
        .as_str()
        .filter(|s| s.starts_with("arn:"))
        .ok_or("missing target ARN")?;
    if value["name"] != format!("{collection}/{arn}") {
        return Err("replication target does not match the requested bucket".into());
    }
    Ok(arn.to_owned())
}

pub(crate) async fn put_bucket_replication(source: &RustFSTestClusterEnvironment, bucket: &str, target_arn: &str) -> TestResult {
    let body = format!(
        r#"<ReplicationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Role></Role>
  <Rule>
    <ID>rule-1</ID>
    <Priority>1</Priority>
    <Status>Enabled</Status>
    <DeleteMarkerReplication>
      <Status>Enabled</Status>
    </DeleteMarkerReplication>
    <ExistingObjectReplication>
      <Status>Enabled</Status>
    </ExistingObjectReplication>
    <Destination>
      <Bucket>{target_arn}</Bucket>
    </Destination>
  </Rule>
</ReplicationConfiguration>"#
    );
    let url = format!("{}/{bucket}?replication", source.nodes[0].url);
    let response = signed_request(
        Method::PUT,
        &url,
        &source.access_key,
        &source.secret_key,
        Some(body.into_bytes()),
        Some("application/xml"),
    )
    .await?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(format!("put bucket replication failed: {status} {body}").into());
    }
    Ok(())
}

pub(crate) async fn wait_for_replicated_bytes(
    client: &Client,
    bucket: &str,
    key: &str,
    expected: &[u8],
    timeout: Duration,
) -> TestResult {
    let client = s3_probe_client(client);
    wait_until(
        timeout,
        || async {
            match get_object_bytes(&client, bucket, key).await {
                Ok(got) if got.as_slice() == expected => Ok(true),
                Ok(got) => Err(format!(
                    "replicated object {bucket}/{key} bytes mismatch: expected sha256={} got sha256={}",
                    sha256_hex(expected),
                    sha256_hex(&got)
                )
                .into()),
                Err(error) => {
                    if matches!(s3_probe_error_code(error.as_ref()), Some("NoSuchKey" | "NotFound")) {
                        Ok(false)
                    } else {
                        Err(error)
                    }
                }
            }
        },
        &format!("replicated object {bucket}/{key}"),
    )
    .await
}

/// Quota stats for `bucket` from every node at once. Each node answers from
/// its own cached copy of the persisted usage snapshot, and only the scanner
/// leader's save invalidates that copy. Leadership goes to whichever node
/// starts its scanner first, so a probe pinned to one node can wait out the
/// whole cache TTL on a node that never saves.
pub(crate) async fn quota_stats_on_every_node(
    cluster: &RustFSTestClusterEnvironment,
    bucket: &str,
) -> TestResult<Vec<(StatusCode, String)>> {
    let path = format!("/rustfs/admin/v5/buckets/{bucket}/quota");
    try_join_all(cluster.nodes.iter().map(|node| {
        let path = path.as_str();
        async move { admin_request(&node.admin_url(), Method::GET, path, None, &cluster.access_key, &cluster.secret_key).await }
    }))
    .await
}

/// A missing scanner measurement is distinct from a measured empty bucket.
pub(crate) fn quota_stats_current_usage(body: &str) -> TestResult<Option<u64>> {
    let stats: serde_json::Value = serde_json::from_str(body)?;
    match (stats["usageState"].as_str(), stats.get("usedBytes")) {
        (Some("UNKNOWN"), None) => Ok(None),
        (Some("MEASURED"), Some(value)) => Ok(Some(decimal(value)?)),
        _ => Err("inconsistent V5 bucket quota measurement".into()),
    }
}

fn decimal(value: &serde_json::Value) -> TestResult<u64> {
    Ok(value.as_str().ok_or("expected a decimal string")?.parse()?)
}

pub(crate) async fn set_bucket_quota(cluster: &RustFSTestClusterEnvironment, bucket: &str, quota_bytes: u64) -> TestResult {
    wait_until(
        Duration::from_secs(30),
        || async {
            let stats = quota_stats_on_every_node(cluster, bucket).await?;
            Ok(stats
                .iter()
                .any(|(status, _)| status.is_success() || *status == StatusCode::NOT_FOUND))
        },
        "quota stats ready",
    )
    .await?;
    let name = format!("buckets/{bucket}/quota");
    let path = format!("/rustfs/admin/v5/{name}");
    wait_until(
        Duration::from_secs(30),
        || async {
            let (status,current) = cluster_admin(cluster,Method::GET,&path,None).await?;
            if status == StatusCode::SERVICE_UNAVAILABLE { return Ok(false); }
            let current: serde_json::Value = serde_json::from_str(&current)?;
            if !status.is_success() || current["name"]!=name { return Err("quota lookup failed".into()); }
            let body=serde_json::json!({"name":name,"limitBytes":quota_bytes.to_string(),"etag":current["etag"].as_str().ok_or("quota has no etag")?});
            let (status,response)=cluster_admin(cluster,Method::PATCH,&format!("{path}?updateMask=limitBytes"),Some(body.to_string())).await?;
            if status.is_success() {
                let quota:serde_json::Value=serde_json::from_str(&response)?;
                if quota["name"]!=name || decimal(&quota["limitBytes"])?!=quota_bytes || quota["reloadState"]!="COMPLETE" {
                    return Err("quota change was not confirmed on all nodes".into());
                }
                return Ok(true);
            }
            if status == StatusCode::SERVICE_UNAVAILABLE {
                return Ok(false);
            }
            Err(format!("failed to set quota for {bucket}: {status} {response}").into())
        },
        "set hard quota",
    )
    .await
}

/// The existing decommission cases wait up to 180 s for movement to finish; a
/// start refused because a movement gate is busy is retried within the same budget.
const DECOMMISSION_START_BUSY_BUDGET: Duration = Duration::from_secs(180);
const DECOMMISSION_START_PROOF_BUDGET: Duration = Duration::from_secs(45);

/// Start decommission and fail closed unless the admin API acknowledges it.
pub(crate) async fn start_decommission(cluster: &RustFSTestClusterEnvironment, pool_id: usize) -> TestResult {
    post_decommission_start(cluster, &pool_id.to_string(), DECOMMISSION_START_BUSY_BUDGET).await?;
    Ok(())
}

fn pool_by_index(inventory: &serde_json::Value, index: usize) -> TestResult<&serde_json::Value> {
    let mut rows = inventory["pools"]
        .as_array()
        .ok_or("missing pool inventory")?
        .iter()
        .filter(|row| row["poolIndex"].as_u64() == Some(index as u64));
    let row = rows.next().ok_or("missing requested pool")?;
    if rows.next().is_some() {
        return Err("ambiguous pool index".into());
    }
    Ok(row)
}

pub(crate) async fn decommission_request(cluster: &RustFSTestClusterEnvironment, targets: &str) -> TestResult<(String, String)> {
    let inventory = list_pools_json(cluster).await?;
    let mut names = Vec::new();
    for index in targets.split(',') {
        let row = pool_by_index(&inventory, index.parse()?)?;
        let name = row["name"]
            .as_str()
            .filter(|s| s.starts_with("pools/"))
            .ok_or("invalid pool name")?;
        names.push(name);
    }
    let etag = inventory["snapshotEtag"].as_str().ok_or("missing pool snapshot etag")?;
    Ok((
        format!("/rustfs/admin/v5/decommissions?requestId={}", Uuid::new_v4()),
        serde_json::json!({"pools":names,"etag":etag}).to_string(),
    ))
}

pub(crate) async fn control_decommission(
    cluster: &RustFSTestClusterEnvironment,
    index: usize,
    action: &str,
) -> TestResult<String> {
    let inventory = list_pools_json(cluster).await?;
    let row = pool_by_index(&inventory, index)?;
    let record = &row["decommission"];
    let id = record["name"]
        .as_str()
        .and_then(|s| s.strip_prefix("decommissions/"))
        .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or("invalid decommission name")?;
    if record["pools"] != serde_json::json!([row["name"]]) {
        return Err("decommission does not belong to selected pool".into());
    }
    let etag = record["etag"].as_str().ok_or("missing decommission etag")?;
    let body = serde_json::json!({"etag":etag,"requestId":Uuid::new_v4().to_string()});
    cluster_admin_ok(
        cluster,
        Method::POST,
        &format!("/rustfs/admin/v5/decommissions/{id}:{action}"),
        Some(body.to_string()),
    )
    .await
}

/// POST a decommission start and return the response body. A start that meets
/// a busy movement gate answers a retryable 503 and is retried within
/// `busy_budget`; the init stage's missing fleet capability proof (500) is
/// retried for 45 s. Every other status is fatal.
pub(crate) async fn post_decommission_start(
    cluster: &RustFSTestClusterEnvironment,
    targets: &str,
    busy_budget: Duration,
) -> TestResult<String> {
    let (path, body) = decommission_request(cluster, targets).await?;
    let started = Instant::now();
    let mut delay = Duration::from_millis(250);
    loop {
        let (status, response) = cluster_admin(cluster, Method::POST, &path, Some(body.clone())).await?;
        if status.is_success() {
            return Ok(response);
        }
        let elapsed = started.elapsed();
        let busy = status == StatusCode::SERVICE_UNAVAILABLE && elapsed < busy_budget;
        let awaiting_proof = status == StatusCode::INTERNAL_SERVER_ERROR
            && response.contains("requires a live fleet capability proof")
            && elapsed < DECOMMISSION_START_PROOF_BUDGET;
        if !busy && !awaiting_proof {
            return Err(format!("POST {path} did not start decommission: {status} {response}").into());
        }
        sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

pub(crate) async fn decommission_status_json(cluster: &RustFSTestClusterEnvironment) -> TestResult<serde_json::Value> {
    decommission_status_from_inventory(&list_pools_json(cluster).await?)
}

fn decommission_status_from_inventory(inventory: &serde_json::Value) -> TestResult<serde_json::Value> {
    if inventory["decommissionStatus"]["state"] != "AVAILABLE" {
        return Err("V5 decommission status unavailable".into());
    }
    let mut pools = Vec::new();
    for row in inventory["pools"].as_array().ok_or("missing pool inventory")? {
        let index = row["poolIndex"].as_u64().ok_or("missing pool index")?;
        let pool_state = row["state"].as_str().ok_or("missing V5 pool state")?;
        let mut pool = serde_json::json!({"id":index,"poolStatus":pool_state});
        if let Some(record) = row.get("decommission") {
            let p = &record["progress"];
            let state = p["state"].as_str().ok_or("missing decommission state")?;
            if !matches!(state, "QUEUED" | "RUNNING" | "FAILED" | "COMPLETE" | "CANCELLED") || p.get("lastError").is_some() {
                return Err(format!("unhealthy decommission: {p}").into());
            }
            pool["status"] = serde_json::json!(state);
            pool["decommissionInfo"] = serde_json::json!({
                "queued":state=="QUEUED","failed":state=="FAILED","complete":state=="COMPLETE","canceled":state=="CANCELLED",
                "objectsDecommissioned":decimal(&p["objectsDecommissioned"])?,"bytesDecommissioned":decimal(&p["completed"])?,
                "objectsDecommissionedFailed":decimal(&p["objectsDecommissionedFailed"])?,
                "bytesDecommissionedFailed":decimal(&p["bytesDecommissionedFailed"])?,
                "unresolvedEntryCount":decimal(&p["unresolvedEntryCount"])?,
            });
        }
        pools.push(pool);
    }
    Ok(serde_json::json!({"pools":pools}))
}

fn pool_entry(status: &serde_json::Value, pool_id: usize) -> Option<&serde_json::Value> {
    if let Some(pools) = status.get("pools").and_then(serde_json::Value::as_array) {
        return pools
            .iter()
            .find(|pool| pool.get("id").and_then(serde_json::Value::as_u64) == Some(pool_id as u64));
    }
    if status.get("id").and_then(serde_json::Value::as_u64) == Some(pool_id as u64) {
        Some(status)
    } else {
        None
    }
}

fn nonzero_u64(value: Option<&serde_json::Value>) -> bool {
    value.and_then(serde_json::Value::as_u64).is_some_and(|count| count > 0)
}

fn decommission_failure(pool: &serde_json::Value) -> Option<String> {
    let info = pool.get("decommissionInfo");
    let flagged = |key: &str| info.and_then(|value| value.get(key)).and_then(serde_json::Value::as_bool) == Some(true);
    let terminal_flag = flagged("failed")
        || flagged("canceled")
        || pool
            .get("status")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|status| status.eq_ignore_ascii_case("failed") || status.eq_ignore_ascii_case("canceled"));
    let object_failures = nonzero_u64(info.and_then(|value| value.get("objectsDecommissionedFailed")));
    let byte_failures = nonzero_u64(info.and_then(|value| value.get("bytesDecommissionedFailed")));
    let unresolved = nonzero_u64(info.and_then(|value| value.get("unresolvedEntryCount")))
        || info
            .and_then(|value| value.get("unresolvedEntries"))
            .and_then(serde_json::Value::as_array)
            .is_some_and(|entries| !entries.is_empty());
    terminal_flag
        .then(|| "decommission reported failed or canceled".to_string())
        .or_else(|| object_failures.then(|| "decommission reported failed objects".to_string()))
        .or_else(|| byte_failures.then(|| "decommission reported failed bytes".to_string()))
        .or_else(|| unresolved.then(|| "decommission reported unresolved entries".to_string()))
}

pub(crate) fn decommission_active(status: &serde_json::Value, pool_id: usize) -> TestResult<bool> {
    let pool = pool_entry(status, pool_id).ok_or_else(|| format!("pool {pool_id} missing from decommission status: {status}"))?;
    if let Some(reason) = decommission_failure(pool) {
        return Err(format!("{reason}: {pool}").into());
    }
    let info = pool
        .get("decommissionInfo")
        .ok_or_else(|| format!("pool {pool_id} has no decommissionInfo: {pool}"))?;
    let status_text = pool.get("status").and_then(serde_json::Value::as_str).unwrap_or("");
    let pool_status = pool.get("poolStatus").and_then(serde_json::Value::as_str).unwrap_or("");
    let queued = info.get("queued").and_then(serde_json::Value::as_bool) == Some(true);
    Ok(queued || status_text.eq_ignore_ascii_case("running") || pool_status.eq_ignore_ascii_case("decommissioning"))
}

pub(crate) fn decommission_running_with_progress(status: &serde_json::Value, pool_id: usize) -> TestResult<bool> {
    let pool = pool_entry(status, pool_id).ok_or_else(|| format!("pool {pool_id} missing from decommission status: {status}"))?;
    if let Some(reason) = decommission_failure(pool) {
        return Err(format!("{reason}: {pool}").into());
    }
    let info = pool
        .get("decommissionInfo")
        .ok_or_else(|| format!("pool {pool_id} has no decommissionInfo: {pool}"))?;
    let status_text = pool.get("status").and_then(serde_json::Value::as_str).unwrap_or("");
    let pool_status = pool.get("poolStatus").and_then(serde_json::Value::as_str).unwrap_or("");
    let running = status_text.eq_ignore_ascii_case("running") || pool_status.eq_ignore_ascii_case("decommissioning");
    let progressed = nonzero_u64(info.get("objectsDecommissioned")) || nonzero_u64(info.get("bytesDecommissioned"));
    Ok(running && progressed)
}

pub(crate) fn decommission_complete(status: &serde_json::Value, pool_id: usize) -> TestResult<bool> {
    let pool = pool_entry(status, pool_id).ok_or_else(|| format!("pool {pool_id} missing from decommission status: {status}"))?;
    if let Some(reason) = decommission_failure(pool) {
        return Err(format!("{reason}: {pool}").into());
    }
    let info = pool
        .get("decommissionInfo")
        .ok_or_else(|| format!("pool {pool_id} has no decommissionInfo: {pool}"))?;
    let complete = info.get("complete").and_then(serde_json::Value::as_bool) == Some(true);
    let status_text = pool.get("status").and_then(serde_json::Value::as_str).unwrap_or("");
    let pool_status = pool.get("poolStatus").and_then(serde_json::Value::as_str).unwrap_or("");
    let terminal = status_text.eq_ignore_ascii_case("complete") && pool_status.eq_ignore_ascii_case("decommissioned");
    let moved_data = nonzero_u64(info.get("objectsDecommissioned")) && nonzero_u64(info.get("bytesDecommissioned"));
    Ok(complete && terminal && moved_data)
}

pub(crate) async fn wait_for_decommission_active(
    cluster: &RustFSTestClusterEnvironment,
    pool_id: usize,
    timeout: Duration,
) -> TestResult {
    wait_for_decommission_state(cluster, pool_id, timeout, "active", decommission_active).await
}

pub(crate) async fn wait_for_decommission_running_with_progress(
    cluster: &RustFSTestClusterEnvironment,
    pool_id: usize,
    timeout: Duration,
) -> TestResult {
    let deadline = Instant::now() + timeout;
    loop {
        let status = decommission_status_json(cluster).await?;
        if decommission_running_with_progress(&status, pool_id)? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "decommission did not become active with non-zero progress within {timeout:?}; last status: {status}"
            )
            .into());
        }
        sleep(Duration::from_millis(100)).await;
    }
}

pub(crate) async fn wait_for_decommission_complete(
    cluster: &RustFSTestClusterEnvironment,
    pool_id: usize,
    timeout: Duration,
) -> TestResult {
    wait_for_decommission_state(cluster, pool_id, timeout, "complete with non-zero progress", decommission_complete).await
}

async fn wait_for_decommission_state(
    cluster: &RustFSTestClusterEnvironment,
    pool_id: usize,
    timeout: Duration,
    expected: &str,
    predicate: fn(&serde_json::Value, usize) -> TestResult<bool>,
) -> TestResult {
    let deadline = Instant::now() + timeout;
    loop {
        let status = decommission_status_json(cluster).await?;
        if predicate(&status, pool_id)? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("decommission did not become {expected} within {timeout:?}; last status: {status}").into());
        }
        sleep(Duration::from_secs(1)).await;
    }
}

pub(crate) async fn start_rebalance(cluster: &RustFSTestClusterEnvironment) -> TestResult<String> {
    let path = "/rustfs/admin/v5/cluster:startRebalance";
    let body = serde_json::json!({"requestId": Uuid::new_v4()}).to_string();
    let deadline = Instant::now() + Duration::from_secs(45);
    let response = loop {
        let (status, response) = cluster_admin(cluster, Method::POST, path, Some(body.clone())).await?;
        if status.is_success() {
            break response;
        }
        // The init stage answers 503 + Retry-After while the cluster capability
        // proof is still missing; older binaries surfaced the same condition as
        // a 500 carrying the proof marker.
        let waiting_for_readiness = status == StatusCode::SERVICE_UNAVAILABLE
            || (status == StatusCode::INTERNAL_SERVER_ERROR && response.contains("requires a live fleet capability proof"));
        if waiting_for_readiness && Instant::now() < deadline {
            sleep(Duration::from_secs(1)).await;
            continue;
        }
        return Err(format!("POST {path} did not start rebalance: {status} {response}").into());
    };
    let parsed: serde_json::Value = serde_json::from_str(&response)?;
    if parsed.get("error").is_some() {
        return Err("V5 start rebalance operation failed".into());
    }
    Ok(rebalance_id(&parsed["name"])?.to_owned())
}

fn rebalance_id(value: &serde_json::Value) -> TestResult<&str> {
    let id = value
        .as_str()
        .and_then(|s| s.strip_prefix("operations/rebalance-"))
        .ok_or("missing V5 rebalance operation")?;
    if Uuid::parse_str(id)?.to_string() != id {
        return Err("invalid rebalance operation".into());
    }
    Ok(id)
}

pub(crate) async fn rebalance_status_json(cluster: &RustFSTestClusterEnvironment) -> TestResult<serde_json::Value> {
    rebalance_snapshot(cluster, Instant::now() + Duration::from_secs(5)).await
}

fn rebalance_snapshot_busy(status: StatusCode, response: &str) -> bool {
    if status != StatusCode::SERVICE_UNAVAILABLE {
        return false;
    }
    let Ok(body) = serde_json::from_str::<serde_json::Value>(response) else {
        return false;
    };
    let error = &body["error"];
    error["code"] == 503
        && error["status"] == "UNAVAILABLE"
        && error["details"].as_array().is_some_and(|details| {
            details
                .iter()
                .any(|detail| detail["domain"] == "admin.rustfs.com" && detail["reason"] == "SERVICE_UNAVAILABLE")
        })
}

async fn rebalance_snapshot(cluster: &RustFSTestClusterEnvironment, deadline: Instant) -> TestResult<serde_json::Value> {
    const PATH: &str = "/rustfs/admin/v5/rebalance";
    // The V5 snapshot uses try_read while a worker persists progress. Only a
    // temporary read failure is pending. Never replay a movement command here.
    let body = loop {
        let (status, body) = cluster_admin(cluster, Method::GET, PATH, None).await?;
        if status.is_success() {
            break body;
        }
        if !rebalance_snapshot_busy(status, &body) || Instant::now() + Duration::from_secs(1) >= deadline {
            return Err(format!("GET {PATH} failed: {status}").into());
        }
        sleep(Duration::from_secs(1)).await;
    };
    let mut status: serde_json::Value = serde_json::from_str(&body)?;
    // Terminal snapshots always use historical offsets; active runs can also
    // report historical offsets during stop drain or post-restart recovery
    // before the local run reattaches.
    match (status["state"].as_str(), status["poolBinding"].as_str()) {
        (Some("RUNNING" | "STOPPING"), Some("CURRENT" | "HISTORICAL"))
        | (Some("COMPLETED" | "STOPPED" | "FAILED"), Some("HISTORICAL")) => {}
        _ => return Err("inconsistent rebalance state and pool binding".into()),
    }
    status["id"] = serde_json::json!(rebalance_id(&status["operation"])?);
    let pending = status["pendingTerminalReload"]
        .as_bool()
        .ok_or("missing terminal reload state")?;
    let mut propagation = status
        .get("stopPropagation")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    propagation["pendingTerminalReload"] = serde_json::json!(pending);
    status["stopPropagation"] = propagation;
    for row in status["pools"].as_array_mut().ok_or("missing rebalance pools")? {
        let (state, stopping) = match row["state"].as_str() {
            Some("NOT_PARTICIPATING") => ("None", false),
            Some("RUNNING") => ("Started", false),
            Some("STOPPING") => ("Started", true),
            Some("STOPPED") => ("Stopped", false),
            Some("COMPLETED") => ("Completed", false),
            Some("FAILED") => ("Failed", false),
            _ => return Err("unknown rebalance state".into()),
        };
        row["status"] = serde_json::json!(state);
        row["stopping"] = serde_json::json!(stopping);
        if row.get("movedBytes").is_some() {
            row["progress"] = serde_json::json!({"bytes":decimal(&row["movedBytes"])?,"objects":decimal(&row["movedObjects"])?,"versions":decimal(&row["movedVersions"])?});
        }
        if let Some(error) = row.get("lastError") {
            row["lastError"] = serde_json::json!(error["reason"].as_str().ok_or("invalid rebalance error")?);
        }
    }
    Ok(status)
}

/// Mirrors `REBALANCE_DEFERRED_ENTRY_ERROR_PREFIX` in `crates/ecstore/src/services/rebalance`.
const REBALANCE_DEFERRED_ENTRY_ERROR_PREFIX: &str = "deferred transient rebalance entry failure:";

/// A transient entry failure (for example a write quorum miss on a busy
/// target) is recorded as `lastError` and retried at the end of the run; the
/// worker clears it when the pool completes. It is only acceptable while the
/// pool is still started: a terminal pool keeping it is a real failure.
fn is_retrying_deferred_rebalance_error(pool: &serde_json::Value, error: &str) -> bool {
    (error.starts_with(REBALANCE_DEFERRED_ENTRY_ERROR_PREFIX) || error == "REBALANCE_ENTRY_DEFERRED")
        && pool
            .get("status")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|status| status.eq_ignore_ascii_case("started"))
}

fn validate_rebalance_status<'a>(status: &'a serde_json::Value, expected_id: &str) -> TestResult<&'a [serde_json::Value]> {
    let id = status
        .get("id")
        .and_then(serde_json::Value::as_str)
        .ok_or("rebalance status omitted id")?;
    if id != expected_id {
        return Err(format!("rebalance status id changed: expected {expected_id}, got {id}").into());
    }
    let pools = status
        .get("pools")
        .and_then(serde_json::Value::as_array)
        .filter(|pools| !pools.is_empty())
        .ok_or("rebalance status omitted non-empty pools")?;
    for pool in pools {
        if pool.get("status").and_then(serde_json::Value::as_str).is_some_and(|status| {
            ["failed", "stopped", "canceled", "cancelled"]
                .iter()
                .any(|terminal| status.eq_ignore_ascii_case(terminal))
        }) {
            return Err(format!("rebalance entered an unsuccessful terminal state: {status}").into());
        }
        if pool.get("stopping").and_then(serde_json::Value::as_bool) == Some(true) {
            return Err(format!("rebalance entered stopping state: {status}").into());
        }
        if pool
            .get("lastError")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|error| !error.is_empty() && !is_retrying_deferred_rebalance_error(pool, error))
        {
            return Err(format!("rebalance reported lastError: {status}").into());
        }
        if nonzero_u64(pool.get("cleanupWarnings").and_then(|warnings| warnings.get("count"))) {
            return Err(format!("rebalance reported cleanup warnings: {status}").into());
        }
    }
    let propagation_failed = status.get("stopPropagation").is_some_and(|propagation| {
        nonzero_u64(propagation.get("stopFailureCount"))
            || nonzero_u64(propagation.get("terminalReloadFailureCount"))
            || propagation
                .get("failedPeers")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|peers| !peers.is_empty())
            || propagation
                .get("terminalReloadFailedPeers")
                .and_then(serde_json::Value::as_array)
                .is_some_and(|peers| !peers.is_empty())
            || propagation.get("pendingTerminalReload").and_then(serde_json::Value::as_bool) == Some(true)
    });
    if propagation_failed {
        return Err(format!("rebalance stop propagation is incomplete: {status}").into());
    }
    Ok(pools)
}

pub(crate) fn rebalance_active(status: &serde_json::Value, expected_id: &str) -> TestResult<bool> {
    Ok(validate_rebalance_status(status, expected_id)?.iter().any(|pool| {
        pool.get("status")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|value| value.eq_ignore_ascii_case("started"))
    }))
}

pub(crate) fn rebalance_running_with_progress(status: &serde_json::Value, expected_id: &str) -> TestResult<bool> {
    Ok(validate_rebalance_status(status, expected_id)?.iter().any(|pool| {
        let started = pool
            .get("status")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|value| value.eq_ignore_ascii_case("started"));
        let progress = pool.get("progress");
        started
            && (nonzero_u64(progress.and_then(|value| value.get("objects")))
                || nonzero_u64(progress.and_then(|value| value.get("versions")))
                || nonzero_u64(progress.and_then(|value| value.get("bytes"))))
    }))
}

pub(crate) fn rebalance_complete(status: &serde_json::Value, expected_id: &str) -> TestResult<bool> {
    let pools = validate_rebalance_status(status, expected_id)?;
    let completed: Vec<&serde_json::Value> = pools
        .iter()
        .filter(|pool| {
            pool.get("status")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|value| value.eq_ignore_ascii_case("completed"))
        })
        .collect();
    let all_terminal = pools.iter().all(|pool| {
        pool.get("status")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|value| value.eq_ignore_ascii_case("completed") || value.eq_ignore_ascii_case("none"))
    });
    let any_progress = completed.iter().any(|pool| {
        let progress = pool.get("progress");
        nonzero_u64(progress.and_then(|value| value.get("objects")))
            || nonzero_u64(progress.and_then(|value| value.get("versions")))
            || nonzero_u64(progress.and_then(|value| value.get("bytes")))
    });
    Ok(all_terminal && !completed.is_empty() && any_progress)
}

pub(crate) async fn wait_for_rebalance_active(
    cluster: &RustFSTestClusterEnvironment,
    expected_id: &str,
    timeout: Duration,
) -> TestResult {
    let deadline = Instant::now() + timeout;
    loop {
        let status = rebalance_snapshot(cluster, deadline).await?;
        if rebalance_active(&status, expected_id)? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("rebalance did not become active within {timeout:?}; last status: {status}").into());
        }
        sleep(Duration::from_secs(1)).await;
    }
}

pub(crate) async fn wait_for_rebalance_complete(
    cluster: &RustFSTestClusterEnvironment,
    expected_id: &str,
    timeout: Duration,
) -> TestResult {
    let deadline = Instant::now() + timeout;
    loop {
        let status = rebalance_snapshot(cluster, deadline).await?;
        if rebalance_complete(&status, expected_id)? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(
                format!("rebalance did not complete with non-zero progress within {timeout:?}; last status: {status}").into(),
            );
        }
        sleep(Duration::from_secs(1)).await;
    }
}

pub(crate) async fn list_pools_json(cluster: &RustFSTestClusterEnvironment) -> TestResult<serde_json::Value> {
    let body = cluster_admin_ok(cluster, Method::GET, "/rustfs/admin/v5/pools?view=OPERATIONS", None).await?;
    let inventory: serde_json::Value = serde_json::from_str(&body)?;
    // These test topologies have at most four pools. Never resolve an ordinal from a partial snapshot.
    if inventory.get("nextPageToken").is_some() {
        return Err("incomplete pool inventory".into());
    }
    Ok(inventory)
}

pub(crate) async fn retrying_put(client: &Client, bucket: &str, key: &str, body: Vec<u8>, timeout: Duration) -> TestResult {
    let client = s3_probe_client(client);
    wait_until(
        timeout,
        || {
            let client = client.clone();
            let bucket = bucket.to_string();
            let key = key.to_string();
            let body = body.clone();
            async move {
                match put_object(&client, &bucket, &key, body).await {
                    Ok(()) => Ok(true),
                    Err(error) => {
                        if matches!(s3_probe_error_code(error.as_ref()), Some("SlowDown" | "ServiceUnavailable")) {
                            Ok(false)
                        } else {
                            Err(error)
                        }
                    }
                }
            }
        },
        &format!("put {bucket}/{key} during data movement"),
    )
    .await
}

pub(crate) async fn retrying_get_equals(
    client: &Client,
    bucket: &str,
    key: &str,
    expected: &[u8],
    timeout: Duration,
) -> TestResult {
    let client = s3_probe_client(client);
    wait_until(
        timeout,
        || async {
            match get_object_bytes(&client, bucket, key).await {
                Ok(got) if got.as_slice() == expected => Ok(true),
                Ok(got) => Err(format!(
                    "object {bucket}/{key} bytes mismatch: expected sha256={} got sha256={}",
                    sha256_hex(expected),
                    sha256_hex(&got)
                )
                .into()),
                Err(error) => {
                    let retryable = match s3_probe_error_code(error.as_ref()) {
                        Some("SlowDown" | "ServiceUnavailable") => true,
                        // GET preserves this compatibility code for a lost data quorum.
                        Some("SlowDownRead") => error
                            .downcast_ref::<SdkError<GetObjectError>>()
                            .and_then(SdkError::raw_response)
                            .is_some_and(|response| response.status().as_u16() == 503),
                        _ => false,
                    };
                    if retryable { Ok(false) } else { Err(error) }
                }
            }
        },
        &format!("get {bucket}/{key} during data movement"),
    )
    .await
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use crate::fake_s3_target::{FAKE_ACCESS_KEY, FAKE_SECRET_KEY, FakeS3Target, FaultAction, Operation, SeedMetadata};
    use std::cell::Cell;

    fn client(target: &FakeS3Target) -> Client {
        Client::from_conf(build_test_s3_config(
            target.endpoint(),
            FAKE_ACCESS_KEY,
            FAKE_SECRET_KEY,
            None,
            "distributed-retry-test",
        ))
    }

    #[test]
    fn rebalance_snapshot_only_retries_a_v5_unavailable_response() {
        let unavailable = serde_json::json!({"error":{"code":503,"status":"UNAVAILABLE","details":[
            {"domain":"admin.rustfs.com","reason":"SERVICE_UNAVAILABLE"}
        ]}});
        let body = unavailable.to_string();
        assert!(rebalance_snapshot_busy(StatusCode::SERVICE_UNAVAILABLE, &body));
        assert!(!rebalance_snapshot_busy(StatusCode::FORBIDDEN, &body));
        assert!(!rebalance_snapshot_busy(StatusCode::SERVICE_UNAVAILABLE, "not a snapshot"));
        let mut other = unavailable;
        other["error"]["details"][0]["reason"] = serde_json::json!("UNSUPPORTED");
        assert!(!rebalance_snapshot_busy(StatusCode::SERVICE_UNAVAILABLE, &other.to_string()));
    }

    #[tokio::test]
    async fn wait_until_preserves_first_error() {
        let attempts = Cell::new(0);
        let error = wait_until(
            Duration::from_secs(5),
            || {
                attempts.set(attempts.get() + 1);
                std::future::ready(if attempts.get() == 1 {
                    Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "permanent probe failure").into())
                } else {
                    Ok(true)
                })
            },
            "permanent failure",
        )
        .await
        .expect_err("a later success must not hide a permanent failure");
        assert_eq!(attempts.get(), 1);
        assert_eq!(
            error
                .downcast_ref::<std::io::Error>()
                .expect("preserve the original error")
                .kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[tokio::test]
    async fn wait_until_retries_explicit_pending_state() -> TestResult {
        let attempts = Cell::new(0);
        wait_until(
            Duration::from_secs(5),
            || {
                attempts.set(attempts.get() + 1);
                std::future::ready(Ok(attempts.get() == 2))
            },
            "eventual readiness",
        )
        .await?;
        assert_eq!(attempts.get(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn wait_until_bounds_a_pending_probe() {
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            wait_until(Duration::from_millis(10), std::future::pending, "hung probe"),
        )
        .await
        .expect("the probe deadline must finish before the test watchdog")
        .expect_err("a permanently pending probe must time out");
        assert!(error.to_string().contains("hung probe did not become true"));
    }

    #[tokio::test]
    async fn wait_until_does_not_start_a_probe_after_its_deadline() {
        let attempts = Cell::new(0);
        wait_until(
            Duration::ZERO,
            || {
                attempts.set(attempts.get() + 1);
                std::future::ready(Ok(true))
            },
            "expired budget",
        )
        .await
        .expect_err("an expired budget must not admit another probe");
        assert_eq!(attempts.get(), 0);
    }

    #[tokio::test]
    async fn retrying_put_does_not_hide_internal_error() -> TestResult {
        let target = FakeS3Target::start().await?;
        target.create_bucket("retry-probe");
        target.inject(Operation::PutObject, FaultAction::ResponseStatus(500), 1);
        let error = retrying_put(&client(&target), "retry-probe", "key", b"body".to_vec(), Duration::from_secs(5))
            .await
            .expect_err("InternalError must remain fatal even if the next PUT would succeed");
        assert_eq!(s3_probe_error_code(error.as_ref()), Some("InternalError"));
        assert_eq!(target.requests().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn retrying_put_allows_transient_availability_errors() -> TestResult {
        let target = FakeS3Target::start().await?;
        target.create_bucket("retry-probe");
        for status in [429, 503] {
            target.inject(Operation::PutObject, FaultAction::ResponseStatus(status), 1);
            retrying_put(&client(&target), "retry-probe", "key", b"body".to_vec(), Duration::from_secs(5)).await?;
            assert_eq!(target.take_requests().len(), 2);
        }
        Ok(())
    }

    #[tokio::test]
    async fn object_polls_reject_wrong_object_bytes() -> TestResult {
        let target = FakeS3Target::start().await?;
        target.create_bucket("retry-probe");
        target.put_seed_object("retry-probe", "key", "wrong bytes", &SeedMetadata::default());
        let error = retrying_get_equals(&client(&target), "retry-probe", "key", b"expected bytes", Duration::from_secs(5))
            .await
            .expect_err("a successful response with wrong bytes must fail immediately");
        assert!(error.to_string().contains("bytes mismatch"));
        assert_eq!(target.take_requests().len(), 1);
        let error = wait_for_replicated_bytes(&client(&target), "retry-probe", "key", b"expected bytes", Duration::from_secs(5))
            .await
            .expect_err("replication may lag, but it must not return corrupt bytes");
        assert!(error.to_string().contains("bytes mismatch"));
        assert_eq!(target.requests().len(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn retrying_get_allows_read_quorum_recovery() -> TestResult {
        use aws_sdk_s3::config::Region;
        use aws_smithy_http_client::test_util::{ReplayEvent, StaticReplayClient};
        use aws_smithy_types::body::SdkBody;

        let endpoint = "http://read-quorum.example.invalid";
        let event = |status: u16, body: &'static str| {
            ReplayEvent::new(
                http::Request::builder()
                    .method(Method::GET)
                    .uri(format!("{endpoint}/retry-probe/key?x-id=GetObject"))
                    .body(SdkBody::empty())
                    .expect("build replay request"),
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/xml")
                    .header("content-length", body.len())
                    .body(SdkBody::from(body))
                    .expect("build replay response"),
            )
        };
        for status in [503, 403, 500] {
            let transport = StaticReplayClient::new(vec![
                event(status, "<Error><Code>SlowDownRead</Code></Error>"),
                event(200, "expected bytes"),
            ]);
            let client = Client::from_conf(
                aws_sdk_s3::Config::builder()
                    .behavior_version_latest()
                    .credentials_provider(Credentials::new(FAKE_ACCESS_KEY, FAKE_SECRET_KEY, None, None, "read-quorum-test"))
                    .region(Region::new("us-east-1"))
                    .endpoint_url(endpoint)
                    .force_path_style(true)
                    .retry_config(RetryConfig::disabled())
                    .http_client(transport.clone())
                    .build(),
            );
            let result = retrying_get_equals(&client, "retry-probe", "key", b"expected bytes", Duration::from_secs(5)).await;
            if status == 503 {
                result?;
                assert_eq!(
                    transport.actual_requests().count(),
                    2,
                    "the probe must retry the read-quorum error exactly once"
                );
                transport.assert_requests_match(&[]);
            } else {
                let error = result.expect_err("the compatibility code must not hide a non-503 failure");
                assert_eq!(s3_probe_error_code(error.as_ref()), Some("SlowDownRead"));
                assert_eq!(transport.actual_requests().count(), 1, "non-availability errors must fail immediately");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn object_polls_distinguish_committed_and_replicated_keys() -> TestResult {
        let target = FakeS3Target::start().await?;
        target.create_bucket("retry-probe");
        target.put_seed_object("retry-probe", "key", "expected bytes", &SeedMetadata::default());
        let client = client(&target);
        for (status, expected_code) in [(404, "NoSuchKey"), (500, "InternalError"), (403, "AccessDenied")] {
            target.inject(Operation::GetObject, FaultAction::ResponseStatus(status), 1);
            let error = retrying_get_equals(&client, "retry-probe", "key", b"expected bytes", Duration::from_secs(5))
                .await
                .expect_err("an acknowledged object must not disappear or fail before a later successful read");
            assert_eq!(s3_probe_error_code(error.as_ref()), Some(expected_code));
            assert_eq!(target.take_requests().len(), 1);
        }
        for status in [429, 503] {
            target.inject(Operation::GetObject, FaultAction::ResponseStatus(status), 1);
            retrying_get_equals(&client, "retry-probe", "key", b"expected bytes", Duration::from_secs(5)).await?;
            assert_eq!(target.take_requests().len(), 2);
        }
        target.inject(Operation::GetObject, FaultAction::ResponseStatus(404), 1);
        wait_for_replicated_bytes(&client, "retry-probe", "key", b"expected bytes", Duration::from_secs(5)).await?;
        assert_eq!(target.requests().len(), 2);
        Ok(())
    }
}

#[tokio::test]
async fn append_single_node_pool_extends_ellipses_volumes() {
    let mut env = RustFSTestClusterEnvironment::with_topology(ClusterTopology::per_node_pools(2, vec![vec![0], vec![1]]))
        .await
        .expect("two-pool seed topology");
    assert_eq!(env.rustfs_volumes_arg().split(' ').count(), 2);

    env.enable_management_listeners().await.expect("enable separate listeners");
    let original = env.nodes.iter().map(|node| node.admin_url()).collect::<Vec<_>>();
    let added = env.append_single_node_pool().await.expect("append third pool");
    let management = env.nodes.iter().map(|node| node.admin_url()).collect::<Vec<_>>();
    assert_eq!(&management[..2], original);
    assert!(!original.contains(&management[added]));
    assert!(env.nodes.iter().all(|node| !management.contains(&node.url)));
    assert_eq!(added, 2);
    assert_eq!(env.nodes.len(), 3);
    assert_eq!(env.nodes[2].pool_idx, 2);
    assert_eq!(env.nodes[2].data_dirs.len(), 2);
    let volumes = env.rustfs_volumes_arg();
    assert_eq!(volumes.split(' ').count(), 3, "expected three pool arguments, got: {volumes}");
    assert!(volumes.contains("/drive{0...1}"), "expanded layout must keep drive ellipses: {volumes}");
}

#[tokio::test]
async fn remove_single_node_pools_drops_retired_pools_and_renumbers() {
    let mut env =
        RustFSTestClusterEnvironment::with_topology(ClusterTopology::per_node_pools(2, vec![vec![0], vec![1], vec![2], vec![3]]))
            .await
            .expect("four-pool topology");
    env.enable_management_listeners().await.expect("enable separate listeners");
    let kept: Vec<String> = env.nodes[2..].iter().map(|node| node.address.clone()).collect();
    let management = env.nodes[2..].iter().map(|node| node.admin_url()).collect::<Vec<_>>();

    env.remove_single_node_pools(&[0, 1]).expect("remove two retired pools");
    assert_eq!(env.nodes.len(), 2);
    assert_eq!(env.nodes.iter().map(|node| node.address.clone()).collect::<Vec<_>>(), kept);
    assert_eq!(env.nodes.iter().map(|node| node.admin_url()).collect::<Vec<_>>(), management);
    assert_eq!(env.nodes.iter().map(|node| node.pool_idx).collect::<Vec<_>>(), vec![0, 1]);
    let volumes = env.rustfs_volumes_arg();
    assert_eq!(volumes.split(' ').count(), 2, "expected two pool arguments, got: {volumes}");
    assert!(
        volumes.contains(&kept[0]) && volumes.contains(&kept[1]),
        "retired pools must leave the command line: {volumes}"
    );

    env.remove_single_node_pools(&[0, 1])
        .expect_err("the last remaining pool cannot be removed");
}

#[tokio::test]
async fn append_single_node_pool_rejects_striped_single_pool() {
    let mut env = RustFSTestClusterEnvironment::new(4).await.expect("four-node single pool");
    let err = env
        .append_single_node_pool()
        .await
        .expect_err("a striped single pool cannot gain a localhost pool");
    let message = err.to_string();
    assert!(
        message.contains("drives_per_node") || message.contains("one node per pool"),
        "unexpected error: {message}"
    );
}

#[test]
fn pool_storage_roots_require_exactly_four_unique_paths() {
    let temp_root = std::env::temp_dir();
    let too_few = std::env::join_paths([temp_root.as_path()]).expect("join one path");
    let error = validate_pool_storage_roots(&too_few).expect_err("one pool root must be rejected");
    assert!(error.to_string().contains("exactly 4 paths"));

    let duplicates = std::env::join_paths([
        temp_root.as_path(),
        temp_root.as_path(),
        temp_root.as_path(),
        temp_root.as_path(),
    ])
    .expect("join duplicate paths");
    let error = validate_pool_storage_roots(&duplicates).expect_err("duplicate pool roots must be rejected");
    assert!(error.to_string().contains("duplicate path"));
}

#[cfg(unix)]
#[tokio::test]
async fn pool_storage_roots_reject_distinct_paths_on_the_same_device() {
    let env = RustFSTestClusterEnvironment::new(NODE_COUNT)
        .await
        .expect("create same-device pool root fixture");
    let roots: Vec<PathBuf> = env.nodes.iter().map(|node| PathBuf::from(&node.data_dir)).collect();
    let joined = std::env::join_paths(&roots).expect("join same-device paths");
    let error = validate_pool_storage_roots(&joined).expect_err("same-device pool roots must be rejected");
    assert!(error.to_string().contains("distinct filesystems"), "unexpected error: {error}");
}

#[test]
fn v5_decommission_completion_requires_both_pool_and_progress_state() -> TestResult {
    let mut inventory = serde_json::json!({
        "decommissionStatus":{"state":"AVAILABLE"},
        "pools":[{"poolIndex":2,"state":"DECOMMISSIONED","decommission":{"progress":{
            "state":"COMPLETE","completed":"1024","objectsDecommissioned":"1",
            "objectsDecommissionedFailed":"0","bytesDecommissionedFailed":"0","unresolvedEntryCount":"0"
        }}}]
    });
    assert!(decommission_complete(&decommission_status_from_inventory(&inventory)?, 2)?);
    inventory["pools"][0]["state"] = serde_json::json!("DECOMMISSIONING");
    assert!(!decommission_complete(&decommission_status_from_inventory(&inventory)?, 2)?);
    inventory["pools"][0]["state"] = serde_json::Value::Null;
    assert!(decommission_status_from_inventory(&inventory).is_err());
    Ok(())
}

#[test]
fn decommission_complete_requires_terminal_status_and_clean_counters() {
    let status = serde_json::json!({
        "pools": [
            {
                "id": 0,
                "status": "complete",
                "poolStatus": "decommissioned",
                "decommissionInfo": {
                    "complete": true,
                    "failed": false,
                    "canceled": false,
                    "objectsDecommissioned": 1,
                    "bytesDecommissioned": 1024
                }
            },
            { "id": 1, "status": "none", "poolStatus": "active" }
        ]
    });
    assert!(decommission_complete(&status, 0).expect("complete fixture should be accepted"));
    assert!(decommission_complete(&status, 1).is_err());

    for missing_counter in ["objectsDecommissioned", "bytesDecommissioned"] {
        let mut one_sided = status.clone();
        one_sided["pools"][0]["decommissionInfo"][missing_counter] = serde_json::json!(0);
        assert!(
            !decommission_complete(&one_sided, 0).expect("one-sided progress fixture should be readable"),
            "completion must require both movement counters; zeroed {missing_counter}"
        );
    }
}

#[test]
fn decommission_overlap_requires_running_state_and_progress() {
    let mut status = serde_json::json!({
        "pools": [{
            "id": 0,
            "status": "queued",
            "poolStatus": "active",
            "decommissionInfo": {
                "queued": true,
                "objectsDecommissioned": 1,
                "bytesDecommissioned": 1024
            }
        }]
    });
    assert!(
        !decommission_running_with_progress(&status, 0).expect("queued fixture should be readable"),
        "queued work is not temporal overlap"
    );
    status["pools"][0]["status"] = serde_json::json!("running");
    assert!(decommission_running_with_progress(&status, 0).expect("running fixture should be readable"));
    status["pools"][0]["decommissionInfo"]["objectsDecommissioned"] = serde_json::json!(0);
    status["pools"][0]["decommissionInfo"]["bytesDecommissioned"] = serde_json::json!(0);
    assert!(
        !decommission_running_with_progress(&status, 0).expect("zero-progress fixture should be readable"),
        "running state alone does not prove movement started"
    );
}

#[test]
fn rebalance_active_treats_started_as_in_progress() {
    let started = serde_json::json!({ "id": "run-1", "pools": [{ "id": 0, "status": "Started", "stopping": false }] });
    let done = serde_json::json!({ "id": "run-1", "pools": [{ "id": 0, "status": "Completed", "stopping": false }] });
    assert!(rebalance_active(&started, "run-1").unwrap());
    assert!(!rebalance_active(&done, "run-1").unwrap());
}

#[test]
fn rebalance_overlap_requires_started_state_and_progress() {
    let mut status = serde_json::json!({
        "id": "run-1",
        "pools": [{ "id": 0, "status": "Started", "stopping": false, "progress": { "objects": 0, "bytes": 0 } }]
    });
    assert!(
        !rebalance_running_with_progress(&status, "run-1").expect("zero-progress fixture should be readable"),
        "started state alone does not prove movement"
    );
    status["pools"][0]["progress"]["objects"] = serde_json::json!(1);
    assert!(rebalance_running_with_progress(&status, "run-1").expect("progress fixture should be readable"));
    status["pools"][0]["status"] = serde_json::json!("Completed");
    assert!(
        !rebalance_running_with_progress(&status, "run-1").expect("completed fixture should be readable"),
        "completed movement is not temporal overlap"
    );
}

#[test]
fn rebalance_complete_accepts_non_participating_pools_but_requires_progress() {
    let completed = serde_json::json!({
        "id": "run-1",
        "pools": [
            { "id": 0, "status": "Completed", "stopping": false, "progress": { "objects": 2, "bytes": 1024 } },
            { "id": 1, "status": "None", "stopping": false, "progress": null },
            { "id": 2, "status": "None", "stopping": false, "progress": null },
            { "id": 3, "status": "None", "stopping": false, "progress": null }
        ]
    });
    assert!(rebalance_complete(&completed, "run-1").unwrap());

    let no_movement = serde_json::json!({
        "id": "run-1",
        "pools": [
            { "id": 0, "status": "None", "stopping": false, "progress": null },
            { "id": 1, "status": "None", "stopping": false, "progress": null }
        ]
    });
    assert!(!rebalance_complete(&no_movement, "run-1").unwrap());
}

#[test]
fn rebalance_status_tolerates_deferred_entry_error_only_while_started() {
    let deferred = "deferred transient rebalance entry failure: Storage resources are insufficient for the write operation: b/k";
    let mut status = serde_json::json!({
        "id": "run-1",
        "pools": [{ "id": 0, "status": "Started", "stopping": false, "lastError": deferred, "progress": { "objects": 1, "bytes": 1 } }]
    });
    assert!(rebalance_active(&status, "run-1").expect("a retried deferral keeps the run active"));

    status["pools"][0]["status"] = serde_json::json!("Completed");
    assert!(
        rebalance_complete(&status, "run-1").is_err(),
        "a completed pool must have cleared its deferred entry error"
    );

    status["pools"][0]["status"] = serde_json::json!("Started");
    status["pools"][0]["lastError"] = serde_json::json!("rebalance entry failed: Storage resources are insufficient");
    assert!(rebalance_active(&status, "run-1").is_err(), "a non-deferred lastError stays fatal");
}
