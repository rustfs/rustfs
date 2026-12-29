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

//! Shared test bootstrap helpers for RustFS integration tests
//! (backlog#1153 infra-1).
//!
//! This crate is a **dev-dependency only**: it must never appear in any
//! crate's `[dependencies]`. It owns the ~50-line "build a real temp-disk
//! `ECStore`" bootstrap that used to be copy-pasted (and drift) across the
//! heal/iam/scanner integration tests.
//!
//! Single-process integration scope only — multi-node / chaos harnesses are
//! out of scope (backlog#1100).

#[cfg(test)]
mod data_usage_snapshot_tests;
mod ecstore_test_compat;

use std::path::PathBuf;
use std::sync::{Arc, Once};

#[cfg(feature = "put-object-commit-barrier")]
use ecstore_test_compat::fixture::ecstore_set_disk;
use ecstore_test_compat::fixture::{
    BucketOperations as _, BucketOptions, ECStore, Endpoint, EndpointServerPools, Endpoints, InstanceContext, MakeBucketOptions,
    ObjectIO as _, PoolEndpoints, PutObjReader, SelectObjectSnapshot, SetupType, init_bucket_metadata_sys, init_local_disks,
    init_local_disks_with_instance_ctx, refresh_lock_clients,
};
use tokio_util::sync::CancellationToken;

static INIT_TRACING: Once = Once::new();

#[cfg(feature = "put-object-commit-barrier")]
pub struct PutObjectCommitBarrier(ecstore_set_disk::test_util::PutObjectCommitBarrier);

#[cfg(feature = "put-object-commit-barrier")]
impl PutObjectCommitBarrier {
    pub fn before_namespace(bucket: &str, object: &str) -> Self {
        Self(ecstore_set_disk::test_util::PutObjectCommitBarrier::install(
            bucket,
            object,
            ecstore_set_disk::test_util::PutObjectCommitPause::BeforeNamespace,
        ))
    }

    pub async fn wait_until_paused(&self) {
        self.0.wait_until_paused().await;
    }

    pub async fn release_and_wait_until_namespace_pending(&self) {
        self.0.release_and_wait_until_namespace_pending().await;
    }
}

/// Install the standard test tracing subscriber once per process
/// (`RUST_LOG`-driven). Safe to call from every test; later calls are no-ops.
pub fn init_tracing() {
    INIT_TRACING.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_timer(tracing_subscriber::fmt::time::UtcTime::rfc_3339())
            .with_thread_names(true)
            .try_init();
    });
}

/// Run an IAM deletion test on a two-worker runtime. The full ECStore purge
/// path can exceed libtest's default stack on both the test and worker threads.
///
/// # Panics
/// Panics if the thread or runtime cannot start, or if the test panics.
pub fn run_cascade_test(test: impl AsyncFnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()
                .expect("build IAM cascade test runtime");
            runtime.block_on(test());
        })
        .expect("spawn IAM cascade test thread")
        .join()
        .expect("IAM cascade test thread panicked");
}

/// A real single-pool, single-set `ECStore` built over per-test temp-dir
/// "disks". Build one with [`TestECStoreEnv::builder`].
///
/// The environment intentionally does **not** delete `temp_root` on drop:
/// the historical bootstraps leaked their uuid-suffixed temp dirs so a failed
/// test's on-disk state stays inspectable, and several heal tests keep
/// manipulating `disk_paths` after setup. Callers that own the directory
/// lifetime (e.g. via `tempfile::TempDir`) should pass it through
/// [`TestECStoreEnvBuilder::base_dir`].
pub struct TestECStoreEnv {
    /// Root directory holding the disk directories.
    pub temp_root: PathBuf,
    /// The per-disk directories (`disk1`..`diskN`) under `temp_root`.
    pub disk_paths: Vec<PathBuf>,
    /// The store, bootstrapped exactly like the historical test setups:
    /// `init_local_disks` + `ECStore::new` on `127.0.0.1:0` (random port keeps
    /// nextest's process-per-test parallelism safe).
    pub ecstore: Arc<ECStore>,
    /// The single-pool, single-set topology the store was built from.
    ///
    /// The bootstrap does **not** publish it on the instance context (server
    /// startup is what calls `set_endpoints`, and that write is once-only), so
    /// a test that needs `get_global_endpoints` to resolve — admin server-info
    /// and other topology readers — publishes this value itself.
    pub endpoint_pools: EndpointServerPools,
}

impl TestECStoreEnv {
    pub fn builder() -> TestECStoreEnvBuilder {
        TestECStoreEnvBuilder::default()
    }

    /// Create a bucket, optionally with S3 versioning enabled at creation
    /// time (without this a second PUT overwrites in place and DELETE removes
    /// the object outright — no old versions or delete-marker-latest exist).
    pub async fn make_bucket(&self, bucket: &str, versioned: bool) {
        self.ecstore
            .make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: versioned,
                    ..Default::default()
                },
            )
            .await
            .unwrap_or_else(|e| panic!("failed to create test bucket {bucket}: {e:?}"));
    }

    /// Write one complete object body through the real ECStore test backend.
    pub async fn put_object_bytes(&self, bucket: &str, object: &str, bytes: Vec<u8>) {
        let mut reader = PutObjReader::from_vec(bytes);
        self.ecstore
            .put_object(bucket, object, &mut reader, &Default::default())
            .await
            .unwrap_or_else(|e| panic!("failed to write test object {bucket}/{object}: {e:?}"));
    }

    /// Prepare the lock-backed object snapshot used by SelectObjectContent tests.
    ///
    /// The concrete ECStore snapshot type stays behind this crate's test
    /// compatibility boundary; consumers can pass the inferred value directly
    /// to the S3 Select API without importing ECStore facade paths.
    pub async fn prepare_select_object_snapshot(&self, bucket: &str, object: &str) -> Arc<SelectObjectSnapshot> {
        Arc::new(
            self.ecstore
                .prepare_select_object_snapshot(bucket, object, &Default::default(), &Default::default())
                .await
                .unwrap_or_else(|e| panic!("failed to prepare test object snapshot {bucket}/{object}: {e:?}")),
        )
    }
}

/// Builder for [`TestECStoreEnv`]. Defaults reproduce the historical heal
/// bootstrap: 4 disks, one pool, one set, bucket-metadata system initialized.
pub struct TestECStoreEnvBuilder {
    disk_count: usize,
    prefix: String,
    base_dir: Option<PathBuf>,
    use_volume_pool_identity: bool,
    distributed_locks: bool,
    init_bucket_metadata: bool,
    shutdown: CancellationToken,
}

impl Default for TestECStoreEnvBuilder {
    fn default() -> Self {
        Self {
            disk_count: 4,
            prefix: "rustfs_test_utils".to_string(),
            base_dir: None,
            use_volume_pool_identity: false,
            distributed_locks: false,
            init_bucket_metadata: true,
            shutdown: CancellationToken::new(),
        }
    }
}

impl TestECStoreEnvBuilder {
    /// Number of disk directories in the single erasure set (default 4).
    pub fn disk_count(mut self, n: usize) -> Self {
        self.disk_count = n;
        self
    }

    /// Temp-dir name prefix, e.g. `rustfs_heal_b5_test` (a uuid suffix is
    /// always appended). Ignored when [`base_dir`](Self::base_dir) is set.
    pub fn prefix(mut self, prefix: &str) -> Self {
        self.prefix = prefix.to_string();
        self
    }

    /// Use a caller-owned directory (e.g. a `tempfile::TempDir` path) instead
    /// of creating `/tmp/<prefix>_<uuid>`. The caller keeps cleanup ownership.
    pub fn base_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.base_dir = Some(dir.into());
        self
    }

    /// Use the local drive arguments as the persisted pool identity so this
    /// fixture can be reopened through the server's normal volume parser.
    pub fn use_volume_pool_identity(mut self) -> Self {
        self.use_volume_pool_identity = true;
        self
    }

    /// Build the store on an isolated `InstanceContext` configured for
    /// `SetupType::DistErasure` with a local distributed-lock client so
    /// namespace locks yield `NamespaceLockGuard::Standard` (with real lock
    /// fencing signals) without mutating the process bootstrap context.
    pub fn distributed_locks(mut self) -> Self {
        self.distributed_locks = true;
        self
    }

    /// Whether to run `init_bucket_metadata_sys` after the store comes up
    /// (default `true`, as the heal bootstraps did).
    pub fn init_bucket_metadata(mut self, yes: bool) -> Self {
        self.init_bucket_metadata = yes;
        self
    }

    /// Supply the shutdown token passed to the store's background workers.
    pub fn shutdown_token(mut self, token: CancellationToken) -> Self {
        self.shutdown = token;
        self
    }

    /// Build the environment. Panics on any bootstrap failure — this is test
    /// scaffolding, and a broken environment must fail the test loudly.
    pub async fn build(self) -> TestECStoreEnv {
        init_tracing();

        let temp_root = match &self.base_dir {
            Some(dir) => dir.clone(),
            None => {
                let root = PathBuf::from(format!("/tmp/{}_{}", self.prefix, uuid::Uuid::new_v4()));
                if root.exists() {
                    tokio::fs::remove_dir_all(&root).await.ok();
                }
                root
            }
        };
        tokio::fs::create_dir_all(&temp_root).await.expect("create test temp root");

        let disk_paths: Vec<PathBuf> = (1..=self.disk_count).map(|i| temp_root.join(format!("disk{i}"))).collect();
        for disk_path in &disk_paths {
            tokio::fs::create_dir_all(disk_path).await.expect("create test disk dir");
        }

        let mut endpoints = Vec::new();
        for (i, disk_path) in disk_paths.iter().enumerate() {
            let mut endpoint = if self.distributed_locks {
                let normalized = disk_path.to_str().expect("utf-8 disk path").replace('\\', "/");
                let url = if normalized.starts_with('/') {
                    format!("http://127.0.0.1:19000{normalized}")
                } else {
                    format!("http://127.0.0.1:19000/{normalized}")
                };
                let mut ep = Endpoint::try_from(url.as_str()).expect("parse dist-lock disk endpoint");
                ep.is_local = true;
                ep
            } else {
                Endpoint::try_from(disk_path.to_str().expect("utf-8 disk path")).expect("parse disk endpoint")
            };
            endpoint.set_pool_index(0);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(i);
            endpoints.push(endpoint);
        }

        let pool_endpoints = PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: self.disk_count,
            endpoints: Endpoints::from(endpoints),
            cmd_line: if self.use_volume_pool_identity {
                disk_paths
                    .iter()
                    .map(|path| path.to_str().expect("utf-8 disk path"))
                    .collect::<Vec<_>>()
                    .join(" ")
            } else {
                "test".to_string()
            },
            platform: format!("OS: {} | Arch: {}", std::env::consts::OS, std::env::consts::ARCH),
        };
        let endpoint_pools = EndpointServerPools::from(vec![pool_endpoints]);

        // Port 0 keeps ECStore-backed integration binaries parallel-safe under
        // nextest: no fixed peer port is ever shared between test processes.
        let server_addr: std::net::SocketAddr = "127.0.0.1:0".parse().expect("parse test addr");
        let ecstore = if self.distributed_locks {
            Box::pin(build_dist_lock_ecstore(server_addr, endpoint_pools.clone(), self.shutdown)).await
        } else {
            Box::pin(init_local_disks(endpoint_pools.clone()))
                .await
                .expect("init local disks");
            Box::pin(ECStore::new(server_addr, endpoint_pools.clone(), self.shutdown))
                .await
                .expect("build test ECStore")
        };

        // The production bootstrap only persists pool.bin from the elected
        // first cluster node.  Test stores intentionally have no cluster
        // election, but heal-format still requires that durable fence before
        // it can write any disk format.  Materialize the validated topology
        // here so the shared fixture models a ready single-node store.
        let mut pool_meta = ecstore.pool_meta.read().await.clone();
        pool_meta.dont_save = false;
        pool_meta
            .save(ecstore.pools.clone())
            .await
            .expect("persist test pool metadata");

        if self.init_bucket_metadata {
            let buckets_list = ecstore
                .list_bucket(&BucketOptions {
                    no_metadata: true,
                    ..Default::default()
                })
                .await
                .expect("list buckets for metadata init");
            let buckets = buckets_list.into_iter().map(|v| v.name).collect();
            init_bucket_metadata_sys(ecstore.clone(), buckets).await;
        }

        TestECStoreEnv {
            temp_root,
            disk_paths,
            ecstore,
            endpoint_pools,
        }
    }
}

async fn build_dist_lock_ecstore(
    server_addr: std::net::SocketAddr,
    endpoint_pools: EndpointServerPools,
    shutdown: CancellationToken,
) -> Arc<ECStore> {
    let instance_ctx = Arc::new(InstanceContext::new());
    instance_ctx.update_erasure_type(SetupType::DistErasure).await;
    Box::pin(init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools.clone()))
        .await
        .expect("init local disks for dist-lock fixture");
    refresh_lock_clients(endpoint_pools.clone());
    ECStore::new_with_instance_ctx(server_addr, endpoint_pools, shutdown, instance_ctx)
        .await
        .expect("build dist-lock test ECStore")
}
