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

//! End-to-end `SetDisks` tests for hot-key write contention, bounded cancellable
//! per-object commit wait queues, independent quorum authorization, conditional
//! writes (`If-None-Match` / `If-Match`), version / `mod_time` monotonicity,
//! preferred voter offline failover, and commit critical-section stage timing.

use super::*;
use crate::disk::new_disk;
use crate::layout::endpoints::SetupType;
use crate::object_api::WriteCompletion;
use crate::set_disk::ops::object::{PutObjectCommitBarrier, PutObjectCommitPause};
use crate::storage_api_contracts::object::ObjectOperations as _;
use crate::store::init_format::save_format_file;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use rustfs_filemeta::FileMeta;
use rustfs_lock::client::local::LocalClient;
use rustfs_lock::{GlobalLockManager, LockError, LockId, LockInfo, LockRequest, LockResponse, LockStats, LockType};
use serial_test::serial;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tempfile::TempDir;

#[derive(Debug, Default)]
struct VoterAuditState {
    acquire_rpcs: AtomicU64,
    exclusive_grants: AtomicU64,
    release_rpcs: AtomicU64,
    active_exclusive_locks: [parking_lot::Mutex<HashMap<ObjectKey, HashSet<LockId>>>; 4],
}

impl VoterAuditState {
    fn total_active_exclusive_locks(&self) -> usize {
        self.active_exclusive_locks
            .iter()
            .map(|map| map.lock().values().map(HashSet::len).sum::<usize>())
            .sum()
    }

    async fn wait_for_zero_active_locks(&self) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while self.total_active_exclusive_locks() > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("all distributed voter grants must be released cleanly");
    }
}

#[derive(Debug)]
struct InstrumentedVoterClient {
    voter_idx: usize,
    inner: LocalClient,
    is_local_voter: bool,
    one_way_delay: Duration,
    extra_acquire_delay_us: Arc<AtomicU64>,
    offline: Arc<AtomicBool>,
    audit: Arc<VoterAuditState>,
}

impl InstrumentedVoterClient {
    fn offline_err() -> LockError {
        LockError::network(
            "simulated offline preferred voter",
            std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "offline"),
        )
    }
}

#[async_trait::async_trait]
impl LockClient for InstrumentedVoterClient {
    async fn acquire_lock(&self, request: &LockRequest) -> rustfs_lock::Result<LockResponse> {
        self.audit.acquire_rpcs.fetch_add(1, Ordering::Relaxed);
        if !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        if self.offline.load(Ordering::Acquire) {
            return Err(Self::offline_err());
        }
        let extra_us = self.extra_acquire_delay_us.load(Ordering::Acquire);
        if extra_us > 0 {
            tokio::time::sleep(Duration::from_micros(extra_us)).await;
        }
        if self.offline.load(Ordering::Acquire) {
            return Err(Self::offline_err());
        }
        let resp = self.inner.acquire_lock(request).await;
        if let Ok(ref ok_resp) = resp
            && ok_resp.success
            && request.lock_type == LockType::Exclusive
        {
            self.audit.exclusive_grants.fetch_add(1, Ordering::Relaxed);
            let mut active_by_key = self.audit.active_exclusive_locks[self.voter_idx].lock();
            let active = active_by_key.entry(request.resource.clone()).or_default();
            active.insert(request.lock_id.clone());
            assert!(
                active.len() <= 1,
                "voter {} granted overlapping exclusive locks on {}: {:?}",
                self.voter_idx,
                request.resource,
                *active
            );
        }
        if !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        resp
    }

    async fn release(&self, lock_id: &LockId) -> rustfs_lock::Result<bool> {
        self.audit.release_rpcs.fetch_add(1, Ordering::Relaxed);
        if !self.one_way_delay.is_zero() {
            tokio::time::sleep(self.one_way_delay).await;
        }
        if self.offline.load(Ordering::Acquire) {
            return Err(Self::offline_err());
        }
        let res = self.inner.release(lock_id).await;
        let mut active_by_key = self.audit.active_exclusive_locks[self.voter_idx].lock();
        if let Some(set) = active_by_key.get_mut(&lock_id.resource) {
            set.remove(lock_id);
            if set.is_empty() {
                active_by_key.remove(&lock_id.resource);
            }
        }
        res
    }

    async fn refresh(&self, lock_id: &LockId) -> rustfs_lock::Result<bool> {
        if self.offline.load(Ordering::Acquire) {
            return Err(Self::offline_err());
        }
        self.inner.refresh(lock_id).await
    }

    async fn force_release(&self, lock_id: &LockId) -> rustfs_lock::Result<bool> {
        let res = self.inner.force_release(lock_id).await;
        let mut active_by_key = self.audit.active_exclusive_locks[self.voter_idx].lock();
        if let Some(set) = active_by_key.get_mut(&lock_id.resource) {
            set.remove(lock_id);
            if set.is_empty() {
                active_by_key.remove(&lock_id.resource);
            }
        }
        res
    }

    async fn check_status(&self, lock_id: &LockId) -> rustfs_lock::Result<Option<LockInfo>> {
        self.inner.check_status(lock_id).await
    }

    async fn get_stats(&self) -> rustfs_lock::Result<LockStats> {
        self.inner.get_stats().await
    }

    async fn close(&self) -> rustfs_lock::Result<()> {
        self.inner.close().await
    }

    async fn is_online(&self) -> bool {
        !self.offline.load(Ordering::Acquire)
    }

    async fn is_local(&self) -> bool {
        self.is_local_voter
    }
}

struct MultiVoterSetDisksCluster {
    _dirs: Vec<TempDir>,
    disks: Vec<DiskStore>,
    nodes: Vec<Arc<SetDisks>>,
    _voter_managers: [Arc<GlobalLockManager>; 4],
    voter_offline: [Arc<AtomicBool>; 4],
    voter_extra_delay_us: [Arc<AtomicU64>; 4],
    audit: Arc<VoterAuditState>,
}

impl MultiVoterSetDisksCluster {
    async fn new(node_count: usize, remote_rtt: Duration) -> Self {
        let drive_count = 4;
        let parity_count = 2;
        let format = FormatV3::new(1, drive_count);
        let mut dirs = Vec::with_capacity(drive_count);
        let mut endpoints = Vec::with_capacity(drive_count);
        let mut disk_stores = Vec::with_capacity(drive_count);
        let mut disk_opts = Vec::with_capacity(drive_count);

        for disk_idx in 0..drive_count {
            let dir = tempfile::tempdir().expect("tempdir should be created");
            let mut endpoint = Endpoint::try_from(dir.path().to_str().expect("utf8 path")).expect("endpoint should parse");
            endpoint.set_pool_index(0);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(disk_idx);

            let disk = new_disk(
                &endpoint,
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("formatted local disk should be created");

            let mut disk_format = format.clone();
            disk_format.erasure.this = format.erasure.sets[0][disk_idx];
            save_format_file(&Some(disk.clone()), &Some(disk_format))
                .await
                .expect("format file should be saved");

            dirs.push(dir);
            endpoints.push(endpoint);
            disk_stores.push(disk.clone());
            disk_opts.push(Some(disk));
        }

        let topology = crate::layout::endpoints::EndpointServerPools(vec![crate::layout::endpoints::PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: drive_count,
            endpoints: endpoints.clone().into(),
            cmd_line: String::new(),
            platform: "test".into(),
        }]);
        let (_, multipart_authority) = crate::disk::multipart_source::ProofVerificationContext::for_topology(&topology)
            .expect("complete local topology should construct proof authority");
        crate::disk::multipart_source::bind_multipart_proof_snapshot(&disk_opts, &multipart_authority)
            .expect("disks should bind to multipart proof authority");

        let shared_disks = Arc::new(RwLock::new(disk_opts));
        let voter_managers: [Arc<GlobalLockManager>; 4] = std::array::from_fn(|_| Arc::new(GlobalLockManager::new()));
        let voter_offline: [Arc<AtomicBool>; 4] = std::array::from_fn(|_| Arc::new(AtomicBool::new(false)));
        let voter_extra_delay_us: [Arc<AtomicU64>; 4] = std::array::from_fn(|_| Arc::new(AtomicU64::new(0)));
        let audit = Arc::new(VoterAuditState::default());

        let mut nodes = Vec::with_capacity(node_count);
        for node_idx in 0..node_count {
            let ctx = Arc::new(InstanceContext::new());
            ctx.update_erasure_type(SetupType::DistErasure).await;

            let lockers: Vec<Arc<dyn LockClient>> = (0..4)
                .map(|voter_idx| {
                    let is_local = voter_idx == (node_idx % 4);
                    let one_way_delay = if is_local { Duration::ZERO } else { remote_rtt / 2 };
                    Arc::new(InstrumentedVoterClient {
                        voter_idx,
                        inner: LocalClient::with_manager(Arc::clone(&voter_managers[voter_idx])),
                        is_local_voter: is_local,
                        one_way_delay,
                        extra_acquire_delay_us: Arc::clone(&voter_extra_delay_us[voter_idx]),
                        offline: Arc::clone(&voter_offline[voter_idx]),
                        audit: Arc::clone(&audit),
                    }) as Arc<dyn LockClient>
                })
                .collect();

            let set = SetDisks::new_with_instance_ctx(
                format!("node-{node_idx}"),
                Arc::clone(&shared_disks),
                drive_count,
                parity_count,
                0,
                0,
                endpoints.clone(),
                format.clone(),
                lockers,
                ctx,
            )
            .await;
            set.set_multipart_proof_authority_for_test(multipart_authority.clone());
            nodes.push(set);
        }

        Self {
            _dirs: dirs,
            disks: disk_stores,
            nodes,
            _voter_managers: voter_managers,
            voter_offline,
            voter_extra_delay_us,
            audit,
        }
    }

    async fn create_bucket(&self, bucket: &str) {
        self.nodes[0]
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created on formatted set");
    }
}

type SnapshotRow = (
    metrics_util::CompositeKey,
    Option<metrics::Unit>,
    Option<metrics::SharedString>,
    DebugValue,
);

fn counter_value(rows: &[SnapshotRow], metric_name: &str, required_labels: &[(&str, &str)]) -> u64 {
    rows.iter()
        .filter(|(composite, _, _, _)| {
            composite.key().name() == metric_name
                && required_labels
                    .iter()
                    .all(|(k, v)| composite.key().labels().any(|label| label.key() == *k && label.value() == *v))
        })
        .map(|(_, _, _, val)| match val {
            DebugValue::Counter(v) => *v,
            _ => 0,
        })
        .sum()
}

fn histogram_samples(rows: &[SnapshotRow], metric_name: &str, required_labels: &[(&str, &str)]) -> Vec<f64> {
    let mut out = Vec::new();
    for (composite, _, _, val) in rows {
        if composite.key().name() == metric_name
            && required_labels
                .iter()
                .all(|(k, v)| composite.key().labels().any(|label| label.key() == *k && label.value() == *v))
            && let DebugValue::Histogram(samples) = val
        {
            out.extend(samples.iter().map(|v| v.into_inner()));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn queued_hot_key_puts_preserve_version_ordering_mod_time_monotonicity_and_independent_quorum_auth() {
    let cluster = MultiVoterSetDisksCluster::new(2, Duration::from_millis(1)).await;
    let bucket = "hotkey-version-order";
    let object = "shared/hot-versioned.bin";
    cluster.create_bucket(bucket).await;

    let writer_count = 12usize;
    let barrier = Arc::new(tokio::sync::Barrier::new(writer_count));
    let mut handles = Vec::with_capacity(writer_count);

    for idx in 0..writer_count {
        // Put 9 writers on node-0 (exercising local CommitLockWaitQueue) and 3 on node-1
        // (exercising cross-node quorum serialization simultaneously).
        let set = if idx < 9 {
            Arc::clone(&cluster.nodes[0])
        } else {
            Arc::clone(&cluster.nodes[1])
        };
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let payload = format!("version-payload-{idx:02}-{}", "x".repeat(512)).into_bytes();
            let opts = ObjectOptions {
                versioned: true,
                write_completion: WriteCompletion::TailDrained,
                ..Default::default()
            };
            barrier.wait().await;
            let mut reader = PutObjReader::from_vec(payload.clone());
            let info = set
                .put_object(bucket, object, &mut reader, &opts)
                .await
                .expect("concurrent versioned hot-key PUT should succeed");
            (idx, info, payload)
        }));
    }

    let mut committed = HashMap::new();
    for handle in handles {
        let (idx, info, payload) = handle.await.expect("writer task should join");
        let vid = info.version_id.expect("versioned PUT must return a non-nil version_id");
        assert!(!vid.is_nil());
        committed.insert(vid, (idx, info, payload));
    }
    assert_eq!(
        committed.len(),
        writer_count,
        "every concurrent writer must produce a distinct durable version"
    );

    // Every write must independently acquire a >=3/4 distributed quorum grant.
    let exclusive_grants = cluster.audit.exclusive_grants.load(Ordering::Acquire);
    assert!(
        exclusive_grants >= (writer_count as u64) * 3,
        "each of {writer_count} writes must independently obtain >=3 voter grants, got {exclusive_grants}"
    );
    cluster.audit.wait_for_zero_active_locks().await;
    for node in &cluster.nodes {
        assert_eq!(
            node.commit_lock_wait_queue.active_key_count(),
            0,
            "local commit wait queue must prune idle keys"
        );
    }

    // Verify durable xl.meta version stack order & monotonic mod_time across all disks.
    let mut reference_order: Option<Vec<Uuid>> = None;
    for (disk_idx, disk) in cluster.disks.iter().enumerate() {
        let raw = disk
            .read_xl(bucket, object, false)
            .await
            .unwrap_or_else(|e| panic!("disk {disk_idx} xl.meta should be readable: {e}"));
        let meta = FileMeta::load(&raw.buf).expect("xl.meta should parse");
        assert_eq!(
            meta.versions.len(),
            writer_count,
            "disk {disk_idx} must retain all {writer_count} committed versions"
        );

        // `meta.versions` is ordered newest-first (index 0 = latest, last = oldest).
        let oldest_to_newest: Vec<_> = meta.versions.iter().rev().collect();
        for pair in oldest_to_newest.windows(2) {
            let older_fi = pair[0].into_fileinfo(bucket, object, true).expect("older version fileinfo");
            let newer_fi = pair[1].into_fileinfo(bucket, object, true).expect("newer version fileinfo");
            let older_ts = older_fi.mod_time.expect("older mod_time");
            let newer_ts = newer_fi.mod_time.expect("newer mod_time");
            assert!(
                newer_ts >= older_ts,
                "durable version commit order must have monotonic mod_time: older={older_ts:?} newer={newer_ts:?}"
            );
        }

        let ids: Vec<Uuid> = meta
            .versions
            .iter()
            .map(|v| v.header.version_id.expect("header version_id"))
            .collect();
        if let Some(ref expected) = reference_order {
            assert_eq!(&ids, expected, "all disks must agree on exact version stack ordering");
        } else {
            reference_order = Some(ids);
        }
    }

    // Also prove local queue admission NEVER bypasses independent quorum authorization:
    // if >=2 voters go offline (leaving only 2/4 < quorum=3), a write MUST fail closed.
    cluster.voter_offline[0].store(true, Ordering::Release);
    cluster.voter_offline[1].store(true, Ordering::Release);
    let mut reader = PutObjReader::from_vec(b"unauthorized-without-quorum".to_vec());
    let err = cluster.nodes[0]
        .put_object(
            bucket,
            object,
            &mut reader,
            &ObjectOptions {
                versioned: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("write without distributed majority quorum must fail closed");
    assert!(
        matches!(err, StorageError::NamespaceLockQuorumUnavailable { .. }),
        "expected NamespaceLockQuorumUnavailable when 2/4 voters are offline, got {err:?}"
    );
    assert_eq!(cluster.nodes[0].commit_lock_wait_queue.active_key_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn concurrent_queued_if_none_match_and_if_match_writes_enforce_exact_single_winner() {
    let cluster = MultiVoterSetDisksCluster::new(2, Duration::from_millis(1)).await;
    let bucket = "hotkey-preconditions";
    let object = "conditional/hot-cas.json";
    cluster.create_bucket(bucket).await;

    // Phase 1: 8 concurrent `If-None-Match: *` writes queued on the same key.
    let contenders = 8usize;
    let barrier = Arc::new(tokio::sync::Barrier::new(contenders));
    let mut handles = Vec::with_capacity(contenders);
    for idx in 0..contenders {
        let set = Arc::clone(&cluster.nodes[idx % 2]);
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let payload = format!("{{\"phase\":1,\"writer\":{idx}}}").into_bytes();
            let opts = ObjectOptions {
                write_completion: WriteCompletion::TailDrained,
                http_preconditions: Some(HTTPPreconditions {
                    if_none_match: Some("*".to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            barrier.wait().await;
            let mut reader = PutObjReader::from_vec(payload.clone());
            (idx, payload, set.put_object(bucket, object, &mut reader, &opts).await)
        }));
    }

    let mut winners_phase1 = Vec::new();
    let mut precondition_failures_phase1 = 0usize;
    for handle in handles {
        let (idx, payload, res) = handle.await.expect("contender should join");
        match res {
            Ok(info) => winners_phase1.push((idx, payload, info)),
            Err(StorageError::PreconditionFailed) => precondition_failures_phase1 += 1,
            Err(other) => panic!("unexpected error in If-None-Match race: {other:?}"),
        }
    }
    assert_eq!(winners_phase1.len(), 1, "If-None-Match: * must admit exactly 1 winner");
    assert_eq!(precondition_failures_phase1, contenders - 1);
    let (_winner1_idx, winner1_payload, winner1_info) = winners_phase1.pop().unwrap();
    let etag_0 = winner1_info.etag.clone().expect("winner1 etag should be populated");
    assert!(!etag_0.is_empty());

    let current = cluster.nodes[0]
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("committed If-None-Match object should be readable");
    assert_eq!(current.etag.as_deref(), Some(etag_0.as_str()));
    assert_eq!(current.size, winner1_payload.len() as i64);

    // Phase 2: 8 concurrent `If-Match: "<etag_0>"` CAS writes queued on the same key.
    let barrier2 = Arc::new(tokio::sync::Barrier::new(contenders));
    let mut handles2 = Vec::with_capacity(contenders);
    for idx in 0..contenders {
        let set = Arc::clone(&cluster.nodes[idx % 2]);
        let barrier = Arc::clone(&barrier2);
        let expected_etag = format!("\"{etag_0}\"");
        handles2.push(tokio::spawn(async move {
            let payload = format!("{{\"phase\":2,\"writer\":{idx},\"pad\":\"{}\"}}", "p".repeat(idx + 1)).into_bytes();
            let opts = ObjectOptions {
                write_completion: WriteCompletion::TailDrained,
                http_preconditions: Some(HTTPPreconditions {
                    if_match: Some(expected_etag),
                    ..Default::default()
                }),
                ..Default::default()
            };
            barrier.wait().await;
            let mut reader = PutObjReader::from_vec(payload.clone());
            (idx, payload, set.put_object(bucket, object, &mut reader, &opts).await)
        }));
    }

    let mut winners_phase2 = Vec::new();
    let mut precondition_failures_phase2 = 0usize;
    for handle in handles2 {
        let (idx, payload, res) = handle.await.expect("CAS contender should join");
        match res {
            Ok(info) => winners_phase2.push((idx, payload, info)),
            Err(StorageError::PreconditionFailed) => precondition_failures_phase2 += 1,
            Err(other) => panic!("unexpected error in If-Match CAS race: {other:?}"),
        }
    }
    assert_eq!(
        winners_phase2.len(),
        1,
        "If-Match: <etag_0> must admit exactly 1 winner and fail remaining queued writers with 412"
    );
    assert_eq!(precondition_failures_phase2, contenders - 1);
    let (_winner2_idx, winner2_payload, winner2_info) = winners_phase2.pop().unwrap();
    assert_ne!(winner2_info.etag.as_deref(), Some(etag_0.as_str()));

    let mut reader = cluster.nodes[0]
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("committed CAS winner should be readable");
    let mut actual_body = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut reader.stream, &mut actual_body)
        .await
        .expect("winner body should stream");
    assert_eq!(actual_body, winner2_payload);

    for node in &cluster.nodes {
        assert_eq!(node.commit_lock_wait_queue.active_key_count(), 0);
    }
    cluster.audit.wait_for_zero_active_locks().await;
}

#[test]
#[serial]
fn mid_wait_cancellation_wakes_next_writer_cleans_late_grants_and_leaks_zero_entries() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("current-thread test runtime should build");

    metrics::with_local_recorder(&recorder, || {
        runtime.block_on(async {
            let cluster = MultiVoterSetDisksCluster::new(1, Duration::from_millis(1)).await;
            let set = Arc::clone(&cluster.nodes[0]);
            let bucket = "hotkey-cancel-cleanup";
            let object = "cancel/hot-target.bin";
            cluster.create_bucket(bucket).await;

            // --- Part A: Cancel Writer 2 while queued in local CommitLockWaitQueue ---
            let after_ns_barrier = PutObjectCommitBarrier::install(bucket, object, PutObjectCommitPause::AfterNamespace);
            let set_w1 = Arc::clone(&set);
            let writer1 = tokio::spawn(async move {
                let mut reader = PutObjReader::from_vec(b"writer-1-payload".to_vec());
                set_w1
                    .put_object(
                        bucket,
                        object,
                        &mut reader,
                        &ObjectOptions {
                            write_completion: WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
            });
            after_ns_barrier.wait_until_paused().await;

            // Queue Writer 2 deterministically into CommitLockWaitQueue.
            let w2_before_ns = PutObjectCommitBarrier::install(bucket, object, PutObjectCommitPause::BeforeNamespace);
            let cancel_token_w2 = CancellationToken::new();
            let cancel_for_w2 = cancel_token_w2.clone();
            let set_w2 = Arc::clone(&set);
            let writer2 = tokio::spawn(async move {
                let mut reader = PutObjReader::from_vec(b"writer-2-canceled".to_vec());
                set_w2
                    .put_object(
                        bucket,
                        object,
                        &mut reader,
                        &ObjectOptions {
                            put_object_cancellation: Some(cancel_for_w2),
                            write_completion: WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
            });
            w2_before_ns.wait_until_paused().await;
            w2_before_ns.release_and_wait_until_namespace_pending().await;
            drop(w2_before_ns);

            // Queue Writer 3 deterministically behind Writer 2 in CommitLockWaitQueue.
            let w3_before_ns = PutObjectCommitBarrier::install(bucket, object, PutObjectCommitPause::BeforeNamespace);
            let set_w3 = Arc::clone(&set);
            let writer3 = tokio::spawn(async move {
                let mut reader = PutObjReader::from_vec(b"writer-3-survives".to_vec());
                set_w3
                    .put_object(
                        bucket,
                        object,
                        &mut reader,
                        &ObjectOptions {
                            write_completion: WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
            });
            w3_before_ns.wait_until_paused().await;
            w3_before_ns.release_and_wait_until_namespace_pending().await;
            drop(w3_before_ns);

            assert_eq!(set.commit_lock_wait_queue.active_key_count(), 1);

            // Cancel Writer 2 mid-wait while Writer 1 still holds the commit lock!
            cancel_token_w2.cancel();
            let w2_err = tokio::time::timeout(Duration::from_secs(2), writer2)
                .await
                .expect("canceled writer2 should exit promptly without waiting for writer1")
                .expect("writer2 task should join")
                .expect_err("canceled writer2 must fail");
            assert!(
                matches!(w2_err, StorageError::OperationCanceled),
                "expected OperationCanceled for writer2, got {w2_err:?}"
            );

            // Release Writer 1 -> both Writer 1 and queued Writer 3 must complete cleanly!
            after_ns_barrier.release();
            drop(after_ns_barrier);
            writer1.await.expect("writer1 join").expect("writer1 should commit");
            writer3
                .await
                .expect("writer3 join")
                .expect("writer3 should immediately take the slot and commit");

            let mut reader = set
                .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
                .await
                .expect("final committed object should be readable");
            let mut final_body = Vec::new();
            tokio::io::AsyncReadExt::read_to_end(&mut reader.stream, &mut final_body)
                .await
                .expect("final body should stream");
            assert_eq!(final_body, b"writer-3-survives");
            assert_eq!(
                set.commit_lock_wait_queue.active_key_count(),
                0,
                "zero map entries may remain after cancel + completion"
            );

            // --- Part B: Cancel during distributed quorum wait while slow voters grant late ---
            // V0 grants in 0ms; V1, V2, V3 grant after 120ms. Dropping the acquire at 35ms
            // strands V0's early grant + V1..V3's in-flight late grants, which MUST all be cleaned up!
            for delay in &cluster.voter_extra_delay_us[1..4] {
                delay.store(120_000, Ordering::Release);
            }
            let cancel_dist = CancellationToken::new();
            let cancel_dist_clone = cancel_dist.clone();
            let set_late = Arc::clone(&set);
            let late_put = tokio::spawn(async move {
                let mut reader = PutObjReader::from_vec(b"late-grant-canceled".to_vec());
                set_late
                    .put_object(
                        bucket,
                        object,
                        &mut reader,
                        &ObjectOptions {
                            put_object_cancellation: Some(cancel_dist_clone),
                            ..Default::default()
                        },
                    )
                    .await
            });
            tokio::time::sleep(Duration::from_millis(35)).await;
            cancel_dist.cancel();
            let late_err = tokio::time::timeout(Duration::from_secs(2), late_put)
                .await
                .expect("late-grant canceled PUT should return promptly")
                .expect("late-grant task should join")
                .expect_err("canceled PUT must fail");
            assert!(matches!(late_err, StorageError::OperationCanceled));

            // Allow the 120ms in-flight voter grants and background cleanup tasks to settle.
            for delay in &cluster.voter_extra_delay_us[1..4] {
                delay.store(0, Ordering::Release);
            }
            tokio::time::timeout(Duration::from_secs(3), async {
                while cluster.audit.total_active_exclusive_locks() > 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("all early and late-arriving voter grants must be cleaned up after cancellation");

            assert_eq!(set.commit_lock_wait_queue.active_key_count(), 0);

            // Subsequent write on the same object must succeed cleanly with original payload intact beforehand.
            let mut verify_reader = PutObjReader::from_vec(b"post-late-cancel-ok".to_vec());
            set.put_object(
                bucket,
                object,
                &mut verify_reader,
                &ObjectOptions {
                    write_completion: WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("fresh PUT after late-grant cleanup must succeed");
            assert_eq!(set.commit_lock_wait_queue.active_key_count(), 0);
            cluster.audit.wait_for_zero_active_locks().await;
        });
    });

    let rows = snapshotter.snapshot().into_vec();
    let canceled_count = counter_value(&rows, "rustfs_commit_lock_local_queue_canceled_total", &[("op", "put_object_commit")]);
    assert!(
        canceled_count >= 1,
        "local queue cancellation counter must record canceled waiter, got {canceled_count}"
    );
}

#[test]
#[serial]
fn bounded_local_commit_queue_enforces_original_deadline_and_max_waiters_cap() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("multi-thread test runtime should build");

    metrics::with_local_recorder(&recorder, || {
        // Part A: Original request deadline is preserved across local queue + distributed quorum wait.
        // Total budget = 180ms. Node-0 holder holds for 100ms (consuming 100ms in local queue),
        // while Node-1 holds the distributed lock on V0..V3 for 220ms total -> Node-0 waiter
        // enters distributed lock with only ~80ms remaining and MUST fail around ~180ms (not 100+180=280ms!).
        temp_env::with_vars(
            [
                (rustfs_config::ENV_PUT_COMMIT_NAMESPACE_LOCK_ACQUIRE_TIMEOUT_MS, Some("180")),
                (ENV_COMMIT_LOCK_LOCAL_QUEUE_MAX_WAITERS, Some("2")),
            ],
            || {
                runtime.block_on(async {
                    let cluster = MultiVoterSetDisksCluster::new(2, Duration::from_millis(1)).await;
                    let node0 = Arc::clone(&cluster.nodes[0]);
                    let node1 = Arc::clone(&cluster.nodes[1]);
                    let bucket = "hotkey-deadline-cap";
                    let object = "bounded/hot-object.bin";

                    // Node-1 acquires and holds the distributed lock across V0..V3.
                    let remote_holder = node1
                        .acquire_write_lock_diag("delete_object", bucket, object)
                        .await
                        .expect("node1 should acquire distributed lock");

                    // Waiter 1 on Node-0 acquires the local permit immediately and blocks in distributed lock;
                    // Waiter 2 on Node-0 blocks in local CommitLockWaitQueue behind Waiter 1!
                    let n0_w1 = Arc::clone(&node0);
                    let w1_started = Instant::now();
                    let w1 = tokio::spawn(async move {
                        let res = n0_w1
                            .acquire_write_lock_diag("put_object_commit", bucket, object)
                            .await;
                        (res, w1_started.elapsed())
                    });
                    tokio::time::sleep(Duration::from_millis(70)).await;

                    let n0_w2 = Arc::clone(&node0);
                    let w2_started = Instant::now();
                    let w2 = tokio::spawn(async move {
                        let res = n0_w2
                            .acquire_write_lock_diag("put_object_commit", bucket, object)
                            .await;
                        (res, w2_started.elapsed())
                    });

                    // Waiter 1 times out at ~180ms (after w2 already waited ~110ms in local queue),
                    // handing the local permit to Waiter 2 with only ~70ms remaining on Waiter 2's
                    // ORIGINAL 180ms deadline while remote_holder is still held!
                    let (w1_res, w1_elapsed) = w1.await.expect("w1 join");
                    assert!(matches!(w1_res, Err(StorageError::SlowDown)));
                    assert!(w1_elapsed < Duration::from_millis(320));

                    let (w2_res, w2_elapsed) = w2.await.expect("w2 join");
                    assert!(matches!(w2_res, Err(StorageError::SlowDown)));
                    assert!(
                        w2_elapsed < Duration::from_millis(260),
                        "Waiter 2 must honor its original 180ms deadline (elapsed={w2_elapsed:?}), not reset a fresh 180ms budget after leaving local queue"
                    );

                    drop(remote_holder);
                    assert_eq!(node0.commit_lock_wait_queue.active_key_count(), 0);
                    assert_eq!(node1.commit_lock_wait_queue.active_key_count(), 0);
                });
            },
        );

        // Part B: Max waiters cap (`MAX_WAITERS = 2` => 1 holder + 2 waiters admitted, 4th rejected fast).
        temp_env::with_vars(
            [
                (rustfs_config::ENV_PUT_COMMIT_NAMESPACE_LOCK_ACQUIRE_TIMEOUT_MS, Some("3000")),
                (ENV_COMMIT_LOCK_LOCAL_QUEUE_MAX_WAITERS, Some("2")),
            ],
            || {
                runtime.block_on(async {
                    let cluster = MultiVoterSetDisksCluster::new(1, Duration::from_millis(1)).await;
                    let set = Arc::clone(&cluster.nodes[0]);
                    let bucket = "hotkey-cap";
                    let object = "cap/hot-object.bin";

                    let holder = set
                        .acquire_write_lock_diag("put_object_commit", bucket, object)
                        .await
                        .expect("holder should acquire");

                    let (p1_tx, p1_rx) = tokio::sync::oneshot::channel();
                    let set1 = Arc::clone(&set);
                    let waiter1 = tokio::spawn(async move {
                        set1.acquire_write_lock_diag_with_pending_hook("put_object_commit", bucket, object, move || {
                            let _ = p1_tx.send(());
                        })
                        .await
                    });
                    p1_rx.await.expect("waiter1 pending");

                    let (p2_tx, p2_rx) = tokio::sync::oneshot::channel();
                    let set2 = Arc::clone(&set);
                    let waiter2 = tokio::spawn(async move {
                        set2.acquire_write_lock_diag_with_pending_hook("put_object_commit", bucket, object, move || {
                            let _ = p2_tx.send(());
                        })
                        .await
                    });
                    p2_rx.await.expect("waiter2 pending");

                    // 4th concurrent arrival exceeds MAX_WAITERS=2 -> must fail immediately with SlowDown!
                    let reject_start = Instant::now();
                    let overflow_err = match set.acquire_write_lock_diag("put_object_commit", bucket, object).await {
                        Ok(_) => panic!("4th arrival must be rejected when max_waiters=2"),
                        Err(err) => err,
                    };
                    assert!(
                        matches!(overflow_err, StorageError::SlowDown),
                        "expected SlowDown on queue overflow, got {overflow_err:?}"
                    );
                    assert!(
                        reject_start.elapsed() < Duration::from_millis(50),
                        "bounded queue overflow must fail immediately without waiting for 3s timeout"
                    );

                    drop(holder);
                    let g1 = waiter1.await.expect("waiter1 join").expect("waiter1 should acquire");
                    drop(g1);
                    let g2 = waiter2.await.expect("waiter2 join").expect("waiter2 should acquire");
                    drop(g2);

                    assert_eq!(set.commit_lock_wait_queue.active_key_count(), 0);
                    cluster.audit.wait_for_zero_active_locks().await;
                });
            },
        );
    });

    let rows = snapshotter.snapshot().into_vec();
    let rejected_count = counter_value(&rows, "rustfs_commit_lock_local_queue_rejected_total", &[("op", "put_object_commit")]);
    assert_eq!(rejected_count, 1, "queue overflow counter must increment once");
}

#[test]
#[serial]
fn preferred_voter_offline_set_disks_hot_and_cold_control_commits_and_stage_trace() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("current-thread test runtime should build");

    let prev_stage_gate = rustfs_io_metrics::put_stage_metrics_enabled();
    rustfs_io_metrics::set_put_stage_metrics_enabled(true);
    let prev_diag_env = std::env::var(rustfs_config::ENV_OBJECT_LOCK_DIAG_ENABLE).ok();

    temp_env::with_vars([(rustfs_config::ENV_OBJECT_LOCK_DIAG_ENABLE, Some("true"))], || {
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let cluster = MultiVoterSetDisksCluster::new(4, Duration::from_millis(1)).await;
                let bucket = "hotkey-offline-anchor-and-trace";
                cluster.create_bucket(bucket).await;

                // Mark preferred anchor voter `clients[0]` (`V0`) OFFLINE!
                // Remaining healthy majority (`V1..V3`, 3/4 >= quorum 3) must still form quorum cleanly.
                cluster.voter_offline[0].store(true, Ordering::Release);

                // Seed hot key before mixed hot PUT / DELETE / GET + cold non-hot PUT control.
                let hot_key = "hot/contended-object.bin";
                let mut seed_reader = PutObjReader::from_vec(vec![b's'; 4096]);
                cluster.nodes[0]
                    .put_object(
                        bucket,
                        hot_key,
                        &mut seed_reader,
                        &ObjectOptions {
                            versioned: true,
                            write_completion: WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("seed hot key with V0 offline");

                let hot_writers = 16usize;
                let hot_deletes = 4usize;
                let cold_writers = 12usize;
                let hot_readers = 8usize;
                let total_tasks = hot_writers + hot_deletes + cold_writers + hot_readers;
                let barrier = Arc::new(tokio::sync::Barrier::new(total_tasks));
                let mut handles = Vec::with_capacity(total_tasks);

                for i in 0..hot_writers {
                    let set = Arc::clone(&cluster.nodes[i % 4]);
                    let barrier = Arc::clone(&barrier);
                    handles.push(tokio::spawn(async move {
                        let payload = vec![b'h'; 8192];
                        barrier.wait().await;
                        let started = Instant::now();
                        let mut reader = PutObjReader::from_vec(payload);
                        set.put_object(
                            bucket,
                            hot_key,
                            &mut reader,
                            &ObjectOptions {
                                versioned: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("hot PUT with preferred voter offline must succeed");
                        ("hot_put", started.elapsed())
                    }));
                }

                for i in 0..hot_deletes {
                    let set = Arc::clone(&cluster.nodes[i % 4]);
                    let barrier = Arc::clone(&barrier);
                    handles.push(tokio::spawn(async move {
                        barrier.wait().await;
                        let started = Instant::now();
                        set.delete_object(
                            bucket,
                            hot_key,
                            ObjectOptions {
                                versioned: true,
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("hot DELETE with preferred voter offline must succeed");
                        ("hot_delete", started.elapsed())
                    }));
                }

                for i in 0..hot_readers {
                    let set = Arc::clone(&cluster.nodes[i % 4]);
                    let barrier = Arc::clone(&barrier);
                    handles.push(tokio::spawn(async move {
                        barrier.wait().await;
                        let started = Instant::now();
                        let res = set
                            .get_object_info(
                                bucket,
                                hot_key,
                                &ObjectOptions {
                                    versioned: true,
                                    ..Default::default()
                                },
                            )
                            .await;
                        assert!(
                            res.is_ok() || is_err_object_not_found(res.as_ref().unwrap_err()),
                            "hot GET info must succeed or observe delete marker cleanly, got {res:?}"
                        );
                        ("hot_get", started.elapsed())
                    }));
                }

                for i in 0..cold_writers {
                    let set = Arc::clone(&cluster.nodes[i % 4]);
                    let barrier = Arc::clone(&barrier);
                    handles.push(tokio::spawn(async move {
                        let cold_key = format!("cold/control-object-{i:03}.bin");
                        let payload = vec![b'c'; 8192];
                        barrier.wait().await;
                        let started = Instant::now();
                        let mut reader = PutObjReader::from_vec(payload);
                        set.put_object(bucket, &cold_key, &mut reader, &ObjectOptions::default())
                            .await
                            .expect("cold control PUT must succeed");
                        ("cold_put", started.elapsed())
                    }));
                }

                let mut max_cold_elapsed = Duration::ZERO;
                let mut max_hot_elapsed = Duration::ZERO;
                for handle in handles {
                    let (kind, elapsed) = handle.await.expect("workload task join");
                    if kind == "cold_put" {
                        max_cold_elapsed = max_cold_elapsed.max(elapsed);
                    } else {
                        max_hot_elapsed = max_hot_elapsed.max(elapsed);
                    }
                }

                assert!(
                    max_cold_elapsed < Duration::from_secs(1),
                    "cold PUTs with V0 offline must complete sub-second, got {max_cold_elapsed:?}"
                );
                assert!(
                    max_hot_elapsed < Duration::from_secs(2),
                    "hot contended PUT/DELETE batch with V0 offline must complete rapidly, got {max_hot_elapsed:?}"
                );
                tokio::time::timeout(Duration::from_secs(2), async {
                    while cluster
                        .nodes
                        .iter()
                        .any(|node| node.commit_lock_wait_queue.active_key_count() > 0)
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("early-ACK rename tails must drain and prune all local commit queue entries");
                cluster.audit.wait_for_zero_active_locks().await;
            });
        });
    });

    rustfs_io_metrics::set_put_stage_metrics_enabled(prev_stage_gate);
    let _ = prev_diag_env;

    // Capture a single non-destructive snapshot (`Snapshotter::snapshot()` drains histograms!).
    let rows = snapshotter.snapshot().into_vec();

    // Verify both hot (`contended="true"`) and ordinary non-hot (`contended="false"`) metrics were emitted!
    let hot_wait = histogram_samples(
        &rows,
        "rustfs_commit_lock_wait_seconds",
        &[("op", "put_object_commit"), ("contended", "true")],
    );
    let cold_wait = histogram_samples(
        &rows,
        "rustfs_commit_lock_wait_seconds",
        &[("op", "put_object_commit"), ("contended", "false")],
    );
    let hot_hold = histogram_samples(
        &rows,
        "rustfs_commit_lock_hold_seconds",
        &[("op", "put_object_commit"), ("contended", "true")],
    );
    let cold_hold = histogram_samples(
        &rows,
        "rustfs_commit_lock_hold_seconds",
        &[("op", "put_object_commit"), ("contended", "false")],
    );
    let hot_rename = histogram_samples(&rows, "rustfs_commit_lock_held_rename_seconds", &[("contended", "true")]);
    let cold_rename = histogram_samples(&rows, "rustfs_commit_lock_held_rename_seconds", &[("contended", "false")]);
    let hot_rpcs = histogram_samples(
        &rows,
        "rustfs_commit_vote_rpcs_per_commit",
        &[("op", "put_object_commit"), ("contended", "true")],
    );
    let cold_rpcs = histogram_samples(
        &rows,
        "rustfs_commit_vote_rpcs_per_commit",
        &[("op", "put_object_commit"), ("contended", "false")],
    );

    // Print detailed critical-section stage breakdown for engineering trace evidence before asserting.
    let summarize_ms = |vals_sec: &[f64]| -> (usize, f64, f64, f64) {
        if vals_sec.is_empty() {
            return (0, 0.0, 0.0, 0.0);
        }
        let mut sorted = vals_sec.to_vec();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let n = sorted.len();
        let mean = (sorted.iter().sum::<f64>() / n as f64) * 1000.0;
        let p50 = sorted[n / 2] * 1000.0;
        let p99 = sorted[((n * 99) / 100).min(n - 1)] * 1000.0;
        (n, mean, p50, p99)
    };
    let summarize_raw = |vals: &[f64]| -> (usize, f64, f64, f64) {
        if vals.is_empty() {
            return (0, 0.0, 0.0, 0.0);
        }
        let mut sorted = vals.to_vec();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let n = sorted.len();
        let mean = sorted.iter().sum::<f64>() / n as f64;
        let p50 = sorted[n / 2];
        let p99 = sorted[((n * 99) / 100).min(n - 1)];
        (n, mean, p50, p99)
    };

    println!("=== ECSTORE SET_DISKS COMMIT CRITICAL-SECTION & METRIC TRACE ===");
    for (label, samples) in [
        ("commit_lock_wait_ms[hot]", summarize_ms(&hot_wait)),
        ("commit_lock_wait_ms[cold]", summarize_ms(&cold_wait)),
        ("commit_lock_hold_ms[hot]", summarize_ms(&hot_hold)),
        ("commit_lock_hold_ms[cold]", summarize_ms(&cold_hold)),
        ("commit_held_rename_ms[hot]", summarize_ms(&hot_rename)),
        ("commit_held_rename_ms[cold]", summarize_ms(&cold_rename)),
        ("vote_rpcs_per_commit[hot]", summarize_raw(&hot_rpcs)),
        ("vote_rpcs_per_commit[cold]", summarize_raw(&cold_rpcs)),
    ] {
        println!(
            "{label:<32} n={:<3} mean={:.3} p50={:.3} p99={:.3}",
            samples.0, samples.1, samples.2, samples.3
        );
    }

    for stage in [
        rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_WAIT,
        rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_READY_PRECONDITION_AND_TIMESTAMP,
        rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_ACQUIRED_TO_COMMIT_READY,
        rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_PRE_RENAME_PREPARE,
        rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_RENAME,
        rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_POST_RENAME,
        rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD,
        rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_AFTER_RENAME_TO_RETURN,
    ] {
        let stage_samples = histogram_samples(&rows, "rustfs_s3_put_object_stage_duration_ms", &[("stage", stage)]);
        let (n, mean, p50, p99) = summarize_raw(&stage_samples);
        println!("stage[{stage}] n={n} mean_ms={mean:.3} p50_ms={p50:.3} p99_ms={p99:.3}");
    }

    assert!(!hot_wait.is_empty(), "hot commit lock wait samples must be recorded");
    assert!(!cold_wait.is_empty(), "cold non-hot control wait samples must be recorded");
    assert!(!hot_hold.is_empty(), "hot commit lock hold samples must be recorded");
    assert!(!cold_hold.is_empty(), "cold non-hot control hold samples must be recorded");
    assert!(!hot_rename.is_empty(), "hot held-rename samples must be recorded");
    assert!(!cold_rename.is_empty(), "cold held-rename samples must be recorded");
    let rename_stage_ms = histogram_samples(
        &rows,
        "rustfs_s3_put_object_stage_duration_ms",
        &[("stage", rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_RENAME)],
    );
    for elapsed_seconds in hot_rename.iter().chain(&cold_rename) {
        assert!(
            rename_stage_ms.contains(&(elapsed_seconds * 1000.0)),
            "both rename histograms must use the same elapsed duration"
        );
    }
    assert!(!hot_rpcs.is_empty(), "hot vote RPCs per commit must be recorded");
    assert!(!cold_rpcs.is_empty(), "cold vote RPCs per commit must be recorded");

    let delete_succeeded = counter_value(&rows, "rustfs_commits_succeeded_total", &[("op", "delete_object")]);
    assert_eq!(delete_succeeded, 4, "all 4 hot delete commits must be counted");
}
