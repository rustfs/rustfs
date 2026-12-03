// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Exercise remote completion through the real disk, decoder and collectors.

use super::*;
use crate::scanner_budget::ScannerCycleBudgetReason;
use crate::storage_api::remote_transport_fixture::{
    Error as TransportError, FileReader, FileWriter, InternodeDataTransport, InternodeDataTransportCapabilities,
    NS_SCANNER_PROTOCOL_VERSION, NsScannerCapabilityRequest, NsScannerCapabilityResponse, NsScannerStreamRequest,
    ReadStreamRequest, Result as TransportResult, WalkDirStreamRequest, WriteStreamRequest, remote_disk_with_transport,
};
use sha2::Digest;

const BUCKET: &str = "usage-native-remote-drain";
const SEED_CYCLE: u64 = 91;
const REMOTE_CYCLE: u64 = 92;
const REGISTRY_CHANGE_CYCLE: u64 = 93;
const REPLANNED_CYCLE: u64 = 94;
const EPOCH: u64 = 13;

struct WalkerProbe {
    set: Arc<SetDisks>,
    remote: crate::DiskStore,
}

static WALKER_PROBE: StdMutex<Option<WalkerProbe>> = StdMutex::new(None);

struct WalkerGuard;

impl Drop for WalkerGuard {
    fn drop(&mut self) {
        *WALKER_PROBE.lock().expect("remove controlled walker") = None;
        clear_dirty_usage_buckets_for_tests();
    }
}

pub(crate) fn walker_disks(set: &Arc<SetDisks>, buckets: &[BucketInfo], disks: Vec<crate::DiskStore>) -> Vec<crate::DiskStore> {
    let probe = WALKER_PROBE.lock().expect("controlled walker probe");
    match probe.as_ref() {
        Some(probe) if Arc::ptr_eq(&probe.set, set) && buckets.iter().any(|bucket| bucket.name == BUCKET) => {
            assert_eq!(buckets.len(), 1, "only the isolated fixture bucket uses this transport");
            vec![probe.remote.clone()]
        }
        _ => disks,
    }
}

struct DrainTransport {
    source_cache: DataUsageCache,
    source_store: Arc<SetDisks>,
    worker_disk: Option<crate::DiskStore>,
    coverage_requests: StdMutex<Vec<DataUsageScanPlanDigest>>,
    release_complete: CancellationToken,
    opened: AtomicUsize,
    writers: StdMutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl std::fmt::Debug for DrainTransport {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("DrainTransport").finish_non_exhaustive()
    }
}

impl Drop for DrainTransport {
    fn drop(&mut self) {
        self.release_complete.cancel();
        for writer in self.writers.lock().expect("fixture writers during cleanup").drain(..) {
            writer.abort();
        }
    }
}

#[async_trait::async_trait]
impl InternodeDataTransport for DrainTransport {
    async fn open_read(&self, _request: ReadStreamRequest) -> TransportResult<FileReader> {
        Err(TransportError::MethodNotAllowed)
    }

    async fn open_write(&self, _request: WriteStreamRequest) -> TransportResult<FileWriter> {
        Err(TransportError::MethodNotAllowed)
    }

    async fn open_walk_dir(&self, _request: WalkDirStreamRequest) -> TransportResult<FileReader> {
        Err(TransportError::MethodNotAllowed)
    }

    async fn open_ns_scanner(&self, request: NsScannerStreamRequest) -> TransportResult<FileReader> {
        assert!(matches!(request.next_cycle, REMOTE_CYCLE | REGISTRY_CHANGE_CYCLE | REPLANNED_CYCLE));
        assert_eq!(request.leader_epoch, EPOCH);
        self.opened.fetch_add(1, Ordering::AcqRel);
        let (reader, writer) = tokio::io::duplex(64 * 1024);
        if let Some(disk) = self.worker_disk.clone() {
            #[derive(serde::Deserialize)]
            struct RequestCapabilities {
                checkpoint_plan_digest: DataUsageScanPlanDigest,
                usage_watch: Option<serde::de::IgnoredAny>,
                supports_complete_observation: bool,
                supports_durable_progress: bool,
            }
            let wire: RequestCapabilities = rmp_serde::from_slice(&request.body).expect("coordinator request");
            assert!(wire.supports_complete_observation && wire.supports_durable_progress);
            assert!(
                wire.usage_watch.is_none(),
                "independent terminal and progress capabilities grant no watch"
            );
            self.coverage_requests.lock().unwrap().push(wire.checkpoint_plan_digest);
            let request = crate::decode_remote_scanner_request(&request.body).expect("decode production request");
            let task = tokio::spawn(async move {
                crate::serve_remote_scanner_request(disk, request, writer, CancellationToken::new())
                    .await
                    .expect("serve production worker stream");
            });
            self.writers.lock().unwrap().push(task);
            return Ok(Box::new(reader));
        }
        let mut cache = self.source_cache.clone();
        if request.next_cycle == REGISTRY_CHANGE_CYCLE {
            let identity = cache.info.scan_identity.as_mut().expect("fixture bucket identity");
            identity.tier_registry_generation = identity.tier_registry_generation.wrapping_add(1);
            cache.info.tier_registry_generation = Some(identity.tier_registry_generation);
        }
        let store = self.source_store.clone();
        let release = self.release_complete.clone();
        let writer = tokio::spawn(async move {
            crate::remote_scanner::write_budget_drain_fixture_frames(
                writer,
                &request.body,
                DataUsageCacheSource::new(0, 0),
                cache,
                store,
                release,
            )
            .await;
        });
        self.writers
            .lock()
            .expect("register controlled transport writer")
            .push(writer);
        Ok(Box::new(reader))
    }

    async fn probe_ns_scanner_capability(
        &self,
        request: NsScannerCapabilityRequest,
    ) -> TransportResult<NsScannerCapabilityResponse> {
        assert!(request.supports_checkpoint_coverage);
        assert!(request.supports_durable_progress);
        Ok(NsScannerCapabilityResponse {
            version: NS_SCANNER_PROTOCOL_VERSION,
            server_epoch: Uuid::from_u128(0x9292),
            proof: Vec::new(),
            supports_tier_registry_generation: Some(true),
            supports_checkpoint_coverage: Some(true),
            supports_durable_progress: Some(true),
            supports_complete_observation: Some(true),
            usage_watch_proof: None,
            tier_registry_preflight_proof: None,
        })
    }

    fn name(&self) -> &'static str {
        "tcp-http"
    }

    fn capabilities(&self) -> InternodeDataTransportCapabilities {
        InternodeDataTransportCapabilities::tcp_http()
    }
}

fn request(
    owner: &CancellationToken,
    budget: &Arc<ScannerCycleBudget>,
    updates: mpsc::Sender<DataUsageInfo>,
    cycle: u64,
) -> ScannerCycleRequest {
    ScannerCycleRequest {
        owner_ctx: owner.clone(),
        ctx: budget.token(),
        budget: budget.clone(),
        updates,
        want_cycle: cycle,
        leader_epoch: EPOCH,
        scan_mode: HealScanMode::Normal,
        scan_scope: ScannerBucketScanScope::default(),
        persisted_usage_baseline: None,
        completed_bucket_baseline: Ok(None),
        observed_usage_candidate: None,
        requires_full_scan: true,
        service_cohort: None,
        resolved_scope_observer: None,
        post_walk_hook: None,
        post_walk_gate: None,
        peer_observations: None,
    }
}

async fn setup_remote_drain_store(
    physical_worker: bool,
) -> (tempfile::TempDir, Arc<ECStore>, Arc<SetDisks>, Arc<DrainTransport>, WalkerGuard) {
    let _ = rustfs_credentials::set_global_rpc_secret("usage-native-controlled-transport-secret".to_string());
    let (directory, store) = setup_local_scanner_store(1, 4).await;
    clear_dirty_usage_buckets_for_tests();
    store
        .make_bucket(BUCKET, &MakeBucketOptions::default())
        .await
        .expect("create remote-drain physical bucket");
    store
        .put_object(
            BUCKET,
            "object",
            &mut ScannerPutObjReader::from_vec(b"remote-root".to_vec()),
            &ScannerObjectOptions::default(),
        )
        .await
        .expect("persist the source object");
    wait_for_namespace_commit_tails(store.as_ref()).await;
    let owner = CancellationToken::new();
    let seed_budget = ScannerCycleBudget::new(&owner, Default::default());
    let (updates, mut receiver) = mpsc::channel(1);
    let seed = tokio::time::timeout(
        Duration::from_secs(60),
        nsscanner_with_storage_status_scoped(store.as_ref(), request(&owner, &seed_budget, updates, SEED_CYCLE)),
    )
    .await
    .expect("bounded physical seed scan")
    .expect("physical seed scan");
    assert_eq!(seed.status, ScannerCycleStatus::Complete);
    let seed_usage = receiver.recv().await.expect("physical source usage");
    assert_eq!(seed_usage.buckets_usage[BUCKET].objects_count, 1);
    assert_eq!(seed_usage.buckets_usage[BUCKET].size, 11);
    assert!(receiver.recv().await.is_none());
    let set = store.pools[0].disk_set[0].clone();
    let mut durable = DataUsageCache::default();
    durable
        .load(set.clone(), &path_join_buf(&[BUCKET, DATA_USAGE_CACHE_NAME]))
        .await
        .expect("read the actual durable bucket root");
    assert!(durable.info.snapshot_complete);
    let usage = cache_root_entry_info(&durable).expect("flatten the actual durable root");
    assert_eq!(usage.entry.objects, 1);
    assert_eq!(usage.entry.size, 11);
    let worker_disk = if physical_worker {
        select_test_rpc_store(&store);
        Some(scanner_set_disk_inventory(&set).await.remove(0))
    } else {
        None
    };
    let transport = Arc::new(DrainTransport {
        source_cache: durable,
        source_store: set.clone(),
        worker_disk,
        coverage_requests: StdMutex::new(Vec::new()),
        release_complete: CancellationToken::new(),
        opened: AtomicUsize::new(0),
        writers: StdMutex::new(Vec::new()),
    });
    let mut endpoint = Endpoint::try_from("http://192.0.2.1:9000/usage-native-remote").expect("controlled remote endpoint");
    endpoint.is_local = false;
    endpoint.set_pool_index(0);
    endpoint.set_set_index(0);
    endpoint.set_disk_index(0);
    let remote = remote_disk_with_transport(&endpoint, transport.clone())
        .await
        .expect("actual RemoteDisk with fixture transport");
    assert!(!remote.is_local());
    {
        let mut slot = WALKER_PROBE.lock().expect("install controlled walker");
        assert!(slot.is_none());
        *slot = Some(WalkerProbe {
            set: set.clone(),
            remote,
        });
    }
    (directory, store, set, transport, WalkerGuard)
}

#[tokio::test]
#[serial]
async fn peer_without_watch_capability_cannot_certify_a_cross_cycle_mutation() {
    let (directory, store, set, transport, guard) = setup_remote_drain_store(true).await;
    for i in 0..6 {
        store
            .put_object(
                BUCKET,
                &format!("p{i}/object"),
                &mut ScannerPutObjReader::from_vec(vec![7; 9]),
                &ScannerObjectOptions::default(),
            )
            .await
            .unwrap();
    }
    wait_for_namespace_commit_tails(&store).await;
    let cohort = Arc::new(StdMutex::new(ScannerServiceCohort::default()));
    let mut totals = None;
    let mut mixed = false;
    for cycle in [REMOTE_CYCLE, REGISTRY_CHANGE_CYCLE, REPLANNED_CYCLE] {
        if cycle == REGISTRY_CHANGE_CYCLE {
            store
                .put_object(
                    BUCKET,
                    "object",
                    &mut ScannerPutObjReader::from_vec(vec![8; 37]),
                    &ScannerObjectOptions::default(),
                )
                .await
                .unwrap();
            wait_for_namespace_commit_tails(&store).await;
            record_dirty_usage_bucket(BUCKET);
        }
        save_config(
            store.clone(),
            DATA_USAGE_BLOOM_NAME_PATH.as_str(),
            crate::scanner::encode_scanner_cycle_fence_for_test(cycle, EPOCH),
        )
        .await
        .unwrap();
        let owner = CancellationToken::new();
        let budget = ScannerCycleBudget::new_with_progress_tracking(
            &owner,
            ScannerCycleBudgetConfig {
                max_objects: (cycle == REMOTE_CYCLE).then_some(2),
                ..Default::default()
            },
        );
        budget.use_production_drain_grace_for_tests();
        let (tx, mut rx) = mpsc::channel(1);
        let mut spec = request(&owner, &budget, tx, cycle);
        spec.service_cohort = Some(cohort.clone());
        let result = tokio::time::timeout(Duration::from_secs(60), nsscanner_with_storage_status_scoped(store.as_ref(), spec))
            .await
            .unwrap()
            .unwrap();
        let _ = rx.recv().await;
        assert!(rx.recv().await.is_none());
        let mut cache = DataUsageCache::default();
        cache
            .load(set.clone(), &path_join_buf(&[BUCKET, DATA_USAGE_CACHE_NAME]))
            .await
            .unwrap();
        assert!(cache.info.scan_usage_watch.is_none());
        assert!(result.usage_watch_proofs().is_empty());
        if cycle == REMOTE_CYCLE {
            assert!(
                cache.has_scan_position() && !cache.info.snapshot_complete,
                "the budget must interrupt an actual worker walk"
            );
        } else if cache.info.snapshot_complete {
            let entry = cache.checked_flatten_complete_scope(BUCKET).expect("certified bucket tree");
            assert_eq!(
                (entry.objects, entry.size),
                (7, 91),
                "an old checkpoint would retain the overwritten size"
            );
            totals = Some((entry.objects, entry.size));
        } else {
            assert_ne!(cycle, REPLANNED_CYCLE, "fresh walk must converge");
            assert!(!result.has_dirty_usage_to_acknowledge());
            assert!(dirty_usage_buckets_for_tests().contains_key(BUCKET));
            mixed = true;
        }
    }
    let plans = transport.coverage_requests.lock().unwrap().clone();
    assert_eq!(plans.len(), 3);
    assert_ne!(plans[0], plans[1], "a watchless peer needs the strict mutation-dependent coverage plan");
    let (objects, size) = totals.expect("complete physical readback after mutation");
    drop(guard);
    drop(transport);
    drop(set);
    drop(store);
    let path = directory.path().to_owned();
    directory.close().unwrap();
    assert!(!path.exists());
    println!(
        "usage_assertion: {}",
        serde_json::json!({"case_id":"USAGE-12","assertion_id":"USAGE-12-A02","status":"PASS","evidence":{"worker_requests_without_watch":plans.len(),"strict_coverage_changed":true,"mixed_round_seen":mixed,"certified_objects":objects,"certified_bytes":size}})
    );
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id":"USAGE-12","status":"PASS","fixture_removed":true})
    );
}

#[tokio::test]
#[serial]
async fn usage_remote_complete_after_count_stop_reaches_real_candidate() {
    let (directory, store, set, transport, guard) = setup_remote_drain_store(false).await;
    let owner = CancellationToken::new();
    record_dirty_usage_bucket(BUCKET);
    let dirty_before = dirty_usage_buckets_for_tests();
    let budget = ScannerCycleBudget::new_with_progress_tracking(
        &owner,
        ScannerCycleBudgetConfig {
            max_objects: Some(1),
            ..Default::default()
        },
    );
    // This path includes physical bucket and source-cache commits. Use the
    // production drain window instead of the accelerated unit-test timer.
    budget.use_production_drain_grace_for_tests();
    let budget_stopped = budget.token();
    let (updates, mut receiver) = mpsc::channel(1);
    let (scan, first_deadline) = tokio::time::timeout(Duration::from_secs(60), async {
        let scan = nsscanner_with_storage_status_scoped(store.as_ref(), request(&owner, &budget, updates, REMOTE_CYCLE));
        tokio::pin!(scan);
        tokio::select! {
            result = &mut scan => panic!("remote Complete must remain gated before count stop: {result:?}"),
            _ = budget_stopped.cancelled() => {}
        }
        assert_eq!(budget.reason(), Some(ScannerCycleBudgetReason::Objects));
        assert!(!owner.is_cancelled(), "a count stop preserves owner authority");
        assert_eq!(transport.opened.load(Ordering::Acquire), 1, "the real remote path must open exactly once");
        assert!(matches!(receiver.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        let first_deadline = budget
            .drain_deadline(Duration::from_secs(30))
            .expect("first budget drain deadline");
        assert_eq!(budget.shutdown_deadline(), first_deadline);
        transport.release_complete.cancel();
        (scan.await.expect("accept the authenticated late Complete"), first_deadline)
    })
    .await
    .expect("the actual pipeline must finish within the fixture deadline");
    assert_eq!(scan.status, ScannerCycleStatus::Complete, "the actual remote drain result: {scan:#?}");
    assert!(!owner.is_cancelled());
    assert_eq!(budget.drain_deadline(Duration::from_secs(30)), Some(first_deadline));
    assert_eq!(budget.shutdown_deadline(), first_deadline);
    assert!(
        tokio::time::Instant::now() <= first_deadline,
        "the physical aggregate must finish within the original drain"
    );
    let candidate = receiver
        .recv()
        .await
        .expect("remote Complete must reach candidate preparation");
    assert!(receiver.recv().await.is_none());
    assert_eq!(candidate.scanner_cycle, Some(REMOTE_CYCLE));
    assert_eq!(candidate.buckets_usage[BUCKET].objects_count, 1);
    assert_eq!(candidate.buckets_usage[BUCKET].size, 11);
    assert!(
        candidate.usage_snapshot_pending_buckets.is_empty(),
        "the Complete must not be downgraded to carry"
    );
    assert_eq!(candidate.usage_snapshot_set_states.len(), 1);
    assert!(candidate.usage_snapshot_set_states[0].complete);
    assert_eq!(candidate.usage_snapshot_set_states[0].scanner_cycle, Some(REMOTE_CYCLE));
    let bytes = serde_json::to_vec(&candidate).expect("actual candidate bytes");
    assert!(
        scan.publication_expectation()
            .expect("real candidate publication decision")
            .matches_encoded_candidate(&sha2::Sha256::digest(&bytes).into())
    );
    let mut source = DataUsageCache::default();
    source
        .load(set.clone(), DATA_USAGE_CACHE_NAME)
        .await
        .expect("load collector's durable source aggregate");
    let origin = source
        .info
        .scan_bucket_value_origins
        .get(BUCKET)
        .expect("remote contribution provenance");
    assert_eq!(
        origin.cycle, REMOTE_CYCLE,
        "the aggregate must contain this remote Complete, not the seed"
    );
    assert!(!origin.carried);
    assert_eq!(dirty_usage_buckets_for_tests(), dirty_before, "candidate preparation alone does not ACK");
    let writers = std::mem::take(&mut *transport.writers.lock().expect("take fixture writer handles"));
    for writer in writers {
        writer.await.expect("authenticated writer completed and shut down");
    }
    let evidence = serde_json::json!({
        "transport_opens": transport.opened.load(Ordering::Acquire), "budget_reason": "objects",
        "owner_live_after_complete": !owner.is_cancelled(), "source_origin_cycle": origin.cycle,
        "physical_objects": 1, "physical_bytes": 11, "pending_buckets": candidate.usage_snapshot_pending_buckets.len(),
        "candidate_sha256": hex_simd::encode_to_string(sha2::Sha256::digest(&bytes), hex_simd::AsciiCase::Lower),
        "transport": "controlled signed frames through RemoteDisk", "source_root": "physical scanner fixture and current-request CAS read-back",
    });
    drop(guard);
    drop(transport);
    drop(set);
    drop(store);
    let fixture_path = directory.path().to_path_buf();
    directory.close().expect("remove remote-drain physical fixture");
    assert!(!fixture_path.exists());
    println!(
        "usage_assertion: {}",
        serde_json::json!({
            "case_id": "USAGE-13", "assertion_id": "USAGE-13-A03", "status": "PASS", "evidence": evidence,
        })
    );
    println!(
        "usage_cleanup: {}",
        serde_json::json!({"case_id": "USAGE-13", "status": "PASS", "fixture_removed": !fixture_path.exists()})
    );
}

#[tokio::test]
#[serial]
async fn tier_registry_change_preserves_dirty_and_set_root_until_fenced_replan() {
    use crate::data_usage_define::DataUsageCacheRevision;
    use crate::scanner::{ScannerCycleOutcome, run_data_scanner_cycle};
    use rustfs_scanner_metrics::metrics::CurrentCycle;

    let (_directory, store, set, transport, _guard) = setup_remote_drain_store(false).await;
    transport.release_complete.cancel();
    record_dirty_usage_bucket(BUCKET);
    let dirty = dirty_usage_buckets_for_tests();
    let owner = CancellationToken::new();
    let budget = ScannerCycleBudget::new(&owner, Default::default());
    let (tx, mut rx) = mpsc::channel(1);
    let result = nsscanner_with_storage_status_scoped(store.as_ref(), request(&owner, &budget, tx, REGISTRY_CHANGE_CYCLE))
        .await
        .expect("classify the signed completion from a different registry");
    assert_eq!(result.status, ScannerCycleStatus::Superseded);
    assert_eq!(result.partial_stage, Some("tier_registry_changed"));
    assert!(rx.recv().await.is_none());
    assert!(result.publication_expectation().is_none());
    assert!(!result.has_dirty_usage_to_acknowledge());
    assert!(result.usage_watch_retirements().is_empty());
    let mut cycle = CurrentCycle {
        next: REGISTRY_CHANGE_CYCLE,
        ..Default::default()
    };
    let mut revision = DataUsageCacheRevision::Missing;
    let skipped = run_data_scanner_cycle(&owner, &store, &mut cycle, &mut revision, EPOCH).await;
    assert_eq!(skipped, ScannerCycleOutcome::Superseded);
    assert_eq!(cycle.next, REPLANNED_CYCLE);
    assert_ne!(revision, DataUsageCacheRevision::Missing);
    assert!(cycle.cycle_completed.is_empty());
    assert_eq!(dirty_usage_buckets_for_tests(), dirty);
    let mut source = DataUsageCache::default();
    source
        .load(set.clone(), DATA_USAGE_CACHE_NAME)
        .await
        .expect("read the original set root");
    assert!(source.info.snapshot_complete);
    assert_eq!(source.info.next_cycle, SEED_CYCLE);
    assert_eq!(source.info.scan_bucket_value_origins[BUCKET].cycle, SEED_CYCLE);
    let completed = run_data_scanner_cycle(&owner, &store, &mut cycle, &mut revision, EPOCH).await;
    assert!(matches!(
        completed,
        ScannerCycleOutcome::Completed | ScannerCycleOutcome::CompletedWithPendingMaintenance
    ));
    assert_eq!(cycle.next, REPLANNED_CYCLE + 1);
    assert_eq!(transport.opened.load(Ordering::Acquire), 3);
    source
        .load(set, DATA_USAGE_CACHE_NAME)
        .await
        .expect("read the recertified set root");
    assert_eq!(source.info.next_cycle, REPLANNED_CYCLE);
    assert_eq!(source.info.scan_bucket_value_origins[BUCKET].cycle, REPLANNED_CYCLE);
    assert!(!source.info.scan_bucket_value_origins[BUCKET].carried);
    assert!(!dirty_usage_buckets_for_tests().contains_key(BUCKET));
}
