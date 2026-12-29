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

use crate::bucket::lifecycle::tier_last_day_stats::DailyAllTierStats;
use crate::cluster::rpc::{
    PeerRestClient, ScannerDirtyUsageAcknowledgement, ScannerPeerActivity, ScannerPeerDirtyUsageSnapshot,
    ScannerPublicationLease, TierConfigReloadOutcome,
};
use crate::diagnostics::admin_server_info::get_commit_id;
use crate::disk::DiskAPI;
use crate::error::{Error, Result};
use crate::layout::endpoints::EndpointServerPools;
use crate::runtime::sources as runtime_sources;
use crate::services::metrics_realtime::{CollectMetricsOpts, MetricType};
use crate::storage_api_contracts::admin::StorageAdminApi;
use arc_swap::ArcSwapOption;
use bytes::Bytes;
use futures::future::{BoxFuture, join_all};
use futures::stream::{self, StreamExt as _};
use lazy_static::lazy_static;
use rustfs_madmin::health::{Cpus, MemInfo, OsInfo, Partitions, ProcInfo, SysConfig, SysErrors, SysServices};
use rustfs_madmin::metrics::RealtimeMetrics;
use rustfs_madmin::net::NetInfo;
use rustfs_madmin::{ItemState, ServerProperties, StorageInfo, StorageInfoObservation, StorageInfoProbeStatus};
use rustfs_utils::XHost;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, hash_map::DefaultHasher};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::sync::{
    Arc, LazyLock, Mutex, OnceLock,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

pub type ScannerUsageWatchTuple = (String, Vec<crate::runtime::usage_watch::ScannerUsageWatchObservation>);

/// After this many consecutive admin-call failures, mark the peer as offline.
const CONSECUTIVE_FAILURE_THRESHOLD: u32 = 3;
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_NOTIFICATION: &str = "notification";
const EVENT_NOTIFICATION_PEER_PROPAGATION: &str = "notification_peer_propagation";
const EVENT_NOTIFICATION_CAPABILITY_PROBE: &str = "notification_capability_probe";
const EVENT_STORAGE_INFO_PROBE: &str = "storage_info_probe";
const SCANNER_ACTIVITY_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const TIER_DAILY_STATS_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const TIER_CONFIG_RELOAD_RETRY_BASE: Duration = Duration::from_millis(100);
const TIER_CONFIG_RELOAD_RETRY_CAP: Duration = Duration::from_secs(5);
const REMOTE_VERSION_STATE_PROBE_INTERVAL: Duration = Duration::from_secs(10);
const REMOTE_VERSION_STATE_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const CROSS_POOL_FENCE_ON_DEMAND_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const REMOTE_VERSION_STATE_PROOF_TTL: Duration = Duration::from_secs(30);
const LARGE_FLEET_CAPABILITY_PROBE_PEER_THRESHOLD: usize = 16;
const LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY: usize = 32;
const LARGE_FLEET_CAPABILITY_PROBE_TIMEOUT: Duration = Duration::from_secs(20);
const LARGE_FLEET_CAPABILITY_PROBE_INTERVAL: Duration = Duration::from_secs(60);
const LARGE_FLEET_CAPABILITY_PROOF_TTL: Duration = Duration::from_secs(180);
const LARGE_FLEET_CAPABILITY_DEGRADED_RETRY_BASE: Duration = Duration::from_secs(2);
const LARGE_FLEET_CAPABILITY_DEGRADED_RETRY_CAP: Duration = Duration::from_secs(30);

fn fleet_capability_probe_timeout(peer_count: usize) -> Duration {
    if peer_count >= LARGE_FLEET_CAPABILITY_PROBE_PEER_THRESHOLD {
        LARGE_FLEET_CAPABILITY_PROBE_TIMEOUT
    } else {
        REMOTE_VERSION_STATE_PROBE_TIMEOUT
    }
}

fn fleet_capability_probe_interval(peer_count: usize) -> Duration {
    if peer_count >= LARGE_FLEET_CAPABILITY_PROBE_PEER_THRESHOLD {
        LARGE_FLEET_CAPABILITY_PROBE_INTERVAL
    } else {
        REMOTE_VERSION_STATE_PROBE_INTERVAL
    }
}

fn fleet_capability_proof_ttl(peer_count: usize) -> Duration {
    if peer_count >= LARGE_FLEET_CAPABILITY_PROBE_PEER_THRESHOLD {
        LARGE_FLEET_CAPABILITY_PROOF_TTL
    } else {
        REMOTE_VERSION_STATE_PROOF_TTL
    }
}

fn fleet_capability_degraded_retry_delay(peer_count: usize, consecutive_degraded: u32) -> Duration {
    if peer_count < LARGE_FLEET_CAPABILITY_PROBE_PEER_THRESHOLD {
        return Duration::from_millis(250);
    }
    let shift = consecutive_degraded.saturating_sub(1).min(4);
    LARGE_FLEET_CAPABILITY_DEGRADED_RETRY_BASE
        .saturating_mul(1u32 << shift)
        .min(LARGE_FLEET_CAPABILITY_DEGRADED_RETRY_CAP)
}

fn large_fleet_probe_jitter(max_ms: u64) -> Duration {
    if max_ms == 0 {
        return Duration::ZERO;
    }
    Duration::from_millis((Uuid::new_v4().as_u128() as u64) % max_ms)
}
const MRF_LIFECYCLE_WRITER_FORMAT_VERSION: u8 = 2;
/// Fallback poll cadence while startup has not yet published the notification
/// system. IAM finalization starts the probe before `init_notification_runtime`
/// runs, so the first pass always fails closed; waiting a full probe interval
/// there left a single node without its durable quota capability for ten
/// seconds after `/health` reported ok (rustfs/rustfs#8014). Publication wakes
/// the probe immediately through `NOTIFICATION_SYS_PUBLISHED`; this bound only
/// covers a wakeup that races the availability check.
const REMOTE_VERSION_STATE_PROBE_BOOTSTRAP_INTERVAL: Duration = Duration::from_millis(100);
const CROSS_POOL_FENCE_SUPPORTED_VERSION: u32 = 2;
const TIER_DELETE_JOURNAL_POLICY_SUPPORTED_VERSION: u32 = 3;
const DECOMMISSION_TARGET_FENCE_POLICY_SUPPORTED_VERSION: u32 = 4;
// Keep this synchronized with the version served by node_service. Including
// the local member in the minimum prevents an older coordinator from
// self-authorizing a policy implemented only by newer remote peers.
// Directory policy v9 gates the operation-owned checkpoint, compact manifests
// and exact per-drive removal. Existing cross-pool policies retain their
// independent minimum versions, including throughout a rolling upgrade.
const DIRECTORY_WRITER_POLICY_SUPPORTED_VERSION: u32 = 9;
const LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION: u32 = 8;
const RESTORE_COPYBACK_RETIREMENT_VERSION: u32 = 8;
const VERSION_PLACEMENT_POLICY_SUPPORTED_VERSION: u32 = 7;
const SHARDED_QUOTA_POLICY_SUPPORTED_VERSION: u32 = 6;
/// Version 5 preserves explicit transition state/destination bindings and
/// supports exact-generation metadata repair with strong all-copy readback.
const LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION: u32 = 5;

fn resolve_admin_peer_probe_timeout_secs(configured: Option<u64>) -> u64 {
    configured
        .filter(|seconds| *seconds > 0)
        .unwrap_or(rustfs_config::DEFAULT_ADMIN_PEER_PROBE_TIMEOUT_SECS)
        .min(rustfs_config::MAX_ADMIN_PEER_PROBE_TIMEOUT_SECS)
}

fn admin_peer_probe_timeout() -> Duration {
    let configured = rustfs_utils::get_env_opt_u64_with_aliases(rustfs_config::ENV_ADMIN_PEER_PROBE_TIMEOUT_SECS, &[]);
    let seconds = resolve_admin_peer_probe_timeout_secs(configured);
    Duration::from_secs(seconds)
}

fn remaining_admin_peer_probe_timeout(deadline: Instant) -> Option<Duration> {
    remaining_admin_peer_probe_timeout_at(deadline, Instant::now())
}

fn remaining_admin_peer_probe_timeout_at(deadline: Instant, now: Instant) -> Option<Duration> {
    let remaining = deadline.saturating_duration_since(now);
    (!remaining.is_zero()).then_some(remaining)
}

type CrossPoolFencePolicyResult = Result<BTreeMap<String, Uuid>>;

fn cross_pool_fence_fleet_result(
    results: impl IntoIterator<Item = Result<(String, u32, Uuid)>>,
) -> Result<(BTreeMap<String, Uuid>, u32)> {
    // Include the local member even when all remote peers advertise a newer policy.
    storage_policy_fleet_result(results, LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION)
}

fn storage_policy_fleet_result(
    results: impl IntoIterator<Item = Result<(String, u32, Uuid)>>,
    mut minimum_version: u32,
) -> Result<(BTreeMap<String, Uuid>, u32)> {
    let mut peer_epochs = BTreeMap::new();
    for result in results {
        let (peer, version, epoch) = result?;
        if version < CROSS_POOL_FENCE_SUPPORTED_VERSION {
            return Err(Error::other("cross-pool fence capability version is unsupported"));
        }
        minimum_version = minimum_version.min(version);
        insert_remote_version_state_peer(&mut peer_epochs, peer, epoch)?;
    }
    Ok((peer_epochs, minimum_version))
}

fn cross_pool_fence_policy_results(
    peer_epochs: BTreeMap<String, Uuid>,
    minimum_version: u32,
) -> (
    CrossPoolFencePolicyResult,
    CrossPoolFencePolicyResult,
    CrossPoolFencePolicyResult,
    CrossPoolFencePolicyResult,
) {
    let journal_result = if minimum_version >= TIER_DELETE_JOURNAL_POLICY_SUPPORTED_VERSION {
        Ok(peer_epochs.clone())
    } else {
        Err(Error::other("tier delete journal v6 policy capability version is unsupported"))
    };
    let decommission_target_fence_result = if minimum_version >= DECOMMISSION_TARGET_FENCE_POLICY_SUPPORTED_VERSION {
        Ok(peer_epochs.clone())
    } else {
        Err(Error::other("decommission target fence policy capability version is unsupported"))
    };
    let legacy_transition_state_reconcile_result =
        if minimum_version >= LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION {
            Ok(peer_epochs.clone())
        } else {
            Err(Error::other("legacy transition state reconcile policy capability version is unsupported"))
        };
    (
        Ok(peer_epochs),
        journal_result,
        decommission_target_fence_result,
        legacy_transition_state_reconcile_result,
    )
}

#[derive(Clone, Debug)]
pub struct ScannerPublicationLeaseGrant {
    pub host: String,
    pub lease: ScannerPublicationLease,
}

/// Cached result from the last successful admin call to a peer.
struct PeerAdminCache {
    last_storage_info: Option<StorageInfo>,
    /// Wall time is for operators; the monotonic clock bounds cache reuse.
    last_storage_success: Option<(SystemTime, Instant)>,
    last_server_info: Option<ServerProperties>,
    storage_failures: u32,
    server_failures: u32,
    /// When the last successful server_info probe landed. Used to stop a stale
    /// cached `online` snapshot from being served indefinitely while a peer is
    /// actually down (rustfs/backlog#1049 P2).
    last_server_success: Option<SystemTime>,
}

fn scanner_publication_lease_acquisition_error(host: &str, observational_only: bool, error: Error) -> Error {
    let purpose = if observational_only {
        "observational"
    } else {
        "authoritative"
    };
    // Retry classification depends on the original error suffix.
    Error::other(format!(
        "scanner publication lease acquisition failed: peer={host}, purpose={purpose}: {error}"
    ))
}

#[derive(Default)]
struct TierConfigReloadWorkers {
    peers: HashMap<String, bool>,
}

enum TierConfigReloadFinish {
    Completed,
    Pending,
}

impl PeerAdminCache {
    fn new() -> Self {
        Self {
            last_storage_info: None,
            last_storage_success: None,
            last_server_info: None,
            storage_failures: 0,
            server_failures: 0,
            last_server_success: None,
        }
    }
}

/// A cached `online` snapshot older than this is no longer trusted on a probe
/// failure: rather than reporting a stale `online`, the member falls through to
/// the live unknown/degraded/offline classification (rustfs/backlog#1049 P2).
const SERVER_INFO_CACHE_MAX_AGE: Duration = Duration::from_secs(60);
// Diagnostic inventory may bridge a short probe interruption, but never more
// than one minute. Failed probes are marked unknown even within this budget.
const STORAGE_INFO_CACHE_MAX_AGE: Duration = Duration::from_secs(60);

lazy_static! {
    pub static ref GLOBAL_NOTIFICATION_SYS: ArcSwapOption<NotificationSys> = ArcSwapOption::empty();
}

#[derive(Clone)]
struct FleetCapabilityProof {
    topology_fingerprint: String,
    peer_epochs: Arc<BTreeMap<String, Uuid>>,
    expires_at: Instant,
    generation: Arc<FleetCapabilityProofGeneration>,
}

impl FleetCapabilityProof {
    fn new(topology_fingerprint: String, peer_epochs: Arc<BTreeMap<String, Uuid>>, expires_at: Instant) -> Self {
        Self {
            topology_fingerprint,
            peer_epochs,
            expires_at,
            generation: FleetCapabilityProofGeneration::fresh(),
        }
    }

    fn token(&self) -> FleetCapabilityProofToken {
        FleetCapabilityProofToken {
            topology_fingerprint: self.topology_fingerprint.clone(),
            peer_epochs: self.peer_epochs.clone(),
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    fn with_fresh_generation(&self) -> Self {
        Self::new(self.topology_fingerprint.clone(), Arc::clone(&self.peer_epochs), self.expires_at)
    }
}

/// Admission generation for effects that must not straddle a fleet-proof
/// replacement. Revocation is deliberately non-blocking: it closes admission
/// immediately, while the proof slot withholds the successor generation until
/// every admitted operation has drained.
#[derive(Default)]
struct FleetCapabilityProofGeneration {
    accepting: AtomicBool,
    active: AtomicUsize,
}

impl FleetCapabilityProofGeneration {
    fn fresh() -> Arc<Self> {
        Arc::new(Self {
            accepting: AtomicBool::new(true),
            active: AtomicUsize::new(0),
        })
    }

    fn try_acquire(self: &Arc<Self>) -> Option<FleetCapabilityProofPermit> {
        if !self.accepting.load(Ordering::Acquire) {
            return None;
        }
        self.active.fetch_add(1, Ordering::AcqRel);
        if self.accepting.load(Ordering::Acquire) {
            Some(FleetCapabilityProofPermit {
                generation: Arc::clone(self),
            })
        } else {
            self.release();
            None
        }
    }

    fn revoke(&self) {
        self.accepting.store(false, Ordering::Release);
    }

    fn is_accepting(&self) -> bool {
        self.accepting.load(Ordering::Acquire)
    }

    fn is_drained(&self) -> bool {
        self.active.load(Ordering::Acquire) == 0
    }

    fn release(&self) {
        let previous = self.active.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "fleet capability permit count underflow");
    }
}

struct FleetCapabilityProofPermit {
    generation: Arc<FleetCapabilityProofGeneration>,
}

impl Drop for FleetCapabilityProofPermit {
    fn drop(&mut self) {
        self.generation.release();
    }
}

#[derive(Clone, PartialEq, Eq)]
struct FleetCapabilityProofToken {
    topology_fingerprint: String,
    peer_epochs: Arc<BTreeMap<String, Uuid>>,
}

#[derive(Default)]
struct FleetCapabilityProofState {
    proof: Option<FleetCapabilityProof>,
    draining_generation: Option<Arc<FleetCapabilityProofGeneration>>,
    topology_conflict: bool,
    published: Arc<Notify>,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct RemoteVersionStateFleetProofToken(FleetCapabilityProofToken);

#[derive(Clone, PartialEq, Eq)]
pub struct CrossPoolFenceFleetProofToken(FleetCapabilityProofToken);

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct DecommissionTargetFenceFleetProofToken(FleetCapabilityProofToken);

/// A point-in-time proof that every current storage member implements the v6
/// dispatch-manifest policy. It intentionally has no `Clone` implementation:
/// one acquisition authorizes one manifest construction attempt.
pub(crate) struct TierDeleteJournalFleetProofToken {
    token: FleetCapabilityProofToken,
    _permit: FleetCapabilityProofPermit,
}

/// Effect-window authority for one legacy transition-state reconciliation.
///
/// The token intentionally cannot be cloned. Its permit keeps the admitted
/// fleet generation alive until the caller finishes the final strong
/// readback, while revocation makes every later validation fail immediately.
pub struct LegacyTransitionStateReconcileFleetProofToken {
    token: FleetCapabilityProofToken,
    _permit: FleetCapabilityProofPermit,
}

/// Effect-window authority for one immutable ILM recovery export.
pub struct IlmRecoveryExportFleetProofToken {
    token: FleetCapabilityProofToken,
    _permit: FleetCapabilityProofPermit,
}

/// Effect-window authority for emitting the compact transition-transaction
/// state sequence. The generation permit prevents a successor proof from
/// being published until the admitted writer has finished.
pub(crate) struct TransitionTransactionCompactionFleetProofToken {
    token: FleetCapabilityProofToken,
    _permit: FleetCapabilityProofPermit,
}

static REMOTE_VERSION_STATE_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static CROSS_POOL_FENCE_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static SHARDED_QUOTA_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static TIER_DELETE_JOURNAL_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static DECOMMISSION_TARGET_FENCE_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static DIRECTORY_WRITER_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static LEGACY_TRANSITION_STATE_RECONCILE_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static ILM_RECOVERY_EXPORT_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static TRANSITION_TRANSACTION_COMPACTION_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static MRF_LIFECYCLE_WRITER_FLEET_PROOF: OnceLock<std::sync::RwLock<FleetCapabilityProofState>> = OnceLock::new();
static MRF_LIFECYCLE_READER_LOCAL_PROCESS_EPOCH: LazyLock<Uuid> = LazyLock::new(Uuid::new_v4);
static REMOTE_VERSION_STATE_PROBE_TOPOLOGY: LazyLock<ArcSwapOption<String>> = LazyLock::new(ArcSwapOption::empty);

fn current_probe_topology() -> Option<Arc<String>> {
    REMOTE_VERSION_STATE_PROBE_TOPOLOGY.load_full()
}

fn set_probe_topology_once(topology_fingerprint: String) -> std::result::Result<(), String> {
    if REMOTE_VERSION_STATE_PROBE_TOPOLOGY.load().is_some() {
        return Err(topology_fingerprint);
    }
    REMOTE_VERSION_STATE_PROBE_TOPOLOGY.store(Some(Arc::new(topology_fingerprint)));
    crate::cluster::rpc::client::clear_all_peer_fleet_capabilities();
    Ok(())
}

/// Atomically replace the active fleet probe topology during a live pool
/// topology hot-reload, revoking stale generation proofs and waking the probe
/// loop to re-establish fleet proofs for the new membership immediately.
pub fn replace_remote_version_state_probe_topology(topology_fingerprint: String) {
    REMOTE_VERSION_STATE_PROBE_TOPOLOGY.store(Some(Arc::new(topology_fingerprint)));
    for slot in all_fleet_capability_proof_slots() {
        let mut state = slot.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.topology_conflict = false;
        revoke_fleet_capability_proof_state(&mut state);
    }
    crate::cluster::rpc::client::clear_all_peer_fleet_capabilities();
    NOTIFICATION_SYS_PUBLISHED.notify_one();
    DIRECTORY_WRITER_PROBE_WAKE.notify_one();
}
/// Signalled once `GLOBAL_NOTIFICATION_SYS` is published so the fleet probe can
/// run its first real pass without waiting for the bootstrap poll.
static NOTIFICATION_SYS_PUBLISHED: Notify = Notify::const_new();
/// Independent wakeup signal for the S3 Express directory-writer probe so
/// startup publication and hot pool reloads wake both probe loops without
/// competing for a single `Notify::notify_one` permit.
static DIRECTORY_WRITER_PROBE_WAKE: Notify = Notify::const_new();
static ILM_RECOVERY_EXPORT_LOCAL_PROCESS_EPOCH: LazyLock<Uuid> = LazyLock::new(Uuid::new_v4);

fn cross_pool_fence_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    CROSS_POOL_FENCE_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

fn sharded_quota_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    SHARDED_QUOTA_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

pub(crate) struct ShardedQuotaActivation {
    _permit: FleetCapabilityProofPermit,
}

pub(crate) fn acquire_sharded_quota_activation() -> Option<ShardedQuotaActivation> {
    let expected_topology = current_probe_topology()?;
    let state = sharded_quota_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    acquire_fleet_capability_proof_from(&state, expected_topology.as_str(), Instant::now())?;
    let permit = state.proof.as_ref()?.generation.try_acquire()?;
    Some(ShardedQuotaActivation { _permit: permit })
}

fn sharded_quota_policy(peers: BTreeMap<String, Uuid>, minimum_version: u32) -> Result<BTreeMap<String, Uuid>> {
    if minimum_version < SHARDED_QUOTA_POLICY_SUPPORTED_VERSION {
        return Err(Error::other("sharded quota protocol capability is unsupported"));
    }
    Ok(peers)
}

pub(crate) async fn acquire_or_probe_sharded_quota_fleet_proof() -> Option<CrossPoolFenceFleetProofToken> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    acquire_or_probe_cross_pool_fence_fleet_proof_with(
        sharded_quota_fleet_proof_slot(),
        LOCK.get_or_init(|| tokio::sync::Mutex::new(())),
        CROSS_POOL_FENCE_ON_DEMAND_PROBE_TIMEOUT,
        current_probe_topology,
        |topology| async move {
            let notification_sys = get_global_notification_sys()
                .ok_or_else(|| Error::other("sharded quota fleet capability probe is unavailable"))?;
            let (peers, minimum_version) = notification_sys.probe_cross_pool_fence_fleet(&topology).await?;
            let peers = sharded_quota_policy(peers, minimum_version)?;
            Ok((peers, minimum_version))
        },
    )
    .await
}

fn cross_pool_fence_on_demand_probe_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

fn remote_version_state_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    REMOTE_VERSION_STATE_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

fn tier_delete_journal_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    TIER_DELETE_JOURNAL_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

fn decommission_target_fence_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    DECOMMISSION_TARGET_FENCE_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

fn legacy_transition_state_reconcile_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    LEGACY_TRANSITION_STATE_RECONCILE_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

fn ilm_recovery_export_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    ILM_RECOVERY_EXPORT_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

fn transition_transaction_compaction_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    TRANSITION_TRANSACTION_COMPACTION_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

fn directory_writer_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    DIRECTORY_WRITER_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

fn all_fleet_capability_proof_slots() -> [&'static std::sync::RwLock<FleetCapabilityProofState>; 10] {
    [
        remote_version_state_fleet_proof_slot(),
        cross_pool_fence_fleet_proof_slot(),
        sharded_quota_fleet_proof_slot(),
        tier_delete_journal_fleet_proof_slot(),
        decommission_target_fence_fleet_proof_slot(),
        directory_writer_fleet_proof_slot(),
        legacy_transition_state_reconcile_fleet_proof_slot(),
        ilm_recovery_export_fleet_proof_slot(),
        transition_transaction_compaction_fleet_proof_slot(),
        mrf_lifecycle_writer_fleet_proof_slot(),
    ]
}

fn revoke_all_fleet_capability_proofs() {
    for slot in all_fleet_capability_proof_slots() {
        revoke_fleet_capability_proof(slot);
    }
}

fn revoke_fleet_capability_proof_state(state: &mut FleetCapabilityProofState) {
    if let Some(proof) = state.proof.take() {
        proof.generation.revoke();
        if !proof.generation.is_drained() {
            state.draining_generation = Some(proof.generation);
        }
    }
    if state
        .draining_generation
        .as_ref()
        .is_some_and(|generation| generation.is_drained())
    {
        state.draining_generation = None;
    }
}

fn revoke_fleet_capability_proof(slot: &std::sync::RwLock<FleetCapabilityProofState>) {
    let mut state = slot.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    revoke_fleet_capability_proof_state(&mut state);
}

fn mark_fleet_capability_topology_conflict(slot: &std::sync::RwLock<FleetCapabilityProofState>) {
    {
        let mut state = slot.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.topology_conflict = true;
        revoke_fleet_capability_proof_state(&mut state);
    }
    // Clear cached peer fleet capability observations outside the proof-slot RwLock to preserve
    // lock ordering, scoping invalidation to global slots so isolated unit-test slots stay pure.
    if all_fleet_capability_proof_slots()
        .iter()
        .any(|global| std::ptr::eq(*global, slot))
    {
        crate::cluster::rpc::client::clear_all_peer_fleet_capabilities();
    }
}

fn publish_fleet_capability_proof_ok_state(
    state: &mut FleetCapabilityProofState,
    topology_fingerprint: &str,
    peer_epochs: BTreeMap<String, Uuid>,
    observed_at: Instant,
) -> Option<Error> {
    let proof_ttl = fleet_capability_proof_ttl(peer_epochs.len());
    if let Some(current) = state
        .proof
        .as_mut()
        .filter(|proof| proof.topology_fingerprint == topology_fingerprint && proof.peer_epochs.as_ref() == &peer_epochs)
    {
        current.expires_at = observed_at + proof_ttl;
        state.published.notify_waiters();
        return None;
    }

    if let Some(previous) = state.proof.take() {
        previous.generation.revoke();
        if !previous.generation.is_drained() {
            state.draining_generation = Some(previous.generation);
        }
    }
    if state
        .draining_generation
        .as_ref()
        .is_some_and(|generation| generation.is_drained())
    {
        state.draining_generation = None;
    }
    if state.draining_generation.is_some() {
        return Some(Error::other(
            "fleet capability proof successor waits for the previous generation to drain",
        ));
    }
    state.proof = Some(FleetCapabilityProof::new(
        topology_fingerprint.to_string(),
        Arc::new(peer_epochs),
        observed_at + proof_ttl,
    ));
    state.published.notify_waiters();
    None
}

fn publish_fleet_capability_probe_result_if_unconflicted(
    slot: &std::sync::RwLock<FleetCapabilityProofState>,
    topology_fingerprint: &str,
    peer_epochs: BTreeMap<String, Uuid>,
    observed_at: Instant,
) -> Option<Error> {
    let mut state = slot.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    if state.topology_conflict {
        return Some(Error::other("fleet capability proof topology conflict is active"));
    }
    publish_fleet_capability_proof_ok_state(&mut state, topology_fingerprint, peer_epochs, observed_at)
}

fn publish_fleet_capability_probe_result(
    slot: &std::sync::RwLock<FleetCapabilityProofState>,
    topology_fingerprint: &str,
    result: Result<BTreeMap<String, Uuid>>,
    observed_at: Instant,
) -> Option<Error> {
    match result {
        Ok(peer_epochs) => {
            let mut state = slot.write().unwrap_or_else(std::sync::PoisonError::into_inner);
            publish_fleet_capability_proof_ok_state(&mut state, topology_fingerprint, peer_epochs, observed_at)
        }
        Err(err) => {
            revoke_fleet_capability_proof(slot);
            Some(err)
        }
    }
}

pub(crate) fn acquire_remote_version_state_fleet_proof() -> Option<RemoteVersionStateFleetProofToken> {
    let expected_topology = current_probe_topology()?;
    let state = remote_version_state_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    acquire_fleet_capability_proof_from(&state, expected_topology.as_str(), Instant::now()).map(RemoteVersionStateFleetProofToken)
}

pub(crate) fn acquire_remote_version_state_writer_fleet_proof() -> Option<RemoteVersionStateFleetProofToken> {
    let requested = rustfs_utils::get_env_bool(
        rustfs_config::ENV_TIER_REMOTE_VERSION_STATE_WRITE,
        rustfs_config::DEFAULT_TIER_REMOTE_VERSION_STATE_WRITE,
    );
    let fleet_confirmed = rustfs_utils::get_env_bool(
        rustfs_config::ENV_TIER_REMOTE_VERSION_STATE_FLEET_CONFIRMED,
        rustfs_config::DEFAULT_TIER_REMOTE_VERSION_STATE_FLEET_CONFIRMED,
    );
    (requested && fleet_confirmed)
        .then(acquire_remote_version_state_fleet_proof)
        .flatten()
}

fn acquire_fleet_capability_proof_from(
    state: &FleetCapabilityProofState,
    expected_topology: &str,
    now: Instant,
) -> Option<FleetCapabilityProofToken> {
    if state.topology_conflict || !fleet_capability_proof_valid_at(state.proof.as_ref(), expected_topology, now) {
        return None;
    }
    state.proof.as_ref().map(FleetCapabilityProof::token)
}

pub(crate) fn remote_version_state_fleet_proof_matches(proof: &RemoteVersionStateFleetProofToken) -> bool {
    fleet_capability_proof_matches(remote_version_state_fleet_proof_slot(), &proof.0)
}

pub(crate) fn acquire_transition_transaction_compaction_fleet_proof() -> Option<TransitionTransactionCompactionFleetProofToken> {
    let expected_topology = current_probe_topology()?;
    let state = transition_transaction_compaction_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let token = acquire_fleet_capability_proof_from(&state, expected_topology.as_str(), Instant::now())?;
    let permit = state.proof.as_ref()?.generation.try_acquire()?;
    Some(TransitionTransactionCompactionFleetProofToken { token, _permit: permit })
}

pub(crate) fn transition_transaction_compaction_fleet_proof_matches(
    proof: &TransitionTransactionCompactionFleetProofToken,
) -> bool {
    let Some(expected_topology) = current_probe_topology() else {
        return false;
    };
    let state = transition_transaction_compaction_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    proof._permit.generation.is_accepting()
        && fleet_capability_proof_matches_at(&state, &proof.token, expected_topology.as_str(), Instant::now())
        && state
            .proof
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(&current.generation, &proof._permit.generation))
}

fn directory_writer_policy_result(probe: &Result<(BTreeMap<String, Uuid>, u32)>) -> CrossPoolFencePolicyResult {
    match probe {
        Ok((peers, version)) if *version >= DIRECTORY_WRITER_POLICY_SUPPORTED_VERSION => Ok(peers.clone()),
        _ => Err(Error::other("S3 Express requires every peer to support the directory writer policy")),
    }
}

// Distinguish a newly usable Express writer cohort from the periodic
// renewal of the same proof. Decide under the proof lock; signal outside it.
fn publish_directory_writer_probe_result(
    slot: &std::sync::RwLock<FleetCapabilityProofState>,
    topology: &str,
    result: CrossPoolFencePolicyResult,
    now: Instant,
) -> (Option<Error>, bool) {
    let Ok(peers) = result else {
        return (publish_fleet_capability_probe_result(slot, topology, result, now), false);
    };
    let mut state = slot.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let previous = state
        .proof
        .as_ref()
        .filter(|proof| now < proof.expires_at)
        .map(|proof| Arc::clone(&proof.generation));
    let error = publish_fleet_capability_proof_ok_state(&mut state, topology, peers, now);
    let recovered = error.is_none()
        && !state.topology_conflict
        && state
            .proof
            .as_ref()
            .is_some_and(|proof| previous.as_ref().is_none_or(|old| !Arc::ptr_eq(old, &proof.generation)));
    (error, recovered)
}

fn directory_writer_proof_covers(
    state: &FleetCapabilityProofState,
    topology: &str,
    expected_remote: &BTreeSet<String>,
    now: Instant,
) -> bool {
    acquire_fleet_capability_proof_from(state, topology, now)
        .is_some_and(|token| token.peer_epochs.keys().eq(expected_remote.iter()))
}

pub(crate) fn directory_writer_fleet_ready(expected_remote: &BTreeSet<String>) -> bool {
    let Some(topology) = current_probe_topology() else {
        return false;
    };
    let state = directory_writer_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    directory_writer_proof_covers(&state, topology.as_str(), expected_remote, Instant::now())
}

pub fn acquire_cross_pool_fence_fleet_proof() -> Option<CrossPoolFenceFleetProofToken> {
    let expected_topology = current_probe_topology()?;
    let state = cross_pool_fence_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    acquire_fleet_capability_proof_from(&state, expected_topology.as_str(), Instant::now()).map(CrossPoolFenceFleetProofToken)
}

/// Acquire a valid cross-pool fence fleet capability proof, falling back to a
/// bounded single-flight on-demand fleet probe when the proof cache is cold.
///
/// Always fails closed (`None`) when no topology is bound, when a topology
/// conflict has been recorded, when the notification system is unavailable, or
/// when peers do not confirm capability within the bounded probe window.
pub fn acquire_or_probe_cross_pool_fence_fleet_proof() -> BoxFuture<'static, Option<CrossPoolFenceFleetProofToken>> {
    Box::pin(async move {
        if let Some(token) = acquire_cross_pool_fence_fleet_proof() {
            return Some(token);
        }
        if cross_pool_fence_fleet_proof_slot()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .topology_conflict
        {
            return None;
        }
        let _ = get_global_notification_sys()?;
        trigger_fleet_capability_probe_refresh();
        acquire_or_probe_cross_pool_fence_fleet_proof_with(
            cross_pool_fence_fleet_proof_slot(),
            cross_pool_fence_on_demand_probe_lock(),
            CROSS_POOL_FENCE_ON_DEMAND_PROBE_TIMEOUT,
            current_probe_topology,
            |topology| async move {
                let notification_sys = get_global_notification_sys()
                    .ok_or_else(|| Error::other("cross-pool fence capability probe is unavailable"))?;
                notification_sys.probe_cross_pool_fence_fleet(topology.as_str()).await
            },
        )
        .await
    })
}

fn acquire_or_probe_cross_pool_fence_fleet_proof_with<'a, TopologyFn, ProbeFn, ProbeFut>(
    slot: &'a std::sync::RwLock<FleetCapabilityProofState>,
    singleflight: &'a tokio::sync::Mutex<()>,
    probe_timeout: Duration,
    current_topology: TopologyFn,
    probe: ProbeFn,
) -> BoxFuture<'a, Option<CrossPoolFenceFleetProofToken>>
where
    TopologyFn: FnMut() -> Option<Arc<String>> + Send + 'a,
    ProbeFn: FnMut(String) -> ProbeFut + Send + 'a,
    ProbeFut: Future<Output = Result<(BTreeMap<String, Uuid>, u32)>> + Send + 'a,
{
    Box::pin(async move {
        let mut current_topology = current_topology;
        let mut probe = probe;

        let expected_topology = current_topology()?;
        let published = {
            let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(token) = acquire_fleet_capability_proof_from(&state, expected_topology.as_str(), Instant::now()) {
                return Some(CrossPoolFenceFleetProofToken(token));
            }
            if state.topology_conflict {
                return None;
            }
            Arc::clone(&state.published)
        };

        let deadline = tokio::time::Instant::now() + probe_timeout;

        let _guard = {
            let publication = published.notified();
            tokio::pin!(publication);
            publication.as_mut().enable();

            {
                let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(token) = acquire_fleet_capability_proof_from(&state, expected_topology.as_str(), Instant::now()) {
                    return Some(CrossPoolFenceFleetProofToken(token));
                }
                if state.topology_conflict {
                    return None;
                }
            }

            let lock_fut = singleflight.lock();
            tokio::pin!(lock_fut);

            tokio::select! {
                biased;
                guard = &mut lock_fut => guard,
                _ = &mut publication => {
                    let latest_topology = current_topology()?;
                    {
                        let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                        if let Some(token) = acquire_fleet_capability_proof_from(&state, latest_topology.as_str(), Instant::now()) {
                            return Some(CrossPoolFenceFleetProofToken(token));
                        }
                        if state.topology_conflict {
                            return None;
                        }
                    }
                    match tokio::time::timeout_at(deadline, lock_fut).await {
                        Ok(guard) => guard,
                        Err(_) => {
                            let latest_topology = current_topology()?;
                            let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                            return acquire_fleet_capability_proof_from(&state, latest_topology.as_str(), Instant::now())
                                .map(CrossPoolFenceFleetProofToken);
                        }
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    let latest_topology = current_topology()?;
                    let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                    return acquire_fleet_capability_proof_from(&state, latest_topology.as_str(), Instant::now())
                        .map(CrossPoolFenceFleetProofToken);
                }
            }
        };

        let active_topology = current_topology()?;
        {
            let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(token) = acquire_fleet_capability_proof_from(&state, active_topology.as_str(), Instant::now()) {
                return Some(CrossPoolFenceFleetProofToken(token));
            }
            if state.topology_conflict {
                return None;
            }
        }

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }

        let probe_result = match timeout(remaining, probe(active_topology.as_ref().clone())).await {
            Ok(result) => result,
            Err(_) => {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    capability = "cross_pool_fence",
                    state = "on_demand_probe_timeout",
                    "notification capability probe"
                );
                let latest_topology = current_topology()?;
                let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                return acquire_fleet_capability_proof_from(&state, latest_topology.as_str(), Instant::now())
                    .map(CrossPoolFenceFleetProofToken);
            }
        };

        match probe_result {
            Ok((peer_epochs, minimum_version)) if minimum_version >= CROSS_POOL_FENCE_SUPPORTED_VERSION => {
                if current_topology().as_deref().map(String::as_str) != Some(active_topology.as_str()) {
                    return None;
                }
                if let Some(err) = publish_fleet_capability_probe_result_if_unconflicted(
                    slot,
                    active_topology.as_str(),
                    peer_epochs,
                    Instant::now(),
                ) {
                    debug!(
                        event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                        capability = "cross_pool_fence",
                        state = "on_demand_publish_rejected",
                        error = %err,
                        "notification capability probe"
                    );
                }
            }
            Ok((_, minimum_version)) => {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    capability = "cross_pool_fence",
                    state = "on_demand_probe_unsupported_version",
                    minimum_version,
                    required_version = CROSS_POOL_FENCE_SUPPORTED_VERSION,
                    "notification capability probe"
                );
            }
            Err(err) => {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    capability = "cross_pool_fence",
                    state = "on_demand_probe_failed",
                    error = %err,
                    "notification capability probe"
                );
            }
        }

        let latest_topology = current_topology()?;
        let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        acquire_fleet_capability_proof_from(&state, latest_topology.as_str(), Instant::now()).map(CrossPoolFenceFleetProofToken)
    })
}

fn wait_for_fleet_capability_proof<'a>(
    rx: &'a CancellationToken,
    published: &'a Notify,
    available: impl FnMut() -> bool + Send + 'a,
) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        let mut available = available;

        loop {
            let publication = published.notified();
            tokio::pin!(publication);
            // Register before checking authority: a publication between the check
            // and the await must wake us even when no further probe is needed.
            publication.as_mut().enable();
            if rx.is_cancelled() {
                return false;
            }
            if available() {
                return true;
            }
            tokio::select! {
                biased;
                _ = rx.cancelled() => return false,
                _ = publication => {}
            }
        }
    })
}

/// Wait only for readiness; callers must reacquire and validate authority at
/// their operation boundary because a published proof may already be revoked.
pub(crate) fn wait_for_cross_pool_fence_fleet_proof(rx: CancellationToken) -> BoxFuture<'static, bool> {
    Box::pin(async move {
        let published = Arc::clone(
            &cross_pool_fence_fleet_proof_slot()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .published,
        );
        wait_for_fleet_capability_proof(&rx, &published, || acquire_cross_pool_fence_fleet_proof().is_some()).await
    })
}

/// Startup layout identity remains available when peers or the live fleet proof are unavailable.
pub fn configured_fleet_topology_fingerprint_shared() -> Option<Arc<String>> {
    let state = cross_pool_fence_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if state.topology_conflict {
        return None;
    }
    current_probe_topology()
}

/// Startup layout identity remains available when peers or the live fleet proof are unavailable.
pub fn configured_fleet_topology_fingerprint() -> Option<String> {
    configured_fleet_topology_fingerprint_shared().map(|topology| topology.as_ref().clone())
}

// Placement records are durable. Only send them to peers that implement
// create-only publication and understand the check on RenameData.
pub(crate) async fn version_placement_fleet() -> Result<(Arc<String>, BTreeMap<String, Uuid>)> {
    probe_writer_fleet(VERSION_PLACEMENT_POLICY_SUPPORTED_VERSION).await
}

// Older disks clear the restore markers but keep the directory. Choose one
// metadata representation for the whole write, even during a rolling upgrade.
pub(crate) async fn restore_copyback_retirement_supported() -> bool {
    probe_writer_fleet(RESTORE_COPYBACK_RETIREMENT_VERSION).await.is_ok()
}

async fn probe_writer_fleet(required_version: u32) -> Result<(Arc<String>, BTreeMap<String, Uuid>)> {
    let topology = configured_fleet_topology_fingerprint_shared().ok_or(Error::ErasureWriteQuorum)?;
    let notification_sys = get_global_notification_sys().ok_or(Error::ErasureWriteQuorum)?;
    let (peers, minimum) = timeout(
        CROSS_POOL_FENCE_ON_DEMAND_PROBE_TIMEOUT,
        notification_sys.probe_cross_pool_fence_fleet(&topology),
    )
    .await
    .map_err(|_| Error::ErasureWriteQuorum)??;
    if configured_fleet_topology_fingerprint_shared().as_ref() != Some(&topology) {
        return Err(Error::ErasureWriteQuorum);
    }
    require_writer_fleet(&peers, minimum, required_version)?;
    Ok((topology, peers))
}

fn require_writer_fleet(peers: &BTreeMap<String, Uuid>, minimum: u32, required_version: u32) -> Result<()> {
    if peers.is_empty() || minimum < required_version {
        return Err(Error::ErasureWriteQuorum);
    }
    Ok(())
}

pub fn cross_pool_fence_fleet_proof_matches(proof: &CrossPoolFenceFleetProofToken) -> bool {
    fleet_capability_proof_matches(cross_pool_fence_fleet_proof_slot(), &proof.0)
}

pub(crate) fn acquire_decommission_target_fence_fleet_proof() -> Option<DecommissionTargetFenceFleetProofToken> {
    let expected_topology = current_probe_topology()?;
    let state = decommission_target_fence_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    acquire_fleet_capability_proof_from(&state, expected_topology.as_str(), Instant::now())
        .map(DecommissionTargetFenceFleetProofToken)
}

pub(crate) fn decommission_target_fence_fleet_proof_matches(proof: &DecommissionTargetFenceFleetProofToken) -> bool {
    fleet_capability_proof_matches(decommission_target_fence_fleet_proof_slot(), &proof.0)
}

pub(crate) fn acquire_tier_delete_journal_fleet_proof() -> Option<TierDeleteJournalFleetProofToken> {
    let expected_topology = current_probe_topology()?;
    let state = tier_delete_journal_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    acquire_tier_delete_journal_fleet_proof_from(&state, expected_topology.as_str(), Instant::now())
}

fn acquire_tier_delete_journal_fleet_proof_from(
    state: &FleetCapabilityProofState,
    expected_topology: &str,
    now: Instant,
) -> Option<TierDeleteJournalFleetProofToken> {
    let token = acquire_fleet_capability_proof_from(state, expected_topology, now)?;
    let permit = state.proof.as_ref()?.generation.try_acquire()?;
    Some(TierDeleteJournalFleetProofToken { token, _permit: permit })
}

pub(crate) fn tier_delete_journal_fleet_proof_matches(proof: &TierDeleteJournalFleetProofToken) -> bool {
    let Some(expected_topology) = current_probe_topology() else {
        return false;
    };
    let state = tier_delete_journal_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    tier_delete_journal_fleet_proof_matches_at(&state, proof, expected_topology.as_str(), Instant::now())
}

fn tier_delete_journal_fleet_proof_matches_at(
    state: &FleetCapabilityProofState,
    proof: &TierDeleteJournalFleetProofToken,
    expected_topology: &str,
    now: Instant,
) -> bool {
    proof._permit.generation.is_accepting()
        && fleet_capability_proof_matches_at(state, &proof.token, expected_topology, now)
        && state
            .proof
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(&current.generation, &proof._permit.generation))
}

pub(crate) fn tier_delete_journal_topology_generation(proof: &TierDeleteJournalFleetProofToken) -> String {
    stable_tier_delete_journal_topology_generation(&proof.token.topology_fingerprint)
}

pub(crate) fn cross_pool_fence_topology_generation(proof: &CrossPoolFenceFleetProofToken) -> String {
    stable_tier_delete_journal_topology_generation(&proof.0.topology_fingerprint)
}

/// Acquire one non-cloneable authority that must span the complete reconcile
/// effect window, including its final strong readback.
pub fn acquire_legacy_transition_state_reconcile_fleet_proof()
-> BoxFuture<'static, Option<LegacyTransitionStateReconcileFleetProofToken>> {
    Box::pin(async move {
        let expected_topology = current_probe_topology()?;
        let proof = {
            let state = legacy_transition_state_reconcile_fleet_proof_slot()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, expected_topology.as_str(), Instant::now())?
        };
        let observed_peer_epochs = observe_legacy_transition_state_reconcile_fleet(expected_topology.as_str()).await?;
        let state = legacy_transition_state_reconcile_fleet_proof_slot()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        legacy_transition_state_reconcile_fleet_proof_matches_observation_at(
            &state,
            &proof,
            expected_topology.as_str(),
            &observed_peer_epochs,
            Instant::now(),
        )
        .then_some(proof)
    })
}

pub fn require_restore_copyback_fleet_capability() -> BoxFuture<'static, Result<()>> {
    Box::pin(async move {
        let Some(topology) = current_probe_topology() else {
            #[cfg(any(test, feature = "test-util"))]
            return Ok(());
            #[cfg(not(any(test, feature = "test-util")))]
            return Err(Error::other("restore copy-back capability topology is unavailable"));
        };
        let Some(notification_sys) = get_global_notification_sys() else {
            #[cfg(any(test, feature = "test-util"))]
            return Ok(());
            #[cfg(not(any(test, feature = "test-util")))]
            return Err(Error::other("restore copy-back capability probe is unavailable"));
        };
        timeout(
            REMOTE_VERSION_STATE_PROBE_TIMEOUT,
            notification_sys.probe_restore_copyback_fleet(topology.as_str()),
        )
        .await
        .map_err(|_| Error::other("restore copy-back capability fleet probe timed out"))??;
        Ok(())
    })
}

fn acquire_legacy_transition_state_reconcile_fleet_proof_from(
    state: &FleetCapabilityProofState,
    expected_topology: &str,
    now: Instant,
) -> Option<LegacyTransitionStateReconcileFleetProofToken> {
    let token = acquire_fleet_capability_proof_from(state, expected_topology, now)?;
    let permit = state.proof.as_ref()?.generation.try_acquire()?;
    Some(LegacyTransitionStateReconcileFleetProofToken { token, _permit: permit })
}

fn observe_legacy_transition_state_reconcile_fleet(expected_topology: &str) -> BoxFuture<'_, Option<BTreeMap<String, Uuid>>> {
    Box::pin(async move {
        #[cfg(all(test, feature = "test-util"))]
        if let Ok(observation) = LEGACY_RECONCILE_TEST_OBSERVATION.try_with(Clone::clone) {
            return Some(observation);
        }
        let notification_sys = get_global_notification_sys()?;
        let (peer_epochs, minimum_version) = timeout(
            REMOTE_VERSION_STATE_PROBE_TIMEOUT,
            notification_sys.probe_cross_pool_fence_fleet(expected_topology),
        )
        .await
        .ok()?
        .ok()?;
        let (_, _, _, reconcile_result) = cross_pool_fence_policy_results(peer_epochs, minimum_version);
        reconcile_result.ok()
    })
}

#[cfg(all(test, feature = "test-util"))]
tokio::task_local! {
    static LEGACY_RECONCILE_TEST_OBSERVATION: BTreeMap<String, Uuid>;
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn with_legacy_transition_state_fleet_proof_for_test<F: std::future::Future>(future: F) -> F::Output {
    struct Revoke;
    impl Drop for Revoke {
        fn drop(&mut self) {
            revoke_fleet_capability_proof(legacy_transition_state_reconcile_fleet_proof_slot());
        }
    }
    let topology = current_probe_topology().expect("test store topology");
    assert!(
        publish_fleet_capability_probe_result(
            legacy_transition_state_reconcile_fleet_proof_slot(),
            topology.as_str(),
            Ok(BTreeMap::new()),
            Instant::now(),
        )
        .is_none()
    );
    let _revoke = Revoke;
    let _remote_version = install_current_remote_version_state_fleet_proof_for_test();
    LEGACY_RECONCILE_TEST_OBSERVATION.scope(BTreeMap::new(), future).await
}

/// Revalidate the exact fleet generation captured by a reconcile token with a
/// fresh synchronous observation. Callers must await this before each
/// conditional metadata write and after the final strong readback.
pub fn legacy_transition_state_reconcile_fleet_proof_matches(
    proof: &LegacyTransitionStateReconcileFleetProofToken,
) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        let Some(expected_topology) = current_probe_topology() else {
            return false;
        };
        legacy_transition_state_reconcile_fleet_proof_matches_with_observer(
            legacy_transition_state_reconcile_fleet_proof_slot(),
            proof,
            expected_topology.as_str(),
            || observe_legacy_transition_state_reconcile_fleet(expected_topology.as_str()),
        )
        .await
    })
}

/// Final local check in the disk publication executor. The corresponding
/// counted permit remains owned until the filesystem operation has drained.
pub(crate) fn legacy_transition_state_reconcile_fleet_proof_current(
    proof: &LegacyTransitionStateReconcileFleetProofToken,
) -> bool {
    let Some(topology) = current_probe_topology() else { return false };
    let state = legacy_transition_state_reconcile_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    legacy_transition_state_reconcile_fleet_proof_matches_at(&state, proof, topology.as_str(), Instant::now())
}

pub fn acquire_ilm_recovery_export_fleet_proof() -> BoxFuture<'static, Option<IlmRecoveryExportFleetProofToken>> {
    Box::pin(async move {
        let expected_topology = current_probe_topology()?;
        let proof = {
            let state = ilm_recovery_export_fleet_proof_slot()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            acquire_ilm_recovery_export_fleet_proof_from(&state, expected_topology.as_str(), Instant::now())?
        };
        let observed = observe_ilm_recovery_export_fleet(expected_topology.as_str()).await?;
        let state = ilm_recovery_export_fleet_proof_slot()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ilm_recovery_export_fleet_proof_matches_observation_at(
            &state,
            &proof,
            expected_topology.as_str(),
            &observed,
            Instant::now(),
        )
        .then_some(proof)
    })
}

fn acquire_ilm_recovery_export_fleet_proof_from(
    state: &FleetCapabilityProofState,
    expected_topology: &str,
    now: Instant,
) -> Option<IlmRecoveryExportFleetProofToken> {
    let token = acquire_fleet_capability_proof_from(state, expected_topology, now)?;
    let permit = state.proof.as_ref()?.generation.try_acquire()?;
    Some(IlmRecoveryExportFleetProofToken { token, _permit: permit })
}

pub fn ilm_recovery_export_fleet_proof_matches(proof: &IlmRecoveryExportFleetProofToken) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        let Some(expected_topology) = current_probe_topology() else {
            return false;
        };
        {
            let state = ilm_recovery_export_fleet_proof_slot()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !ilm_recovery_export_fleet_proof_matches_at(&state, proof, expected_topology.as_str(), Instant::now()) {
                return false;
            }
        }
        let Some(observed) = observe_ilm_recovery_export_fleet(expected_topology.as_str()).await else {
            return false;
        };
        let state = ilm_recovery_export_fleet_proof_slot()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        ilm_recovery_export_fleet_proof_matches_observation_at(
            &state,
            proof,
            expected_topology.as_str(),
            &observed,
            Instant::now(),
        )
    })
}

pub fn ilm_recovery_export_topology_generation(proof: &IlmRecoveryExportFleetProofToken) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"rustfs-ilm-recovery-export-topology-v1\0");
    hasher.update(proof.token.topology_fingerprint.as_bytes());
    rustfs_utils::crypto::hex(hasher.finalize().as_slice())
}

pub fn ilm_recovery_export_member_epochs_sha256(proof: &IlmRecoveryExportFleetProofToken) -> String {
    let encoded = serde_json::to_vec(proof.token.peer_epochs.as_ref()).expect("member epoch map is JSON encodable");
    let mut hasher = Sha256::new();
    hasher.update(b"rustfs-ilm-recovery-export-members-v1\0");
    hasher.update(encoded);
    rustfs_utils::crypto::hex(hasher.finalize().as_slice())
}

pub fn ilm_recovery_export_local_process_epoch() -> Uuid {
    *ILM_RECOVERY_EXPORT_LOCAL_PROCESS_EPOCH
}

fn ilm_recovery_export_fleet_proof_matches_at(
    state: &FleetCapabilityProofState,
    proof: &IlmRecoveryExportFleetProofToken,
    expected_topology: &str,
    now: Instant,
) -> bool {
    proof._permit.generation.is_accepting()
        && fleet_capability_proof_matches_at(state, &proof.token, expected_topology, now)
        && state
            .proof
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(&current.generation, &proof._permit.generation))
}

fn ilm_recovery_export_fleet_proof_matches_observation_at(
    state: &FleetCapabilityProofState,
    proof: &IlmRecoveryExportFleetProofToken,
    expected_topology: &str,
    observed: &BTreeMap<String, Uuid>,
    now: Instant,
) -> bool {
    ilm_recovery_export_fleet_proof_matches_at(state, proof, expected_topology, now)
        && proof.token.peer_epochs.as_ref() == observed
}

fn observe_ilm_recovery_export_fleet(expected_topology: &str) -> BoxFuture<'_, Option<BTreeMap<String, Uuid>>> {
    Box::pin(async move {
        #[cfg(test)]
        {
            let state = ilm_recovery_export_fleet_proof_slot()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if fleet_capability_proof_valid_at(state.proof.as_ref(), expected_topology, Instant::now()) {
                return state.proof.as_ref().map(|proof| proof.peer_epochs.as_ref().clone());
            }
        }
        let notification_sys = get_global_notification_sys()?;
        timeout(
            REMOTE_VERSION_STATE_PROBE_TIMEOUT,
            notification_sys.probe_ilm_recovery_export_fleet(expected_topology),
        )
        .await
        .ok()?
        .ok()
    })
}

fn legacy_transition_state_reconcile_fleet_proof_matches_with_observer<'a, F, Fut>(
    slot: &'a std::sync::RwLock<FleetCapabilityProofState>,
    proof: &'a LegacyTransitionStateReconcileFleetProofToken,
    expected_topology: &'a str,
    observe: F,
) -> BoxFuture<'a, bool>
where
    F: FnOnce() -> Fut + Send + 'a,
    Fut: Future<Output = Option<BTreeMap<String, Uuid>>> + Send + 'a,
{
    Box::pin(async move {
        {
            let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
            if !legacy_transition_state_reconcile_fleet_proof_matches_at(&state, proof, expected_topology, Instant::now()) {
                return false;
            }
        }
        let Some(observed_peer_epochs) = observe().await else {
            return false;
        };
        let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        legacy_transition_state_reconcile_fleet_proof_matches_observation_at(
            &state,
            proof,
            expected_topology,
            &observed_peer_epochs,
            Instant::now(),
        )
    })
}

fn legacy_transition_state_reconcile_fleet_proof_matches_at(
    state: &FleetCapabilityProofState,
    proof: &LegacyTransitionStateReconcileFleetProofToken,
    expected_topology: &str,
    now: Instant,
) -> bool {
    proof._permit.generation.is_accepting()
        && fleet_capability_proof_matches_at(state, &proof.token, expected_topology, now)
        && state
            .proof
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(&current.generation, &proof._permit.generation))
}

fn legacy_transition_state_reconcile_fleet_proof_matches_observation_at(
    state: &FleetCapabilityProofState,
    proof: &LegacyTransitionStateReconcileFleetProofToken,
    expected_topology: &str,
    observed_peer_epochs: &BTreeMap<String, Uuid>,
    now: Instant,
) -> bool {
    legacy_transition_state_reconcile_fleet_proof_matches_at(state, proof, expected_topology, now)
        && proof.token.peer_epochs.as_ref() == observed_peer_epochs
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) fn tier_delete_journal_fleet_proof_has_inflight_for_test() -> bool {
    let state = tier_delete_journal_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.proof.as_ref().is_some_and(|proof| !proof.generation.is_drained())
        || state
            .draining_generation
            .as_ref()
            .is_some_and(|generation| !generation.is_drained())
}

fn stable_tier_delete_journal_topology_generation(topology_fingerprint: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"rustfs-tier-delete-journal-topology-v1\0");
    hasher.update(topology_fingerprint.as_bytes());
    rustfs_utils::crypto::hex(hasher.finalize().as_slice())
}

#[cfg(any(test, feature = "test-util"))]
pub(crate) fn install_cross_pool_fence_fleet_proof_for_test() {
    let topology = current_probe_topology()
        .map(|value| value.as_ref().clone())
        .unwrap_or_else(|| "pool-activation-test-topology".to_string());
    let _ = set_probe_topology_once(topology.clone());
    let mut state = cross_pool_fence_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let now = Instant::now();
    let proof = if !state.topology_conflict && fleet_capability_proof_valid_at(state.proof.as_ref(), &topology, now) {
        state.proof.clone()
    } else {
        Some(FleetCapabilityProof::new(
            topology.clone(),
            Arc::new(BTreeMap::new()),
            now + Duration::from_secs(60 * 60),
        ))
    };
    state.topology_conflict = false;
    state.proof = proof.clone();
    drop(state);
    {
        let mut quota_state = sharded_quota_fleet_proof_slot()
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        quota_state.topology_conflict = false;
        quota_state.proof = proof.as_ref().map(FleetCapabilityProof::with_fresh_generation);
    }
    let mut journal_state = tier_delete_journal_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    debug_assert!(
        journal_state
            .proof
            .as_ref()
            .is_none_or(|current| current.generation.is_drained())
    );
    journal_state.topology_conflict = false;
    journal_state.draining_generation = None;
    journal_state.proof = proof.as_ref().map(FleetCapabilityProof::with_fresh_generation);
    drop(journal_state);
    let mut decommission_state = decommission_target_fence_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    debug_assert!(
        decommission_state
            .proof
            .as_ref()
            .is_none_or(|current| current.generation.is_drained())
    );
    decommission_state.topology_conflict = false;
    decommission_state.draining_generation = None;
    decommission_state.proof = proof.as_ref().map(FleetCapabilityProof::with_fresh_generation);
    drop(decommission_state);
    let mut export_state = ilm_recovery_export_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !fleet_capability_proof_valid_at(export_state.proof.as_ref(), &topology, now) {
        debug_assert!(
            export_state
                .proof
                .as_ref()
                .is_none_or(|current| current.generation.is_drained())
        );
        export_state.topology_conflict = false;
        export_state.draining_generation = None;
        export_state.proof = proof.as_ref().map(FleetCapabilityProof::with_fresh_generation);
    }
}

#[cfg(any(test, feature = "test-util"))]
pub struct CrossPoolFenceFleetProofGuard {
    previous_proof: Option<FleetCapabilityProof>,
    previous_topology_conflict: bool,
    previous_journal_proof: Option<FleetCapabilityProof>,
    previous_journal_topology_conflict: bool,
    previous_decommission_proof: Option<FleetCapabilityProof>,
    previous_decommission_topology_conflict: bool,
}

#[cfg(any(test, feature = "test-util"))]
impl Drop for CrossPoolFenceFleetProofGuard {
    fn drop(&mut self) {
        let mut state = cross_pool_fence_fleet_proof_slot()
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.proof = self
            .previous_proof
            .take()
            .as_ref()
            .map(FleetCapabilityProof::with_fresh_generation);
        state.draining_generation = None;
        state.topology_conflict = self.previous_topology_conflict;
        drop(state);
        let mut journal_state = tier_delete_journal_fleet_proof_slot()
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        journal_state.proof = self
            .previous_journal_proof
            .take()
            .as_ref()
            .map(FleetCapabilityProof::with_fresh_generation);
        journal_state.draining_generation = None;
        journal_state.topology_conflict = self.previous_journal_topology_conflict;
        drop(journal_state);
        let mut decommission_state = decommission_target_fence_fleet_proof_slot()
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        decommission_state.proof = self
            .previous_decommission_proof
            .take()
            .as_ref()
            .map(FleetCapabilityProof::with_fresh_generation);
        decommission_state.draining_generation = None;
        decommission_state.topology_conflict = self.previous_decommission_topology_conflict;
    }
}

/// Temporarily revoke the test proof so activation paths can exercise their
/// fail-closed behavior without changing the process-wide topology binding.
#[cfg(any(test, feature = "test-util"))]
pub fn without_cross_pool_fence_fleet_proof_for_test() -> CrossPoolFenceFleetProofGuard {
    revoke_cross_pool_fence_fleet_proof_for_test(true)
}

/// Simulate peer unavailability while retaining the configured topology identity.
#[cfg(test)]
pub(crate) fn without_live_cross_pool_fence_fleet_proof_for_test() -> CrossPoolFenceFleetProofGuard {
    revoke_cross_pool_fence_fleet_proof_for_test(false)
}

#[cfg(any(test, feature = "test-util"))]
fn revoke_cross_pool_fence_fleet_proof_for_test(topology_conflict: bool) -> CrossPoolFenceFleetProofGuard {
    let mut state = cross_pool_fence_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut journal_state = tier_delete_journal_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut decommission_state = decommission_target_fence_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let guard = CrossPoolFenceFleetProofGuard {
        previous_proof: state.proof.clone(),
        previous_topology_conflict: state.topology_conflict,
        previous_journal_proof: journal_state.proof.clone(),
        previous_journal_topology_conflict: journal_state.topology_conflict,
        previous_decommission_proof: decommission_state.proof.clone(),
        previous_decommission_topology_conflict: decommission_state.topology_conflict,
    };
    if let Some(proof) = state.proof.take() {
        proof.generation.revoke();
        if !proof.generation.is_drained() {
            state.draining_generation = Some(proof.generation);
        }
    }
    state.topology_conflict |= topology_conflict;
    if let Some(proof) = journal_state.proof.take() {
        proof.generation.revoke();
        if !proof.generation.is_drained() {
            journal_state.draining_generation = Some(proof.generation);
        }
    }
    journal_state.topology_conflict |= topology_conflict;
    if let Some(proof) = decommission_state.proof.take() {
        proof.generation.revoke();
        if !proof.generation.is_drained() {
            decommission_state.draining_generation = Some(proof.generation);
        }
    }
    decommission_state.topology_conflict |= topology_conflict;
    guard
}

#[cfg(test)]
pub(crate) struct DecommissionTargetFenceFleetProofGuard {
    previous_proof: Option<FleetCapabilityProof>,
    previous_topology_conflict: bool,
}

#[cfg(test)]
impl Drop for DecommissionTargetFenceFleetProofGuard {
    fn drop(&mut self) {
        let mut state = decommission_target_fence_fleet_proof_slot()
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.proof = self
            .previous_proof
            .take()
            .as_ref()
            .map(FleetCapabilityProof::with_fresh_generation);
        state.draining_generation = None;
        state.topology_conflict = self.previous_topology_conflict;
    }
}

#[cfg(test)]
pub(crate) fn without_decommission_target_fence_fleet_proof_for_test() -> DecommissionTargetFenceFleetProofGuard {
    let mut state = decommission_target_fence_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let guard = DecommissionTargetFenceFleetProofGuard {
        previous_proof: state.proof.clone(),
        previous_topology_conflict: state.topology_conflict,
    };
    revoke_fleet_capability_proof_state(&mut state);
    state.topology_conflict = true;
    guard
}

#[cfg(any(test, feature = "test-util"))]
pub fn rotate_cross_pool_fence_fleet_proof_for_test() -> bool {
    let mut state = cross_pool_fence_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(current) = state.proof.as_ref() else {
        return false;
    };
    let proof = FleetCapabilityProof::new(
        current.topology_fingerprint.clone(),
        Arc::new(current.peer_epochs.as_ref().clone()),
        current.expires_at,
    );
    state.proof = Some(proof.clone());
    drop(state);
    let mut journal_state = tier_delete_journal_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    journal_state.topology_conflict = false;
    if let Some(previous) = journal_state.proof.take() {
        previous.generation.revoke();
        if !previous.generation.is_drained() {
            journal_state.draining_generation = Some(previous.generation);
        }
    }
    if journal_state
        .draining_generation
        .as_ref()
        .is_some_and(|generation| generation.is_drained())
    {
        journal_state.draining_generation = None;
    }
    if journal_state.draining_generation.is_none() {
        journal_state.proof = Some(proof.with_fresh_generation());
    }
    drop(journal_state);
    let mut decommission_state = decommission_target_fence_fleet_proof_slot()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    decommission_state.topology_conflict = false;
    revoke_fleet_capability_proof_state(&mut decommission_state);
    if decommission_state.draining_generation.is_none() {
        decommission_state.proof = Some(proof.with_fresh_generation());
    }
    true
}

fn fleet_capability_proof_matches(
    slot: &std::sync::RwLock<FleetCapabilityProofState>,
    proof: &FleetCapabilityProofToken,
) -> bool {
    let Some(expected_topology) = current_probe_topology() else {
        return false;
    };
    let state = slot.read().unwrap_or_else(std::sync::PoisonError::into_inner);
    fleet_capability_proof_matches_at(&state, proof, expected_topology.as_str(), Instant::now())
}

fn fleet_capability_proof_matches_at(
    state: &FleetCapabilityProofState,
    proof: &FleetCapabilityProofToken,
    expected_topology: &str,
    now: Instant,
) -> bool {
    !state.topology_conflict
        && state.proof.as_ref().is_some_and(|current| {
            current.topology_fingerprint == expected_topology
                && current.topology_fingerprint == proof.topology_fingerprint
                && Arc::ptr_eq(&current.peer_epochs, &proof.peer_epochs)
                && now < current.expires_at
        })
}

fn fleet_capability_proof_valid_at(proof: Option<&FleetCapabilityProof>, expected_topology: &str, now: Instant) -> bool {
    proof.is_some_and(|proof| proof.topology_fingerprint == expected_topology && now < proof.expires_at)
}

#[cfg(test)]
pub(crate) struct RemoteVersionStateFleetProofGuard;

#[cfg(test)]
impl Drop for RemoteVersionStateFleetProofGuard {
    fn drop(&mut self) {
        revoke_fleet_capability_proof(remote_version_state_fleet_proof_slot());
    }
}

#[cfg(test)]
pub(crate) fn install_remote_version_state_fleet_proof_for_test(topology_fingerprint: &str) -> RemoteVersionStateFleetProofGuard {
    match set_probe_topology_once(topology_fingerprint.to_string()) {
        Ok(()) => {}
        Err(_) if current_probe_topology().is_some_and(|current| current.as_str() == topology_fingerprint) => {}
        Err(_) => panic!("remote version state test topology is already bound to another fingerprint"),
    }
    let peer_epochs = BTreeMap::new();
    if let Some(err) = publish_fleet_capability_probe_result(
        remote_version_state_fleet_proof_slot(),
        topology_fingerprint,
        Ok(peer_epochs),
        Instant::now(),
    ) {
        panic!("test proof installation must not fail: {err}");
    }
    RemoteVersionStateFleetProofGuard
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) fn install_current_remote_version_state_fleet_proof_for_test() -> RemoteVersionStateFleetProofGuard {
    let topology =
        current_probe_topology().expect("the test store must bind its fleet topology before installing a writer proof");
    install_remote_version_state_fleet_proof_for_test(topology.as_str())
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct TransitionTransactionCompactionFleetProofGuard;

#[cfg(all(test, feature = "test-util"))]
impl Drop for TransitionTransactionCompactionFleetProofGuard {
    fn drop(&mut self) {
        revoke_fleet_capability_proof(transition_transaction_compaction_fleet_proof_slot());
    }
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) fn install_transition_transaction_compaction_fleet_proof_for_test(
    topology_fingerprint: &str,
) -> TransitionTransactionCompactionFleetProofGuard {
    let _ = set_probe_topology_once(topology_fingerprint.to_string());
    let effective_topology =
        current_probe_topology().expect("transition transaction compaction test topology should be initialized");
    if let Some(err) = publish_fleet_capability_probe_result(
        transition_transaction_compaction_fleet_proof_slot(),
        effective_topology.as_str(),
        Ok(BTreeMap::new()),
        Instant::now(),
    ) {
        panic!("test proof installation must not fail: {err}");
    }
    TransitionTransactionCompactionFleetProofGuard
}

fn insert_remote_version_state_peer(peer_epochs: &mut BTreeMap<String, Uuid>, peer: String, epoch: Uuid) -> Result<()> {
    if epoch.is_nil() || peer_epochs.values().any(|existing| *existing == epoch) || peer_epochs.insert(peer, epoch).is_some() {
        return Err(Error::other("remote version state capability peer identity is invalid"));
    }
    Ok(())
}

/// Authority for one MRF lifecycle format transition. The permit remains
/// owned by the publisher until every admitted disk operation has finished.
pub struct MrfLifecycleWriterFleetProofToken {
    token: FleetCapabilityProofToken,
    _permit: FleetCapabilityProofPermit,
    local_reader_max_format: u8,
    expires_at: Instant,
}

tokio::task_local! {
    static MRF_LIFECYCLE_PUBLICATION: Arc<MrfLifecycleWriterFleetProofToken>;
}

/// Carry one publication's authority into local disk executors. Native CAS
/// workers retain the same permit after an async timeout or cancellation.
pub fn with_mrf_lifecycle_writer_fleet_proof<'a, F: std::future::Future + Send + 'a>(
    proof: Arc<MrfLifecycleWriterFleetProofToken>,
    future: F,
) -> BoxFuture<'a, F::Output> {
    Box::pin(async move { MRF_LIFECYCLE_PUBLICATION.scope(proof, future).await })
}

pub(crate) fn current_mrf_lifecycle_publication() -> Option<Arc<MrfLifecycleWriterFleetProofToken>> {
    MRF_LIFECYCLE_PUBLICATION.try_with(Arc::clone).ok()
}

pub fn mrf_lifecycle_writer_fleet_proof_current(proof: &MrfLifecycleWriterFleetProofToken) -> bool {
    let Some(topology) = configured_fleet_topology_fingerprint_shared() else {
        return false;
    };
    let state = mrf_lifecycle_writer_fleet_proof_slot()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    mrf_lifecycle_writer_fleet_proof_matches_at(&state, proof, topology.as_str(), Instant::now())
}

fn mrf_lifecycle_writer_fleet_proof_slot() -> &'static std::sync::RwLock<FleetCapabilityProofState> {
    MRF_LIFECYCLE_WRITER_FLEET_PROOF.get_or_init(|| std::sync::RwLock::new(FleetCapabilityProofState::default()))
}

pub fn mrf_lifecycle_reader_local_process_epoch() -> Uuid {
    *MRF_LIFECYCLE_READER_LOCAL_PROCESS_EPOCH
}

/// The caller supplies its decoder's actual maximum, not a deployment setting.
/// Operator opt-in and rollback qualification remain the caller's responsibility.
pub fn acquire_mrf_lifecycle_writer_fleet_proof(
    local_reader_max_format: u8,
) -> BoxFuture<'static, Option<MrfLifecycleWriterFleetProofToken>> {
    Box::pin(async move {
        let expected_topology = configured_fleet_topology_fingerprint_shared()?;
        let observed_at = Instant::now();
        let observed = observe_mrf_lifecycle_reader_fleet(expected_topology.as_str(), local_reader_max_format).await;
        if publish_fleet_capability_probe_result(
            mrf_lifecycle_writer_fleet_proof_slot(),
            expected_topology.as_str(),
            observed,
            observed_at,
        )
        .is_some()
        {
            return None;
        }
        let state = mrf_lifecycle_writer_fleet_proof_slot()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        acquire_mrf_lifecycle_writer_fleet_proof_from(&state, expected_topology.as_str(), local_reader_max_format, Instant::now())
    })
}

fn acquire_mrf_lifecycle_writer_fleet_proof_from(
    state: &FleetCapabilityProofState,
    expected_topology: &str,
    local_reader_max_format: u8,
    now: Instant,
) -> Option<MrfLifecycleWriterFleetProofToken> {
    if local_reader_max_format < MRF_LIFECYCLE_WRITER_FORMAT_VERSION {
        return None;
    }
    let token = acquire_fleet_capability_proof_from(state, expected_topology, now)?;
    let permit = state.proof.as_ref()?.generation.try_acquire()?;
    Some(MrfLifecycleWriterFleetProofToken {
        token,
        _permit: permit,
        local_reader_max_format,
        expires_at: state.proof.as_ref()?.expires_at,
    })
}

fn mrf_lifecycle_writer_fleet_proof_matches_at(
    state: &FleetCapabilityProofState,
    proof: &MrfLifecycleWriterFleetProofToken,
    expected_topology: &str,
    now: Instant,
) -> bool {
    now < proof.expires_at
        && proof._permit.generation.is_accepting()
        && fleet_capability_proof_matches_at(state, &proof.token, expected_topology, now)
        && state
            .proof
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(&current.generation, &proof._permit.generation))
}

/// Reobserve every member before a manifest commit. No proof-slot lock is held
/// during network I/O, and any failed or changed observation revokes admission.
pub fn mrf_lifecycle_writer_fleet_proof_matches(proof: &MrfLifecycleWriterFleetProofToken) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        let Some(expected_topology) = configured_fleet_topology_fingerprint_shared() else {
            return false;
        };
        {
            let state = mrf_lifecycle_writer_fleet_proof_slot()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !mrf_lifecycle_writer_fleet_proof_matches_at(&state, proof, expected_topology.as_str(), Instant::now()) {
                return false;
            }
        }
        let observed = observe_mrf_lifecycle_reader_fleet(expected_topology.as_str(), proof.local_reader_max_format).await;
        let mut state = mrf_lifecycle_writer_fleet_proof_slot()
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !observed.is_ok_and(|observed| observed == *proof.token.peer_epochs) {
            revoke_fleet_capability_proof_state(&mut state);
            return false;
        }
        mrf_lifecycle_writer_fleet_proof_matches_at(&state, proof, expected_topology.as_str(), Instant::now())
    })
}

fn observe_mrf_lifecycle_reader_fleet(
    topology_fingerprint: &str,
    local_reader_max_format: u8,
) -> BoxFuture<'_, Result<BTreeMap<String, Uuid>>> {
    Box::pin(async move {
        let notification_sys =
            get_global_notification_sys().ok_or_else(|| Error::other("MRF lifecycle reader fleet is not initialized"))?;
        timeout(
            REMOTE_VERSION_STATE_PROBE_TIMEOUT,
            notification_sys.probe_mrf_lifecycle_reader_fleet(topology_fingerprint, local_reader_max_format),
        )
        .await
        .map_err(|_| Error::other("MRF lifecycle reader fleet probe timed out"))?
    })
}

fn mrf_lifecycle_reader_epoch_map(
    expected_remote_members: &[String],
    local_member: String,
    local_reader_max_format: u8,
    remote_readers: Vec<(String, u8, Uuid)>,
) -> Result<BTreeMap<String, Uuid>> {
    if local_member.trim().is_empty() || local_reader_max_format < MRF_LIFECYCLE_WRITER_FORMAT_VERSION {
        return Err(Error::other("MRF lifecycle local reader does not support the writer format"));
    }
    let mut peer_epochs = BTreeMap::new();
    insert_remote_version_state_peer(&mut peer_epochs, local_member.clone(), mrf_lifecycle_reader_local_process_epoch())?;
    for (member, maximum_format, epoch) in remote_readers {
        if maximum_format < MRF_LIFECYCLE_WRITER_FORMAT_VERSION {
            return Err(Error::other("MRF lifecycle peer reader does not support the writer format"));
        }
        insert_remote_version_state_peer(&mut peer_epochs, member, epoch)?;
    }
    validate_capability_fleet_members(expected_remote_members, &local_member, &peer_epochs)?;
    Ok(peer_epochs)
}

pub fn start_remote_version_state_fleet_probe(topology_fingerprint: String) {
    if set_probe_topology_once(topology_fingerprint.clone()).is_err() {
        if current_probe_topology().as_deref().map(String::as_str) != Some(topology_fingerprint.as_str()) {
            for slot in all_fleet_capability_proof_slots() {
                mark_fleet_capability_topology_conflict(slot);
            }
        }
        return;
    }

    tokio::spawn(async move {
        let mut notification_sys_unavailable_logged = false;
        let mut consecutive_degraded: u32 = 0;
        let mut initial_large_fleet_stagger_done = false;
        loop {
            let Some(active_topology) = current_probe_topology() else {
                revoke_all_fleet_capability_proofs();
                consecutive_degraded = 0;
                let _ = timeout(REMOTE_VERSION_STATE_PROBE_BOOTSTRAP_INTERVAL, NOTIFICATION_SYS_PUBLISHED.notified()).await;
                continue;
            };
            let topology_fingerprint = active_topology.as_ref();
            let Some(notification_sys) = get_global_notification_sys() else {
                // Startup publishes the notification system after this probe
                // is started. Stay failed closed, but retry on the bootstrap
                // cadence so a single node gains its capabilities as soon as
                // the system appears instead of one full probe interval later.
                revoke_all_fleet_capability_proofs();
                if !notification_sys_unavailable_logged {
                    notification_sys_unavailable_logged = true;
                    debug!(
                        event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                        state = "waiting_for_notification_system",
                        "notification capability probe"
                    );
                }
                let _ = timeout(REMOTE_VERSION_STATE_PROBE_BOOTSTRAP_INTERVAL, NOTIFICATION_SYS_PUBLISHED.notified()).await;
                continue;
            };
            notification_sys_unavailable_logged = false;
            let peer_count = notification_sys.peer_clients.len();
            let large_fleet = peer_count >= LARGE_FLEET_CAPABILITY_PROBE_PEER_THRESHOLD;
            if large_fleet && !initial_large_fleet_stagger_done {
                initial_large_fleet_stagger_done = true;
                // Desynchronize large-cluster fleet probes across nodes so all
                // peers do not issue O(N^2) HealControl sweeps in lockstep at boot.
                sleep(large_fleet_probe_jitter(15_000)).await;
            }
            let probe_timeout = fleet_capability_probe_timeout(peer_count);
            let remote_version_state_probe = async {
                timeout(probe_timeout, notification_sys.probe_remote_version_state_fleet(topology_fingerprint))
                    .await
                    .unwrap_or_else(|_| Err(Error::other("remote version state fleet capability probe timed out")))
            };
            let cross_pool_fence_probe = async {
                timeout(probe_timeout, notification_sys.probe_cross_pool_fence_fleet(topology_fingerprint))
                    .await
                    .unwrap_or_else(|_| Err(Error::other("cross-pool fence fleet capability probe timed out")))
            };
            let recovery_export_probe = async {
                timeout(probe_timeout, notification_sys.probe_ilm_recovery_export_fleet(topology_fingerprint))
                    .await
                    .unwrap_or_else(|_| Err(Error::other("ILM recovery export fleet capability probe timed out")))
            };
            let transition_transaction_compaction_probe = async {
                timeout(
                    probe_timeout,
                    notification_sys.probe_transition_transaction_compaction_fleet(topology_fingerprint),
                )
                .await
                .unwrap_or_else(|_| Err(Error::other("transition transaction compaction fleet capability probe timed out")))
            };
            let (result, fence_probe, recovery_export_result, transition_transaction_compaction_result) = if large_fleet {
                // On large clusters, execute the four fleet sweeps sequentially
                // (each with bounded peer concurrency) instead of firing 4*N
                // simultaneous HealControl RPCs per node.
                let fence_probe = cross_pool_fence_probe.await;
                let result = remote_version_state_probe.await;
                let recovery_export_result = recovery_export_probe.await;
                let transition_transaction_compaction_result = transition_transaction_compaction_probe.await;
                (result, fence_probe, recovery_export_result, transition_transaction_compaction_result)
            } else {
                tokio::join!(
                    remote_version_state_probe,
                    cross_pool_fence_probe,
                    recovery_export_probe,
                    transition_transaction_compaction_probe
                )
            };
            let quota_result = match &fence_probe {
                Ok((peers, minimum_version)) => sharded_quota_policy(peers.clone(), *minimum_version),
                Err(err) => Err(Error::other(err.to_string())),
            };
            let (fence_result, journal_result, decommission_target_fence_result, reconcile_result) = match fence_probe {
                Ok((peer_epochs, minimum_version)) => cross_pool_fence_policy_results(peer_epochs, minimum_version),
                Err(err) => {
                    let message = err.to_string();
                    (
                        Err(Error::other(message.clone())),
                        Err(Error::other(message.clone())),
                        Err(Error::other(message.clone())),
                        Err(Error::other(message)),
                    )
                }
            };
            let topology_conflict = remote_version_state_fleet_proof_slot()
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .topology_conflict;
            if topology_conflict {
                revoke_all_fleet_capability_proofs();
            } else if let Some(err) = publish_fleet_capability_probe_result(
                remote_version_state_fleet_proof_slot(),
                topology_fingerprint,
                result,
                Instant::now(),
            ) {
                debug!(error = %err, "remote version state fleet capability probe failed closed");
            }
            if !topology_conflict
                && let Some(err) = publish_fleet_capability_probe_result(
                    cross_pool_fence_fleet_proof_slot(),
                    topology_fingerprint,
                    fence_result,
                    Instant::now(),
                )
            {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    capability = "cross_pool_fence",
                    state = "failed_closed",
                    error = %err,
                    "notification capability probe"
                );
            }
            if !topology_conflict
                && let Some(err) = publish_fleet_capability_probe_result(
                    ilm_recovery_export_fleet_proof_slot(),
                    topology_fingerprint,
                    recovery_export_result,
                    Instant::now(),
                )
            {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    capability = "ilm_recovery_export_v1",
                    state = "failed_closed",
                    error = %err,
                    "notification capability probe"
                );
            }
            if !topology_conflict
                && let Some(err) = publish_fleet_capability_probe_result(
                    transition_transaction_compaction_fleet_proof_slot(),
                    topology_fingerprint,
                    transition_transaction_compaction_result,
                    Instant::now(),
                )
            {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    capability = "transition_transaction_compaction_v1",
                    state = "failed_closed",
                    error = %err,
                    "notification capability probe"
                );
            }
            if !topology_conflict
                && let Some(err) = publish_fleet_capability_probe_result(
                    tier_delete_journal_fleet_proof_slot(),
                    topology_fingerprint,
                    journal_result,
                    Instant::now(),
                )
            {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    capability = "tier_delete_journal_v6_policy",
                    state = "failed_closed",
                    error = %err,
                    "notification capability probe"
                );
            }
            if !topology_conflict
                && let Some(err) = publish_fleet_capability_probe_result(
                    decommission_target_fence_fleet_proof_slot(),
                    topology_fingerprint,
                    decommission_target_fence_result,
                    Instant::now(),
                )
            {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    capability = "decommission_target_fence_v2",
                    state = "failed_closed",
                    error = %err,
                    "notification capability probe"
                );
            }
            if !topology_conflict
                && let Some(err) = publish_fleet_capability_probe_result(
                    legacy_transition_state_reconcile_fleet_proof_slot(),
                    topology_fingerprint,
                    reconcile_result,
                    Instant::now(),
                )
            {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    capability = "legacy_transition_state_reconcile_v1",
                    state = "failed_closed",
                    error = %err,
                    "notification capability probe"
                );
            }
            if !topology_conflict {
                let _ = publish_fleet_capability_probe_result(
                    sharded_quota_fleet_proof_slot(),
                    topology_fingerprint,
                    quota_result,
                    Instant::now(),
                );
            }
            let probe_degraded = topology_conflict
                || decommission_target_fence_fleet_proof_slot()
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .proof
                    .is_none();
            if probe_degraded {
                consecutive_degraded = consecutive_degraded.saturating_add(1);
            } else {
                consecutive_degraded = 0;
            }
            let sleep_interval = if probe_degraded {
                let base = fleet_capability_degraded_retry_delay(peer_count, consecutive_degraded);
                if large_fleet {
                    base + large_fleet_probe_jitter(5_000)
                } else {
                    base
                }
            } else {
                let base = fleet_capability_probe_interval(peer_count);
                if large_fleet {
                    base + large_fleet_probe_jitter(15_000)
                } else {
                    base
                }
            };
            if large_fleet && probe_degraded {
                // Honor exponential backoff while degraded on large fleets so
                // startup readiness warmups calling `trigger_fleet_capability_probe_refresh()`
                // cannot turn this loop into a tight 250ms O(N^2) HealControl storm,
                // while still waking promptly if a live topology reload changes the fingerprint.
                let min_cooldown = Duration::from_secs(2).min(sleep_interval);
                sleep(min_cooldown).await;
                let remaining = sleep_interval.saturating_sub(min_cooldown);
                if !remaining.is_zero() {
                    let deadline = tokio::time::Instant::now() + remaining;
                    loop {
                        if current_probe_topology().as_deref() != Some(&active_topology) {
                            break;
                        }
                        let now = tokio::time::Instant::now();
                        if now >= deadline {
                            break;
                        }
                        if timeout(deadline - now, NOTIFICATION_SYS_PUBLISHED.notified()).await.is_err() {
                            break;
                        }
                        if current_probe_topology().as_deref() != Some(&active_topology) {
                            break;
                        }
                    }
                }
            } else {
                let _ = timeout(sleep_interval, NOTIFICATION_SYS_PUBLISHED.notified()).await;
            }
        }
    });
}

/// Immediately wake the fleet capability probe loop (for example, once all peers
/// have committed a live pool topology hot-reload).
pub fn trigger_fleet_capability_probe_refresh() {
    NOTIFICATION_SYS_PUBLISHED.notify_one();
    DIRECTORY_WRITER_PROBE_WAKE.notify_one();
}

/// Returns whether this node currently holds a valid fleet capability proof for
/// cross-pool decommission target fencing on the active topology.
pub fn has_decommission_target_fence_fleet_proof() -> bool {
    acquire_decommission_target_fence_fleet_proof().is_some()
}

pub fn new_global_notification_sys(eps: EndpointServerPools) -> BoxFuture<'static, Result<()>> {
    Box::pin(async move {
        if GLOBAL_NOTIFICATION_SYS.load().is_none() {
            GLOBAL_NOTIFICATION_SYS.store(Some(Arc::new(NotificationSys::new(eps).await)));
            // `notify_one` stores a permit, so a probe that checks availability
            // just before this publication still wakes without losing the signal.
            NOTIFICATION_SYS_PUBLISHED.notify_one();
            DIRECTORY_WRITER_PROBE_WAKE.notify_one();
        }
        Ok(())
    })
}

/// Atomically replace the global notification system during a live pool
/// topology hot-reload, optionally updating the active fleet probe topology
/// fingerprint and waking the fleet capability probe immediately.
pub fn replace_global_notification_sys(
    eps: EndpointServerPools,
    topology_fingerprint: Option<String>,
) -> BoxFuture<'static, Arc<NotificationSys>> {
    Box::pin(async move {
        let next = Arc::new(NotificationSys::new(eps).await);
        GLOBAL_NOTIFICATION_SYS.store(Some(next.clone()));
        if let Some(fingerprint) = topology_fingerprint {
            replace_remote_version_state_probe_topology(fingerprint);
        } else {
            NOTIFICATION_SYS_PUBLISHED.notify_one();
            DIRECTORY_WRITER_PROBE_WAKE.notify_one();
        }
        next
    })
}

// Owned handle rather than `&'static` (backlog#1052 S3): per-server contexts
// need to hold their own notification system, which a process-lifetime
// borrow cannot express.
pub fn get_global_notification_sys() -> Option<Arc<NotificationSys>> {
    GLOBAL_NOTIFICATION_SYS.load_full()
}

pub struct NotificationSys {
    pub peer_clients: Vec<Option<PeerRestClient>>,
    pub all_peer_clients: Vec<Option<PeerRestClient>>,
    peer_topology_hosts: Vec<String>,
    peer_admin_caches: Vec<Mutex<PeerAdminCache>>,
    tier_config_reload_workers: Arc<Mutex<TierConfigReloadWorkers>>,
}

impl NotificationSys {
    /// Policy advertised by the node RPC and included in the local fleet minimum.
    pub const CROSS_POOL_FENCE_POLICY_VERSION: u32 = LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION;
    pub const DIRECTORY_WRITER_VERSION: u32 = DIRECTORY_WRITER_POLICY_SUPPORTED_VERSION;

    /// Only the configured Express service drives this proof. It has a
    /// distinct challenge and timeout, so older peers do not change the
    /// response or delay proof publication for normal S3 operations.
    pub async fn run_directory_writer_probe(local_zones: impl Fn() -> Option<[u8; 32]> + Send + Sync) {
        let mut staggered = false;
        let mut consecutive_degraded: u32 = 0;
        loop {
            let (Some(topology), Some(sys)) = (current_probe_topology(), get_global_notification_sys()) else {
                let _ = timeout(REMOTE_VERSION_STATE_PROBE_BOOTSTRAP_INTERVAL, DIRECTORY_WRITER_PROBE_WAKE.notified()).await;
                continue;
            };
            let n = sys.peer_clients.len();
            if n >= LARGE_FLEET_CAPABILITY_PROBE_PEER_THRESHOLD && !staggered {
                staggered = true;
                let _ = timeout(large_fleet_probe_jitter(15_000), DIRECTORY_WRITER_PROBE_WAKE.notified()).await;
                continue;
            }
            let mut result = if let Some(zones) = local_zones() {
                timeout(fleet_capability_probe_timeout(n), sys.probe_directory_writers(&topology, zones))
                    .await
                    .unwrap_or_else(|_| Err(Error::other("Directory writer capability timed out")))
            } else {
                Err(Error::other("Local S3 Express zone mapping unavailable"))
            };
            // Cushion a single transient RPC glitch when a valid unexpired proof already exists:
            // re-probe once immediately before revoking so brief network blips do not cause 503 drops,
            // while genuine peer loss, version downgrade, or zone mismatch still revokes within ~200ms.
            if directory_writer_policy_result(&result).is_err()
                && let Some(zones) = local_zones()
            {
                let had_valid_proof = {
                    let state = directory_writer_fleet_proof_slot()
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    acquire_fleet_capability_proof_from(&state, topology.as_str(), Instant::now()).is_some()
                };
                if had_valid_proof {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    result = timeout(fleet_capability_probe_timeout(n), sys.probe_directory_writers(&topology, zones))
                        .await
                        .unwrap_or_else(|_| Err(Error::other("Directory writer capability timed out")));
                }
            }
            if !current_probe_topology().is_some_and(|t| Arc::ptr_eq(&t, &topology))
                || !get_global_notification_sys().is_some_and(|current| Arc::ptr_eq(&current, &sys))
            {
                continue;
            }
            let (error, recovered) = publish_directory_writer_probe_result(
                directory_writer_fleet_proof_slot(),
                &topology,
                directory_writer_policy_result(&result),
                Instant::now(),
            );
            if recovered {
                crate::runtime::directory_recovery::HINTS.signal();
            }
            let delay = if let Some(err) = error {
                consecutive_degraded = consecutive_degraded.saturating_add(1);
                debug!(error = %err, consecutive_degraded, "S3 Express directory writer capability unavailable");
                fleet_capability_degraded_retry_delay(n, consecutive_degraded)
            } else {
                consecutive_degraded = 0;
                fleet_capability_probe_interval(n)
            };
            drop(sys);
            let _ = timeout(delay, DIRECTORY_WRITER_PROBE_WAKE.notified()).await;
        }
    }

    async fn probe_directory_writers(&self, topology: &str, zones: [u8; 32]) -> Result<(BTreeMap<String, Uuid>, u32)> {
        if self.peer_clients.len() != self.peer_topology_hosts.len() {
            return Err(Error::other("Directory writer fleet membership is incomplete"));
        }
        let results = stream::iter(0..self.peer_clients.len())
            .map(|idx| async move {
                let client = self.peer_clients[idx]
                    .as_ref()
                    .ok_or_else(|| Error::other("Directory writer peer is unreachable"))?;
                client.probe_directory_writer(topology.to_owned(), zones).await
            })
            .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        storage_policy_fleet_result(results, DIRECTORY_WRITER_POLICY_SUPPORTED_VERSION)
    }

    pub fn new(eps: EndpointServerPools) -> BoxFuture<'static, Self> {
        Box::pin(async move {
            let expected_remote_hosts = eps
                .peer_grid_host_slots_sorted()
                .into_iter()
                .filter_map(|(peer, _, is_local)| (!is_local).then_some(peer))
                .collect::<Vec<_>>();
            let (peer_clients, all_peer_clients, peer_topology_hosts) = PeerRestClient::new_clients_with_topology(eps).await;
            let peer_topology_hosts = if peer_topology_hosts.is_empty() {
                expected_remote_hosts
            } else {
                peer_topology_hosts
            };
            let peer_admin_caches = (0..peer_clients.len()).map(|_| Mutex::new(PeerAdminCache::new())).collect();
            Self {
                peer_clients,
                all_peer_clients,
                peer_topology_hosts,
                peer_admin_caches,
                tier_config_reload_workers: Default::default(),
            }
        })
    }

    fn probe_remote_version_state_fleet<'a>(
        &'a self,
        topology_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<BTreeMap<String, Uuid>>> {
        Box::pin(async move {
            if self.peer_clients.len() != self.peer_topology_hosts.len() {
                return Err(Error::other("remote version state capability fleet membership is incomplete"));
            }
            let mut peer_epochs = BTreeMap::new();
            let results = stream::iter(0..self.peer_clients.len())
                .map(|idx| async move {
                    let client = self.peer_clients[idx]
                        .as_ref()
                        .ok_or_else(|| Error::other("remote version state capability peer is unreachable"))?;
                    client.probe_remote_version_state(topology_fingerprint.to_string()).await
                })
                .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            for result in results {
                let (peer, epoch) = result?;
                insert_remote_version_state_peer(&mut peer_epochs, peer, epoch)?;
            }
            Ok(peer_epochs)
        })
    }

    fn probe_restore_copyback_fleet<'a>(
        &'a self,
        topology_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<BTreeMap<String, Uuid>>> {
        Box::pin(async move {
            if self.peer_clients.len() != self.peer_topology_hosts.len() {
                return Err(Error::other("restore copy-back capability fleet membership is incomplete"));
            }
            let mut peer_epochs = BTreeMap::new();
            let results = stream::iter(0..self.peer_clients.len())
                .map(|idx| async move {
                    let client = self.peer_clients[idx]
                        .as_ref()
                        .ok_or_else(|| Error::other("restore copy-back capability peer is unreachable"))?;
                    client
                        .probe_restore_copyback_capability(topology_fingerprint.to_string())
                        .await
                })
                .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            for result in results {
                let (peer, epoch) = result?;
                insert_remote_version_state_peer(&mut peer_epochs, peer, epoch)?;
            }
            let expected = self.peer_topology_hosts.iter().cloned().collect::<BTreeSet<_>>();
            if expected.len() != self.peer_topology_hosts.len() || peer_epochs.keys().ne(expected.iter()) {
                return Err(Error::other("restore copy-back capability fleet membership does not match topology"));
            }
            Ok(peer_epochs)
        })
    }

    fn probe_transition_transaction_compaction_fleet<'a>(
        &'a self,
        topology_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<BTreeMap<String, Uuid>>> {
        Box::pin(async move {
            if self.peer_clients.len() != self.peer_topology_hosts.len() {
                return Err(Error::other(
                    "transition transaction compaction capability fleet membership is incomplete",
                ));
            }
            let mut peer_epochs = BTreeMap::new();
            let results = stream::iter(0..self.peer_clients.len())
                .map(|idx| async move {
                    let client = self.peer_clients[idx]
                        .as_ref()
                        .ok_or_else(|| Error::other("transition transaction compaction capability peer is unreachable"))?;
                    client
                        .probe_transition_transaction_compaction(topology_fingerprint.to_string())
                        .await
                })
                .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            for result in results {
                let (peer, epoch) = result?;
                insert_remote_version_state_peer(&mut peer_epochs, peer, epoch)?;
            }
            Ok(peer_epochs)
        })
    }

    fn probe_cross_pool_fence_fleet<'a>(
        &'a self,
        topology_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<(BTreeMap<String, Uuid>, u32)>> {
        Box::pin(async move {
            if self.peer_clients.len() != self.peer_topology_hosts.len() {
                return Err(Error::other("cross-pool fence capability fleet membership is incomplete"));
            }
            let results = stream::iter(0..self.peer_clients.len())
                .map(|idx| async move {
                    let client = self.peer_clients[idx]
                        .as_ref()
                        .ok_or_else(|| Error::other("cross-pool fence capability peer is unreachable"))?;
                    client.probe_cross_pool_fence(topology_fingerprint.to_string()).await
                })
                .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            cross_pool_fence_fleet_result(results)
        })
    }

    fn probe_mrf_lifecycle_reader_fleet<'a>(
        &'a self,
        topology_fingerprint: &'a str,
        local_reader_max_format: u8,
    ) -> BoxFuture<'a, Result<BTreeMap<String, Uuid>>> {
        Box::pin(async move {
            if self.peer_clients.len() != self.peer_topology_hosts.len() {
                return Err(Error::other("MRF lifecycle reader fleet membership is incomplete"));
            }
            let local_member = runtime_sources::local_node_name().await;
            let readers = stream::iter(0..self.peer_clients.len())
                .map(|idx| async move {
                    let client = self.peer_clients[idx]
                        .as_ref()
                        .ok_or_else(|| Error::other("MRF lifecycle reader peer is unreachable"))?;
                    client.probe_mrf_lifecycle_reader(topology_fingerprint.to_string()).await
                })
                .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>>>()?;
            mrf_lifecycle_reader_epoch_map(&self.peer_topology_hosts, local_member, local_reader_max_format, readers)
        })
    }

    fn probe_ilm_recovery_export_fleet<'a>(
        &'a self,
        topology_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<BTreeMap<String, Uuid>>> {
        Box::pin(async move {
            if self.peer_clients.len() != self.peer_topology_hosts.len() {
                return Err(Error::other("ILM recovery export capability fleet membership is incomplete"));
            }
            let local_member = runtime_sources::local_node_name().await;
            if local_member.trim().is_empty() {
                return Err(Error::other("ILM recovery export local member identity is unavailable"));
            }
            let mut peer_epochs = BTreeMap::new();
            insert_remote_version_state_peer(&mut peer_epochs, local_member.clone(), ilm_recovery_export_local_process_epoch())?;
            let results = stream::iter(0..self.peer_clients.len())
                .map(|idx| async move {
                    let client = self.peer_clients[idx]
                        .as_ref()
                        .ok_or_else(|| Error::other("ILM recovery export capability peer is unreachable"))?;
                    client.probe_ilm_recovery_export(topology_fingerprint.to_string()).await
                })
                .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            for result in results {
                let (peer, epoch) = result?;
                insert_remote_version_state_peer(&mut peer_epochs, peer, epoch)?;
            }
            validate_capability_fleet_members(&self.peer_topology_hosts, &local_member, &peer_epochs)?;
            Ok(peer_epochs)
        })
    }
}

fn validate_capability_fleet_members(
    expected_remote_members: &[String],
    local_member: &str,
    observed: &BTreeMap<String, Uuid>,
) -> Result<()> {
    let expected = expected_remote_members
        .iter()
        .cloned()
        .chain(std::iter::once(local_member.to_string()))
        .collect::<BTreeSet<_>>();
    if expected.len() != expected_remote_members.len().saturating_add(1) || observed.keys().ne(expected.iter()) {
        return Err(Error::other("fleet capability membership does not match topology"));
    }
    Ok(())
}

/// Rolling tier activity summed over every cluster member that answered, with
/// the reporting coverage behind the sum.
///
/// The coverage is part of the result rather than a log line: a sum over a
/// subset of the cluster is not a cluster total, and a caller that renders it
/// as one is the defect this type exists to prevent.
pub struct ClusterTierDailyStats {
    pub stats: DailyAllTierStats,
    /// Members whose rolling day is included, always at least this node.
    pub nodes_reporting: usize,
    /// Members this deployment expects to hear from, including this node.
    pub nodes_expected: usize,
    /// Members that could not be asked, could not answer, or answered with a
    /// ring this build refuses to merge. Sorted, and named by grid host.
    pub unavailable_nodes: Vec<String>,
}

impl ClusterTierDailyStats {
    pub fn is_complete(&self) -> bool {
        self.unavailable_nodes.is_empty() && self.nodes_reporting == self.nodes_expected
    }
}

/// Fold one member's rolling day into the running cluster total.
///
/// Merging (rather than adding totals) ages each member's ring to the newer
/// clock first, so a member that stopped transitioning yesterday contributes
/// only the hours still inside the rolling day.
fn merge_tier_daily_stats(into: &mut DailyAllTierStats, from: DailyAllTierStats) {
    for (tier, stats) in from {
        match into.remove(&tier) {
            Some(existing) => {
                into.insert(tier, existing.merge(stats));
            }
            None => {
                into.insert(tier, stats);
            }
        }
    }
}

impl NotificationSys {
    /// Sum this node's rolling tier activity with every reachable peer's.
    ///
    /// Each node records only the transitions it completed itself, so the sum
    /// is a cluster total and a retried transition is counted once, by the
    /// node that finally committed it. Peers are probed concurrently under a
    /// per-peer deadline so one black-holed member cannot hold the admin
    /// request open.
    pub fn tier_daily_stats(&self, local: DailyAllTierStats) -> BoxFuture<'_, ClusterTierDailyStats> {
        Box::pin(async move {
            let mut stats = local;
            let nodes_expected = self.peer_clients.len() + 1;
            let mut nodes_reporting = 1;
            let mut unavailable_nodes = Vec::new();

            let mut probes = Vec::with_capacity(self.peer_clients.len());
            for (idx, client) in self.peer_clients.iter().enumerate() {
                let host = self.tier_daily_stats_peer_host(idx, client.as_ref());
                probes.push(async move {
                    let Some(client) = client.as_ref() else {
                        return (host, Err(Error::other("peer is not reachable")));
                    };
                    // The peer is already named by the caller's `peer` log field
                    // and by `unavailable_nodes`, so the deadline is reported as
                    // the typed variant rather than a formatted fragment.
                    let result = timeout(TIER_DAILY_STATS_PROBE_TIMEOUT, client.tier_daily_stats())
                        .await
                        .unwrap_or(Err(Error::Timeout));
                    (host, result)
                });
            }

            for (host, result) in join_all(probes).await {
                match result {
                    Ok(peer_stats) => {
                        nodes_reporting += 1;
                        merge_tier_daily_stats(&mut stats, peer_stats);
                    }
                    Err(err) => {
                        warn!(
                            event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                            peer = host,
                            error = %err,
                            "tier daily stats peer did not report"
                        );
                        unavailable_nodes.push(host);
                    }
                }
            }

            unavailable_nodes.sort();
            ClusterTierDailyStats {
                stats,
                nodes_reporting,
                nodes_expected,
                unavailable_nodes,
            }
        })
    }

    /// Name a peer slot even when no client was ever built for it, so an
    /// unreachable member is reported by host instead of disappearing.
    fn tier_daily_stats_peer_host(&self, idx: usize, client: Option<&PeerRestClient>) -> String {
        if let Some(client) = client {
            return client.grid_host.clone();
        }
        self.peer_topology_hosts
            .get(idx)
            .cloned()
            .unwrap_or_else(|| format!("peer[{idx}]"))
    }
}

pub struct NotificationPeerErr {
    pub host: String,
    pub err: Option<Error>,
}

/// One peer's answer to a KMS configuration fingerprint probe.
pub struct PeerKmsConfigFingerprint {
    pub host: String,
    /// `None` when the peer has no KMS configuration of its own, or could not
    /// be asked at all, in which case `err` carries the reason.
    pub fingerprint: Option<String>,
    pub err: Option<Error>,
}

fn notification_peer_result<T>(host: String, result: Result<T>) -> NotificationPeerErr {
    NotificationPeerErr { host, err: result.err() }
}

fn unreachable_notification_peer_err() -> NotificationPeerErr {
    NotificationPeerErr {
        host: String::new(),
        err: Some(Error::other("peer is not reachable")),
    }
}

impl NotificationSys {
    pub fn rest_client_from_hash(&self, s: &str) -> Option<PeerRestClient> {
        if self.all_peer_clients.is_empty() {
            return None;
        }
        let mut hasher = DefaultHasher::new();
        s.hash(&mut hasher);
        let idx = (hasher.finish() as usize) % self.all_peer_clients.len();
        self.all_peer_clients[idx].clone()
    }

    pub fn peer_client_for_grid_host(&self, grid_host: &str) -> Option<PeerRestClient> {
        self.all_peer_clients
            .iter()
            .flatten()
            .find(|client| client.grid_host == grid_host)
            .cloned()
    }

    pub fn delete_policy<'a>(&'a self, policy_name: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let policy = policy_name.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.delete_policy(&policy).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn load_policy<'a>(&'a self, policy_name: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let policy = policy_name.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.load_policy(&policy).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn load_policy_mapping<'a>(
        &'a self,
        user_or_group: &'a str,
        user_type: u64,
        is_group: bool,
    ) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let uog = user_or_group.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.load_policy_mapping(&uog, user_type, is_group).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn delete_user<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let ak = access_key.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.delete_user(&ak).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    fn signal_dynamic_config<'a>(&'a self, sub_sys: &'a str, dry_run: bool) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let sub_sys = sub_sys.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client
                            .signal_service(
                                crate::cluster::rpc::SERVICE_SIGNAL_RELOAD_DYNAMIC,
                                &sub_sys,
                                dry_run,
                                SystemTime::UNIX_EPOCH,
                            )
                            .await
                        {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn preflight_dynamic_config<'a>(&'a self, sub_sys: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move { self.signal_dynamic_config(sub_sys, true).await })
    }

    pub fn reload_dynamic_config<'a>(&'a self, sub_sys: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move { self.signal_dynamic_config(sub_sys, false).await })
    }

    /// Ask every peer to re-read the cluster-persisted KMS configuration.
    ///
    /// Best-effort by contract: the caller has already switched locally, so a
    /// peer that fails is reported rather than rolled back. Peers built before
    /// the KMS subsystem existed reject the signal with an explicit error.
    pub fn reload_kms_config(&self) -> BoxFuture<'_, Vec<NotificationPeerErr>> {
        Box::pin(async move { self.reload_dynamic_config(crate::cluster::rpc::KMS_SIGNAL_SUBSYSTEM).await })
    }

    /// Coordinate cooperative scanner leader yield (`acquire` or `release`) across
    /// all cluster peers so an admin scanner reset does not race `.rustfs.sys/leader.lock`.
    ///
    /// Best-effort by contract: peers on older builds reject the unknown subsystem
    /// cleanly, while unreachable peers time out within a bounded window so local
    /// and reachable-peer yield still proceeds.
    pub async fn signal_scanner_reset_yield(
        &self,
        op: &str,
        token: uuid::Uuid,
        ttl_ms: u64,
        store_id: uuid::Uuid,
    ) -> Vec<NotificationPeerErr> {
        let mut futures = Vec::with_capacity(self.peer_clients.len());
        for client in self.peer_clients.iter() {
            let op = op.to_string();
            futures.push(async move {
                if let Some(client) = client {
                    let result =
                        timeout(Duration::from_secs(3), client.scanner_reset_yield_signal(&op, token, ttl_ms, store_id)).await;
                    match result {
                        Ok(Ok(())) => NotificationPeerErr {
                            host: client.host.to_string(),
                            err: None,
                        },
                        Ok(Err(e)) => NotificationPeerErr {
                            host: client.host.to_string(),
                            err: Some(e),
                        },
                        Err(_) => NotificationPeerErr {
                            host: client.host.to_string(),
                            err: Some(Error::other("scanner reset yield signal timed out")),
                        },
                    }
                } else {
                    NotificationPeerErr {
                        host: "".to_string(),
                        err: Some(Error::other("peer is not reachable")),
                    }
                }
            });
        }
        join_all(futures).await
    }

    /// Collect the KMS configuration fingerprint each peer is running.
    ///
    /// A peer whose build predates the KMS subsystem rejects the probe, so it
    /// is reported as an error rather than silently agreeing with this node.
    pub fn kms_config_fingerprints(&self) -> BoxFuture<'_, Vec<PeerKmsConfigFingerprint>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                futures.push(async move {
                    let Some(client) = client else {
                        return PeerKmsConfigFingerprint {
                            host: String::new(),
                            fingerprint: None,
                            err: Some(Error::other("peer is not reachable")),
                        };
                    };
                    match client.kms_config_fingerprint().await {
                        Ok(fingerprint) => PeerKmsConfigFingerprint {
                            host: client.host.to_string(),
                            fingerprint,
                            err: None,
                        },
                        Err(e) => PeerKmsConfigFingerprint {
                            host: client.host.to_string(),
                            fingerprint: None,
                            err: Some(e),
                        },
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn refresh_config_snapshot(&self) -> BoxFuture<'_, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                futures.push(async move {
                    if let Some(client) = client {
                        match client
                            .signal_service(crate::cluster::rpc::SERVICE_SIGNAL_REFRESH_CONFIG, "", false, SystemTime::UNIX_EPOCH)
                            .await
                        {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn storage_info<'a, S>(&'a self, api: &'a S) -> BoxFuture<'a, rustfs_madmin::StorageInfo>
    where
        S: StorageAdminApi<BackendInfo = rustfs_madmin::BackendInfo, StorageInfo = rustfs_madmin::StorageInfo> + 'a,
    {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            let endpoints = runtime_sources::endpoint_pools().unwrap_or_else(|| Vec::new().into());
            let peer_timeout = admin_peer_probe_timeout();

            for (idx, client) in self.peer_clients.iter().enumerate() {
                let endpoints = endpoints.clone();
                let cache = self.peer_admin_caches.get(idx);
                let topology_host = self.peer_topology_hosts.get(idx);
                futures.push(async move {
                    if let Some(client) = client {
                        let host = client.host.to_string();
                        let deadline = Instant::now() + peer_timeout;
                        let probe_timeout = remaining_admin_peer_probe_timeout(deadline).unwrap_or_default();
                        match timeout(probe_timeout, client.local_storage_info()).await {
                            Ok(Ok(mut info)) => {
                                normalize_and_cache_peer_storage_info(cache, &host, &mut info);
                                Some(info)
                            }
                            Ok(Err(err)) => handle_peer_failure(cache, &host, &endpoints, &err),
                            Err(_) => handle_peer_failure(cache, &host, &endpoints, &Error::Timeout),
                        }
                    } else {
                        topology_host.and_then(|host| {
                            handle_peer_failure(
                                cache,
                                host,
                                &endpoints,
                                &Error::RemoteClientUnavailable("storage inventory client is unavailable".to_string()),
                            )
                        })
                    }
                });
            }

            let mut replies = join_all(futures).await;

            let mut local = StorageAdminApi::local_storage_info(api).await;
            local.observations = vec![storage_info_observation(
                &runtime_sources::local_node_name().await,
                StorageInfoProbeStatus::Succeeded,
                false,
                Some((SystemTime::now(), Instant::now())),
            )];
            replies.push(Some(local));

            let mut disks = Vec::new();
            let mut observations = Vec::new();
            for info in replies.into_iter().flatten() {
                disks.extend(info.disks);
                observations.extend(info.observations);
            }

            let backend = StorageAdminApi::backend_info(api).await;
            rustfs_madmin::StorageInfo {
                disks,
                backend,
                observations,
            }
        })
    }

    fn has_admin_v5_peers(&self, endpoints: &EndpointServerPools) -> bool {
        let expected: Vec<_> = endpoints
            .peer_grid_host_slots_sorted()
            .into_iter()
            .filter_map(|(host, grid_host, is_local)| (!is_local).then_some((host, grid_host)))
            .collect();
        !expected.is_empty()
            && expected.len() == self.peer_clients.len()
            && expected.iter().map(|(host, _)| host).eq(&self.peer_topology_hosts)
            && self.peer_clients.iter().zip(expected).all(|(client, (host, grid_host))| {
                client.as_ref().is_some_and(|client| {
                    client.topology_member() == host && Some(client.grid_host.as_str()) == grid_host.as_deref()
                })
            })
    }

    /// Confirm the committed revision on every remote member of the pinned topology.
    /// The caller checks the local projection and holds the deployment mutation fence.
    ///
    /// # Errors
    /// A failed or missing acknowledgement leaves convergence unconfirmed. Never replay the write.
    pub async fn refresh_iam_cache(
        &self,
        endpoints: &EndpointServerPools,
        deployment: Uuid,
        topology_fingerprint: &str,
        name: &str,
        revision: rustfs_protos::IamCacheRevision,
    ) -> Result<()> {
        let nodes = endpoints.get_nodes();
        if nodes.len() != self.peer_clients.len() + 1
            || nodes.iter().filter(|node| node.is_local).count() != 1
            || !self.has_admin_v5_peers(endpoints)
        {
            return Err(Error::other("incomplete IAM peer topology"));
        }
        let budget = admin_peer_probe_timeout();
        let results = timeout(
            budget,
            stream::iter(0..self.peer_clients.len())
                .map(|idx| async move {
                    let peer = self.peer_clients[idx]
                        .as_ref()
                        .ok_or_else(|| Error::other("missing IAM peer"))?;
                    peer.refresh_iam_cache(deployment, topology_fingerprint, name, revision, budget)
                        .await
                })
                .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
                .collect::<Vec<_>>(),
        )
        .await
        .map_err(|_| Error::other("IAM cache acknowledgement deadline exceeded"))?;
        results.into_iter().collect()
    }

    /// Attempt every confirmation within one admin deadline. A missing peer,
    /// timed-out response or rejected proof never counts as convergence.
    pub async fn confirm_admin_v5_peers<F, Fut>(&self, endpoints: &EndpointServerPools, confirm: F) -> bool
    where
        F: Fn(PeerRestClient) -> Fut,
        Fut: Future<Output = bool>,
    {
        let nodes = endpoints.get_nodes();
        if nodes.len() != self.peer_clients.len() + 1
            || nodes.iter().filter(|node| node.is_local).count() != 1
            || !self.has_admin_v5_peers(endpoints)
        {
            return false;
        }
        timeout(
            admin_peer_probe_timeout(),
            stream::iter(self.peer_clients.iter().flatten().cloned())
                .map(confirm)
                .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
                .collect::<Vec<_>>(),
        )
        .await
        .is_ok_and(|results| results.into_iter().all(|confirmed| confirmed))
    }

    /// Read capabilities from every remote member of the pinned store topology.
    /// A missing member, old node or exhausted deadline invalidates the set.
    pub fn admin_v5_peer_capabilities<'a>(
        &'a self,
        endpoints: &'a EndpointServerPools,
    ) -> BoxFuture<'a, Option<Vec<rustfs_protos::proto_gen::node_service::AdminV5PeerCapabilities>>> {
        Box::pin(async move {
            if !self.has_admin_v5_peers(endpoints) {
                return None;
            }

            timeout(
                admin_peer_probe_timeout(),
                stream::iter(0..self.peer_clients.len())
                    .map(|idx| async move { self.peer_clients[idx].as_ref()?.admin_v5_capabilities().await.ok().flatten() })
                    .buffer_unordered(LARGE_FLEET_CAPABILITY_PROBE_CONCURRENCY)
                    .collect::<Vec<_>>(),
            )
            .await
            .ok()?
            .into_iter()
            .collect()
        })
    }

    pub fn server_info(&self) -> BoxFuture<'_, Vec<ServerProperties>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            let endpoints = runtime_sources::endpoint_pools().unwrap_or_else(|| Vec::new().into());
            let peer_timeout = admin_peer_probe_timeout();

            for (idx, client) in self.peer_clients.iter().enumerate() {
                let host = self
                    .peer_topology_hosts
                    .get(idx)
                    .cloned()
                    .or_else(|| client.as_ref().map(|client| client.host.to_string()))
                    .unwrap_or_default();
                futures.push(async move {
                    let Some(client) = client else {
                        return PeerServerInfoProbe {
                            host,
                            result: Err(PeerServerInfoProbeFailure::NoClient),
                        };
                    };

                    let deadline = Instant::now() + peer_timeout;
                    let Some(first_timeout) = remaining_admin_peer_probe_timeout(deadline) else {
                        let health = peer_disk_health_with_deadline(&host, deadline).await;
                        return PeerServerInfoProbe {
                            host,
                            result: Err(PeerServerInfoProbeFailure::Rpc { health }),
                        };
                    };

                    // First attempt. A single evicted or half-open internode channel
                    // is enough to fail one probe and, before retrying, would drop
                    // the member to unknown/offline for this whole snapshot. On a
                    // quick failure we evict the channel and re-dial once before
                    // falling back (rustfs/backlog#1049, P1-B). A slow attempt
                    // consumes the round budget and therefore does not trigger a
                    // second full wait or an asynchronous eviction side effect.
                    match timeout(first_timeout, client.server_info()).await {
                        Ok(Ok(info)) => {
                            return PeerServerInfoProbe { host, result: Ok(info) };
                        }
                        Ok(Err(err)) => debug!("peer {host} server_info failed (attempt 1/2): {err}"),
                        Err(_) => debug!("peer {host} server_info timed out (attempt 1/2) after {peer_timeout:?}"),
                    }

                    // Drop the suspect channel AND clear the offline gate so the
                    // retry actually re-dials. A network-like first failure runs
                    // through `finalize_result`, which sets the offline gate; a bare
                    // `evict_connection` would leave that gate up and the retry would
                    // fast-fail with "temporarily offline" instead of reconnecting
                    // (rustfs/backlog#1049 P1-B).
                    let Some(retry_budget) = remaining_admin_peer_probe_timeout(deadline) else {
                        let health = peer_disk_health_with_deadline(&host, deadline).await;
                        return PeerServerInfoProbe {
                            host,
                            result: Err(PeerServerInfoProbeFailure::Rpc { health }),
                        };
                    };
                    // Bound connection-cache cleanup too. The helper clears the offline gate even
                    // when eviction itself times out, so cancellation cannot strand this peer in
                    // fast-fail mode.
                    if !client.prepare_retry_with_timeout(retry_budget).await {
                        let health = peer_disk_health_with_deadline(&host, deadline).await;
                        return PeerServerInfoProbe {
                            host,
                            result: Err(PeerServerInfoProbeFailure::Rpc { health }),
                        };
                    }

                    // Second and final attempt on the fresh channel.
                    let Some(retry_timeout) = remaining_admin_peer_probe_timeout(deadline) else {
                        let health = peer_disk_health_with_deadline(&host, deadline).await;
                        return PeerServerInfoProbe {
                            host,
                            result: Err(PeerServerInfoProbeFailure::Rpc { health }),
                        };
                    };
                    match timeout(retry_timeout, client.server_info()).await {
                        Ok(Ok(info)) => PeerServerInfoProbe { host, result: Ok(info) },
                        Ok(Err(err)) => {
                            warn!("peer {host} server_info failed after retry: {err}");
                            let health = peer_disk_health_with_deadline(&host, deadline).await;
                            PeerServerInfoProbe {
                                host,
                                result: Err(PeerServerInfoProbeFailure::Rpc { health }),
                            }
                        }
                        Err(_) => {
                            warn!("peer {host} server_info timed out after retry ({peer_timeout:?})");
                            let health = peer_disk_health_with_deadline(&host, deadline).await;
                            PeerServerInfoProbe {
                                host,
                                result: Err(PeerServerInfoProbeFailure::Rpc { health }),
                            }
                        }
                    }
                });
            }

            publish_server_info_probe_round(&self.peer_admin_caches, &endpoints, join_all(futures).await)
        })
    }

    pub fn load_user<'a>(&'a self, access_key: &'a str, temp: bool) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let ak = access_key.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.load_user(&ak, temp).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn load_group<'a>(&'a self, group: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let gname = group.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.load_group(&gname).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn delete_service_account<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let ak = access_key.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.delete_service_account(&ak).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn load_service_account<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let ak = access_key.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.load_service_account(&ak).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn reload_pool_meta(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let mut failures = Vec::new();
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for (idx, client) in self.peer_clients.iter().enumerate() {
                if let Some(client) = client {
                    let host = client.grid_host.clone();
                    futures.push(async move { client.reload_pool_meta().await.map_err(|err| (host, err)) });
                } else {
                    warn!(
                        event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                        action = "reload_pool_meta",
                        result = "peer_unreachable",
                        peer_index = idx,
                        "notification peer propagation"
                    );
                    failures.push(format!("peer[{idx}] reload_pool_meta failed: peer is not reachable"));
                }
            }

            for result in join_all(futures).await {
                if let Err((host, err)) = result {
                    let failure = format!("peer {host} reload_pool_meta failed: {err}");
                    error!(
                        event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                        action = "reload_pool_meta",
                        result = "peer_failed",
                        peer = %host,
                        error = %err,
                        "notification peer propagation"
                    );
                    failures.push(failure);
                }
            }

            aggregate_notification_failures("reload_pool_meta", failures)
        })
    }

    pub fn load_rebalance_meta(&self, start: bool) -> BoxFuture<'_, Result<()>> {
        let span = tracing::info_span!("load_rebalance_meta", start);
        Box::pin(
            async move {
                let failures = self.load_rebalance_meta_failures(start).await?;
                aggregate_notification_failures("load_rebalance_meta", failures)
            }
            .instrument(span),
        )
    }

    pub fn load_rebalance_meta_failures(&self, start: bool) -> BoxFuture<'_, Result<Vec<String>>> {
        let span = tracing::info_span!("load_rebalance_meta_failures", start);
        Box::pin(
            async move {
                let operation = format!("load_rebalance_meta(start={start})");
                let mut failures = Vec::new();
                let mut futures = Vec::with_capacity(self.peer_clients.len());
                for (idx, client) in self.peer_clients.iter().enumerate() {
                    if let Some(client) = client {
                        let host = client.grid_host.clone();
                        futures.push(async move {
                            let result = client.load_rebalance_meta(start).await;
                            (host, result)
                        });
                    } else {
                        warn!(
                            event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                            action = "load_rebalance_meta",
                            result = "peer_unreachable",
                            peer_index = idx,
                            start_rebalance = start,
                            "notification peer propagation"
                        );
                        failures.push(format!("peer[{idx}] {operation} failed: peer is not reachable"));
                    }
                }

                for (host, result) in join_all(futures).await {
                    if let Err(err) = result {
                        let failure = format!("peer {host} {operation} failed: {err}");
                        error!(
                            event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                            action = "load_rebalance_meta",
                            result = "peer_failed",
                            peer = %host,
                            start_rebalance = start,
                            error = %err,
                            "notification peer propagation"
                        );
                        failures.push(failure);
                    } else {
                        debug!(
                            event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                            action = "load_rebalance_meta",
                            result = "peer_success",
                            peer = %host,
                            start_rebalance = start,
                            "notification peer propagation"
                        );
                    }
                }

                Ok(failures)
            }
            .instrument(span),
        )
    }

    pub fn stop_rebalance<'a>(&'a self, expected_rebalance_id: Option<&'a str>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let failures = self.stop_rebalance_failures(expected_rebalance_id).await?;
            aggregate_notification_failures("stop_rebalance", failures)
        })
    }

    pub fn stop_rebalance_failures<'a>(&'a self, expected_rebalance_id: Option<&'a str>) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move {
            let Some(store) = runtime_sources::object_store_handle() else {
                error!(
                    event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    action = "stop_rebalance",
                    result = "failed",
                    reason = "object_layer_not_initialized",
                    "notification peer propagation"
                );
                return Err(Error::other("stop_rebalance: object layer not initialized"));
            };
            self.stop_rebalance_failures_for_store(&store, expected_rebalance_id).await
        })
    }

    /// Propagate a stop without repeating the caller's durable local transition.
    pub fn stop_rebalance_peer_failures<'a>(&'a self, expected_rebalance_id: Option<&'a str>) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move {
            let mut failures = Vec::new();

            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for (idx, client) in self.peer_clients.iter().enumerate() {
                if let Some(client) = client {
                    let host = client.grid_host.clone();
                    futures.push(async move {
                        let result = client.stop_rebalance(expected_rebalance_id).await;
                        (host, result)
                    });
                } else {
                    warn!(
                        event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                        action = "stop_rebalance",
                        result = "peer_unreachable",
                        peer_index = idx,
                        "notification peer propagation"
                    );
                    failures.push(format!("peer[{idx}] stop_rebalance failed: peer is not reachable"));
                }
            }

            for (host, result) in join_all(futures).await {
                if let Err(err) = result {
                    let failure = format!("peer {host} stop_rebalance failed: {err}");
                    error!(
                        event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                        action = "stop_rebalance",
                        result = "peer_failed",
                        peer = %host,
                        error = %err,
                        "notification peer propagation"
                    );
                    failures.push(failure);
                } else {
                    debug!(
                        event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                        action = "stop_rebalance",
                        result = "peer_success",
                        peer = %host,
                        "notification peer propagation"
                    );
                }
            }

            failures
        })
    }

    /// Stop the named run on the request's storage instance and its remote peers.
    pub fn stop_rebalance_failures_for_store<'a>(
        &'a self,
        store: &'a Arc<crate::store::ECStore>,
        expected_rebalance_id: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move {
            info!(
                event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                action = "stop_rebalance",
                state = "started",
                "notification peer propagation"
            );

            let failures = self.stop_rebalance_peer_failures(expected_rebalance_id).await;
            let local_rebalance_id = match expected_rebalance_id {
                Some(expected_id) => Some(expected_id.to_owned()),
                None => store.current_rebalance_id().await,
            };
            match store.stop_rebalance_for_id(local_rebalance_id.as_deref()).await {
                // `stop_rebalance_for_id` durably saves the terminal snapshot after
                // activation readers drain. Do not acquire the same metadata lock
                // again for an equivalent `StoppedAt` save while cleanup is still
                // releasing its own metadata work.
                Ok(_) => {}
                Err(err) => {
                    error!(
                        event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                        action = "stop_rebalance",
                        result = "local_stop_failed",
                        error = %err,
                        "notification peer propagation"
                    );
                    return Err(Error::other(format!("local stop_rebalance stop failed: {err}")));
                }
            }

            info!(
                event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                action = "stop_rebalance",
                result = if failures.is_empty() { "success" } else { "partial_failure" },
                "notification peer propagation"
            );
            Ok(failures)
        })
    }

    pub fn load_bucket_metadata<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.load_bucket_metadata_with_scanner_maintenance(bucket, false).await })
    }

    /// Reload bucket metadata and report every configured remote member's acknowledgement.
    ///
    /// Peer failures remain in `NotificationPeerErr::err`; an empty successful report means
    /// there are no remote members. Hosts are configuration topology identities, without
    /// URL schemes or drive paths. Acknowledgements do not certify a quota revision.
    /// This uses the existing parallel RPC attempts and their retry/deadline policy.
    /// Cancellation can leave outcomes unknown and does not undo completed reloads.
    ///
    /// # Errors
    ///
    /// Returns an error when the complete peer inventory cannot be identified. Available
    /// clients are still notified before this error is returned.
    pub fn load_bucket_metadata_report<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Vec<NotificationPeerErr>>> {
        Box::pin(async move {
            self.load_bucket_metadata_report_with(bucket, PeerRestClient::load_bucket_metadata)
                .await
        })
    }

    pub fn load_bucket_metadata_for_scanner_maintenance<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.load_bucket_metadata_with_scanner_maintenance(bucket, true).await })
    }

    fn load_bucket_metadata_with_scanner_maintenance<'a>(
        &'a self,
        bucket: &'a str,
        scanner_maintenance_change: bool,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let results = self
                .collect_bucket_metadata_reload_results(bucket, scanner_maintenance_change, PeerRestClient::load_bucket_metadata)
                .await;
            let operation = format!("load_bucket_metadata({bucket})");
            let mut failures = Vec::new();
            for (idx, client) in self.peer_clients.iter().enumerate() {
                if client.is_none() {
                    failures.push(format!("peer[{idx}] {operation} failed: peer is not reachable"));
                }
            }
            for (client, result) in self.peer_clients.iter().zip(results) {
                if let Some(client) = client
                    && let Err(err) = result
                {
                    failures.push(format!("peer {} {operation} failed: {err}", client.host));
                }
            }

            aggregate_notification_failures(&operation, failures)
        })
    }

    fn load_bucket_metadata_report_with<'a, F, Fut>(
        &'a self,
        bucket: &'a str,
        reload: F,
    ) -> BoxFuture<'a, Result<Vec<NotificationPeerErr>>>
    where
        F: FnMut(&'a PeerRestClient, &'a str, bool) -> Fut + Send + 'a,
        Fut: Future<Output = Result<()>> + Send + 'a,
    {
        Box::pin(async move {
            // A reporting failure must not suppress the best-effort reload itself.
            let results = self.collect_bucket_metadata_reload_results(bucket, false, reload).await;
            let mut members = BTreeSet::new();
            if self.peer_clients.len() != self.peer_topology_hosts.len()
                || self.peer_clients.iter().zip(&self.peer_topology_hosts).any(|(client, host)| {
                    host.is_empty()
                        || !members.insert(host.as_str())
                        || client.as_ref().is_some_and(|client| client.topology_member() != host)
                })
            {
                return Err(Error::other("bucket metadata reload peer topology is incomplete or inconsistent"));
            }

            Ok(self
                .peer_topology_hosts
                .iter()
                .zip(results)
                .map(|(host, result)| NotificationPeerErr {
                    host: host.clone(),
                    err: result.err(),
                })
                .collect())
        })
    }

    fn collect_bucket_metadata_reload_results<'a, F, Fut>(
        &'a self,
        bucket: &'a str,
        scanner_maintenance_change: bool,
        reload: F,
    ) -> BoxFuture<'a, Vec<Result<()>>>
    where
        F: FnMut(&'a PeerRestClient, &'a str, bool) -> Fut + Send + 'a,
        Fut: Future<Output = Result<()>> + Send + 'a,
    {
        Box::pin(async move {
            let mut reload = reload;

            let futures = self.peer_clients.iter().map(|client| {
                let attempt = client
                    .as_ref()
                    .map(|client| reload(client, bucket, scanner_maintenance_change));
                async move {
                    match attempt {
                        Some(attempt) => attempt.await,
                        None => Err(Error::other("peer is not reachable")),
                    }
                }
            });
            let results = join_all(futures).await;
            for (client, result) in self.peer_clients.iter().zip(&results) {
                if let Some(client) = client
                    && let Err(err) = result
                {
                    error!(
                        event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                        result = "failed",
                        action = "load_bucket_metadata",
                        peer = %client.topology_member(),
                        bucket,
                        error_code = ?err.code(),
                        "notification peer propagation"
                    );
                }
            }
            results
        })
    }

    pub fn delete_bucket_metadata<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let b = bucket.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.delete_bucket_metadata(&b).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn start_profiling<'a>(&'a self, profiler: &'a str) -> BoxFuture<'a, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                let pf = profiler.to_string();
                futures.push(async move {
                    if let Some(client) = client {
                        match client.start_profiling(&pf).await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_cpus(&self) -> BoxFuture<'_, Vec<Cpus>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_cpus().await.unwrap_or_default()
                    } else {
                        Cpus::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_net_info(&self) -> BoxFuture<'_, Vec<NetInfo>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_net_info().await.unwrap_or_default()
                    } else {
                        NetInfo::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_partitions(&self) -> BoxFuture<'_, Vec<Partitions>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_partitions().await.unwrap_or_default()
                    } else {
                        Partitions::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_os_info(&self) -> BoxFuture<'_, Vec<OsInfo>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_os_info().await.unwrap_or_default()
                    } else {
                        OsInfo::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_sys_services(&self) -> BoxFuture<'_, Vec<SysServices>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_se_linux_info().await.unwrap_or_default()
                    } else {
                        SysServices::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_sys_config(&self) -> BoxFuture<'_, Vec<SysConfig>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_sys_config().await.unwrap_or_default()
                    } else {
                        SysConfig::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_sys_errors(&self) -> BoxFuture<'_, Vec<SysErrors>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_sys_errors().await.unwrap_or_default()
                    } else {
                        SysErrors::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_mem_info(&self) -> BoxFuture<'_, Vec<MemInfo>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_mem_info().await.unwrap_or_default()
                    } else {
                        MemInfo::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_proc_info(&self) -> BoxFuture<'_, Vec<ProcInfo>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_proc_info().await.unwrap_or_default()
                    } else {
                        ProcInfo::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn get_metrics<'a>(&'a self, t: MetricType, opts: &'a CollectMetricsOpts) -> BoxFuture<'a, Vec<RealtimeMetrics>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                let t_clone = t;
                let opts_clone = opts;
                futures.push(async move {
                    if let Some(client) = client {
                        client.get_metrics(t_clone, opts_clone).await.unwrap_or_default()
                    } else {
                        RealtimeMetrics::default()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn scanner_activity_snapshots(&self) -> BoxFuture<'_, Result<Vec<(String, ScannerPeerActivity)>>> {
        Box::pin(async move {
            if self.peer_clients.is_empty() {
                return Err(Error::other("scanner activity probe has no remote peers"));
            }
            if self.all_peer_clients.len() != self.peer_clients.len() + 1 {
                return Err(Error::other(format!(
                    "scanner activity peer topology is incomplete: {} remote peers for {} cluster members",
                    self.peer_clients.len(),
                    self.all_peer_clients.len()
                )));
            }

            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for (idx, client) in self.peer_clients.iter().cloned().enumerate() {
                futures.push(async move {
                    let client = client.ok_or_else(|| Error::other(format!("scanner activity peer[{idx}] is unreachable")))?;
                    let host = client.grid_host.clone();
                    scanner_activity_with_retry(&client, &host)
                        .await
                        .map(|activity| (host, activity))
                });
            }

            let mut generations = Vec::with_capacity(futures.len());
            for result in join_all(futures).await {
                generations.push(result?);
            }
            Ok(generations)
        })
    }

    pub fn scanner_dirty_usage_snapshots(&self) -> BoxFuture<'_, Result<Vec<(String, ScannerPeerDirtyUsageSnapshot)>>> {
        Box::pin(async move {
            if self.peer_clients.is_empty() {
                return Err(Error::other("scanner dirty usage snapshot probe has no remote peers"));
            }
            if self.all_peer_clients.len() != self.peer_clients.len() + 1 {
                return Err(Error::other("scanner dirty usage snapshot peer topology is incomplete"));
            }

            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                futures.push(async move {
                    let client = client.ok_or_else(|| Error::other("scanner dirty usage snapshot peer is unreachable"))?;
                    let host = client.grid_host.clone();
                    scanner_dirty_usage_snapshot_with_retry(&client, &host)
                        .await
                        .map(|snapshot| (host, snapshot))
                });
            }

            let mut snapshots = Vec::with_capacity(futures.len());
            for result in join_all(futures).await {
                snapshots.push(result?);
            }
            Ok(snapshots)
        })
    }

    pub fn scanner_scoped_dirty_usage_capabilities(
        &self,
        acknowledgements: Vec<ScannerDirtyUsageAcknowledgement>,
    ) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            let mut by_host = HashMap::with_capacity(acknowledgements.len());
            for acknowledgement in acknowledgements {
                let host = match &acknowledgement {
                    ScannerDirtyUsageAcknowledgement::Scoped { host, .. } => host.clone(),
                    ScannerDirtyUsageAcknowledgement::Generation { .. } => {
                        return Err(Error::other("scanner scoped dirty usage capability requires scoped acknowledgements"));
                    }
                };
                if by_host.insert(host, acknowledgement).is_some() {
                    return Err(Error::other("duplicate scanner dirty usage acknowledgement target"));
                }
            }

            let clients = self
                .peer_clients
                .iter()
                .flatten()
                .map(|client| (client.grid_host.clone(), client.clone()))
                .collect::<HashMap<_, _>>();
            let mut futures = Vec::with_capacity(by_host.len());
            for (host, acknowledgement) in by_host {
                let Some(client) = clients.get(&host).cloned() else {
                    return Err(Error::other("scanner scoped dirty usage capability failed: peer is not reachable"));
                };
                futures.push(async move {
                    let ScannerDirtyUsageAcknowledgement::Scoped {
                        owner_id,
                        instance_id,
                        entries,
                        ..
                    } = acknowledgement
                    else {
                        unreachable!("scoped acknowledgement was validated before probing");
                    };
                    timeout(
                        SCANNER_ACTIVITY_PROBE_TIMEOUT,
                        client.scanner_scoped_dirty_usage_capability(owner_id, instance_id, entries),
                    )
                    .await
                    .map_err(|_| Error::other("scanner scoped dirty usage capability timed out"))?
                });
            }

            for result in join_all(futures).await {
                if !result? {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    /// Query exactly the requested peers and buckets. Missing peers and old
    /// protocol endpoints fail the query instead of fabricating clean entries.
    pub fn scanner_usage_watches(
        &self,
        requests: Vec<(String, uuid::Uuid, Vec<crate::runtime::usage_watch::ScannerUsageWatchRequest>)>,
    ) -> BoxFuture<'_, Result<Vec<ScannerUsageWatchTuple>>> {
        Box::pin(async move {
            let clients = self
                .peer_clients
                .iter()
                .flatten()
                .map(|client| (client.grid_host.clone(), client.clone()))
                .collect::<HashMap<_, _>>();
            let mut seen = std::collections::HashSet::new();
            let mut futures = Vec::with_capacity(requests.len());
            for (host, owner, entries) in requests {
                if !seen.insert(host.clone()) {
                    return Err(Error::other("duplicate usage watch peer"));
                }
                let client = clients
                    .get(&host)
                    .cloned()
                    .ok_or_else(|| Error::other("usage watch peer is not reachable"))?;
                futures.push(async move {
                    let observations = timeout(SCANNER_ACTIVITY_PROBE_TIMEOUT, client.scanner_usage_watch(owner, entries))
                        .await
                        .map_err(|_| Error::other("usage watch peer timed out"))??;
                    Ok::<_, Error>((host, observations))
                });
            }
            let mut results = Vec::with_capacity(futures.len());
            for result in join_all(futures).await {
                results.push(result?);
            }
            Ok(results)
        })
    }

    pub fn acknowledge_scanner_dirty_usage(
        &self,
        acknowledgements: Vec<ScannerDirtyUsageAcknowledgement>,
    ) -> BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            let mut by_host = HashMap::with_capacity(acknowledgements.len());
            for acknowledgement in acknowledgements {
                let host = match &acknowledgement {
                    ScannerDirtyUsageAcknowledgement::Generation { host, .. }
                    | ScannerDirtyUsageAcknowledgement::Scoped { host, .. } => host.clone(),
                };
                if by_host.insert(host, acknowledgement).is_some() {
                    return Err(Error::other("duplicate scanner dirty usage acknowledgement target"));
                }
            }

            let clients = self
                .peer_clients
                .iter()
                .flatten()
                .map(|client| (client.grid_host.clone(), client.clone()))
                .collect::<HashMap<_, _>>();
            let mut failures = Vec::new();
            let mut futures = Vec::with_capacity(by_host.len());
            for (host, acknowledgement) in by_host {
                let Some(client) = clients.get(&host).cloned() else {
                    failures.push(format!("peer {host} scanner dirty usage acknowledgement failed: peer is not reachable"));
                    continue;
                };
                futures.push(async move {
                    let result = match acknowledgement {
                        ScannerDirtyUsageAcknowledgement::Generation {
                            instance_id, generation, ..
                        } => {
                            scanner_activity_with_timeout(
                                SCANNER_ACTIVITY_PROBE_TIMEOUT,
                                &host,
                                client.acknowledge_scanner_dirty_usage(instance_id, generation),
                            )
                            .await
                        }
                        ScannerDirtyUsageAcknowledgement::Scoped {
                            owner_id,
                            instance_id,
                            entries,
                            ..
                        } => {
                            client
                                .acknowledge_scanner_scoped_dirty_usage(owner_id, instance_id, entries)
                                .await
                        }
                    };
                    (host, result)
                });
            }
            aggregate_scanner_dirty_usage_acknowledgement_results(join_all(futures).await, failures)
        })
    }

    /// Acquire remote publication leases in a deterministic host order. A
    /// missing/legacy peer is a hard publication deferral; already acquired
    /// leases are released before returning so a partial acquisition cannot
    /// pin movement on one peer.
    pub fn acquire_scanner_publication_leases(
        &self,
        targets: Vec<(String, String, u64)>,
    ) -> BoxFuture<'_, Result<Vec<ScannerPublicationLeaseGrant>>> {
        Box::pin(async move { self.acquire_scanner_publication_leases_with_purpose(targets, false).await })
    }

    pub fn acquire_observational_scanner_publication_leases(
        &self,
        targets: Vec<(String, String, u64)>,
    ) -> BoxFuture<'_, Result<Vec<ScannerPublicationLeaseGrant>>> {
        Box::pin(async move { self.acquire_scanner_publication_leases_with_purpose(targets, true).await })
    }

    fn acquire_scanner_publication_leases_with_purpose(
        &self,
        targets: Vec<(String, String, u64)>,
        observational_only: bool,
    ) -> BoxFuture<'_, Result<Vec<ScannerPublicationLeaseGrant>>> {
        Box::pin(async move {
            let mut targets = targets;

            targets.sort_by(|left, right| left.0.cmp(&right.0));
            for pair in targets.windows(2) {
                if pair[0].0 == pair[1].0 {
                    return Err(Error::other(format!("duplicate scanner publication lease target: {}", pair[0].0)));
                }
            }

            let mut grants = Vec::with_capacity(targets.len());
            for (host, session_id, generation) in targets {
                let Some(client) = self
                    .peer_clients
                    .iter()
                    .flatten()
                    .find(|client| client.grid_host == host)
                    .cloned()
                else {
                    let _ = self.release_scanner_publication_leases(grants).await;
                    return Err(Error::other(format!("scanner publication lease peer {host} is unavailable")));
                };
                match client
                    .acquire_scanner_publication_lease(&session_id, generation, observational_only)
                    .await
                {
                    Ok(lease) => grants.push(ScannerPublicationLeaseGrant { host, lease }),
                    Err(err) => {
                        let _ = self.release_scanner_publication_leases(grants).await;
                        return Err(scanner_publication_lease_acquisition_error(&host, observational_only, err));
                    }
                }
            }
            Ok(grants)
        })
    }

    pub fn release_scanner_publication_leases(&self, grants: Vec<ScannerPublicationLeaseGrant>) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let mut grants = grants;

            grants.sort_by(|left, right| right.host.cmp(&left.host));
            let mut failures = Vec::new();
            for grant in grants {
                let Some(client) = self
                    .peer_clients
                    .iter()
                    .flatten()
                    .find(|client| client.grid_host == grant.host)
                else {
                    failures.push(format!("peer {} is unavailable", grant.host));
                    continue;
                };
                if let Err(err) = client.release_scanner_publication_lease(&grant.lease).await {
                    failures.push(format!("peer {} release failed: {err}", grant.host));
                }
            }
            if failures.is_empty() {
                Ok(())
            } else {
                Err(Error::other(format!(
                    "scanner publication lease release failures: {}",
                    failures.join("; ")
                )))
            }
        })
    }

    /// Revalidate every remote lease in deterministic host order immediately
    /// before a final scanner metadata write.  A peer restart removes its
    /// process-owned token table and changes its activity session, so an old
    /// generation cannot pass this proof even when the numeric generation is
    /// reused.
    pub fn validate_scanner_publication_leases<'a>(
        &'a self,
        grants: &'a [ScannerPublicationLeaseGrant],
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut grants = grants.to_vec();
            grants.sort_by(|left, right| left.host.cmp(&right.host));
            for pair in grants.windows(2) {
                if pair[0].host == pair[1].host {
                    return Err(Error::other(format!("duplicate scanner publication lease target: {}", pair[0].host)));
                }
            }
            for grant in grants {
                let Some(client) = self
                    .peer_clients
                    .iter()
                    .flatten()
                    .find(|client| client.grid_host == grant.host)
                    .cloned()
                else {
                    return Err(Error::other(format!("scanner publication lease peer {} is unavailable", grant.host)));
                };
                client.validate_scanner_publication_lease(&grant.lease).await.map_err(|err| {
                    Error::other(format!("scanner publication lease validation failed for {}: {err}", grant.host))
                })?;
            }
            Ok(())
        })
    }

    pub fn reload_site_replication_config(&self) -> BoxFuture<'_, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                futures.push(async move {
                    if let Some(client) = client {
                        match client.reload_site_replication_config().await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn load_transition_tier_config(&self) -> BoxFuture<'_, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter() {
                futures.push(async move {
                    if let Some(client) = client {
                        match client.load_transition_tier_config().await {
                            Ok(_) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: None,
                            },
                            Err(e) => NotificationPeerErr {
                                host: client.host.to_string(),
                                err: Some(e),
                            },
                        }
                    } else {
                        NotificationPeerErr {
                            host: "".to_string(),
                            err: Some(Error::other("peer is not reachable")),
                        }
                    }
                });
            }
            join_all(futures).await
        })
    }

    /// Starts one immediate configuration reload worker per peer. Concurrent
    /// tier mutations share the existing worker for that peer.
    pub fn spawn_transition_tier_config_reload_workers(self: &Arc<Self>) {
        self.spawn_transition_tier_config_reload_workers_with_cancel_token(runtime_sources::background_services_cancel_token());
    }

    fn spawn_transition_tier_config_reload_workers_with_cancel_token(self: &Arc<Self>, cancel_token: Option<CancellationToken>) {
        let Some(cancel_token) = cancel_token else {
            warn!(
                event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                action = "reload_transition_tier_config",
                result = "background_service_unavailable",
                "notification peer propagation"
            );
            return;
        };
        for (peer_index, client) in self.peer_clients.iter().enumerate() {
            let Some(client) = client.clone() else {
                warn!(
                    event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    action = "reload_transition_tier_config",
                    peer_index,
                    result = "peer_unreachable",
                    "notification peer propagation"
                );
                continue;
            };
            let host = client.grid_host.clone();
            if !self.reserve_tier_config_reload_worker(&host) {
                debug!(
                    event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    action = "reload_transition_tier_config",
                    host,
                    result = "coalesced",
                    "notification peer propagation"
                );
                continue;
            }
            let sys = Arc::clone(self);
            let cancel_token = cancel_token.clone();
            tokio::spawn(async move {
                run_tier_config_reload_worker(sys, host, cancel_token, move || {
                    let client = client.clone();
                    async move { client.load_transition_tier_config_single_attempt_outcome().await }
                })
                .await;
            });
        }
    }

    fn reserve_tier_config_reload_worker(&self, host: &str) -> bool {
        let mut workers = self
            .tier_config_reload_workers
            .lock()
            .expect("tier config reload worker state must not be poisoned");
        match workers.peers.get_mut(host) {
            Some(pending) => {
                *pending = true;
                false
            }
            None => {
                workers.peers.insert(host.to_string(), false);
                true
            }
        }
    }

    fn take_tier_config_reload_pending(&self, host: &str) -> bool {
        let mut workers = self
            .tier_config_reload_workers
            .lock()
            .expect("tier config reload worker state must not be poisoned");
        let Some(pending) = workers.peers.get_mut(host) else {
            return false;
        };
        let pending_reload = *pending;
        *pending = false;
        pending_reload
    }

    fn finish_tier_config_reload_worker(&self, host: &str) -> TierConfigReloadFinish {
        let mut workers = self
            .tier_config_reload_workers
            .lock()
            .expect("tier config reload worker state must not be poisoned");
        let Some(pending) = workers.peers.get_mut(host) else {
            return TierConfigReloadFinish::Completed;
        };
        if *pending {
            *pending = false;
            return TierConfigReloadFinish::Pending;
        }
        workers.peers.remove(host);
        TierConfigReloadFinish::Completed
    }

    fn cancel_tier_config_reload_worker(&self, host: &str) {
        let mut workers = self
            .tier_config_reload_workers
            .lock()
            .expect("tier config reload worker state must not be poisoned");
        workers.peers.remove(host);
    }

    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    fn tier_config_reload_worker_active(&self, host: &str) -> bool {
        self.tier_config_reload_workers
            .lock()
            .expect("tier config reload worker state must not be poisoned")
            .peers
            .contains_key(host)
    }

    pub fn prepare_tier_mutation(&self, mutation_id: Uuid, canonical_payload: Bytes) -> BoxFuture<'_, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                let payload = canonical_payload.clone();
                futures.push(async move {
                    if let Some(client) = client {
                        notification_peer_result(
                            client.host.to_string(),
                            client.prepare_tier_mutation(mutation_id, payload).await,
                        )
                    } else {
                        unreachable_notification_peer_err()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn commit_tier_mutation(&self, mutation_id: Uuid, canonical_payload: Bytes) -> BoxFuture<'_, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                let payload = canonical_payload.clone();
                futures.push(async move {
                    if let Some(client) = client {
                        notification_peer_result(client.host.to_string(), client.commit_tier_mutation(mutation_id, payload).await)
                    } else {
                        unreachable_notification_peer_err()
                    }
                });
            }
            join_all(futures).await
        })
    }

    pub fn abort_tier_mutation(
        &self,
        mutation_id: Uuid,
        canonical_prepare_payload: Bytes,
    ) -> BoxFuture<'_, Vec<NotificationPeerErr>> {
        Box::pin(async move {
            let mut futures = Vec::with_capacity(self.peer_clients.len());
            for client in self.peer_clients.iter().cloned() {
                let payload = canonical_prepare_payload.clone();
                futures.push(async move {
                    if let Some(client) = client {
                        notification_peer_result(client.host.to_string(), client.abort_tier_mutation(mutation_id, payload).await)
                    } else {
                        unreachable_notification_peer_err()
                    }
                });
            }
            join_all(futures).await
        })
    }
}

fn run_tier_config_reload_worker<'a, F, Fut>(
    sys: Arc<NotificationSys>,
    host: String,
    cancel_token: CancellationToken,
    reload: F,
) -> BoxFuture<'a, ()>
where
    F: FnMut() -> Fut + Send + 'a,
    Fut: Future<Output = TierConfigReloadOutcome> + Send + 'a,
{
    Box::pin(async move {
        let mut reload = reload;

        let mut retry_attempt = 0;
        loop {
            if cancel_token.is_cancelled() {
                sys.cancel_tier_config_reload_worker(&host);
                return;
            }
            let result = tokio::select! {
                _ = cancel_token.cancelled() => {
                    sys.cancel_tier_config_reload_worker(&host);
                    return;
                }
                result = reload() => result,
            };

            match result {
                TierConfigReloadOutcome::Success => match sys.finish_tier_config_reload_worker(&host) {
                    TierConfigReloadFinish::Completed => {
                        debug!(
                            event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                            action = "reload_transition_tier_config",
                            host,
                            result = "success",
                            "notification peer propagation"
                        );
                        return;
                    }
                    TierConfigReloadFinish::Pending => retry_attempt = 0,
                },
                TierConfigReloadOutcome::Terminal(err) => match sys.finish_tier_config_reload_worker(&host) {
                    TierConfigReloadFinish::Completed => {
                        // This peer keeps the previous tier configuration for good, so record
                        // why. Dropping the error here hides the only evidence of a divergent
                        // node behind an outcome label that cannot be acted on.
                        warn!(
                            event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                            action = "reload_transition_tier_config",
                            host,
                            outcome = "terminal",
                            error = ?err,
                            "tier configuration reload stopped after a terminal outcome"
                        );
                        return;
                    }
                    TierConfigReloadFinish::Pending => retry_attempt = 0,
                },
                TierConfigReloadOutcome::TransientReconnect(_) | TierConfigReloadOutcome::TransientRetrySameChannel(_) => {
                    let delay = tier_config_reload_retry_delay(retry_attempt);
                    retry_attempt = retry_attempt.saturating_add(1);
                    if sys.take_tier_config_reload_pending(&host) {
                        retry_attempt = 0;
                        continue;
                    }
                    if retry_attempt == 1 {
                        warn!(
                            event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                            action = "reload_transition_tier_config",
                            host,
                            retry_attempt,
                            retry_delay_ms = delay.as_millis(),
                            outcome = "transient",
                            "tier configuration reload failed; retrying"
                        );
                    } else if retry_attempt.is_power_of_two() {
                        debug!(
                            event = EVENT_NOTIFICATION_PEER_PROPAGATION,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                            action = "reload_transition_tier_config",
                            host,
                            retry_attempt,
                            retry_delay_ms = delay.as_millis(),
                            outcome = "transient",
                            "tier configuration reload retry failed"
                        );
                    }

                    tokio::select! {
                        _ = cancel_token.cancelled() => {
                            sys.cancel_tier_config_reload_worker(&host);
                            return;
                        }
                        _ = sleep(delay) => {}
                    }
                }
            }
        }
    })
}

fn tier_config_reload_retry_delay(retry_attempt: u32) -> Duration {
    let multiplier = 1_u32 << retry_attempt.min(6);
    TIER_CONFIG_RELOAD_RETRY_BASE
        .checked_mul(multiplier)
        .unwrap_or(TIER_CONFIG_RELOAD_RETRY_CAP)
        .min(TIER_CONFIG_RELOAD_RETRY_CAP)
}

fn scanner_activity_with_timeout<'a, F>(
    timeout_duration: Duration,
    host: &'a str,
    activity: F,
) -> BoxFuture<'a, Result<ScannerPeerActivity>>
where
    F: Future<Output = Result<ScannerPeerActivity>> + Send + 'a,
{
    Box::pin(async move {
        timeout(timeout_duration, activity)
            .await
            .map_err(|_| Error::other(format!("scanner activity peer {host} timed out after {timeout_duration:?}")))?
    })
}

/// Classify transport-only activity failures without treating an answered
/// peer's application error as an outage.
pub fn scanner_peer_transport_error_message_is_retryable(error: &str) -> bool {
    crate::cluster::rpc::client::message_has_network_needle(error)
}

fn scanner_activity_should_retry(first_error: Option<&Error>, timed_out: bool) -> bool {
    timed_out || first_error.is_some_and(PeerRestClient::is_network_like_error)
}

/// Retry one activity probe after a bounded reconnect when the first attempt
/// failed at the transport boundary.  A peer that answered with an invalid or
/// incompatible activity response is not retried here: it must remain a hard
/// fail-closed result for the all-peer publication proof.
fn scanner_activity_with_retry<'a>(client: &'a PeerRestClient, host: &'a str) -> BoxFuture<'a, Result<ScannerPeerActivity>> {
    Box::pin(async move {
        let first = timeout(SCANNER_ACTIVITY_PROBE_TIMEOUT, client.scanner_activity()).await;
        let should_retry = match &first {
            Ok(Ok(_)) => false,
            Ok(Err(err)) => scanner_activity_should_retry(Some(err), false),
            Err(_) => scanner_activity_should_retry(None, true),
        };

        match first {
            Ok(Ok(activity)) => return Ok(activity),
            Ok(Err(err)) if !should_retry => return Err(err),
            Ok(Err(err)) => {
                debug!(peer = host, error = %err, "scanner activity probe failed on first transport attempt; reconnecting");
                client.prepare_retry().await;
            }
            Err(_) => {
                debug!(peer = host, timeout = ?SCANNER_ACTIVITY_PROBE_TIMEOUT, "scanner activity probe timed out on first attempt; reconnecting");
                client.prepare_retry().await;
            }
        }

        match timeout(SCANNER_ACTIVITY_PROBE_TIMEOUT, client.scanner_activity()).await {
            Ok(result) => result,
            Err(_) => {
                client.evict_connection().await;
                Err(Error::Timeout)
            }
        }
    })
}

fn scanner_dirty_usage_snapshot_with_retry<'a>(
    client: &'a PeerRestClient,
    host: &'a str,
) -> BoxFuture<'a, Result<ScannerPeerDirtyUsageSnapshot>> {
    Box::pin(async move {
        let first = timeout(SCANNER_ACTIVITY_PROBE_TIMEOUT, client.scanner_dirty_usage_snapshot()).await;
        let should_retry = match &first {
            Ok(Ok(_)) => false,
            Ok(Err(err)) => scanner_activity_should_retry(Some(err), false),
            Err(_) => scanner_activity_should_retry(None, true),
        };

        match first {
            Ok(Ok(snapshot)) => return Ok(snapshot),
            Ok(Err(err)) if !should_retry => return Err(err),
            Ok(Err(err)) => {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    result = "retrying",
                    capability = "scanner_dirty_usage_snapshot",
                    peer = host,
                    error = %err,
                    "notification capability probe retrying"
                );
                client.prepare_retry().await;
            }
            Err(_) => {
                debug!(
                    event = EVENT_NOTIFICATION_CAPABILITY_PROBE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                    result = "retrying",
                    capability = "scanner_dirty_usage_snapshot",
                    peer = host,
                    timeout = ?SCANNER_ACTIVITY_PROBE_TIMEOUT,
                    "notification capability probe retrying"
                );
                client.prepare_retry().await;
            }
        }

        match timeout(SCANNER_ACTIVITY_PROBE_TIMEOUT, client.scanner_dirty_usage_snapshot()).await {
            Ok(result) => result,
            Err(_) => {
                client.evict_connection().await;
                Err(Error::Timeout)
            }
        }
    })
}

#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
fn call_peer_with_timeout<'a, F, Fut>(
    timeout_dur: Duration,
    host_label: &'a str,
    op: F,
    fallback: impl FnOnce() -> ServerProperties + Send + 'a,
) -> BoxFuture<'a, ServerProperties>
where
    F: FnOnce() -> Fut + Send + 'a,
    Fut: Future<Output = Result<ServerProperties>> + Send + 'a,
{
    Box::pin(async move {
        match timeout(timeout_dur, op()).await {
            Ok(Ok(info)) => info,
            Ok(Err(err)) => {
                warn!("peer {host_label} server_info failed: {err}");
                fallback()
            }
            Err(_) => {
                warn!("peer {host_label} server_info timed out after {:?}", timeout_dur);
                fallback()
            }
        }
    })
}

fn storage_info_observation(
    host: &str,
    status: StorageInfoProbeStatus,
    cached: bool,
    last_success: Option<(SystemTime, Instant)>,
) -> StorageInfoObservation {
    StorageInfoObservation {
        endpoint: host.to_string(),
        status,
        cached,
        last_success_unix_millis: last_success
            .and_then(|(wall, _)| wall.duration_since(SystemTime::UNIX_EPOCH).ok())
            .and_then(|age| u64::try_from(age.as_millis()).ok()),
        snapshot_age_seconds: last_success.map(|(_, monotonic)| monotonic.elapsed().as_secs()),
        error_code: None,
    }
}

/// An admin RPC failure is missing evidence, not evidence of failed drives.
/// Preserve bounded historical inventory without presenting its states as live.
fn handle_peer_failure(
    cache: Option<&Mutex<PeerAdminCache>>,
    host: &str,
    endpoints: &EndpointServerPools,
    error: &Error,
) -> Option<StorageInfo> {
    let mut cache = cache.map(|cache| cache.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    let last_success = cache.as_ref().and_then(|cache| cache.last_storage_success);
    let historical = cache
        .as_ref()
        .filter(|_| last_success.is_some_and(|(_, when)| when.elapsed() < STORAGE_INFO_CACHE_MAX_AGE))
        .and_then(|cache| cache.last_storage_info.clone());
    let cached = historical.is_some();
    let mut info = historical.unwrap_or_else(|| {
        let mut disks = synthesized_disks(host, endpoints, ItemState::Unknown);
        restore_provisioned_drive_totals(&mut disks, cache.as_ref().and_then(|cache| cache.last_storage_info.as_ref()));
        StorageInfo {
            disks,
            ..Default::default()
        }
    });
    if let Some(cache) = &mut cache {
        cache.storage_failures = cache.storage_failures.saturating_add(1);
        if cache.storage_failures == 1 {
            warn!(
                event = EVENT_STORAGE_INFO_PROBE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_NOTIFICATION,
                state = "failed",
                peer = host,
                error_code = ?error.code(),
                cached,
                "Storage inventory probe failed; current drive health is unknown"
            );
        }
    }
    for disk in &mut info.disks {
        let has_capacity = disk.has_capacity_observation();
        disk.state = rustfs_madmin::ITEM_UNKNOWN.to_string();
        disk.runtime_state = Some(rustfs_madmin::ITEM_UNKNOWN.to_string());
        disk.offline_duration_seconds = None;
        disk.capacity_observation_source = Some(if has_capacity { "snapshot" } else { "missing" }.to_string());
        disk.capacity_observation_age_seconds = if has_capacity {
            disk.capacity_observation_age_seconds
                .zip(last_success)
                .map(|(age, (_, when))| age.saturating_add(when.elapsed().as_secs()))
        } else {
            None
        };
        disk.local = false;
    }
    info.observations = vec![storage_info_observation(
        host,
        StorageInfoProbeStatus::Failed,
        cached,
        last_success,
    )];
    info.observations[0].error_code = Some(format!("{:?}", error.code()));
    Some(info)
}

fn restore_provisioned_drive_totals(disks: &mut [rustfs_madmin::Disk], previous: Option<&StorageInfo>) {
    let Some(previous) = previous else {
        return;
    };
    let mut totals = None;
    for disk in disks.iter_mut().filter(|disk| !disk.has_capacity_observation()) {
        let totals = totals.get_or_insert_with(|| {
            previous
                .disks
                .iter()
                .filter_map(|disk| {
                    let total = if disk.has_capacity_observation() {
                        disk.total_space
                    } else {
                        disk.last_known_total_space?
                    };
                    Some(((disk.endpoint.as_str(), disk.pool_index, disk.set_index, disk.disk_index), total))
                })
                .collect::<HashMap<_, _>>()
        });
        disk.last_known_total_space = totals
            .get(&(disk.endpoint.as_str(), disk.pool_index, disk.set_index, disk.disk_index))
            .copied();
    }
}

fn normalize_and_cache_peer_storage_info(cache: Option<&Mutex<PeerAdminCache>>, host: &str, info: &mut StorageInfo) {
    // `Disk::local` is relative to this aggregator, not to the peer that
    // produced the response.
    for disk in &mut info.disks {
        disk.local = false;
    }
    let last_success = (SystemTime::now(), Instant::now());
    // The aggregator owns probe provenance, including when an older peer
    // returns no observation or a peer sends its own observation fields.
    info.observations = vec![storage_info_observation(
        host,
        StorageInfoProbeStatus::Succeeded,
        false,
        Some(last_success),
    )];

    let Some(cache) = cache else {
        return;
    };

    let mut c = match cache.lock() {
        Ok(cache) => cache,
        Err(poisoned) => {
            warn!("peer {host} storage_info cache mutex poisoned");
            poisoned.into_inner()
        }
    };
    if c.storage_failures > 0 {
        info!(
            event = EVENT_STORAGE_INFO_PROBE,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_NOTIFICATION,
            state = "succeeded",
            peer = host,
            probe = "storage_info",
            consecutive_failures = c.storage_failures,
            "Storage inventory probe recovered"
        );
    }
    restore_provisioned_drive_totals(&mut info.disks, c.last_storage_info.as_ref());
    c.last_storage_info = Some(info.clone());
    c.last_storage_success = Some(last_success);
    c.storage_failures = 0;
}

/// Independent liveness evidence for a peer, gathered from the local disk-health
/// heartbeat rather than the admin RPC path. `any_online` is true when at least
/// one of the peer's drives is still answering the ~15s health check; `disks`
/// carries a per-drive entry (state `"ok"` when online, `"offline"` when the
/// heartbeat marks it faulty) so a `degraded` member's drives are counted for
/// real. See rustfs/backlog#1049 (P0-B).
struct PeerDiskHealth {
    any_online: bool,
    disks: Vec<rustfs_madmin::Disk>,
}

struct PeerServerInfoProbe {
    host: String,
    result: std::result::Result<ServerProperties, PeerServerInfoProbeFailure>,
}

enum PeerServerInfoProbeFailure {
    Rpc { health: Option<PeerDiskHealth> },
    NoClient,
}

/// Consult the local disk-health state for `host` without issuing any RPC.
///
/// On the aggregating node a peer's drives are remote-disk handles whose
/// `is_online()` is a pure atomic read of the heartbeat tracker (independent of
/// the admin `server_info` RPC that just failed). Returns `None` when the store
/// is not initialized or the host owns no drives in the topology.
fn peer_disk_health(host: &str) -> BoxFuture<'_, Option<PeerDiskHealth>> {
    Box::pin(async move {
        let store = runtime_sources::object_store_handle()?;

        let mut disks = Vec::new();
        let mut any_online = false;
        for sets in store.pools.iter() {
            for set in sets.disk_set.iter() {
                let guard = set.disks.read().await;
                for (idx, slot) in guard.iter().enumerate() {
                    let Some(ep) = set.set_endpoints.get(idx) else {
                        continue;
                    };
                    if !endpoint_host_matches(host, &ep.host_port()) {
                        continue;
                    }
                    let online = match slot {
                        Some(disk) => disk.is_online().await,
                        None => false,
                    };
                    any_online |= online;
                    // A live drive is counted online via the DriveState "ok" string;
                    // a faulty one is counted offline. This keeps a degraded member's
                    // drives in the real online/offline buckets.
                    disks.push(rustfs_madmin::Disk {
                        endpoint: ep.to_string(),
                        state: if online {
                            rustfs_heal_contracts::heal_channel::DriveState::Ok.to_string()
                        } else {
                            ItemState::Offline.to_string().to_owned()
                        },
                        pool_index: ep.pool_idx,
                        set_index: ep.set_idx,
                        disk_index: ep.disk_idx,
                        ..Default::default()
                    });
                }
            }
        }

        if disks.is_empty() {
            None
        } else {
            Some(PeerDiskHealth { any_online, disks })
        }
    })
}

fn peer_disk_health_with_deadline(host: &str, deadline: Instant) -> BoxFuture<'_, Option<PeerDiskHealth>> {
    Box::pin(async move {
        let remaining = remaining_admin_peer_probe_timeout(deadline)?;
        timeout(remaining, peer_disk_health(host)).await.ok().flatten()
    })
}

/// Handle a peer failure for server_info: return cached data if available, or
/// classify the member as `unknown` / `degraded` / `offline` depending on how
/// many consecutive probes have failed and whether the peer's drives are still
/// answering the local disk-health heartbeat.
///
/// - Below the failure threshold with no cached snapshot: `unknown` (probe
///   missed this cycle but the member is not confirmed down).
/// - At/after the threshold with drives still online: `degraded` (the admin RPC
///   is stuck but the node is alive and serving data) — this is what stops a
///   healthy node from rotating through a false `offline` (rustfs/backlog#1049).
/// - At/after the threshold with drives also offline: `offline` (confirmed).
///
/// Synthesized entries always carry one drive per endpoint so the pool's drive
/// totals stay balanced.
fn handle_server_info_failure(
    cache: Option<&Mutex<PeerAdminCache>>,
    host: &str,
    endpoints: &EndpointServerPools,
    peer_health: Option<&PeerDiskHealth>,
) -> ServerProperties {
    let Some(cache) = cache else {
        return unknown_server_properties(host, endpoints);
    };

    let mut c = match cache.lock() {
        Ok(cache) => cache,
        Err(poisoned) => {
            warn!("peer {host} server_info cache mutex poisoned");
            poisoned.into_inner()
        }
    };
    c.server_failures += 1;

    if let Some(ref cached) = c.last_server_info
        && c.server_failures < CONSECUTIVE_FAILURE_THRESHOLD
    {
        if cached_snapshot_is_fresh(c.last_server_success) {
            debug!(
                event = "peer_probe_failure",
                peer = host,
                consecutive_failures = c.server_failures,
                threshold = CONSECUTIVE_FAILURE_THRESHOLD,
                "peer server_info probe failed; returning cached state until the offline threshold is reached"
            );
            return cached.clone();
        }
        // The cached snapshot is too old to keep reporting as `online`; fall
        // through to the live unknown/degraded/offline classification below
        // instead of masking a down peer with a stale success (P2).
        debug!(
            event = "peer_cache_stale",
            peer = host,
            max_age_secs = SERVER_INFO_CACHE_MAX_AGE.as_secs(),
            "cached server_info snapshot is stale; reclassifying from live signals instead of reporting stale online"
        );
    }

    if c.server_failures >= CONSECUTIVE_FAILURE_THRESHOLD {
        // Drives still answering the heartbeat: the node is alive, only its
        // admin surface is unreachable — report `degraded`, not `offline`, so a
        // stuck admin path does not read as an ejected node.
        if let Some(health) = peer_health.filter(|h| h.any_online) {
            if c.server_failures == CONSECUTIVE_FAILURE_THRESHOLD {
                warn!(
                    event = "peer_marked_degraded",
                    peer = host,
                    consecutive_failures = c.server_failures,
                    threshold = CONSECUTIVE_FAILURE_THRESHOLD,
                    "peer admin server_info keeps failing but its drives are online; reporting degraded (not offline)"
                );
            } else {
                debug!(
                    event = "peer_still_degraded",
                    peer = host,
                    consecutive_failures = c.server_failures,
                    "peer admin server_info still failing while its drives remain online"
                );
            }
            return degraded_server_properties(host, &health.disks);
        }

        // Log the transition exactly once (at the crossing) so the console's
        // "node offline" verdict has a matching WARN in the observer's logs
        // (rustfs/backlog#888: nodes were marked offline with no log naming
        // the transition). Later failures while already offline stay at DEBUG
        // to avoid repeating the warning every probe cycle.
        if c.server_failures == CONSECUTIVE_FAILURE_THRESHOLD {
            warn!(
                event = "peer_marked_offline",
                peer = host,
                consecutive_failures = c.server_failures,
                threshold = CONSECUTIVE_FAILURE_THRESHOLD,
                "marking peer offline for admin/console reporting after consecutive server_info failures; \
                 a background recovery probe will restore it automatically once reachable"
            );
        } else {
            debug!(
                event = "peer_still_offline",
                peer = host,
                consecutive_failures = c.server_failures,
                "peer server_info probe failed while peer is already reported offline"
            );
        }
        return offline_server_properties(host, endpoints);
    }

    unknown_server_properties(host, endpoints)
}

fn publish_server_info_probe_round(
    caches: &[Mutex<PeerAdminCache>],
    endpoints: &EndpointServerPools,
    probes: Vec<PeerServerInfoProbe>,
) -> Vec<ServerProperties> {
    probes
        .into_iter()
        .enumerate()
        .map(|(idx, probe)| {
            let cache = caches.get(idx);
            match probe.result {
                Ok(info) => {
                    update_server_info_cache(cache, &probe.host, &info);
                    info
                }
                Err(PeerServerInfoProbeFailure::Rpc { health }) => {
                    handle_server_info_failure(cache, &probe.host, endpoints, health.as_ref())
                }
                Err(PeerServerInfoProbeFailure::NoClient) => unknown_server_properties(&probe.host, endpoints),
            }
        })
        .collect()
}

fn update_server_info_cache(cache: Option<&Mutex<PeerAdminCache>>, host: &str, info: &ServerProperties) {
    let Some(cache) = cache else {
        return;
    };

    let mut c = match cache.lock() {
        Ok(cache) => cache,
        Err(poisoned) => {
            warn!("peer {host} server_info cache mutex poisoned");
            poisoned.into_inner()
        }
    };
    if c.server_failures >= CONSECUTIVE_FAILURE_THRESHOLD {
        info!(
            event = "peer_recovered_online",
            peer = host,
            consecutive_failures = c.server_failures,
            "peer server_info probe succeeded again; peer is back online for admin/console reporting"
        );
    }
    c.last_server_info = Some(info.clone());
    c.last_server_success = Some(SystemTime::now());
    c.server_failures = 0;
}

/// Whether a cached server_info snapshot is recent enough to still report as
/// `online` on a probe failure. A missing timestamp means no age information is
/// available (e.g. a snapshot set without going through the success path in a
/// test); such a snapshot is treated as fresh to preserve the prior behavior,
/// while a clock that went backwards is treated as stale. See P2 in
/// rustfs/backlog#1049.
fn cached_snapshot_is_fresh(last_success: Option<SystemTime>) -> bool {
    match last_success {
        Some(at) => at.elapsed().map(|age| age < SERVER_INFO_CACHE_MAX_AGE).unwrap_or(false),
        None => true,
    }
}

/// A member that could not be probed this cycle and is not confirmed down.
/// Carries the endpoint's drives (marked `unknown`) so the pool's drive totals
/// stay balanced instead of the member's drives vanishing from the summary.
fn unknown_server_properties(host: &str, endpoints: &EndpointServerPools) -> ServerProperties {
    ServerProperties {
        endpoint: host.to_string(),
        state: ItemState::Unknown.to_string().to_owned(),
        disks: synthesized_disks(host, endpoints, ItemState::Unknown),
        ..Default::default()
    }
}

fn offline_server_properties(host: &str, endpoints: &EndpointServerPools) -> ServerProperties {
    ServerProperties {
        uptime: runtime_sources::boot_uptime_secs(),
        version: get_commit_id(),
        endpoint: host.to_string(),
        state: ItemState::Offline.to_string().to_owned(),
        disks: synthesized_disks(host, endpoints, ItemState::Offline),
        ..Default::default()
    }
}

/// A member whose admin RPC is unreachable but whose drives are still online.
/// Carries the per-drive health observed from the local heartbeat so the drives
/// land in the real online/offline buckets while the member reads as degraded.
fn degraded_server_properties(host: &str, disks: &[rustfs_madmin::Disk]) -> ServerProperties {
    ServerProperties {
        uptime: runtime_sources::boot_uptime_secs(),
        version: get_commit_id(),
        endpoint: host.to_string(),
        state: ItemState::Degraded.to_string().to_owned(),
        disks: disks.to_vec(),
        ..Default::default()
    }
}

/// Enumerate the drives a host owns from the pool topology, tagged with the
/// given member state. Used to synthesize drive entries for a member whose
/// properties RPC could not be answered, so summary counters stay complete.
fn synthesized_disks(host: &str, endpoints: &EndpointServerPools, state: ItemState) -> Vec<rustfs_madmin::Disk> {
    let mut disks = Vec::new();

    for pool in endpoints.as_ref() {
        for ep in pool.endpoints.as_ref() {
            if (host.is_empty() && ep.is_local) || endpoint_host_matches(host, &ep.host_port()) {
                disks.push(rustfs_madmin::Disk {
                    endpoint: ep.to_string(),
                    state: state.to_string().to_owned(),
                    pool_index: ep.pool_idx,
                    set_index: ep.set_idx,
                    disk_index: ep.disk_idx,
                    ..Default::default()
                });
            }
        }
    }

    disks
}

/// Whether `peer_host` refers to the same node as an endpoint whose
/// `host_port()` is `ep_host_port`.
///
/// Current topology clients preserve the endpoint `hostname:port`, so the
/// direct comparison is the normal path. The resolution fallback keeps
/// compatibility with older or manually constructed clients whose `XHost`
/// contains a resolved `IP:port` (rustfs/rustfs#4607 follow-up).
fn endpoint_host_matches(peer_host: &str, ep_host_port: &str) -> bool {
    if peer_host == ep_host_port {
        return true;
    }
    XHost::try_from(ep_host_port.to_string())
        .map(|resolved| resolved.to_string() == peer_host)
        .unwrap_or(false)
}

fn aggregate_notification_failures(operation: &str, failures: Vec<String>) -> Result<()> {
    if failures.is_empty() {
        return Ok(());
    }

    Err(Error::other(format!(
        "{operation} encountered {} failure(s): {}",
        failures.len(),
        failures.join(" | ")
    )))
}

fn aggregate_scanner_dirty_usage_acknowledgement_results(
    results: Vec<(String, Result<ScannerPeerActivity>)>,
    mut failures: Vec<String>,
) -> Result<bool> {
    let mut dirty_usage_pending = false;
    for (host, result) in results {
        match result {
            Ok(activity) => {
                dirty_usage_pending |= activity.dirty_usage_pending != Some(false);
            }
            Err(err) => failures.push(format!("peer {host} scanner dirty usage acknowledgement failed: {err}")),
        }
    }
    aggregate_notification_failures("acknowledge_scanner_dirty_usage", failures)?;
    Ok(dirty_usage_pending)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::lifecycle::tier_last_day_stats::LastDayTierStats;
    use rustfs_data_usage::TierStats;

    #[test]
    fn scanner_lease_acquisition_error_identifies_peer_and_preserves_retry_suffix() {
        for (observational_only, purpose) in [(false, "authoritative"), (true, "observational")] {
            let reason = "scanner publication lease is blocked by pending namespace commit";
            let error = scanner_publication_lease_acquisition_error(
                "peer-a.example.invalid:9000",
                observational_only,
                Error::other(reason),
            )
            .to_string();
            assert!(error.contains("peer-a.example.invalid:9000"), "missing peer: {error}");
            assert!(error.contains(purpose), "missing purpose: {error}");
            assert!(error.ends_with(reason), "retry classification must retain the original suffix");
        }
    }

    fn ring(total_size: u64) -> LastDayTierStats {
        let mut stats = LastDayTierStats::default();
        stats.add_stats(TierStats {
            total_size,
            num_versions: 1,
            num_objects: 1,
        });
        stats
    }

    /// rustfs/rustfs#8014: IAM finalization starts the fleet probe before the
    /// notification system is published. The first probe therefore fails
    /// closed, and a single node used to wait a full probe interval before the
    /// durable quota capability appeared, even though `/health` was already
    /// reporting ok. The probe must retry promptly while it waits for startup
    /// to publish the notification system.
    #[tokio::test]
    async fn fleet_probe_publishes_promptly_once_the_notification_system_appears() {
        if current_probe_topology().is_some() || GLOBAL_NOTIFICATION_SYS.load().is_some() {
            // Process-wide state was bound by another test in this binary. The
            // startup ordering under test needs a fresh process; nextest
            // (the authoritative runner) always provides one.
            eprintln!("skipping: fleet probe globals already bound in this process");
            return;
        }

        // Share the fingerprint every other proof-installing test in this crate
        // binds, so the plain `cargo test` fallback cannot see two topologies.
        start_remote_version_state_fleet_probe("object-transaction-fencing-test".to_string());
        sleep(Duration::from_millis(300)).await;
        assert!(
            acquire_cross_pool_fence_fleet_proof().is_none(),
            "no capability proof may exist before the notification system is published"
        );

        let published_at = Instant::now();
        new_global_notification_sys(EndpointServerPools::default())
            .await
            .expect("single-node notification system initializes");

        let observed = timeout(Duration::from_secs(2), async {
            while acquire_cross_pool_fence_fleet_proof().is_none() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(
            observed.is_ok(),
            "single-node cross-pool fence proof should publish within 2s of the notification system, waited {:?}",
            published_at.elapsed()
        );
    }

    #[test]
    fn merging_peer_rings_sums_each_tier_without_double_counting() {
        let mut cluster = DailyAllTierStats::from([("WARM".to_string(), ring(10))]);

        merge_tier_daily_stats(
            &mut cluster,
            DailyAllTierStats::from([("WARM".to_string(), ring(20)), ("COLD".to_string(), ring(5))]),
        );

        assert_eq!(
            cluster.get("WARM").expect("the shared tier must survive the merge").total(),
            TierStats {
                total_size: 30,
                num_versions: 2,
                num_objects: 2,
            },
            "both nodes' completions belong in the cluster total"
        );
        assert_eq!(
            cluster.get("COLD").expect("a tier only one node saw must be kept").total(),
            TierStats {
                total_size: 5,
                num_versions: 1,
                num_objects: 1,
            }
        );
    }

    #[test]
    fn a_single_member_result_is_complete_and_a_missing_peer_is_not() {
        let complete = ClusterTierDailyStats {
            stats: DailyAllTierStats::new(),
            nodes_reporting: 1,
            nodes_expected: 1,
            unavailable_nodes: Vec::new(),
        };
        assert!(complete.is_complete(), "a single-member deployment reports its whole cluster");

        let partial = ClusterTierDailyStats {
            stats: DailyAllTierStats::new(),
            nodes_reporting: 1,
            nodes_expected: 2,
            unavailable_nodes: vec!["node-b:9000".to_string()],
        };
        assert!(!partial.is_complete(), "a silent member must make the sum partial");
    }

    #[test]
    fn directory_recovery_only_wakes_on_a_new_or_restored_writer_proof() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let peers = BTreeMap::from([("test:9000".to_owned(), Uuid::from_u128(1))]);
        let now = Instant::now();
        let publish = |topology, peers, now| {
            let (err, wake) = publish_directory_writer_probe_result(&slot, topology, Ok(peers), now);
            assert!(err.is_none());
            wake
        };
        assert!(publish("a", peers.clone(), now));
        assert!(!publish("a", peers.clone(), now));
        let expired = now + Duration::from_secs(3600);
        assert!(publish("a", peers.clone(), expired));
        assert!(!publish("a", peers.clone(), expired));
        let (err, wake) = publish_directory_writer_probe_result(&slot, "a", Err(Error::other("peer down")), expired);
        assert!(err.is_some() && !wake);
        assert!(publish("a", peers.clone(), expired));
        assert!(publish("b", peers, expired));
        let restarted = BTreeMap::from([("test:9000".to_owned(), Uuid::from_u128(2))]);
        assert!(publish("b", restarted.clone(), expired));
        assert!(!publish("b", restarted, expired));
    }

    #[test]
    fn directory_writes_require_the_current_topology_and_every_peer_at_v9() {
        let peers = BTreeMap::from([("node-b:9000".to_owned(), Uuid::new_v4())]);
        let mut expected = BTreeSet::from(["node-b:9000".to_owned()]);
        let now = Instant::now();
        let mut state = FleetCapabilityProofState::default();
        assert!(directory_writer_policy_result(&Ok((peers.clone(), 5))).is_err());
        assert!(directory_writer_policy_result(&Ok((peers.clone(), 6))).is_err());
        assert!(directory_writer_policy_result(&Err(Error::other("unreachable"))).is_err());
        assert!(!directory_writer_proof_covers(&state, "active", &expected, now));
        assert!(directory_writer_policy_result(&Ok((peers.clone(), 7))).is_err());
        assert!(directory_writer_policy_result(&Ok((peers.clone(), 8))).is_err());
        let approved =
            directory_writer_policy_result(&Ok((peers, DIRECTORY_WRITER_POLICY_SUPPORTED_VERSION))).expect("all v9 peers");
        assert!(publish_fleet_capability_proof_ok_state(&mut state, "active", approved, now).is_none());
        assert!(directory_writer_proof_covers(&state, "active", &expected, now));
        assert!(!directory_writer_proof_covers(&state, "changed", &expected, now));
        assert!(!directory_writer_proof_covers(
            &state,
            "active",
            &expected,
            now + Duration::from_secs(3600)
        ));
        expected.insert("node-c:9000".to_owned());
        assert!(!directory_writer_proof_covers(&state, "active", &expected, now));
        expected.remove("node-c:9000");
        revoke_fleet_capability_proof_state(&mut state);
        assert!(!directory_writer_proof_covers(&state, "active", &expected, now));
    }

    #[test]
    fn mixed_directory_writer_versions_revoke_only_the_directory_proof_until_upgrade_completes() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let expected = BTreeSet::from(["node-b:9000".to_owned(), "node-c:9000".to_owned()]);
        let now = Instant::now();
        for (versions, writable) in [
            ([9, 9], true),
            ([8, 9], false),
            ([9, 8], false),
            ([7, 8], false),
            ([8, 7], false),
            ([7, 7], false),
            ([8, 8], false),
            ([9, 9], true),
            ([10, 10], true),
        ] {
            let responses = || {
                expected
                    .iter()
                    .zip(versions)
                    .map(|(peer, version)| Ok((peer.clone(), version, Uuid::new_v4())))
            };
            let legacy = cross_pool_fence_fleet_result(responses()).expect("existing wire policy");
            assert_eq!(legacy.1, 8_u32.min(versions[0]).min(versions[1]));
            assert!(directory_writer_policy_result(&Ok(legacy)).is_err());
            let probe = storage_policy_fleet_result(responses(), DIRECTORY_WRITER_POLICY_SUPPORTED_VERSION);
            let directory = directory_writer_policy_result(&probe);
            let (peers, minimum) = probe.expect("all peers support the older independent policies");
            assert_eq!(minimum, 9_u32.min(versions[0]).min(versions[1]));
            let (generic, journal, decommission, reconcile) = cross_pool_fence_policy_results(peers, minimum);
            assert!(generic.is_ok() && journal.is_ok() && decommission.is_ok() && reconcile.is_ok());
            assert_eq!(publish_fleet_capability_probe_result(&slot, "active", directory, now).is_none(), writable);
            assert_eq!(
                directory_writer_proof_covers(&slot.read().expect("proof"), "active", &expected, now),
                writable
            );
        }
    }

    #[tokio::test]
    async fn directory_writer_probe_wakes_on_refresh_and_uses_fast_degraded_retry() {
        // Consume any pre-existing permit first, then confirm trigger_fleet_capability_probe_refresh
        // wakes DIRECTORY_WRITER_PROBE_WAKE immediately instead of waiting a full 10s-60s interval.
        let _ = timeout(Duration::from_millis(1), DIRECTORY_WRITER_PROBE_WAKE.notified()).await;
        trigger_fleet_capability_probe_refresh();
        timeout(Duration::from_millis(50), DIRECTORY_WRITER_PROBE_WAKE.notified())
            .await
            .expect("directory writer probe wake signal must be delivered");
        assert_eq!(fleet_capability_degraded_retry_delay(7, 1), Duration::from_millis(250));
        assert_eq!(fleet_capability_degraded_retry_delay(16, 1), Duration::from_secs(2));
    }

    #[test]
    fn copyback_retirement_requires_support_from_every_peer() {
        let peers = BTreeMap::from([("node-b:9000".to_string(), Uuid::new_v4())]);
        assert!(require_writer_fleet(&peers, 7, VERSION_PLACEMENT_POLICY_SUPPORTED_VERSION).is_ok());
        assert!(require_writer_fleet(&peers, 7, RESTORE_COPYBACK_RETIREMENT_VERSION).is_err());
        assert!(require_writer_fleet(&BTreeMap::new(), 8, RESTORE_COPYBACK_RETIREMENT_VERSION).is_err());
        assert!(require_writer_fleet(&peers, 8, RESTORE_COPYBACK_RETIREMENT_VERSION).is_ok());
        assert!(
            require_writer_fleet(
                &peers,
                LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION,
                RESTORE_COPYBACK_RETIREMENT_VERSION
            )
            .is_ok()
        );
    }

    #[test]
    fn cross_pool_policy_versions_authorize_only_their_supported_protocols() {
        assert!(sharded_quota_policy(BTreeMap::new(), 5).is_err());
        assert!(sharded_quota_policy(BTreeMap::new(), 6).is_ok());
        let peers = BTreeMap::from([("node-b:9000".to_string(), Uuid::new_v4())]);
        let (generic_v2, journal_v2, decommission_v2, reconcile_v2) = cross_pool_fence_policy_results(peers.clone(), 2);
        assert!(generic_v2.is_ok(), "v2 remains valid for existing cross-pool fencing");
        assert!(journal_v2.is_err(), "a mixed v2/v3 fleet must fail closed for journal-v6 deletion");
        assert!(decommission_v2.is_err(), "v2 cannot authorize the sticky per-target decommission fence");
        assert!(reconcile_v2.is_err(), "v2 cannot authorize legacy transition-state reconciliation");

        let (generic_v3, journal_v3, decommission_v3, reconcile_v3) = cross_pool_fence_policy_results(peers.clone(), 3);
        assert!(generic_v3.is_ok());
        assert!(journal_v3.is_ok(), "an all-v3 fleet may authorize journal-v6 deletion");
        assert!(decommission_v3.is_err(), "v3 members do not understand the per-target decommission fence");
        assert!(reconcile_v3.is_err());

        let (generic_v4, journal_v4, decommission_v4, reconcile_v4) = cross_pool_fence_policy_results(peers.clone(), 4);
        assert!(generic_v4.is_ok());
        assert!(journal_v4.is_ok());
        assert!(decommission_v4.is_ok(), "an all-v4 fleet may create sticky per-target reservations");
        assert!(reconcile_v4.is_err(), "v4 does not support conditional transition metadata writes");

        let (generic_v5, journal_v5, decommission_v5, reconcile_v5) = cross_pool_fence_policy_results(peers, 5);
        assert!(generic_v5.is_ok());
        assert!(journal_v5.is_ok());
        assert!(decommission_v5.is_ok());
        assert!(
            reconcile_v5.is_ok(),
            "only an all-v5 fleet preserves destination identity and conditional reconcile writes"
        );
    }

    #[test]
    fn mrf_lifecycle_writer_requires_every_reader_and_the_local_decoder() {
        let expected = vec!["peer-a".to_owned(), "peer-b".to_owned()];
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let readers = vec![("peer-a".to_owned(), 2, a), ("peer-b".to_owned(), 3, b)];
        let observed = mrf_lifecycle_reader_epoch_map(&expected, "local".to_owned(), 2, readers.clone())
            .expect("all members have compatible readers");
        assert_eq!(observed.len(), 3);
        assert_eq!(observed["local"], mrf_lifecycle_reader_local_process_epoch());
        assert_eq!(observed["peer-a"], a);
        for version in [0, 1] {
            assert!(mrf_lifecycle_reader_epoch_map(&expected, "local".to_owned(), version, readers.clone()).is_err());
            let mut old_peer = readers.clone();
            old_peer[0].1 = version;
            assert!(mrf_lifecycle_reader_epoch_map(&expected, "local".to_owned(), 2, old_peer).is_err());
        }
        for invalid in [
            vec![readers[0].clone()],
            vec![("unknown".to_owned(), 2, a), readers[1].clone()],
            vec![readers[0].clone(), ("peer-a".to_owned(), 2, b)],
            vec![readers[0].clone(), ("peer-b".to_owned(), 2, a)],
            vec![readers[0].clone(), ("peer-b".to_owned(), 2, Uuid::nil())],
            vec![
                readers[0].clone(),
                ("peer-b".to_owned(), 2, mrf_lifecycle_reader_local_process_epoch()),
            ],
        ] {
            assert!(mrf_lifecycle_reader_epoch_map(&expected, "local".to_owned(), 2, invalid).is_err());
        }
        assert!(mrf_lifecycle_reader_epoch_map(&expected, "".to_owned(), 2, readers).is_err());
        let single = mrf_lifecycle_reader_epoch_map(&[], "local".to_owned(), 2, Vec::new())
            .expect("a single node must still prove its local decoder and epoch");
        assert_eq!(single.len(), 1);
    }

    #[test]
    fn mrf_lifecycle_writer_rejects_expired_failed_and_conflicting_proofs() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let peers = BTreeMap::from([("local".to_owned(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology", Ok(peers), now).is_none());
        let token = {
            let state = slot.read().expect("proof state");
            assert!(acquire_mrf_lifecycle_writer_fleet_proof_from(&state, "topology", 1, now).is_none());
            assert!(acquire_mrf_lifecycle_writer_fleet_proof_from(&state, "other-topology", 2, now).is_none());
            let token = acquire_mrf_lifecycle_writer_fleet_proof_from(&state, "topology", 2, now)
                .expect("compatible current observation");
            assert!(mrf_lifecycle_writer_fleet_proof_matches_at(&state, &token, "topology", now));
            assert!(!mrf_lifecycle_writer_fleet_proof_matches_at(
                &state,
                &token,
                "topology",
                now + REMOTE_VERSION_STATE_PROOF_TTL,
            ));
            token
        };
        assert!(publish_fleet_capability_probe_result(&slot, "topology", Err(Error::other("old reader")), now).is_some());
        let state = slot.read().expect("revoked proof state");
        assert!(!mrf_lifecycle_writer_fleet_proof_matches_at(&state, &token, "topology", now));
        assert!(acquire_mrf_lifecycle_writer_fleet_proof_from(&state, "topology", 2, now).is_none());
        assert!(state.draining_generation.is_some());
        drop(state);
        drop(token);
        mark_fleet_capability_topology_conflict(&slot);
        let state = slot.read().expect("conflicting topology state");
        assert!(acquire_mrf_lifecycle_writer_fleet_proof_from(&state, "topology", 2, now).is_none());
    }

    #[test]
    fn mrf_lifecycle_writer_refresh_cannot_extend_an_existing_publication() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let peers = BTreeMap::from([("local".to_owned(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology", Ok(peers.clone()), now).is_none());
        let old = acquire_mrf_lifecycle_writer_fleet_proof_from(&slot.read().expect("proof state"), "topology", 2, now)
            .expect("first publication");
        let refreshed_at = now + REMOTE_VERSION_STATE_PROOF_TTL;
        assert!(publish_fleet_capability_probe_result(&slot, "topology", Ok(peers), refreshed_at).is_none());
        let state = slot.read().expect("refreshed proof state");
        let current = acquire_mrf_lifecycle_writer_fleet_proof_from(&state, "topology", 2, refreshed_at)
            .expect("a new publication can use the fresh observation");
        assert!(mrf_lifecycle_writer_fleet_proof_matches_at(&state, &current, "topology", refreshed_at));
        assert!(!mrf_lifecycle_writer_fleet_proof_matches_at(&state, &old, "topology", refreshed_at));
    }

    #[test]
    fn mrf_lifecycle_writer_restart_waits_for_the_previous_publication() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let peers = BTreeMap::from([("local".to_owned(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology", Ok(peers), now).is_none());
        let token = acquire_mrf_lifecycle_writer_fleet_proof_from(&slot.read().expect("proof state"), "topology", 2, now)
            .expect("first publication permit");
        let restarted = BTreeMap::from([("local".to_owned(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology", Ok(restarted.clone()), now).is_some());
        {
            let state = slot.read().expect("draining proof state");
            assert!(!mrf_lifecycle_writer_fleet_proof_matches_at(&state, &token, "topology", now));
            assert!(acquire_mrf_lifecycle_writer_fleet_proof_from(&state, "topology", 2, now).is_none());
        }
        drop(token);
        assert!(publish_fleet_capability_probe_result(&slot, "topology", Ok(restarted.clone()), now).is_none());
        let state = slot.read().expect("successor proof state");
        let successor = acquire_mrf_lifecycle_writer_fleet_proof_from(&state, "topology", 2, now)
            .expect("successor may be admitted after the old disk operations finish");
        assert_eq!(*successor.token.peer_epochs, restarted);
        assert!(mrf_lifecycle_writer_fleet_proof_matches_at(&state, &successor, "topology", now));
    }

    #[tokio::test]
    async fn mrf_lifecycle_writer_probe_rejects_missing_or_unreachable_members() {
        for peer_clients in [Vec::new(), vec![None]] {
            let notification_sys = NotificationSys {
                peer_clients,
                all_peer_clients: vec![None],
                peer_topology_hosts: vec!["peer-a".to_owned()],
                peer_admin_caches: Vec::new(),
                tier_config_reload_workers: Default::default(),
            };
            assert!(
                notification_sys
                    .probe_mrf_lifecycle_reader_fleet("topology", 2)
                    .await
                    .is_err()
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial_test::serial]
    async fn mrf_lifecycle_writer_native_cas_retains_authority_after_timeout_or_cancellation() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use crate::disk::{RUSTFS_META_BUCKET, disk_store::LocalDiskWrapper, local::LocalDisk};
        use crate::layout::endpoint::Endpoint;

        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("60"))], async {
            let _ = set_probe_topology_once("mrf-cas-test".to_owned());
            let topology = current_probe_topology().expect("mrf-cas-test topology should be initialized");
            let slot = mrf_lifecycle_writer_fleet_proof_slot();
            for cancel_waiter in [true, false] {
                let root = tempfile::tempdir().expect("isolated CAS fixture");
                let endpoint = Endpoint::try_from(root.path().to_str().expect("fixture path")).expect("local endpoint");
                let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
                let volume = disk.make_volume(RUSTFS_META_BUCKET).await;
                assert!(
                    matches!(volume, Ok(()) | Err(crate::disk::error::Error::VolumeExists)),
                    "metadata volume: {volume:?}"
                );
                let relative = "mrf-authority";
                let path = disk
                    .get_object_path_for_io(RUSTFS_META_BUCKET, relative)
                    .expect("native CAS publication path");
                std::fs::write(&path, b"old").expect("old committed file");
                let peers = BTreeMap::from([("local".to_owned(), Uuid::new_v4())]);
                assert!(publish_fleet_capability_probe_result(slot, topology.as_str(), Ok(peers), Instant::now()).is_none());
                let proof = Arc::new(
                    acquire_mrf_lifecycle_writer_fleet_proof_from(
                        &slot.read().expect("proof state"),
                        &topology,
                        2,
                        Instant::now(),
                    )
                    .expect("publication permit"),
                );
                let weak = Arc::downgrade(&proof);
                let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                let _hook = hooks::install_at(hooks::Stage::Rename, &path, move || {
                    let _ = entered_tx.send(());
                    let _ = release_rx.recv();
                });
                let wrapper = LocalDiskWrapper::new(disk, false);
                let mut write = Box::pin(with_mrf_lifecycle_writer_fleet_proof(
                    proof,
                    wrapper.compare_and_update_file(
                        RUSTFS_META_BUCKET,
                        relative,
                        Some(Bytes::from_static(b"old")),
                        Some(Bytes::from_static(b"new")),
                    ),
                ));
                timeout(Duration::from_secs(10), async {
                    tokio::select! {
                        result = entered_rx => result.expect("native CAS reached publication"),
                        result = write.as_mut() => panic!("CAS returned before publication: {result:?}"),
                    }
                })
                .await
                .expect("native CAS boundary");
                if cancel_waiter {
                    drop(write);
                } else {
                    tokio::time::pause();
                    tokio::time::advance(Duration::from_secs(61)).await;
                    tokio::time::resume();
                    let error = timeout(Duration::from_secs(5), write)
                        .await
                        .expect("disk deadline is bounded")
                        .expect_err("blocked CAS must time out");
                    assert_eq!(error, crate::disk::error::Error::Timeout);
                }
                assert!(weak.upgrade().is_some(), "the native worker still owns the permit");
                let restarted = BTreeMap::from([("local".to_owned(), Uuid::new_v4())]);
                assert!(publish_fleet_capability_probe_result(slot, &topology, Ok(restarted.clone()), Instant::now()).is_some());
                assert_eq!(std::fs::read(&path).expect("old file retained while blocked"), b"old");
                drop(release_tx);
                timeout(Duration::from_secs(5), async {
                    while weak.upgrade().is_some() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("native worker drains");
                assert_eq!(std::fs::read(&path).expect("revoked writer cannot publish"), b"old");
                assert!(publish_fleet_capability_probe_result(slot, &topology, Ok(restarted), Instant::now()).is_none());
                revoke_fleet_capability_proof(slot);
            }
        })
        .await;
    }

    #[test]
    fn remote_version_state_fleet_proof_rejects_stale_or_mismatched_membership() {
        let now = Instant::now();
        let mut peer_epochs = BTreeMap::new();
        peer_epochs.insert("peer-a".to_string(), Uuid::new_v4());
        let proof = FleetCapabilityProof::new("topology-a".to_string(), Arc::new(peer_epochs), now + Duration::from_secs(1));

        assert!(fleet_capability_proof_valid_at(Some(&proof), "topology-a", now));
        assert!(!fleet_capability_proof_valid_at(Some(&proof), "topology-b", now));
        assert!(!fleet_capability_proof_valid_at(Some(&proof), "topology-a", proof.expires_at));
        assert!(!fleet_capability_proof_valid_at(None, "topology-a", now));
    }

    #[tokio::test(start_paused = true)]
    async fn fleet_proof_wait_observes_publication_before_waiting() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(BTreeMap::new()), Instant::now()).is_none());
        let published = Arc::clone(&slot.read().expect("proof state should be readable").published);
        let started_at = tokio::time::Instant::now();
        assert!(
            wait_for_fleet_capability_proof(&CancellationToken::new(), &published, || {
                acquire_fleet_capability_proof_from(
                    &slot.read().expect("proof state should be readable"),
                    "topology-a",
                    Instant::now(),
                )
                .is_some()
            })
            .await
        );
        assert_eq!(tokio::time::Instant::now(), started_at);
    }

    #[tokio::test(start_paused = true)]
    async fn fleet_proof_wait_cannot_lose_publication_between_registration_and_check() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let published = Arc::clone(&slot.read().expect("proof state should be readable").published);
        let mut checks = 0;
        let ready = timeout(
            Duration::from_secs(1),
            wait_for_fleet_capability_proof(&CancellationToken::new(), &published, || {
                checks += 1;
                if checks == 1 {
                    // The authority check saw no proof immediately before the
                    // publisher ran. There will be no second publication.
                    assert!(
                        publish_fleet_capability_probe_result(&slot, "topology-a", Ok(BTreeMap::new()), Instant::now()).is_none()
                    );
                    return false;
                }
                acquire_fleet_capability_proof_from(
                    &slot.read().expect("proof state should be readable"),
                    "topology-a",
                    Instant::now(),
                )
                .is_some()
            }),
        )
        .await
        .expect("the single publication must wake the registered waiter");
        assert!(ready);
        assert_eq!(checks, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn fleet_proof_wait_revalidates_authority_without_polling() {
        let slot = Arc::new(std::sync::RwLock::new(FleetCapabilityProofState::default()));
        let published = Arc::clone(&slot.read().expect("proof state should be readable").published);
        let checks = Arc::new(AtomicUsize::new(0));
        let rx = CancellationToken::new();
        let task = tokio::spawn({
            let slot = slot.clone();
            let published = published.clone();
            let checks = checks.clone();
            async move {
                wait_for_fleet_capability_proof(&rx, &published, || {
                    checks.fetch_add(1, Ordering::SeqCst);
                    acquire_fleet_capability_proof_from(
                        &slot.read().expect("proof state should be readable"),
                        "topology-a",
                        Instant::now(),
                    )
                    .is_some()
                })
                .await
            }
        });
        tokio::task::yield_now().await;
        assert_eq!(checks.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_secs(300)).await;
        assert_eq!(checks.load(Ordering::SeqCst), 1, "missing proof must sleep until publication");

        assert!(
            publish_fleet_capability_probe_result(
                &slot,
                "topology-a",
                Ok(BTreeMap::new()),
                Instant::now() - REMOTE_VERSION_STATE_PROOF_TTL,
            )
            .is_none()
        );
        tokio::task::yield_now().await;
        assert_eq!(checks.load(Ordering::SeqCst), 2);
        assert!(!task.is_finished(), "a published but expired proof must not authorize recovery");

        slot.write().expect("proof state should be writable").topology_conflict = true;
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(BTreeMap::new()), Instant::now()).is_none());
        tokio::task::yield_now().await;
        assert_eq!(checks.load(Ordering::SeqCst), 3);
        assert!(!task.is_finished(), "a publication must not bypass conflicting topology");

        slot.write().expect("proof state should be writable").topology_conflict = false;
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(BTreeMap::new()), Instant::now()).is_none());
        assert!(task.await.expect("a renewed valid proof should release the waiter"));
        assert_eq!(checks.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn fleet_proof_wait_cancels_without_publication() {
        let rx = CancellationToken::new();
        let checks = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn({
            let rx = rx.clone();
            let checks = checks.clone();
            async move {
                wait_for_fleet_capability_proof(&rx, &Notify::new(), || {
                    checks.fetch_add(1, Ordering::SeqCst);
                    false
                })
                .await
            }
        });
        tokio::task::yield_now().await;
        assert_eq!(checks.load(Ordering::SeqCst), 1);
        let cancelled_at = tokio::time::Instant::now();
        rx.cancel();
        assert!(!task.await.expect("proof wait must observe cancellation"));
        assert_eq!(checks.load(Ordering::SeqCst), 1);
        assert_eq!(tokio::time::Instant::now(), cancelled_at);
    }

    #[tokio::test]
    async fn acquire_or_probe_cross_pool_fence_fleet_proof_warms_cold_cache_on_demand() {
        let slot = Arc::new(std::sync::RwLock::new(FleetCapabilityProofState::default()));
        let singleflight = Arc::new(tokio::sync::Mutex::new(()));
        let topology = Arc::new("topology-a".to_string());
        let expected_peers = BTreeMap::from([
            ("peer-a:9000".to_string(), Uuid::new_v4()),
            ("peer-b:9000".to_string(), Uuid::new_v4()),
        ]);

        assert!(
            acquire_fleet_capability_proof_from(&slot.read().expect("slot readable"), "topology-a", Instant::now()).is_none(),
            "slot must start cold before on-demand probe"
        );

        let probe_calls = Arc::new(AtomicUsize::new(0));
        let token = acquire_or_probe_cross_pool_fence_fleet_proof_with(
            &slot,
            &singleflight,
            Duration::from_secs(2),
            || Some(Arc::clone(&topology)),
            {
                let probe_calls = Arc::clone(&probe_calls);
                let expected_peers = expected_peers.clone();
                move |probed_topology| {
                    let probe_calls = Arc::clone(&probe_calls);
                    let expected_peers = expected_peers.clone();
                    async move {
                        assert_eq!(probed_topology, "topology-a");
                        probe_calls.fetch_add(1, Ordering::SeqCst);
                        Ok((expected_peers, LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION))
                    }
                }
            },
        )
        .await
        .expect("cold slot must warm immediately on demand with healthy peers");
        assert_eq!(token.0.topology_fingerprint, "topology-a");
        assert_eq!(token.0.peer_epochs.as_ref(), &expected_peers);
        assert_eq!(probe_calls.load(Ordering::SeqCst), 1);

        let cached_token = acquire_or_probe_cross_pool_fence_fleet_proof_with(
            &slot,
            &singleflight,
            Duration::from_secs(2),
            || Some(Arc::clone(&topology)),
            {
                let probe_calls = Arc::clone(&probe_calls);
                move |_| {
                    let probe_calls = Arc::clone(&probe_calls);
                    async move {
                        probe_calls.fetch_add(1, Ordering::SeqCst);
                        Err(Error::other("fast path must not re-probe a warm slot"))
                    }
                }
            },
        )
        .await
        .expect("warm slot must return cached proof on fast path");
        assert!(cached_token == token);
        assert_eq!(probe_calls.load(Ordering::SeqCst), 1);

        // Concurrent cold-start callers must single-flight onto one fleet probe.
        let sf_slot = Arc::new(std::sync::RwLock::new(FleetCapabilityProofState::default()));
        let sf_lock = Arc::new(tokio::sync::Mutex::new(()));
        let sf_calls = Arc::new(AtomicUsize::new(0));
        let probe_entered = Arc::new(Notify::new());
        let release_probe = Arc::new(Notify::new());
        let caller_a = tokio::spawn({
            let sf_slot = Arc::clone(&sf_slot);
            let sf_lock = Arc::clone(&sf_lock);
            let topology = Arc::clone(&topology);
            let sf_calls = Arc::clone(&sf_calls);
            let probe_entered = Arc::clone(&probe_entered);
            let release_probe = Arc::clone(&release_probe);
            let expected_peers = expected_peers.clone();
            async move {
                acquire_or_probe_cross_pool_fence_fleet_proof_with(
                    &sf_slot,
                    &sf_lock,
                    Duration::from_secs(2),
                    || Some(Arc::clone(&topology)),
                    move |_| {
                        let sf_calls = Arc::clone(&sf_calls);
                        let probe_entered = Arc::clone(&probe_entered);
                        let release_probe = Arc::clone(&release_probe);
                        let expected_peers = expected_peers.clone();
                        async move {
                            sf_calls.fetch_add(1, Ordering::SeqCst);
                            probe_entered.notify_one();
                            release_probe.notified().await;
                            Ok((expected_peers, LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION))
                        }
                    },
                )
                .await
            }
        });
        probe_entered.notified().await;
        let caller_b = tokio::spawn({
            let sf_slot = Arc::clone(&sf_slot);
            let sf_lock = Arc::clone(&sf_lock);
            let topology = Arc::clone(&topology);
            let sf_calls = Arc::clone(&sf_calls);
            let expected_peers = expected_peers.clone();
            async move {
                acquire_or_probe_cross_pool_fence_fleet_proof_with(
                    &sf_slot,
                    &sf_lock,
                    Duration::from_secs(2),
                    || Some(Arc::clone(&topology)),
                    move |_| {
                        let sf_calls = Arc::clone(&sf_calls);
                        let expected_peers = expected_peers.clone();
                        async move {
                            sf_calls.fetch_add(1, Ordering::SeqCst);
                            Ok((expected_peers, LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION))
                        }
                    },
                )
                .await
            }
        });
        tokio::task::yield_now().await;
        release_probe.notify_one();
        let token_a = caller_a.await.expect("caller_a join").expect("caller_a receives proof");
        let token_b = caller_b.await.expect("caller_b join").expect("caller_b receives proof");
        assert!(token_a == token_b);
        assert_eq!(sf_calls.load(Ordering::SeqCst), 1, "concurrent cold callers must share one probe");

        // Fail-closed check: a recorded topology_conflict must return None immediately without probing.
        mark_fleet_capability_topology_conflict(&slot);
        let conflict_probe_calls = Arc::new(AtomicUsize::new(0));
        let conflicted = acquire_or_probe_cross_pool_fence_fleet_proof_with(
            &slot,
            &singleflight,
            Duration::from_secs(2),
            || Some(Arc::clone(&topology)),
            {
                let conflict_probe_calls = Arc::clone(&conflict_probe_calls);
                let expected_peers = expected_peers.clone();
                move |_| {
                    let conflict_probe_calls = Arc::clone(&conflict_probe_calls);
                    let expected_peers = expected_peers.clone();
                    async move {
                        conflict_probe_calls.fetch_add(1, Ordering::SeqCst);
                        Ok((expected_peers, LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION))
                    }
                }
            },
        )
        .await;
        assert!(conflicted.is_none(), "topology_conflict must fail closed");
        assert_eq!(
            conflict_probe_calls.load(Ordering::SeqCst),
            0,
            "topology_conflict must not issue an on-demand probe"
        );

        // A topology_conflict recorded while a probe is in flight must also fail closed without publishing.
        let inflight_slot = Arc::new(std::sync::RwLock::new(FleetCapabilityProofState::default()));
        let inflight_lock = Arc::new(tokio::sync::Mutex::new(()));
        let inflight_result = acquire_or_probe_cross_pool_fence_fleet_proof_with(
            &inflight_slot,
            &inflight_lock,
            Duration::from_secs(2),
            || Some(Arc::clone(&topology)),
            {
                let inflight_slot = Arc::clone(&inflight_slot);
                let expected_peers = expected_peers.clone();
                move |_| {
                    let inflight_slot = Arc::clone(&inflight_slot);
                    let expected_peers = expected_peers.clone();
                    async move {
                        mark_fleet_capability_topology_conflict(&inflight_slot);
                        Ok((expected_peers, LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION))
                    }
                }
            },
        )
        .await;
        assert!(inflight_result.is_none(), "in-flight topology_conflict must fail closed");
        assert!(
            inflight_slot.read().expect("slot readable").proof.is_none(),
            "in-flight topology_conflict must prevent proof publication"
        );
    }

    #[test]
    fn remote_version_state_fleet_proof_rejects_nil_process_epoch() {
        let mut peer_epochs = BTreeMap::new();

        assert!(insert_remote_version_state_peer(&mut peer_epochs, "peer-a".to_string(), Uuid::nil()).is_err());
        assert!(peer_epochs.is_empty());
    }

    #[test]
    fn remote_version_state_fleet_proof_accepts_single_node_membership() {
        let now = Instant::now();
        let proof = FleetCapabilityProof::new("topology-a".to_string(), Arc::new(BTreeMap::new()), now + Duration::from_secs(1));

        assert!(fleet_capability_proof_valid_at(Some(&proof), "topology-a", now));
    }

    #[test]
    fn remote_version_state_fleet_proof_token_changes_with_process_epoch() {
        let now = Instant::now();
        let proof = FleetCapabilityProof::new(
            "topology-a".to_string(),
            Arc::new(BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())])),
            now + Duration::from_secs(1),
        );
        let captured = proof.token();
        let restarted = FleetCapabilityProof::new(
            proof.topology_fingerprint.clone(),
            Arc::new(BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())])),
            proof.expires_at,
        );

        assert!(captured != restarted.token());
    }

    #[test]
    fn ilm_recovery_export_member_digest_is_order_independent_and_epoch_bound() {
        let now = Instant::now();
        let local_epoch = ilm_recovery_export_local_process_epoch();
        assert!(!local_epoch.is_nil());
        assert_eq!(local_epoch, ilm_recovery_export_local_process_epoch());
        let remote_epoch = Uuid::new_v4();
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let peers = BTreeMap::from([("node-b".to_string(), remote_epoch), ("node-a".to_string(), local_epoch)]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(peers), now).is_none());
        let proof = {
            let state = slot.read().expect("export proof slot should not poison");
            acquire_ilm_recovery_export_fleet_proof_from(&state, "topology-a", now).expect("complete fleet should admit export")
        };
        let digest = ilm_recovery_export_member_epochs_sha256(&proof);

        let changed_slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let changed = BTreeMap::from([("node-a".to_string(), local_epoch), ("node-b".to_string(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&changed_slot, "topology-a", Ok(changed), now).is_none());
        let changed_proof = {
            let state = changed_slot.read().expect("export proof slot should not poison");
            acquire_ilm_recovery_export_fleet_proof_from(&state, "topology-a", now).expect("complete fleet should admit export")
        };
        assert_ne!(digest, ilm_recovery_export_member_epochs_sha256(&changed_proof));
    }

    #[test]
    fn ilm_recovery_export_members_must_match_the_exact_topology() {
        let expected_remote = vec!["node-b".to_string()];
        let local = "node-a";
        let complete = BTreeMap::from([
            (local.to_string(), Uuid::new_v4()),
            (expected_remote[0].clone(), Uuid::new_v4()),
        ]);
        assert!(validate_capability_fleet_members(&expected_remote, local, &complete).is_ok());

        let unexpected = BTreeMap::from([(local.to_string(), Uuid::new_v4()), ("node-c".to_string(), Uuid::new_v4())]);
        assert!(validate_capability_fleet_members(&expected_remote, local, &unexpected).is_err());
        assert!(
            validate_capability_fleet_members(&[local.to_string()], local, &complete).is_err(),
            "the configured remote set cannot repeat the local member"
        );
    }

    #[test]
    fn ilm_recovery_export_restart_revokes_authority_until_permit_drains() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let original = BTreeMap::from([("node-a".to_string(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(original), now).is_none());
        let admitted = {
            let state = slot.read().expect("export proof slot should not poison");
            acquire_ilm_recovery_export_fleet_proof_from(&state, "topology-a", now).expect("fresh fleet should admit export")
        };

        let restarted = BTreeMap::from([("node-a".to_string(), Uuid::new_v4())]);
        let draining = publish_fleet_capability_probe_result(&slot, "topology-a", Ok(restarted.clone()), now)
            .expect("restart must wait for the admitted export effect window");
        assert!(draining.to_string().contains("previous generation to drain"));
        {
            let state = slot.read().expect("export proof slot should not poison");
            assert!(!ilm_recovery_export_fleet_proof_matches_at(&state, &admitted, "topology-a", now));
            assert!(
                acquire_ilm_recovery_export_fleet_proof_from(&state, "topology-a", now).is_none(),
                "successor authority must wait for the old effect window to drain"
            );
        }
        drop(admitted);
        assert!(
            publish_fleet_capability_probe_result(&slot, "topology-a", Ok(restarted), now + Duration::from_millis(1)).is_none()
        );
        let state = slot.read().expect("export proof slot should not poison");
        assert!(acquire_ilm_recovery_export_fleet_proof_from(&state, "topology-a", now).is_some());
    }

    #[test]
    fn tier_delete_journal_generation_is_stable_across_members_and_process_restarts() {
        let topology = "topology-a";
        let now = Instant::now();
        let node_a_view = FleetCapabilityProof::new(
            topology.to_string(),
            Arc::new(BTreeMap::from([("node-b".to_string(), Uuid::new_v4())])),
            now + Duration::from_secs(1),
        );
        let node_b_view = FleetCapabilityProof::new(
            topology.to_string(),
            Arc::new(BTreeMap::from([("node-a".to_string(), Uuid::new_v4())])),
            now + Duration::from_secs(1),
        );
        let restarted_node_a_view = FleetCapabilityProof::new(
            topology.to_string(),
            Arc::new(BTreeMap::from([("node-b".to_string(), Uuid::new_v4())])),
            now + Duration::from_secs(1),
        );

        let generations = [&node_a_view, &node_b_view, &restarted_node_a_view]
            .map(|proof| stable_tier_delete_journal_topology_generation(&proof.token().topology_fingerprint));
        assert_eq!(generations[0], generations[1]);
        assert_eq!(generations[0], generations[2]);
        assert_ne!(
            generations[0],
            stable_tier_delete_journal_topology_generation("topology-b"),
            "a real topology change must produce a different durable generation"
        );
    }

    #[test]
    fn tier_delete_journal_restart_revokes_old_token_but_fresh_token_recovers_same_generation() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let original_peers = BTreeMap::from([("node-b".to_string(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(original_peers), now).is_none());
        let original = slot
            .read()
            .expect("proof slot should not poison")
            .proof
            .as_ref()
            .expect("successful probe should publish proof")
            .token();
        let original_generation = stable_tier_delete_journal_topology_generation(&original.topology_fingerprint);

        let restarted_peers = BTreeMap::from([("node-b".to_string(), Uuid::new_v4())]);
        assert!(
            publish_fleet_capability_probe_result(&slot, "topology-a", Ok(restarted_peers), now + Duration::from_millis(1))
                .is_none()
        );
        let state = slot.read().expect("proof slot should not poison");
        let fresh = state
            .proof
            .as_ref()
            .expect("restart probe should publish a fresh proof")
            .token();

        assert!(!fleet_capability_proof_matches_at(
            &state,
            &original,
            "topology-a",
            now + Duration::from_millis(2)
        ));
        assert!(fleet_capability_proof_matches_at(
            &state,
            &fresh,
            "topology-a",
            now + Duration::from_millis(2)
        ));
        assert_eq!(
            original_generation,
            stable_tier_delete_journal_topology_generation(&fresh.topology_fingerprint)
        );
    }

    #[test]
    fn remote_version_state_fleet_proof_renewal_preserves_only_same_epoch_token() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let epoch = Uuid::new_v4();
        let peers = BTreeMap::from([("peer-a".to_string(), epoch)]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(peers.clone()), now).is_none());
        let original = slot
            .read()
            .expect("proof slot should not poison")
            .proof
            .as_ref()
            .expect("successful probe should publish proof")
            .token();

        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(peers), now + Duration::from_millis(1)).is_none());
        let renewed = slot
            .read()
            .expect("proof slot should not poison")
            .proof
            .as_ref()
            .expect("renewal should retain proof")
            .token();
        assert!(Arc::ptr_eq(&original.peer_epochs, &renewed.peer_epochs));

        let restarted = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        assert!(
            publish_fleet_capability_probe_result(&slot, "topology-a", Ok(restarted), now + Duration::from_millis(2)).is_none()
        );
        let replaced = slot
            .read()
            .expect("proof slot should not poison")
            .proof
            .as_ref()
            .expect("restarted peer should publish a new proof")
            .token();
        assert!(!Arc::ptr_eq(&original.peer_epochs, &replaced.peer_epochs));
    }

    #[test]
    fn tier_delete_journal_successor_waits_for_inflight_generation_to_drain() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let original_peers = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(original_peers), now).is_none());

        let admitted = {
            let state = slot.read().expect("proof slot should not poison");
            acquire_tier_delete_journal_fleet_proof_from(&state, "topology-a", now)
                .expect("a fresh proof should admit one journal operation")
        };
        {
            let state = slot.read().expect("proof slot should not poison");
            assert!(
                tier_delete_journal_fleet_proof_matches_at(&state, &admitted, "topology-a", now),
                "a freshly admitted journal proof must remain current"
            );
            assert!(
                acquire_tier_delete_journal_fleet_proof_from(&state, "topology-a", now + REMOTE_VERSION_STATE_PROOF_TTL,)
                    .is_none(),
                "TTL expiry must stop new admission"
            );
            assert!(
                !tier_delete_journal_fleet_proof_matches_at(
                    &state,
                    &admitted,
                    "topology-a",
                    now + REMOTE_VERSION_STATE_PROOF_TTL,
                ),
                "TTL expiry must also stop an admitted proof at its next durable fence"
            );
            assert!(!admitted._permit.generation.is_drained());
        }

        let restarted_peers = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        let blocked = publish_fleet_capability_probe_result(
            &slot,
            "topology-a",
            Ok(restarted_peers.clone()),
            now + Duration::from_millis(1),
        )
        .expect("a successor proof must wait for the admitted generation");
        assert!(blocked.to_string().contains("previous generation to drain"));
        {
            let state = slot.read().expect("proof slot should not poison");
            assert!(state.proof.is_none(), "new operations must remain closed while the predecessor drains");
            assert!(state.draining_generation.is_some());
            assert!(
                !tier_delete_journal_fleet_proof_matches_at(&state, &admitted, "topology-a", now + Duration::from_millis(1),),
                "a restarted peer must revoke an admitted proof before its next durable fence"
            );
        }

        drop(admitted);
        assert!(
            publish_fleet_capability_probe_result(&slot, "topology-a", Ok(restarted_peers), now + Duration::from_millis(2),)
                .is_none(),
            "the successor may publish after the in-flight operation releases its permit"
        );
        let state = slot.read().expect("proof slot should not poison");
        assert!(state.proof.is_some());
        assert!(state.draining_generation.is_none());
    }

    #[test]
    fn tier_delete_journal_topology_conflict_revokes_admitted_generation() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let peers = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(peers), now).is_none());
        let admitted = {
            let state = slot.read().expect("proof slot should not poison");
            acquire_tier_delete_journal_fleet_proof_from(&state, "topology-a", now)
                .expect("a fresh proof should admit one journal operation")
        };

        mark_fleet_capability_topology_conflict(&slot);

        let state = slot.read().expect("proof slot should not poison");
        assert!(state.topology_conflict);
        assert!(state.proof.is_none());
        assert!(state.draining_generation.is_some());
        assert!(!admitted._permit.generation.is_accepting());
        assert!(
            !tier_delete_journal_fleet_proof_matches_at(&state, &admitted, "topology-a", now),
            "topology conflict must revoke an already admitted journal proof"
        );
    }

    #[test]
    fn legacy_transition_state_reconcile_admits_only_compatible_single_and_multi_node_fleets() {
        let now = Instant::now();
        for peers in [
            BTreeMap::new(),
            BTreeMap::from([("peer-a".to_string(), Uuid::new_v4()), ("peer-b".to_string(), Uuid::new_v4())]),
        ] {
            let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
            let (_, _, _, result) =
                cross_pool_fence_policy_results(peers, LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION);
            assert!(publish_fleet_capability_probe_result(&slot, "topology-a", result, now).is_none());

            let admitted = {
                let state = slot.read().expect("reconcile proof slot should not poison");
                acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, "topology-a", now)
                    .expect("an all-compatible fleet should admit reconciliation")
            };
            let state = slot.read().expect("reconcile proof slot should not poison");
            assert!(legacy_transition_state_reconcile_fleet_proof_matches_at(
                &state,
                &admitted,
                "topology-a",
                now,
            ));
        }
    }

    #[test]
    fn legacy_transition_state_reconcile_restart_drains_concurrent_effect_windows() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let original_peers = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        let (_, _, _, original_result) =
            cross_pool_fence_policy_results(original_peers, LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", original_result, now).is_none());

        let (first, second) = {
            let state = slot.read().expect("reconcile proof slot should not poison");
            (
                acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, "topology-a", now)
                    .expect("the first reconcile writer should be admitted"),
                acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, "topology-a", now)
                    .expect("the second reconcile writer should be admitted"),
            )
        };

        let restarted_peers = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        let (_, _, _, restarted_result) =
            cross_pool_fence_policy_results(restarted_peers.clone(), LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION);
        let blocked =
            publish_fleet_capability_probe_result(&slot, "topology-a", restarted_result, now + Duration::from_millis(1))
                .expect("a restarted member must revoke the old generation and wait for both writers");
        assert!(blocked.to_string().contains("previous generation to drain"));
        {
            let state = slot.read().expect("reconcile proof slot should not poison");
            assert!(state.proof.is_none());
            assert!(state.draining_generation.is_some());
            assert!(!legacy_transition_state_reconcile_fleet_proof_matches_at(
                &state,
                &first,
                "topology-a",
                now + Duration::from_millis(1),
            ));
            assert!(!legacy_transition_state_reconcile_fleet_proof_matches_at(
                &state,
                &second,
                "topology-a",
                now + Duration::from_millis(1),
            ));
        }

        drop(first);
        let (_, _, _, still_blocked_result) =
            cross_pool_fence_policy_results(restarted_peers.clone(), LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION);
        assert!(
            publish_fleet_capability_probe_result(&slot, "topology-a", still_blocked_result, now + Duration::from_millis(2),)
                .is_some(),
            "one remaining writer must keep the successor generation closed"
        );

        drop(second);
        let (_, _, _, admitted_result) =
            cross_pool_fence_policy_results(restarted_peers, LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION);
        assert!(
            publish_fleet_capability_probe_result(&slot, "topology-a", admitted_result, now + Duration::from_millis(3),)
                .is_none(),
            "the restarted generation may publish only after every old writer drains"
        );
    }

    #[test]
    fn legacy_transition_state_reconcile_fresh_observation_closes_the_polling_window() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let original_peers = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        let (_, _, _, original_result) =
            cross_pool_fence_policy_results(original_peers.clone(), LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", original_result, now).is_none());
        let admitted = {
            let state = slot.read().expect("reconcile proof slot should not poison");
            acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, "topology-a", now)
                .expect("the original fleet should admit reconciliation")
        };

        let restarted_peers = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        let state = slot.read().expect("reconcile proof slot should not poison");
        assert!(
            legacy_transition_state_reconcile_fleet_proof_matches_at(&state, &admitted, "topology-a", now),
            "the periodic cache has not observed the restart yet"
        );
        assert!(!legacy_transition_state_reconcile_fleet_proof_matches_observation_at(
            &state,
            &admitted,
            "topology-a",
            &restarted_peers,
            now,
        ));

        let (_, _, _, downgraded) = cross_pool_fence_policy_results(original_peers, 4);
        assert!(
            downgraded.is_err(),
            "a synchronous observation of a downgraded peer must fail before any cached proof can authorize a write"
        );
    }

    #[tokio::test]
    async fn legacy_transition_state_reconcile_invalid_token_skips_fleet_observation() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let peers = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(peers), now).is_none());
        let admitted = {
            let state = slot.read().expect("reconcile proof slot should not poison");
            acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, "topology-a", now)
                .expect("the original fleet should admit reconciliation")
        };
        revoke_fleet_capability_proof(&slot);

        assert!(
            !legacy_transition_state_reconcile_fleet_proof_matches_with_observer(&slot, &admitted, "topology-a", || async {
                panic!("an invalid local generation must not trigger a fleet observation");
            },)
            .await
        );
    }

    #[test]
    fn legacy_transition_state_reconcile_membership_and_topology_changes_revoke_authority() {
        let now = Instant::now();
        for replacement in [
            BTreeMap::from([("peer-a".to_string(), Uuid::new_v4()), ("peer-b".to_string(), Uuid::new_v4())]),
            BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]),
        ] {
            let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
            let original = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
            assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(original), now).is_none());
            let admitted = {
                let state = slot.read().expect("reconcile proof slot should not poison");
                acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, "topology-a", now)
                    .expect("the original fleet should admit reconciliation")
            };

            assert!(
                publish_fleet_capability_probe_result(&slot, "topology-a", Ok(replacement), now + Duration::from_millis(1),)
                    .is_some(),
                "membership or process-epoch replacement must wait for the admitted writer"
            );
            let state = slot.read().expect("reconcile proof slot should not poison");
            assert!(!legacy_transition_state_reconcile_fleet_proof_matches_at(
                &state,
                &admitted,
                "topology-a",
                now + Duration::from_millis(1),
            ));
        }

        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(BTreeMap::new()), now).is_none());
        let admitted = {
            let state = slot.read().expect("reconcile proof slot should not poison");
            acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, "topology-a", now)
                .expect("the original topology should admit reconciliation")
        };
        mark_fleet_capability_topology_conflict(&slot);
        let state = slot.read().expect("reconcile proof slot should not poison");
        assert!(state.topology_conflict);
        assert!(!legacy_transition_state_reconcile_fleet_proof_matches_at(
            &state,
            &admitted,
            "topology-a",
            now,
        ));
    }

    #[test]
    fn legacy_transition_state_reconcile_capability_downgrade_fails_closed() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let peers = BTreeMap::from([("peer-a".to_string(), Uuid::new_v4())]);
        let (_, _, _, compatible_result) =
            cross_pool_fence_policy_results(peers.clone(), LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", compatible_result, now).is_none());
        let admitted = {
            let state = slot.read().expect("reconcile proof slot should not poison");
            acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, "topology-a", now)
                .expect("v5 should admit reconciliation")
        };

        let (_, _, _, downgraded_result) =
            cross_pool_fence_policy_results(peers, LEGACY_TRANSITION_STATE_RECONCILE_POLICY_SUPPORTED_VERSION - 1);
        let err = publish_fleet_capability_probe_result(&slot, "topology-a", downgraded_result, now + Duration::from_millis(1))
            .expect("a v4 member must revoke reconcile authority");
        assert!(err.to_string().contains("reconcile policy capability version is unsupported"));
        let state = slot.read().expect("reconcile proof slot should not poison");
        assert!(state.proof.is_none());
        assert!(!legacy_transition_state_reconcile_fleet_proof_matches_at(
            &state,
            &admitted,
            "topology-a",
            now + Duration::from_millis(1),
        ));
        assert!(
            acquire_legacy_transition_state_reconcile_fleet_proof_from(&state, "topology-a", now + Duration::from_millis(1),)
                .is_none(),
            "a downgraded fleet must remain inspect-only"
        );
    }

    #[test]
    fn remote_version_state_fleet_proof_conflict_revokes_atomic_snapshot() {
        let now = Instant::now();
        let mut state = FleetCapabilityProofState {
            proof: Some(FleetCapabilityProof::new(
                "topology-a".to_string(),
                Arc::new(BTreeMap::new()),
                now + Duration::from_secs(1),
            )),
            draining_generation: None,
            topology_conflict: false,
            ..Default::default()
        };
        assert!(acquire_fleet_capability_proof_from(&state, "topology-a", now).is_some());

        state.topology_conflict = true;
        assert!(acquire_fleet_capability_proof_from(&state, "topology-a", now).is_none());
    }

    #[test]
    fn remote_version_state_fleet_probe_rejects_duplicate_member_or_process_epoch() {
        let epoch = Uuid::new_v4();
        let mut peer_epochs = BTreeMap::new();
        insert_remote_version_state_peer(&mut peer_epochs, "node-a:9000".to_string(), epoch)
            .expect("first member should be admitted");
        assert!(insert_remote_version_state_peer(&mut peer_epochs, "node-b:9000".to_string(), epoch).is_err());
        assert!(insert_remote_version_state_peer(&mut peer_epochs, "node-a:9000".to_string(), Uuid::new_v4()).is_err());
        assert!(insert_remote_version_state_peer(&mut peer_epochs, "node-c:9000".to_string(), Uuid::nil()).is_err());
    }

    #[test]
    fn remote_version_state_fleet_probe_failure_revokes_previous_proof() {
        let slot = std::sync::RwLock::new(FleetCapabilityProofState::default());
        let now = Instant::now();
        let peer_epochs = BTreeMap::from([("node-a:9000".to_string(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(peer_epochs), now).is_none());
        assert!(slot.read().expect("proof slot should not poison").proof.is_some());

        assert!(
            publish_fleet_capability_probe_result(&slot, "topology-a", Err(Error::other("peer unavailable")), now,).is_some()
        );
        assert!(slot.read().expect("proof slot should not poison").proof.is_none());

        let peer_epochs = BTreeMap::from([("node-a:9000".to_string(), Uuid::new_v4())]);
        assert!(publish_fleet_capability_probe_result(&slot, "topology-a", Ok(peer_epochs), now).is_none());
        assert!(slot.read().expect("proof slot should not poison").proof.is_some());
    }

    #[tokio::test]
    async fn remote_version_state_fleet_probe_rejects_unreachable_member() {
        let notification_sys = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: vec![None, None],
            peer_topology_hosts: vec!["peer-a".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };

        let err = notification_sys
            .probe_remote_version_state_fleet("topology-a")
            .await
            .expect_err("an unreachable configured member must fail the fleet proof");
        assert!(err.to_string().contains("unreachable"));
    }

    #[tokio::test]
    async fn remote_version_state_fleet_probe_rejects_missing_member_slot() {
        let notification_sys = NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: vec![None],
            peer_topology_hosts: vec!["peer-a".to_string()],
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        };

        let err = notification_sys
            .probe_remote_version_state_fleet("topology-a")
            .await
            .expect_err("a missing configured member slot must fail the fleet proof");
        assert!(err.to_string().contains("incomplete"));
    }

    #[tokio::test]
    async fn legacy_transition_state_reconcile_probe_rejects_missing_or_unreachable_members() {
        let missing = NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: vec![None],
            peer_topology_hosts: vec!["peer-a".to_string()],
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        };
        let missing_err = missing
            .probe_cross_pool_fence_fleet("topology-a")
            .await
            .expect_err("a missing member slot must prevent reconcile capability proof");
        assert!(missing_err.to_string().contains("incomplete"));

        let unreachable = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: vec![None, None],
            peer_topology_hosts: vec!["peer-a".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };
        let unreachable_err = unreachable
            .probe_cross_pool_fence_fleet("topology-a")
            .await
            .expect_err("an unreachable member must prevent reconcile capability proof");
        assert!(unreachable_err.to_string().contains("unreachable"));
    }

    #[tokio::test]
    async fn legacy_transition_state_reconcile_single_node_advertises_conditional_writer() {
        let notification_sys = NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: vec![None],
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        };
        let (peers, minimum_version) = notification_sys
            .probe_cross_pool_fence_fleet("topology-a")
            .await
            .expect("a single-node capability probe should complete");
        assert!(peers.is_empty());
        assert_eq!(minimum_version, LOCAL_CROSS_POOL_FENCE_POLICY_SUPPORTED_VERSION);
        let (_, _, _, reconcile_result) = cross_pool_fence_policy_results(peers, minimum_version);
        assert!(
            reconcile_result.is_ok(),
            "the current node implements the conditional writer and preserves repaired bindings"
        );
    }

    fn build_props(endpoint: &str) -> ServerProperties {
        ServerProperties {
            endpoint: endpoint.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn admin_peer_probe_timeout_rejects_zero_and_caps_large_values() {
        assert_eq!(
            resolve_admin_peer_probe_timeout_secs(None),
            rustfs_config::DEFAULT_ADMIN_PEER_PROBE_TIMEOUT_SECS
        );
        assert_eq!(
            resolve_admin_peer_probe_timeout_secs(Some(0)),
            rustfs_config::DEFAULT_ADMIN_PEER_PROBE_TIMEOUT_SECS
        );
        assert_eq!(
            resolve_admin_peer_probe_timeout_secs(Some(rustfs_config::MAX_ADMIN_PEER_PROBE_TIMEOUT_SECS + 1)),
            rustfs_config::MAX_ADMIN_PEER_PROBE_TIMEOUT_SECS
        );
        assert_eq!(resolve_admin_peer_probe_timeout_secs(Some(7)), 7);
    }

    #[tokio::test]
    async fn admin_peer_probe_health_fallback_respects_expired_deadline() {
        let deadline = Instant::now();
        assert!(peer_disk_health_with_deadline("peer-1", deadline).await.is_none());
    }

    #[test]
    fn admin_peer_probe_deadline_is_shared_across_attempts() {
        let start = Instant::now();
        let deadline = start + Duration::from_secs(10);
        assert!(remaining_admin_peer_probe_timeout_at(deadline, start + Duration::from_secs(6)).is_some());
        assert!(remaining_admin_peer_probe_timeout_at(deadline, start + Duration::from_secs(10)).is_none());
    }

    #[tokio::test]
    async fn call_peer_with_timeout_returns_value_when_fast() {
        let result = call_peer_with_timeout(
            Duration::from_millis(50),
            "peer-1",
            || async { Ok::<_, Error>(build_props("fast")) },
            || build_props("fallback"),
        )
        .await;

        assert_eq!(result.endpoint, "fast");
    }

    #[tokio::test]
    async fn call_peer_with_timeout_uses_fallback_on_error() {
        let result = call_peer_with_timeout(
            Duration::from_millis(50),
            "peer-2",
            || async { Err::<ServerProperties, _>(Error::other("boom")) },
            || build_props("fallback"),
        )
        .await;

        assert_eq!(result.endpoint, "fallback");
    }

    #[tokio::test]
    async fn call_peer_with_timeout_uses_fallback_on_timeout() {
        let result = call_peer_with_timeout(
            Duration::from_millis(5),
            "peer-3",
            std::future::pending::<Result<ServerProperties>>,
            || build_props("fallback"),
        )
        .await;

        assert_eq!(result.endpoint, "fallback");
    }

    #[test]
    fn aggregate_notification_failures_returns_ok_when_empty() {
        assert!(aggregate_notification_failures("stop_rebalance", Vec::new()).is_ok());
    }

    #[test]
    fn aggregate_notification_failures_returns_joined_error_when_non_empty() {
        let err = aggregate_notification_failures(
            "load_rebalance_meta",
            vec!["peer-1 failed".to_string(), "local save failed".to_string()],
        )
        .expect_err("non-empty failures should return error");

        let msg = err.to_string();
        assert!(msg.contains("load_rebalance_meta"));
        assert!(msg.contains("2 failure(s)"));
        assert!(msg.contains("peer-1 failed"));
        assert!(msg.contains("local save failed"));
    }

    #[tokio::test(start_paused = true)]
    async fn kms_reload_confirmations_require_all_members_of_the_pinned_fleet() {
        use crate::layout::{endpoint::Endpoint, endpoints::PoolEndpoints};
        let members = (0..3)
            .map(|idx| {
                let url = format!("http://peer-{idx}:9000/data");
                let mut endpoint = Endpoint::try_from(url.as_str()).expect("endpoint");
                endpoint.is_local = idx == 0;
                endpoint.pool_idx = 0;
                endpoint.set_idx = 0;
                endpoint.disk_idx = idx;
                endpoint
            })
            .collect::<Vec<_>>();
        let endpoints = EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: members.len(),
            endpoints: members.into(),
            cmd_line: String::new(),
            platform: String::new(),
        }]);
        let (peer_clients, all_peer_clients, peer_topology_hosts) =
            PeerRestClient::build_clients_from_slots(endpoints.peer_grid_host_slots_sorted());
        let mut notification = NotificationSys {
            peer_clients,
            all_peer_clients,
            peer_topology_hosts,
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        };
        assert!(notification.confirm_admin_v5_peers(&endpoints, |_| async { true }).await);
        let calls = AtomicUsize::new(0);
        assert!(
            !notification
                .confirm_admin_v5_peers(&endpoints, |peer| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    async move { peer.topology_member() != "peer-1:9000" }
                })
                .await
        );
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert!(
            !notification
                .confirm_admin_v5_peers(&endpoints, |_| std::future::pending())
                .await
        );
        notification.peer_clients[0] = None;
        assert!(!notification.confirm_admin_v5_peers(&endpoints, |_| async { true }).await);
    }

    #[test]
    fn peer_client_for_grid_host_matches_exact_grid_host() {
        let sys = NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: vec![Some(PeerRestClient::new(
                "127.0.0.1:9000".to_string().try_into().expect("peer host should parse"),
                "http://127.0.0.1:9000".to_string(),
            ))],
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        };

        let client = sys
            .peer_client_for_grid_host("http://127.0.0.1:9000")
            .expect("matching grid host should return peer client");
        assert_eq!(client.grid_host, "http://127.0.0.1:9000");
        assert!(sys.peer_client_for_grid_host("http://node-b:9000").is_none());
    }

    #[test]
    fn load_rebalance_meta_aggregate_failures_return_error() {
        let err = aggregate_notification_failures(
            "load_rebalance_meta(start=true)",
            vec!["peer[0] load_rebalance_meta failed: peer is not reachable".to_string()],
        )
        .expect_err("load_rebalance_meta peer failures must be returned");

        let msg = err.to_string();
        assert!(msg.contains("load_rebalance_meta(start=true)"));
        assert!(msg.contains("1 failure(s)"));
        assert!(msg.contains("peer[0]"));
    }

    #[test]
    fn stop_rebalance_aggregate_failures_return_error() {
        let err = aggregate_notification_failures(
            "stop_rebalance",
            vec!["peer[0] stop_rebalance failed: peer is not reachable".to_string()],
        )
        .expect_err("stop_rebalance peer failures must be returned");

        let msg = err.to_string();
        assert!(msg.contains("stop_rebalance"));
        assert!(msg.contains("1 failure(s)"));
        assert!(msg.contains("peer[0]"));
    }

    #[tokio::test]
    async fn reload_pool_meta_reports_unreachable_peers() {
        let sys = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: Vec::new(),
            peer_topology_hosts: vec!["node-a:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };

        let err = sys
            .reload_pool_meta()
            .await
            .expect_err("unreachable peers should fail pool metadata reload");

        let msg = err.to_string();
        assert!(msg.contains("reload_pool_meta"));
        assert!(msg.contains("1 failure(s)"));
        assert!(msg.contains("peer[0]"));
    }

    #[tokio::test]
    async fn scanner_activity_probe_reports_unreachable_peers() {
        let sys = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: vec![None, None],
            peer_topology_hosts: vec!["node-a:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };

        let err = sys
            .scanner_activity_snapshots()
            .await
            .expect_err("unreachable peers must disable scanner idle backoff");

        assert!(err.to_string().contains("scanner activity peer[0] is unreachable"));
    }

    #[tokio::test]
    async fn scanner_activity_probe_rejects_an_empty_peer_set() {
        let sys = NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: Vec::new(),
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        };

        let err = sys
            .scanner_activity_snapshots()
            .await
            .expect_err("a missing peer set must disable scanner idle backoff");

        assert!(err.to_string().contains("no remote peers"));
    }

    #[tokio::test]
    async fn scanner_publication_lease_release_reports_all_unavailable_peers() {
        let sys = NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: Vec::new(),
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        };
        let grants = ["peer-a", "peer-b"]
            .into_iter()
            .map(|host| ScannerPublicationLeaseGrant {
                host: host.to_string(),
                lease: ScannerPublicationLease {
                    token: Uuid::new_v4(),
                    movement_generation: 3,
                    observational_only: false,
                    owner_id: Uuid::new_v4().to_string(),
                    session_id: "session-a".to_string(),
                    expires_at: Instant::now() + Duration::from_secs(30),
                },
            })
            .collect();

        let error = sys
            .release_scanner_publication_leases(grants)
            .await
            .expect_err("an unavailable peer must not silently release a remote lease");
        let message = error.to_string();
        assert!(message.contains("peer-a"));
        assert!(message.contains("peer-b"));
    }

    #[tokio::test]
    async fn scanner_activity_probe_rejects_an_incomplete_peer_topology() {
        let client = PeerRestClient::new(
            "127.0.0.1:9000".to_string().try_into().expect("peer host should parse"),
            "http://127.0.0.1:9000".to_string(),
        );
        let sys = NotificationSys {
            peer_clients: vec![Some(client)],
            all_peer_clients: vec![None],
            peer_topology_hosts: vec!["127.0.0.1:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };

        let err = sys
            .scanner_activity_snapshots()
            .await
            .expect_err("an incomplete peer topology must disable scanner idle backoff");

        assert!(err.to_string().contains("peer topology is incomplete"));
    }

    #[tokio::test]
    async fn scanner_dirty_usage_snapshot_probe_rejects_unusable_peer_topologies() {
        let unreachable = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: vec![None, None],
            peer_topology_hosts: vec!["node-a:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };
        let err = unreachable
            .scanner_dirty_usage_snapshots()
            .await
            .expect_err("an unreachable peer must invalidate the distributed dirty usage snapshot");
        assert!(err.to_string().contains("peer is unreachable"));

        let empty = NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: Vec::new(),
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        };
        let err = empty
            .scanner_dirty_usage_snapshots()
            .await
            .expect_err("an empty peer set must not produce a distributed dirty usage snapshot");
        assert!(err.to_string().contains("no remote peers"));

        let client = PeerRestClient::new(
            "127.0.0.1:9000".to_string().try_into().expect("peer host should parse"),
            "http://127.0.0.1:9000".to_string(),
        );
        let incomplete = NotificationSys {
            peer_clients: vec![Some(client)],
            all_peer_clients: vec![None],
            peer_topology_hosts: vec!["127.0.0.1:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };
        let err = incomplete
            .scanner_dirty_usage_snapshots()
            .await
            .expect_err("an incomplete topology must not produce a distributed dirty usage snapshot");
        assert!(err.to_string().contains("peer topology is incomplete"));
    }

    #[tokio::test]
    async fn server_info_no_client_slot_uses_topology_host_without_counting_rpc_failure() {
        let sys = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: vec![None, None],
            peer_topology_hosts: vec!["node-a:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };

        let servers = sys.server_info().await;

        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0].endpoint, "node-a:9000");
        assert_eq!(servers[0].state, ItemState::Unknown.to_string());
        let cache = sys.peer_admin_caches[0].lock().expect("cache mutex should not be poisoned");
        assert_eq!(cache.server_failures, 0, "construction-only missing slots are not failed RPC attempts");
        assert!(cache.last_server_info.is_none());
    }

    #[test]
    fn server_info_failure_cache_stays_aligned_with_topology_slot() {
        let cache_a = Mutex::new(PeerAdminCache {
            last_server_info: Some(build_props("cached-a")),
            last_server_success: Some(SystemTime::now()),
            server_failures: 1,
            storage_failures: 0,
            last_storage_info: None,
            last_storage_success: None,
        });
        let cache_b = Mutex::new(PeerAdminCache {
            last_server_info: Some(build_props("cached-b")),
            last_server_success: Some(SystemTime::now()),
            server_failures: 1,
            storage_failures: 0,
            last_storage_info: None,
            last_storage_success: None,
        });
        let caches = [cache_a, cache_b];
        let endpoints = EndpointServerPools::from(Vec::new());

        let rendered = handle_server_info_failure(Some(&caches[1]), "node-b:9000", &endpoints, None);

        assert_eq!(rendered.endpoint, "cached-b");
        assert_eq!(caches[0].lock().expect("cache mutex should not be poisoned").server_failures, 1);
        assert_eq!(caches[1].lock().expect("cache mutex should not be poisoned").server_failures, 2);
    }

    #[tokio::test]
    async fn scanner_activity_probe_times_out() {
        let err = scanner_activity_with_timeout(
            Duration::from_millis(5),
            "peer-1",
            std::future::pending::<Result<ScannerPeerActivity>>(),
        )
        .await
        .expect_err("a stalled peer must not block scanner scheduling");

        assert!(err.to_string().contains("timed out"));
        assert!(err.to_string().contains("peer-1"));
    }

    #[test]
    fn scanner_activity_retry_only_reconnects_transport_failures() {
        assert!(scanner_activity_should_retry(None, true));
        assert!(scanner_activity_should_retry(Some(&Error::other("connection refused")), false));
        assert!(!scanner_activity_should_retry(
            Some(&Error::other("peer returned an invalid scanner activity response proof")),
            false
        ));
        assert!(!scanner_activity_should_retry(
            Some(&Error::from(tonic::Status::internal("peer rejected activity"))),
            false
        ));
    }

    #[tokio::test]
    async fn scanner_dirty_usage_acknowledgement_rejects_missing_and_duplicate_targets() {
        let sys = NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
            peer_topology_hosts: Vec::new(),
        };
        let missing = sys
            .acknowledge_scanner_dirty_usage(vec![ScannerDirtyUsageAcknowledgement::Generation {
                host: "peer-1".to_string(),
                instance_id: "0123456789abcdef0123456789abcdef".to_string(),
                generation: 7,
            }])
            .await
            .expect_err("a missing acknowledgement target must remain pending");
        assert!(missing.to_string().contains("peer is not reachable"));

        let duplicate = sys
            .acknowledge_scanner_dirty_usage(vec![
                ScannerDirtyUsageAcknowledgement::Generation {
                    host: "peer-1".to_string(),
                    instance_id: "0123456789abcdef0123456789abcdef".to_string(),
                    generation: 7,
                },
                ScannerDirtyUsageAcknowledgement::Scoped {
                    host: "peer-1".to_string(),
                    owner_id: "11111111-1111-1111-1111-111111111111".to_string(),
                    instance_id: "0123456789abcdef0123456789abcdef".to_string(),
                    entries: Vec::new(),
                },
            ])
            .await
            .expect_err("duplicate acknowledgement targets must be rejected");
        assert!(
            duplicate
                .to_string()
                .contains("duplicate scanner dirty usage acknowledgement target")
        );
    }

    #[test]
    fn scanner_dirty_usage_acknowledgement_preserves_newer_pending_work() {
        let activity = |dirty_usage_pending| ScannerPeerActivity {
            checkpoint_instance_id: None,
            instance_id: "0123456789abcdef0123456789abcdef".to_string(),
            namespace_generation: 1,
            maintenance_generation: 1,
            protocol_version: crate::storage_api_contracts::internode::SCANNER_ACTIVITY_PROTOCOL_VERSION,
            topology_digest: Some([0; 32]),
            data_movement_active: Some(false),
            dirty_usage_generation: Some(2),
            dirty_usage_pending,
            movement_generation: Some(1),
            publication_blocked: Some(false),
        };

        let pending = aggregate_scanner_dirty_usage_acknowledgement_results(
            vec![
                ("peer-1".to_string(), Ok(activity(Some(false)))),
                ("peer-2".to_string(), Ok(activity(Some(true)))),
            ],
            Vec::new(),
        )
        .expect("successful acknowledgements should return their pending state");
        assert!(pending, "new dirty usage reported by an acknowledged peer must remain pending");

        let cleared = aggregate_scanner_dirty_usage_acknowledgement_results(
            vec![("peer-1".to_string(), Ok(activity(Some(false))))],
            Vec::new(),
        )
        .expect("a cleared acknowledgement should succeed");
        assert!(!cleared, "an explicitly cleared peer must not remain pending");

        let unknown =
            aggregate_scanner_dirty_usage_acknowledgement_results(vec![("peer-1".to_string(), Ok(activity(None)))], Vec::new())
                .expect("an acknowledgement without a pending field should remain retryable");
        assert!(unknown, "a peer that cannot prove its dirty state is clear must remain pending");

        let err = aggregate_scanner_dirty_usage_acknowledgement_results(
            vec![("peer-1".to_string(), Err(Error::other("injected acknowledgement failure")))],
            Vec::new(),
        )
        .expect_err("a reachable peer acknowledgement failure must be reported");
        assert!(err.to_string().contains("peer-1"));
        assert!(err.to_string().contains("injected acknowledgement failure"));
    }

    #[tokio::test]
    async fn load_bucket_metadata_reports_unreachable_peers() {
        let sys = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: Vec::new(),
            peer_topology_hosts: vec!["node-a:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };

        let err = sys
            .load_bucket_metadata("bucket-a")
            .await
            .expect_err("unreachable peers should fail bucket metadata reload");

        let msg = err.to_string();
        assert!(msg.contains("load_bucket_metadata(bucket-a)"));
        assert!(msg.contains("1 failure(s)"));
        assert!(msg.contains("peer[0]"));
    }

    fn bucket_metadata_reload_test_sys(hosts: &[&str]) -> NotificationSys {
        let peer_clients = hosts
            .iter()
            .map(|host| {
                let (name, port) = host.rsplit_once(':').expect("test peers have explicit ports");
                Some(PeerRestClient::new(
                    XHost {
                        name: name.trim_matches(['[', ']']).to_string(),
                        port: port.parse().expect("valid configured test port"),
                        is_port_set: true,
                    },
                    format!("https://{host}"),
                ))
            })
            .collect();
        NotificationSys {
            peer_clients,
            all_peer_clients: Vec::new(),
            peer_topology_hosts: hosts.iter().map(|host| (*host).to_string()).collect(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        }
    }

    #[tokio::test]
    async fn bucket_metadata_reload_report_preserves_each_peer_outcome() {
        for failure_mask in [0_u8, 2, 3] {
            let sys = bucket_metadata_reload_test_sys(&["node-a:9100", "node-b:9200"]);
            let barrier = tokio::sync::Barrier::new(2);
            let barrier = &barrier;
            let report = timeout(
                Duration::from_secs(1),
                sys.load_bucket_metadata_report_with("bucket-a", |client, bucket, scanner_maintenance_change| async move {
                    assert_eq!(bucket, "bucket-a");
                    assert!(!scanner_maintenance_change, "ordinary reloads must not announce scanner maintenance");
                    let peer_bit = if client.topology_member() == "node-a:9100" { 1 } else { 2 };
                    barrier.wait().await;
                    if failure_mask & peer_bit == 0 {
                        Ok(())
                    } else {
                        Err(Error::VolumeNotFound)
                    }
                }),
            )
            .await
            .expect("peer reloads must run concurrently")
            .expect("peer failures must retain a complete report");

            assert_eq!(
                report.iter().map(|peer| peer.host.as_str()).collect::<Vec<_>>(),
                ["node-a:9100", "node-b:9200"]
            );
            for (peer, peer_bit) in report.iter().zip([1, 2]) {
                if failure_mask & peer_bit == 0 {
                    assert!(peer.err.is_none(), "successful peer must retain its acknowledgement");
                } else {
                    assert!(matches!(peer.err, Some(Error::VolumeNotFound)), "peer failure type must be preserved");
                }
            }
        }
    }

    #[tokio::test]
    async fn bucket_metadata_reload_report_keeps_identities_when_clients_are_unavailable() {
        let hosts = ["[::1]:9100", "node-b:9200"];
        let mut sys = bucket_metadata_reload_test_sys(&hosts);
        let online = sys
            .load_bucket_metadata_report_with("bucket-a", |_, _, _| async { Ok(()) })
            .await
            .expect("configured online peers must be identifiable");
        sys.peer_clients.iter_mut().for_each(|client| *client = None);
        let unavailable = sys
            .load_bucket_metadata_report("bucket-a")
            .await
            .expect("missing clients must not hide known topology identities");

        assert_eq!(online.iter().map(|peer| peer.host.as_str()).collect::<Vec<_>>(), hosts);
        assert_eq!(unavailable.iter().map(|peer| peer.host.as_str()).collect::<Vec<_>>(), hosts);
        assert!(online.iter().all(|peer| peer.err.is_none()));
        assert!(unavailable.iter().all(|peer| peer.err.is_some()));
    }

    #[tokio::test]
    async fn bucket_metadata_reload_report_accepts_zero_remote_members() {
        let sys = bucket_metadata_reload_test_sys(&[]);
        let report = sys
            .load_bucket_metadata_report("bucket-a")
            .await
            .expect("a single node needs no remote acknowledgements");
        assert!(report.is_empty());
    }

    #[tokio::test]
    async fn bucket_metadata_reload_report_rejects_invalid_inventory_after_fanout() {
        for topology in [
            vec![],
            vec!["node-a:9100"],
            vec!["node-a:9100", "node-b:9200", "node-c:9300"],
            vec!["", "node-b:9200"],
            vec!["node-a:9100", "node-a:9100"],
            vec!["other-node:9100", "node-b:9200"],
        ] {
            let mut sys = bucket_metadata_reload_test_sys(&["node-a:9100", "node-b:9200"]);
            sys.peer_topology_hosts = topology.iter().map(|host| (*host).to_string()).collect();
            let calls = AtomicUsize::new(0);
            let calls = &calls;
            let report = sys
                .load_bucket_metadata_report_with("bucket-a", |_, _, _| async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
                .await;

            assert!(report.is_err(), "invalid topology must not produce a partial report: {topology:?}");
            assert_eq!(
                calls.load(Ordering::SeqCst),
                2,
                "reporting failure must not suppress available peer reloads"
            );
        }
    }

    #[tokio::test]
    async fn bucket_metadata_reload_legacy_wrappers_keep_their_inventory_semantics() {
        let mut sys = bucket_metadata_reload_test_sys(&[]);
        sys.peer_topology_hosts.push("node-a:9100".to_string());
        assert!(sys.load_bucket_metadata_report("bucket-a").await.is_err());
        sys.load_bucket_metadata("bucket-a")
            .await
            .expect("the legacy reload must not gain a new topology validation failure");
        sys.load_bucket_metadata_for_scanner_maintenance("bucket-a")
            .await
            .expect("the scanner reload must not gain a new topology validation failure");
    }

    #[tokio::test]
    async fn bucket_metadata_reload_collection_preserves_scanner_maintenance_flag() {
        let sys = bucket_metadata_reload_test_sys(&["node-a:9100"]);
        for expected_flag in [false, true] {
            let results = sys
                .collect_bucket_metadata_reload_results("bucket-a", expected_flag, |_, bucket, actual_flag| async move {
                    assert_eq!(bucket, "bucket-a");
                    assert_eq!(actual_flag, expected_flag);
                    Ok(())
                })
                .await;

            assert_eq!(results.len(), 1);
            assert!(results[0].is_ok(), "the peer acknowledgement must survive collection");
        }
    }

    #[test]
    fn tier_config_reload_retry_delay_is_exponentially_capped() {
        assert_eq!(tier_config_reload_retry_delay(0), Duration::from_millis(100));
        assert_eq!(tier_config_reload_retry_delay(1), Duration::from_millis(200));
        assert_eq!(tier_config_reload_retry_delay(5), Duration::from_millis(3200));
        assert_eq!(tier_config_reload_retry_delay(6), TIER_CONFIG_RELOAD_RETRY_CAP);
        assert_eq!(tier_config_reload_retry_delay(u32::MAX), TIER_CONFIG_RELOAD_RETRY_CAP);
    }

    #[tokio::test]
    async fn tier_config_reload_worker_retries_only_network_failures() {
        let sys = Arc::new(NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: Vec::new(),
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        });
        assert!(sys.reserve_tier_config_reload_worker("node-a:9000"));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_reload = Arc::clone(&calls);

        run_tier_config_reload_worker(Arc::clone(&sys), "node-a:9000".to_string(), CancellationToken::new(), move || {
            let attempt = calls_for_reload.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    TierConfigReloadOutcome::TransientReconnect(Error::other("connection refused"))
                } else {
                    TierConfigReloadOutcome::Success
                }
            }
        })
        .await;

        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert!(!sys.tier_config_reload_worker_active("node-a:9000"));
    }

    #[tokio::test]
    async fn tier_config_reload_worker_converges_after_readiness_unknown() {
        let sys = Arc::new(NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: Vec::new(),
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        });
        assert!(sys.reserve_tier_config_reload_worker("node-a:9000"));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_reload = Arc::clone(&calls);

        run_tier_config_reload_worker(Arc::clone(&sys), "node-a:9000".to_string(), CancellationToken::new(), move || {
            let attempt = calls_for_reload.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    TierConfigReloadOutcome::TransientRetrySameChannel(Error::other("Service was not ready: test client"))
                } else {
                    TierConfigReloadOutcome::Success
                }
            }
        })
        .await;

        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert!(!sys.tier_config_reload_worker_active("node-a:9000"));
    }

    #[tokio::test]
    async fn tier_config_reload_worker_stops_on_terminal_failure() {
        let sys = Arc::new(NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: Vec::new(),
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        });
        assert!(sys.reserve_tier_config_reload_worker("node-a:9000"));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_reload = Arc::clone(&calls);

        run_tier_config_reload_worker(Arc::clone(&sys), "node-a:9000".to_string(), CancellationToken::new(), move || {
            calls_for_reload.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async { TierConfigReloadOutcome::Terminal(Error::NotImplemented) }
        })
        .await;

        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(!sys.tier_config_reload_worker_active("node-a:9000"));
    }

    #[tokio::test]
    async fn tier_config_reload_worker_reloads_once_after_success_with_pending_mutation() {
        let sys = Arc::new(NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: Vec::new(),
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        });
        assert!(sys.reserve_tier_config_reload_worker("node-a:9000"));
        let sys_for_reload = Arc::clone(&sys);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_reload = Arc::clone(&calls);

        run_tier_config_reload_worker(Arc::clone(&sys), "node-a:9000".to_string(), CancellationToken::new(), move || {
            let attempt = calls_for_reload.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let sys = Arc::clone(&sys_for_reload);
            async move {
                if attempt == 0 {
                    assert!(!sys.reserve_tier_config_reload_worker("node-a:9000"));
                    TierConfigReloadOutcome::Success
                } else {
                    TierConfigReloadOutcome::Success
                }
            }
        })
        .await;

        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert!(!sys.tier_config_reload_worker_active("node-a:9000"));
    }

    #[test]
    fn tier_config_reload_none_peer_does_not_start_a_worker() {
        let sys = Arc::new(NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: Vec::new(),
            peer_topology_hosts: vec!["node-a:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        });

        sys.spawn_transition_tier_config_reload_workers_with_cancel_token(Some(CancellationToken::new()));

        assert!(
            sys.tier_config_reload_workers
                .lock()
                .expect("tier config reload worker state must not be poisoned")
                .peers
                .is_empty()
        );
    }

    #[test]
    fn tier_config_reload_without_background_token_does_not_reserve_a_worker() {
        let client = PeerRestClient::new(
            "127.0.0.1:9000".to_string().try_into().expect("peer host should parse"),
            "http://127.0.0.1:9000".to_string(),
        );
        let sys = Arc::new(NotificationSys {
            peer_clients: vec![Some(client)],
            all_peer_clients: Vec::new(),
            peer_topology_hosts: vec!["127.0.0.1:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        });

        sys.spawn_transition_tier_config_reload_workers_with_cancel_token(None);

        assert!(
            sys.tier_config_reload_workers
                .lock()
                .expect("tier config reload worker state must not be poisoned")
                .peers
                .is_empty()
        );
    }

    #[tokio::test]
    async fn tier_config_reload_cancellation_during_transient_backoff_releases_state() {
        let sys = Arc::new(NotificationSys {
            peer_clients: Vec::new(),
            all_peer_clients: Vec::new(),
            peer_topology_hosts: Vec::new(),
            peer_admin_caches: Vec::new(),
            tier_config_reload_workers: Default::default(),
        });
        assert!(sys.reserve_tier_config_reload_worker("node-a:9000"));
        let cancel_token = CancellationToken::new();
        let cancel_for_reload = cancel_token.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_for_reload = Arc::clone(&calls);

        run_tier_config_reload_worker(Arc::clone(&sys), "node-a:9000".to_string(), cancel_token, move || {
            let attempt = calls_for_reload.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let cancel_token = cancel_for_reload.clone();
            async move {
                if attempt == 0 {
                    cancel_token.cancel();
                }
                TierConfigReloadOutcome::TransientReconnect(Error::other("connection refused"))
            }
        })
        .await;

        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(!sys.tier_config_reload_worker_active("node-a:9000"));
    }

    #[tokio::test]
    async fn load_transition_tier_config_reports_unreachable_peers() {
        let sys = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: Vec::new(),
            peer_topology_hosts: vec!["node-a:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };

        let results = sys.load_transition_tier_config().await;
        assert_eq!(results.len(), 1);
        assert!(results[0].host.is_empty());
        assert!(results[0].err.is_some());
        assert!(results[0].err.as_ref().unwrap().to_string().contains("peer is not reachable"));
    }

    #[tokio::test]
    async fn tier_mutation_fanout_reports_unreachable_peers_fail_closed() {
        let sys = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: Vec::new(),
            peer_topology_hosts: vec!["node-a:9000".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };
        let mutation_id = Uuid::from_u128(1);

        let prepare = sys.prepare_tier_mutation(mutation_id, Bytes::from_static(b"prepare")).await;
        assert_eq!(prepare.len(), 1);
        assert!(prepare[0].host.is_empty());
        assert!(
            prepare[0]
                .err
                .as_ref()
                .expect("unreachable prepare peer should carry an error")
                .to_string()
                .contains("peer is not reachable")
        );

        let commit = sys.commit_tier_mutation(mutation_id, Bytes::from_static(b"commit")).await;
        assert_eq!(commit.len(), 1);
        assert!(commit[0].err.is_some());

        let abort = sys.abort_tier_mutation(mutation_id, Bytes::from_static(b"prepare")).await;
        assert_eq!(abort.len(), 1);
        assert!(abort[0].err.is_some());
    }

    // --- Tests for handle_peer_failure / handle_server_info_failure caching ---

    #[tokio::test]
    async fn storage_info_preserves_failed_members_when_no_rpc_client_exists() {
        #[derive(Debug)]
        struct LocalInventory;

        #[async_trait::async_trait]
        impl StorageAdminApi for LocalInventory {
            type BackendInfo = rustfs_madmin::BackendInfo;
            type StorageInfo = StorageInfo;
            type Disk = ();
            type Error = Error;

            async fn backend_info(&self) -> Self::BackendInfo {
                Self::BackendInfo::default()
            }

            async fn storage_info(&self) -> StorageInfo {
                panic!("aggregation must query local inventory only")
            }

            async fn local_storage_info(&self) -> StorageInfo {
                StorageInfo::default()
            }

            async fn disk_set_inventory(
                &self,
                _: crate::storage_api_contracts::admin::DiskSetSelector,
            ) -> Result<Vec<Option<Self::Disk>>> {
                panic!("admin probe must not access the data plane")
            }

            fn set_drive_counts(&self) -> Vec<usize> {
                Vec::new()
            }
        }

        let sys = NotificationSys {
            peer_clients: vec![None],
            all_peer_clients: vec![None, None],
            peer_topology_hosts: vec!["peer-unavailable".to_string()],
            peer_admin_caches: vec![Mutex::new(PeerAdminCache::new())],
            tier_config_reload_workers: Default::default(),
        };
        let info = sys.storage_info(&LocalInventory).await;
        let peer = info
            .observations
            .iter()
            .find(|observation| observation.endpoint == "peer-unavailable")
            .expect("failed topology member remains visible");
        assert_eq!(peer.status, StorageInfoProbeStatus::Failed);
        assert!(!peer.cached);
        assert_eq!(peer.error_code.as_deref(), Some("RemoteClientUnavailable"));
        assert!(
            info.observations
                .iter()
                .any(|observation| observation.status == StorageInfoProbeStatus::Succeeded)
        );
    }

    #[test]
    fn handle_peer_failure_first_failure_reports_unknown_inventory_without_cache() {
        let cache = Mutex::new(PeerAdminCache::new());
        let endpoints = EndpointServerPools::default();

        let result = handle_peer_failure(Some(&cache), "peer-1", &endpoints, &Error::Timeout);
        let info = result.expect("failed peer must remain visible without cached disks");
        assert!(info.disks.is_empty());
        assert_eq!(info.observations[0].status, StorageInfoProbeStatus::Failed);
        assert!(!info.observations[0].cached);
        assert_eq!(info.observations[0].last_success_unix_millis, None);
        assert_eq!(info.observations[0].snapshot_age_seconds, None);
        assert_eq!(info.observations[0].error_code.as_deref(), Some("Timeout"));
        assert_eq!(cache.lock().unwrap().storage_failures, 1);
    }

    #[test]
    fn handle_peer_failure_returns_cached_data_on_single_failure() {
        let cached_info = StorageInfo {
            disks: vec![rustfs_madmin::Disk {
                endpoint: "disk-0".to_string(),
                state: "ok".to_string(),
                total_space: 100,
                ..Default::default()
            }],
            ..Default::default()
        };

        let cache = Mutex::new(PeerAdminCache {
            last_storage_info: Some(cached_info),
            last_storage_success: Some((SystemTime::now(), Instant::now())),
            last_server_info: None,
            storage_failures: 0,
            server_failures: 0,
            last_server_success: None,
        });
        let endpoints = EndpointServerPools::default();

        // Historical inventory is available, but its health is not live.
        let result = handle_peer_failure(Some(&cache), "peer-1", &endpoints, &Error::Timeout);
        let info = result.unwrap();
        assert_eq!(info.disks.len(), 1);
        assert_eq!(info.disks[0].state, "unknown");
        assert_eq!(info.disks[0].runtime_state.as_deref(), Some("unknown"));
        assert_eq!(info.disks[0].capacity_observation_source.as_deref(), Some("snapshot"));
        assert_eq!(info.disks[0].capacity_observation_age_seconds, None);
        assert!(info.observations[0].cached);
        assert_eq!(info.observations[0].status, StorageInfoProbeStatus::Failed);
        assert!(info.observations[0].last_success_unix_millis.is_some());
        assert_eq!(cache.lock().unwrap().storage_failures, 1);
    }

    #[test]
    fn expired_peer_inventory_retains_only_matching_slot_provisioned_capacity() {
        use crate::layout::endpoint::Endpoint;
        use crate::layout::endpoints::PoolEndpoints;

        let host = "peer-1:9000";
        let mut endpoint = Endpoint::try_from("http://peer-1:9000/data").expect("endpoint");
        endpoint.pool_idx = 0;
        endpoint.set_idx = 0;
        endpoint.disk_idx = 0;
        let disk = rustfs_madmin::Disk {
            endpoint: endpoint.to_string(),
            total_space: 100,
            available_space: 60,
            capacity_observation_source: Some("live_probe".into()),
            ..Default::default()
        };
        let cache = Mutex::new(PeerAdminCache::new());
        normalize_and_cache_peer_storage_info(
            Some(&cache),
            host,
            &mut StorageInfo {
                disks: vec![disk.clone()],
                ..Default::default()
            },
        );

        // The peer can respond successfully before it can probe the disk again.
        let mut partial = StorageInfo {
            disks: vec![rustfs_madmin::Disk {
                total_space: 0,
                available_space: 0,
                capacity_observation_source: Some("missing".into()),
                ..disk
            }],
            ..Default::default()
        };
        normalize_and_cache_peer_storage_info(Some(&cache), host, &mut partial);
        assert_eq!(partial.disks[0].last_known_total_space, Some(100));

        cache.lock().expect("age cache").last_storage_success =
            Some((SystemTime::now() - Duration::from_secs(61), Instant::now() - Duration::from_secs(61)));
        let mut replacement = Endpoint::try_from("http://peer-1:9000/replacement").expect("replacement endpoint");
        replacement.pool_idx = 0;
        replacement.set_idx = 0;
        replacement.disk_idx = 1;
        let endpoints = EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 2,
            endpoints: vec![endpoint, replacement].into(),
            cmd_line: String::new(),
            platform: String::new(),
        }]);
        let expired = handle_peer_failure(Some(&cache), host, &endpoints, &Error::Timeout).expect("expired probe");
        assert!(!expired.observations[0].cached);
        assert_eq!(expired.disks.len(), 2);
        assert_eq!(expired.disks[0].last_known_total_space, Some(100));
        assert_eq!(expired.disks[0].total_space, 0);
        assert_eq!(expired.disks[0].available_space, 0);
        assert_eq!(expired.disks[0].capacity_observation_source.as_deref(), Some("missing"));
        assert_eq!(expired.disks[1].last_known_total_space, None);
    }

    #[test]
    fn normalize_and_cache_peer_storage_info_marks_disks_remote() {
        let cache = Mutex::new(PeerAdminCache::new());
        let mut info = StorageInfo {
            disks: vec![
                rustfs_madmin::Disk {
                    endpoint: "http://node2:9000/media/rustfs-01".to_string(),
                    drive_path: "/media/rustfs-01".to_string(),
                    local: true,
                    ..Default::default()
                },
                rustfs_madmin::Disk {
                    endpoint: "http://node3:9000/media/rustfs-01".to_string(),
                    drive_path: "/media/rustfs-01".to_string(),
                    local: true,
                    ..Default::default()
                },
                rustfs_madmin::Disk {
                    endpoint: "http://node4:9000/media/rustfs-01".to_string(),
                    drive_path: "/media/rustfs-01".to_string(),
                    local: true,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        normalize_and_cache_peer_storage_info(Some(&cache), "peer-1", &mut info);

        assert!(info.disks.iter().all(|disk| !disk.local));
        let cached = cache.lock().expect("peer cache must remain available");
        assert!(
            cached
                .last_storage_info
                .as_ref()
                .expect("successful peer response must be cached")
                .disks
                .iter()
                .all(|disk| !disk.local)
        );
        drop(cached);

        let degraded = handle_peer_failure(Some(&cache), "peer-1", &EndpointServerPools::default(), &Error::Timeout)
            .expect("first peer failure must return the cached snapshot");
        assert!(degraded.disks.iter().all(|disk| !disk.local));
    }

    #[test]
    fn handle_peer_failure_cache_age_does_not_depend_on_poll_count() {
        let cached_info = StorageInfo {
            disks: vec![rustfs_madmin::Disk {
                endpoint: "disk-0".to_string(),
                state: "ok".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        };

        let cache = Mutex::new(PeerAdminCache {
            last_storage_info: Some(cached_info),
            last_storage_success: Some((SystemTime::now(), Instant::now())),
            last_server_info: None,
            storage_failures: CONSECUTIVE_FAILURE_THRESHOLD - 1,
            server_failures: 0,
            last_server_success: None,
        });
        let endpoints = EndpointServerPools::default();

        for _ in 0..10 {
            let info = handle_peer_failure(Some(&cache), "peer-1", &endpoints, &Error::Timeout).expect("failed probe");
            assert_eq!(info.disks.len(), 1);
            assert_eq!(info.disks[0].state, "unknown");
            assert!(info.observations[0].cached);
        }
        cache.lock().expect("age cache").last_storage_success =
            Some((SystemTime::now() - Duration::from_secs(61), Instant::now() - Duration::from_secs(61)));
        let info = handle_peer_failure(Some(&cache), "peer-1", &endpoints, &Error::Timeout).expect("expired probe");
        assert!(!info.observations[0].cached);
        assert!(info.observations[0].snapshot_age_seconds.expect("known last success") >= 61);
        assert!(info.disks.is_empty(), "expired inventory must not be reused");

        let mut recovered = StorageInfo {
            disks: vec![rustfs_madmin::Disk {
                state: "ok".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        normalize_and_cache_peer_storage_info(Some(&cache), "peer-1", &mut recovered);
        assert_eq!(recovered.disks[0].state, "ok");
        assert_eq!(recovered.observations[0].status, StorageInfoProbeStatus::Succeeded);
        assert!(!recovered.observations[0].cached);
        assert_eq!(cache.lock().expect("recovered cache").storage_failures, 0);
    }

    #[test]
    fn handle_server_info_failure_returns_cached_on_single_failure() {
        let cached_props = ServerProperties {
            endpoint: "peer-1".to_string(),
            state: "online".to_string(),
            ..Default::default()
        };

        let cache = Mutex::new(PeerAdminCache {
            last_storage_info: None,
            last_storage_success: None,
            last_server_info: Some(cached_props),
            storage_failures: 0,
            server_failures: 0,
            last_server_success: None,
        });
        let endpoints = EndpointServerPools::default();

        let result = handle_server_info_failure(Some(&cache), "peer-1", &endpoints, None);
        assert_eq!(result.endpoint, "peer-1");
        assert_eq!(result.state, "online");
        assert_eq!(cache.lock().unwrap().server_failures, 1);
    }

    #[test]
    fn handle_server_info_failure_does_not_serve_stale_cached_online() {
        // A single failure with a cached snapshot would normally return the
        // cached `online`, but if that snapshot is older than the max age we
        // must not keep reporting online — fall through to `unknown` instead of
        // masking a possibly-down peer (rustfs/backlog#1049 P2).
        let cached_props = ServerProperties {
            endpoint: "peer-1".to_string(),
            state: "online".to_string(),
            ..Default::default()
        };
        let stale_at = SystemTime::now()
            .checked_sub(SERVER_INFO_CACHE_MAX_AGE + Duration::from_secs(1))
            .expect("test clock underflow");

        let cache = Mutex::new(PeerAdminCache {
            last_storage_info: None,
            last_storage_success: None,
            last_server_info: Some(cached_props),
            storage_failures: 0,
            server_failures: 0,
            last_server_success: Some(stale_at),
        });
        let endpoints = EndpointServerPools::default();

        let result = handle_server_info_failure(Some(&cache), "peer-1", &endpoints, None);
        assert_eq!(result.state, ItemState::Unknown.to_string());
        assert_eq!(cache.lock().unwrap().server_failures, 1);
    }

    #[test]
    fn cached_snapshot_freshness_respects_age_and_missing_timestamp() {
        assert!(cached_snapshot_is_fresh(None), "no timestamp is treated as fresh");
        assert!(cached_snapshot_is_fresh(Some(SystemTime::now())), "a just-now success is fresh");
        let stale = SystemTime::now()
            .checked_sub(SERVER_INFO_CACHE_MAX_AGE + Duration::from_secs(1))
            .expect("test clock underflow");
        assert!(!cached_snapshot_is_fresh(Some(stale)), "an old success is stale");
    }

    #[test]
    fn server_info_probe_round_commits_failures_only_when_published() {
        let caches = vec![Mutex::new(PeerAdminCache::new())];
        let endpoints = EndpointServerPools::default();
        let probes = vec![PeerServerInfoProbe {
            host: "peer-1".to_string(),
            result: Err(PeerServerInfoProbeFailure::Rpc { health: None }),
        }];

        assert_eq!(
            caches[0]
                .lock()
                .expect("peer cache should lock before publish")
                .server_failures,
            0
        );

        let replies = publish_server_info_probe_round(&caches, &endpoints, probes);

        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].endpoint, "peer-1");
        assert_eq!(replies[0].state, ItemState::Unknown.to_string());
        assert_eq!(
            caches[0]
                .lock()
                .expect("peer cache should lock after publish")
                .server_failures,
            1
        );
    }

    #[test]
    fn server_info_probe_round_does_not_count_no_client_slots_as_rpc_failures() {
        let caches = vec![Mutex::new(PeerAdminCache::new())];
        let endpoints = EndpointServerPools::default();
        let probes = vec![PeerServerInfoProbe {
            host: "node-a:9000".to_string(),
            result: Err(PeerServerInfoProbeFailure::NoClient),
        }];

        let replies = publish_server_info_probe_round(&caches, &endpoints, probes);

        assert_eq!(replies.len(), 1);
        assert_eq!(replies[0].endpoint, "node-a:9000");
        assert_eq!(replies[0].state, ItemState::Unknown.to_string());
        assert_eq!(
            caches[0]
                .lock()
                .expect("peer cache should lock after no-client publish")
                .server_failures,
            0
        );
    }

    #[test]
    fn endpoint_host_matches_direct_and_canonicalized() {
        // Direct match (IP deployment): peer host already equals host_port.
        assert!(endpoint_host_matches("10.0.0.12:9000", "10.0.0.12:9000"));
        // Different IPs must not match.
        assert!(!endpoint_host_matches("10.0.0.12:9000", "10.0.0.99:9000"));

        // Hostname deployment: `PeerRestClient::host` is the resolved `IP:port`,
        // the endpoint keeps the raw `hostname:port`. Resolve "localhost" the
        // same way `XHost` does (avoids depending on external DNS) and confirm
        // the canonical compare matches — the regression this fixes is the
        // synthesized/degraded drive list going empty on hostname clusters.
        let resolved = XHost::try_from("localhost:9000".to_string())
            .expect("localhost should resolve")
            .to_string();
        assert!(
            endpoint_host_matches(&resolved, "localhost:9000"),
            "resolved localhost ({resolved}) must match the hostname endpoint"
        );
        // A resolved address that is not localhost must not match.
        assert!(!endpoint_host_matches("203.0.113.1:9000", "localhost:9000"));
    }

    #[test]
    fn handle_server_info_failure_returns_unknown_before_threshold_without_cache() {
        let cache = Mutex::new(PeerAdminCache::new());
        let endpoints = EndpointServerPools::default();

        let result = handle_server_info_failure(Some(&cache), "peer-1", &endpoints, None);
        assert_eq!(result.endpoint, "peer-1");
        // A probe miss below the threshold is "unknown" (not confirmed down,
        // and not the misleading "initializing"): rustfs/backlog#1049.
        assert_eq!(result.state, ItemState::Unknown.to_string());
        // The default (empty) pool has no topology entry for this host, so no
        // drives are synthesized here; the drive-synthesis and counter-balance
        // behavior is exercised by the get_online_offline_disks_stats tests in
        // admin_server_info.
        assert!(result.disks.is_empty());
        assert_eq!(cache.lock().unwrap().server_failures, 1);
    }

    #[test]
    fn handle_server_info_failure_returns_offline_after_threshold() {
        let cached_props = ServerProperties {
            endpoint: "peer-1".to_string(),
            state: "online".to_string(),
            ..Default::default()
        };

        let cache = Mutex::new(PeerAdminCache {
            last_storage_info: None,
            last_storage_success: None,
            last_server_info: Some(cached_props),
            storage_failures: 0,
            server_failures: CONSECUTIVE_FAILURE_THRESHOLD - 1,
            last_server_success: None,
        });
        let endpoints = EndpointServerPools::default();

        let result = handle_server_info_failure(Some(&cache), "peer-1", &endpoints, None);
        assert_eq!(result.state, ItemState::Offline.to_string());
        assert_eq!(cache.lock().unwrap().server_failures, CONSECUTIVE_FAILURE_THRESHOLD);
    }

    #[test]
    fn handle_server_info_failure_returns_degraded_when_disks_online_past_threshold() {
        // Past the threshold but the peer's drives still answer the heartbeat:
        // the node is alive, only its admin RPC is stuck — report degraded (with
        // the real per-drive health), not offline (rustfs/backlog#1049 P0-B).
        let cache = Mutex::new(PeerAdminCache {
            last_storage_info: None,
            last_storage_success: None,
            last_server_info: None,
            storage_failures: 0,
            server_failures: CONSECUTIVE_FAILURE_THRESHOLD - 1,
            last_server_success: None,
        });
        let endpoints = EndpointServerPools::default();
        let health = PeerDiskHealth {
            any_online: true,
            disks: vec![rustfs_madmin::Disk {
                endpoint: "http://peer-1:9000/data".to_string(),
                state: "ok".to_string(),
                ..Default::default()
            }],
        };

        let result = handle_server_info_failure(Some(&cache), "peer-1", &endpoints, Some(&health));
        assert_eq!(result.state, ItemState::Degraded.to_string());
        assert_eq!(result.disks.len(), 1);
        assert_eq!(result.disks[0].state, "ok");
        assert_eq!(cache.lock().unwrap().server_failures, CONSECUTIVE_FAILURE_THRESHOLD);
    }

    #[test]
    fn handle_server_info_failure_stays_offline_when_disks_also_offline() {
        // Past the threshold and the heartbeat also reports the drives down:
        // this is a genuine offline, degraded must not mask it.
        let cache = Mutex::new(PeerAdminCache {
            last_storage_info: None,
            last_storage_success: None,
            last_server_info: None,
            storage_failures: 0,
            server_failures: CONSECUTIVE_FAILURE_THRESHOLD - 1,
            last_server_success: None,
        });
        let endpoints = EndpointServerPools::default();
        let health = PeerDiskHealth {
            any_online: false,
            disks: vec![rustfs_madmin::Disk {
                endpoint: "http://peer-1:9000/data".to_string(),
                state: ItemState::Offline.to_string().to_owned(),
                ..Default::default()
            }],
        };

        let result = handle_server_info_failure(Some(&cache), "peer-1", &endpoints, Some(&health));
        assert_eq!(result.state, ItemState::Offline.to_string());
    }

    #[test]
    fn success_resets_failure_counters_independently() {
        let cache = Mutex::new(PeerAdminCache {
            last_storage_info: None,
            last_storage_success: None,
            last_server_info: None,
            storage_failures: 2,
            server_failures: 2,
            last_server_success: None,
        });

        {
            let mut c = cache.lock().unwrap();
            c.last_storage_info = Some(StorageInfo::default());
            c.storage_failures = 0;
        }

        let cache = cache.lock().unwrap();
        assert_eq!(cache.storage_failures, 0);
        assert_eq!(cache.server_failures, 2);
    }

    #[test]
    fn storage_failures_do_not_affect_server_failures() {
        let cache = Mutex::new(PeerAdminCache {
            last_storage_info: Some(StorageInfo::default()),
            last_storage_success: None,
            last_server_info: Some(ServerProperties {
                endpoint: "peer-1".to_string(),
                state: "online".to_string(),
                ..Default::default()
            }),
            storage_failures: CONSECUTIVE_FAILURE_THRESHOLD - 1,
            server_failures: 0,
            last_server_success: None,
        });
        let endpoints = EndpointServerPools::default();

        let storage_result = handle_peer_failure(Some(&cache), "peer-1", &endpoints, &Error::Timeout);
        assert!(storage_result.is_some());

        let server_result = handle_server_info_failure(Some(&cache), "peer-1", &endpoints, None);
        assert_eq!(server_result.state, "online");
        assert_eq!(cache.lock().unwrap().server_failures, 1);
    }

    #[test]
    fn poisoned_admin_cache_mutex_still_returns_fallbacks() {
        let storage_cache = Mutex::new(PeerAdminCache::new());
        let server_cache = Mutex::new(PeerAdminCache::new());
        let endpoints = EndpointServerPools::default();

        let _ = std::panic::catch_unwind(|| {
            let _guard = storage_cache.lock().expect("test: poison storage cache mutex");
            panic!("poison storage cache mutex");
        });
        let _ = std::panic::catch_unwind(|| {
            let _guard = server_cache.lock().expect("test: poison server cache mutex");
            panic!("poison server cache mutex");
        });

        let storage_result = handle_peer_failure(Some(&storage_cache), "peer-1", &endpoints, &Error::Timeout);
        let storage = storage_result.expect("poisoned cache must still report the failed peer");
        assert_eq!(storage.observations[0].status, StorageInfoProbeStatus::Failed);
        assert!(!storage.observations[0].cached);

        let server_result = handle_server_info_failure(Some(&server_cache), "peer-1", &endpoints, None);
        assert_eq!(server_result.endpoint, "peer-1");
        assert_eq!(server_result.state, ItemState::Unknown.to_string());
    }

    #[test]
    fn poisoned_admin_cache_recovers_on_success_and_resets_failures() {
        let storage_cache = Mutex::new(PeerAdminCache {
            last_storage_info: None,
            last_storage_success: None,
            last_server_info: None,
            storage_failures: CONSECUTIVE_FAILURE_THRESHOLD - 1,
            server_failures: 0,
            last_server_success: None,
        });
        let server_cache = Mutex::new(PeerAdminCache {
            last_storage_info: None,
            last_storage_success: None,
            last_server_info: None,
            storage_failures: 0,
            server_failures: CONSECUTIVE_FAILURE_THRESHOLD - 1,
            last_server_success: None,
        });
        let endpoints = EndpointServerPools::default();

        let _ = std::panic::catch_unwind(|| {
            let _guard = storage_cache.lock().expect("test: poison storage cache mutex");
            panic!("poison storage cache mutex");
        });
        let _ = std::panic::catch_unwind(|| {
            let _guard = server_cache.lock().expect("test: poison server cache mutex");
            panic!("poison server cache mutex");
        });

        normalize_and_cache_peer_storage_info(
            Some(&storage_cache),
            "peer-1",
            &mut StorageInfo {
                disks: vec![rustfs_madmin::Disk {
                    endpoint: "disk-0".to_string(),
                    state: "ok".to_string(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        );
        update_server_info_cache(
            Some(&server_cache),
            "peer-1",
            &ServerProperties {
                endpoint: "peer-1".to_string(),
                state: "online".to_string(),
                ..Default::default()
            },
        );

        let storage_result = handle_peer_failure(Some(&storage_cache), "peer-1", &endpoints, &Error::Timeout);
        assert!(storage_result.is_some());
        let storage = storage_result.expect("failed probe after recovery");
        assert_eq!(storage.disks[0].state, "unknown");
        assert!(storage.observations[0].cached);

        let server_result = handle_server_info_failure(Some(&server_cache), "peer-1", &endpoints, None);
        assert_eq!(server_result.state, "online");
    }
}
