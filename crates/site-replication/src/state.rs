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

use super::*;
use crate::admin_endpoint::{ENDPOINTS_PATH, RegisteredDataOrigins};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use rustfs_s3_types::s3_error;
use std::any::Any;

pub const SITE_REPLICATION_PEER_EDIT_PATH: &str = "/rustfs/admin/peer/v5/siteReplication/edit";

/// Peer-edit fencing token, carried as query parameters so a peer that predates
/// the fence simply ignores them (unknown query keys are dropped) and keeps the
/// previous last-writer-wins behaviour.
pub const SITE_REPLICATION_EDIT_ORIGIN_QUERY: &str = "editOrigin";

pub const SITE_REPLICATION_EDIT_GENERATION_QUERY: &str = "editGeneration";

/// A single IAM mutation can own the state fence. A missing mapping
/// revision selects deletion of the account rather than its policy binding.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingIamRemoval {
    pub user: String,
    pub principal: [u8; 16],
    pub mapping: Option<[u8; 16]>,
    #[serde(with = "time::serde::rfc3339")]
    pub started: OffsetDateTime,
}

impl PendingIamRemoval {
    /// A cleared mapping has its own durable generation. Both an unchanged
    /// revision and a replacement owner must suppress the old intent.
    pub fn cleared_binding(&self, principal: [u8; 16], mapping: Option<[u8; 16]>, empty: bool) -> bool {
        self.principal == principal && empty && self.mapping.zip(mapping).is_some_and(|(old, new)| old != new)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SiteReplicationState {
    pub name: String,
    pub service_account_access_key: String,
    #[serde(default, skip_serializing)]
    pub service_account_secret_key: String,
    pub service_account_parent: String,
    pub peers: BTreeMap<String, PeerInfo>,
    pub updated_at: Option<OffsetDateTime>,
    pub resync_status: BTreeMap<String, SRResyncOpStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_rotation: Option<PendingRotation>,
    /// v5 attribution and completion are committed with the rotation itself.
    /// Neither this ledger nor public operation responses contain credentials.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub rotation_receipts: BTreeMap<String, SiteRotationReceipt>,
    /// Ordinary removals carry the caller's public result independently of
    /// the bounded v2 protocol receipts shared with peer participants.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ordinary_removals: BTreeMap<String, OrdinaryRemovalReceipt>,
    /// Kept even on an unconfigured site when a remote join may have applied.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub additions: BTreeMap<String, SiteAdditionReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_remove: Option<PendingRemove>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_remove_v2: Option<PendingRemoveV2>,
    /// Completed removal identities survive disabled replication and fence delayed retries.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub remove_v2_receipts: BTreeMap<String, SiteRemovalReceipt>,
    #[serde(default, with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub removal_v2_fence: Option<OffsetDateTime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_endpoint_refresh: Option<PendingEndpointRefresh>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retry_queue: Vec<SiteReplicationRetryEvent>,
    /// Explicitly recorded IAM deletion events whose delivery to a peer
    /// failed. The bootstrap snapshot cannot express "this entity no longer
    /// exists", so these bodies are what makes a failed deletion replayable
    /// by the retry drain instead of a permanent escalated marker
    /// (backlog#2071). Only deletions recorded here are ever replayed — the
    /// drain never derives deletions from a cross-site diff.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub iam_deletion_replays: Vec<SiteReplicationIamDeletionReplay>,
    /// Resolve this intent against the durable IAM revision before sending any deletion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_iam_removal: Option<PendingIamRemoval>,
    #[serde(default)]
    pub sync_state_initialized: bool,
    /// Fencing token for peer-edit delivery, allocated inside the state
    /// transaction (the distributed state-object lock). Two nodes of THIS
    /// site that accept admin edits concurrently therefore get strictly
    /// ordered generations, and a delivery that stalls can be recognised as
    /// stale by the receiving site.
    #[serde(default)]
    pub edit_generation: u64,
    /// Per-origin high-water mark of the peer edits already applied here,
    /// keyed by the origin site's deployment id. A delivery whose generation
    /// is not above the mark arrived out of order and must not overwrite the
    /// newer edit that already landed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub applied_edit_generations: BTreeMap<String, u64>,
    /// Source timestamp of the newest IAM deletion committed on this site,
    /// keyed by the deleted entity (`iam_item_deletion_mark_entities`). A
    /// deletion leaves no local record to judge a later item against, so this
    /// is what lets the receive-side staleness gate reject a grant that is
    /// older than the revoke it would otherwise undo (backlog#2291). Marks
    /// are kept for [`SITE_REPLICATION_IAM_DELETION_MARK_RETENTION`] and never
    /// evicted by count: see that constant for why a count bound would open
    /// exactly the window the marks exist to close.
    #[serde(default, with = "rfc3339_map", skip_serializing_if = "BTreeMap::is_empty")]
    pub iam_deletion_marks: BTreeMap<String, OffsetDateTime>,
    /// Tracks whether `parse_site_replication_state` normalized legacy V3
    /// retry-queue paths in memory so `migrate_collapsed_retry_queue_paths`
    /// still persists the upgraded queue to storage.
    #[serde(skip)]
    pub retry_queue_normalized: bool,
}

/// How long an IAM deletion mark outlives the deletion it records.
///
/// A mark fences the delivery paths that can still carry an older grant for
/// the deleted entity: a live delivery delayed in transit, the same grant
/// arriving on a sibling node while the revoke is being applied, and a
/// snapshot (bootstrap / repair / resend) built by a peer that has not yet
/// received the deletion — which is bounded by this site's own retry queue
/// towards that peer, whose backoff tops out at one day
/// (`SITE_REPLICATION_RETRY_DRAIN_MAX_BACKOFF_SECS`). The retry drain itself
/// never replays a stale grant: it resends snapshots of the current records
/// and the recorded deletion bodies. Thirty days is an order of magnitude
/// beyond every one of those windows. Marks are pruned by age only — a count
/// bound would drop a mark that is still inside the delivery window as soon
/// as enough newer deletions happen, letting the delayed grant re-create the
/// entity, which is the very hole the marks close.
pub const SITE_REPLICATION_IAM_DELETION_MARK_RETENTION: time::Duration = time::Duration::days(30);

/// Record that deletions of `entities` with source timestamp `deleted_at`
/// were committed here. Newest wins per entity: an older deletion never
/// lowers a mark. Marks older than the retention are pruned in the same
/// pass. Returns whether the state changed.
pub fn record_iam_deletion_marks(state: &mut SiteReplicationState, entities: &[String], deleted_at: OffsetDateTime) -> bool {
    record_iam_deletion_marks_at(state, entities, deleted_at, OffsetDateTime::now_utc())
}

/// [`record_iam_deletion_marks`] pruning against an explicit `now`.
pub fn record_iam_deletion_marks_at(
    state: &mut SiteReplicationState,
    entities: &[String],
    deleted_at: OffsetDateTime,
    now: OffsetDateTime,
) -> bool {
    let mut changed = false;
    for entity in entities {
        if state
            .iam_deletion_marks
            .get(entity)
            .is_some_and(|existing| *existing >= deleted_at)
        {
            continue;
        }
        state.iam_deletion_marks.insert(entity.clone(), deleted_at);
        changed = true;
    }
    let expired_before = now - SITE_REPLICATION_IAM_DELETION_MARK_RETENTION;
    let before = state.iam_deletion_marks.len();
    state.iam_deletion_marks.retain(|_, deleted_at| *deleted_at >= expired_before);
    changed || state.iam_deletion_marks.len() != before
}

/// Newest deletion mark among `entities`, or `None` when no deletion of any
/// of them was recorded here. The receive-side staleness gate feeds this in
/// as the local timestamp when the targeted record is absent.
pub fn iam_deletion_mark(state: &SiteReplicationState, entities: &[String]) -> Option<OffsetDateTime> {
    entities
        .iter()
        .filter_map(|entity| state.iam_deletion_marks.get(entity).copied())
        .max()
}

/// RFC 3339 map values, matching the other timestamps in the state object
/// (`time::serde::rfc3339` only applies to a single field).
mod rfc3339_map {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;
    use time::OffsetDateTime;

    #[derive(Serialize, Deserialize)]
    #[serde(transparent)]
    struct Stamp(#[serde(with = "time::serde::rfc3339")] OffsetDateTime);

    pub(super) fn serialize<S: Serializer>(map: &BTreeMap<String, OffsetDateTime>, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(map.iter().map(|(entity, deleted_at)| (entity, Stamp(*deleted_at))))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<BTreeMap<String, OffsetDateTime>, D::Error> {
        let map = BTreeMap::<String, Stamp>::deserialize(deserializer)?;
        Ok(map
            .into_iter()
            .map(|(entity, Stamp(deleted_at))| (entity, deleted_at))
            .collect())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PendingEndpointRefresh {
    pub id: String,
    pub peer: PeerInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ilm_expiry_override: Option<bool>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub remote_peers: BTreeMap<String, PeerInfo>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub acked_deployment_ids: BTreeSet<String>,
}

/// No join credentials or private transport material enter this ledger.
/// The public topology snapshot and its commit flag change in one state write.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SiteAdditionReceipt {
    pub deployment: Uuid,
    pub owner: [u8; 32],
    pub request_id: Uuid,
    pub digest: [u8; 32],
    pub process: Uuid,
    pub admitted_at: OffsetDateTime,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<OffsetDateTime>,
    pub service_account_ready: bool,
    pub joined: u32,
    pub synchronized: u32,
    pub remote_count: u32,
    pub topology_committed: bool,
    pub succeeded: bool,
    pub response: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SiteRotationReceipt {
    pub deployment: Uuid,
    pub owner: [u8; 32],
    pub request_id: Uuid,
    pub digest: [u8; 32],
    pub admitted_at: OffsetDateTime,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PendingRotation {
    pub id: String,
    pub access_key: String,
    pub parent: String,
    pub new_secret_key: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_candidates: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub peers: BTreeMap<String, PeerInfo>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub acked_deployment_ids: BTreeSet<String>,
    #[serde(default, with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<OffsetDateTime>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PendingRemove {
    pub id: String,
    pub req: SRRemoveReq,
    pub service_account_access_key: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_candidates: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub original_peers: BTreeMap<String, PeerInfo>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub acked_deployment_ids: BTreeSet<String>,
    #[serde(default, with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<OffsetDateTime>,
}

impl SiteReplicationState {
    pub fn enabled(&self) -> bool {
        self.peers.len() > 1
    }

    pub fn removal_pending(&self) -> bool {
        self.pending_remove.is_some() || self.pending_remove_v2.is_some()
    }
}

/// Load legacy peers by their original data endpoints. Conflicting persisted
/// identities fail the load before any delivery state can be pruned.
pub fn parse_site_replication_state(data: &[u8]) -> S3Result<SiteReplicationState> {
    let mut state: SiteReplicationState = serde_json::from_slice(data)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("invalid site replication state: {e}")))?;
    state.peers = identity::normalize_persisted_peers(state.peers)?;
    if let Some(pending) = &state.pending_remove_v2 {
        validate_removal_plan(&pending.plan, &pending.plan.coordinator)
            .map_err(|_| s3_error!(InternalError, "invalid persisted decommission plan"))?;
        if state.pending_remove.is_some()
            || !pending.cleaned_peers.is_subset(&required_removal_peers(&pending.plan))
            || !pending.committed_peers.is_subset(&pending.cleaned_peers)
            || (pending.coordinator
                && pending.commit_decided
                && (!pending.local_cleanup_complete || !required_removal_peers(&pending.plan).is_subset(&pending.cleaned_peers)))
        {
            return Err(s3_error!(InternalError, "inconsistent persisted decommission progress"));
        }
    }
    let mut requests = BTreeSet::new();
    for (id, receipt) in &state.rotation_receipts {
        if !Uuid::try_parse(id).is_ok_and(|value| !value.is_nil() && value.to_string() == *id)
            || receipt.deployment.is_nil()
            || receipt.request_id.is_nil()
            || !requests.insert((receipt.deployment, receipt.owner, receipt.request_id))
            || receipt.completed_at.is_some_and(|finished| finished < receipt.admitted_at)
            || (receipt.completed_at.is_some() && state.pending_rotation.as_ref().is_some_and(|pending| pending.id == *id))
        {
            return Err(s3_error!(InternalError, "invalid persisted rotation receipt"));
        }
    }
    requests.clear();
    for (id, receipt) in &state.additions {
        if !Uuid::try_parse(id).is_ok_and(|value| !value.is_nil() && value.to_string() == *id)
            || receipt.deployment.is_nil()
            || receipt.process.is_nil()
            || receipt.request_id.is_nil()
            || !requests.insert((receipt.deployment, receipt.owner, receipt.request_id))
            || receipt.completed_at.is_some_and(|finished| finished < receipt.admitted_at)
            || receipt.remote_count == 0
            || receipt.joined > receipt.remote_count
            || receipt.synchronized > receipt.joined
            || (receipt.joined > 0 && !receipt.service_account_ready)
            || (receipt.topology_committed && receipt.joined != receipt.remote_count)
            || (receipt.succeeded
                && (!receipt.topology_committed
                    || receipt.synchronized != receipt.remote_count
                    || receipt.completed_at.is_none()))
        {
            return Err(s3_error!(InternalError, "invalid persisted site addition receipt"));
        }
    }
    for (id, receipt) in &state.remove_v2_receipts {
        if *id != receipt.plan.id || site_removal_digest(&receipt.plan)? != receipt.digest {
            return Err(s3_error!(InternalError, "invalid persisted decommission receipt"));
        }
    }
    // A peer-edit high-water mark only fences a CURRENT peer. A site that
    // leaves drops below two peers, which clears its own state object and
    // restarts its generation counter — a mark left over from the previous
    // membership must not reject the edits it sends after it rejoins. This
    // pruning covers departures THIS site observed; an origin removed
    // unilaterally elsewhere stays in this peer map with its mark, and the
    // wall-clock floor in `next_peer_edit_generation` is what lifts its
    // restarted counter over that mark. Dropping departed origins on load
    // also keeps the map bounded.
    state
        .applied_edit_generations
        .retain(|origin, _| state.peers.contains_key(origin));
    state.retry_queue_normalized = crate::retry::normalize_collapsed_retry_queue_paths(&mut state.retry_queue);
    // Keep deletion bodies with their pending IAM entries across identity
    // changes. Only an explicit removal or settlement clears a queued body.
    let queued: HashSet<_> = state
        .retry_queue
        .iter()
        .filter(|event| collapsed_retry_queue_path(&event.path) == Some(SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH))
        .map(|event| event.peer_deployment_id.as_str())
        .collect();
    state.iam_deletion_replays.retain(|record| {
        state.peers.contains_key(&record.peer_deployment_id) || queued.contains(record.peer_deployment_id.as_str())
    });
    if !state.sync_state_initialized {
        if state.enabled() {
            mark_unknown_peer_sync_enabled(&mut state.peers);
        }
        state.sync_state_initialized = true;
    }
    Ok(state)
}

// The registry read is lazy: an unconfigured site never needs it. Under a
// topology lock the caller supplies a no-lock read, never a second lock.
async fn load_registered_origins<E>(read: impl Future<Output = Result<Option<Vec<u8>>, E>>) -> S3Result<RegisteredDataOrigins> {
    let bytes = read
        .await
        .map_err(|_| s3_error!(InternalError, "failed to read registered site data endpoints"))?;
    RegisteredDataOrigins::from_config(bytes.as_deref())
}

async fn load_validated_state<E>(
    data: &[u8],
    read: impl Future<Output = Result<Option<Vec<u8>>, E>>,
) -> S3Result<(SiteReplicationState, Option<RegisteredDataOrigins>)> {
    let state = parse_site_replication_state(data)?;
    if state.peers.is_empty() {
        return Ok((state, None));
    }
    let origins = load_registered_origins(read).await?;
    origins.validate(&state.peers)?;
    Ok((state, Some(origins)))
}

pub fn load_site_replication_state(host: &'static dyn SiteReplicationHost) -> BoxFuture<'static, S3Result<SiteReplicationState>> {
    Box::pin(async move {
        match host.read_config(SITE_REPLICATION_STATE_PATH).await {
            Ok(Some(data)) => Ok(load_validated_state(&data, host.read_config(ENDPOINTS_PATH)).await?.0),
            Ok(None) => Ok(SiteReplicationState::default()),
            Err(ConfigLockError::NotInit) => Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string())),
            Err(ConfigLockError::Storage { detail, .. }) => Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                format!("failed to load site replication state: {detail}"),
            )),
        }
    })
}

/// Whether this deployment participates in site replication (two or more
/// peers in the persisted state). Read by the S3 interface layer to gate
/// replication-config edits (MinIO `ErrReplicationDenyEditError` semantics,
/// issue #1948); a state-read failure propagates so the gate fails closed.
pub fn site_replication_enabled(host: &'static dyn SiteReplicationHost) -> BoxFuture<'static, S3Result<bool>> {
    Box::pin(async move { Ok(load_site_replication_state(host).await?.enabled()) })
}

/// Deployment ids of the remote peers the reconciler derives a
/// `site-repl-<id>` rule for on every bucket (the same peer filter as
/// `build_site_replication_config`); empty when site replication is not
/// enabled. Read by the bucket usecase so an S3 replication-config edit keeps
/// exactly the reconciler-owned rules (issue #1948); a state-read failure
/// propagates so the edit fails closed.
pub fn site_replication_edit_context(
    host: &'static dyn SiteReplicationHost,
) -> BoxFuture<'static, S3Result<(HashSet<String>, OperatorRuleContract)>> {
    Box::pin(async move {
        if load_site_replication_state(host).await?.pending_remove_v2.is_some() {
            return Err(s3_error!(
                InvalidRequest,
                "bucket replication edits are blocked while decommissioning is pending"
            ));
        }
        let Some(runtime) = runtime_site_replication_targets(host).await? else {
            // Enabled without a service account is a state this site cannot
            // broadcast from either; the peers are still the reconciler's.
            let state = load_site_replication_state(host).await?;
            if !state.enabled() {
                return Ok((HashSet::new(), OperatorRuleContract::Derived));
            }
            let peers = remote_peer_deployment_ids(&state, &current_local_runtime_peer(host, &state));
            return Ok((peers, OperatorRuleContract::Legacy));
        };
        let peers = remote_peer_deployment_ids(&runtime.state, &runtime.local_peer);
        let contract = site_replication_operator_rule_contract(host, &runtime).await;
        Ok((peers, contract))
    })
}

/// Whether every remote peer merges replication configs under the derived
/// contract, probed through the peer capability endpoint. A peer that does
/// not (or cannot be asked) pins the cluster to [`OperatorRuleContract::Legacy`]
/// for this edit: consistency across sites wins over keeping the operator's
/// priority values, and the legacy merge keeps their order anyway.
pub fn site_replication_operator_rule_contract<'a>(
    host: &'static dyn SiteReplicationHost,
    runtime: &'a SiteReplicationRuntime,
) -> BoxFuture<'a, OperatorRuleContract> {
    Box::pin(async move {
        let remote_peers: Vec<&PeerInfo> = runtime
            .state
            .peers
            .values()
            .filter(|peer| {
                peer.deployment_id != runtime.local_peer.deployment_id
                    && !same_identity_endpoint(&peer.endpoint, &runtime.local_peer.endpoint)
            })
            .collect();
        let probes = futures::future::join_all(remote_peers.iter().map(|peer| async move {
            let transport = PeerTransport::for_runtime_peer(host, peer).await?;
            let (status, body) = PeerAdminRequest::put(
                host,
                &transport.connection,
                SITE_REPLICATION_PEER_DERIVED_RULE_CONTRACT_CAPABILITY_PATH,
                &runtime.state.service_account_access_key,
            )
            .with_client(&transport.client)
            .send_raw(&runtime.service_account_secret_key, Some(&()))
            .await?;
            peer_capability_response_supported(peer, status, &body)
        }))
        .await;
        operator_rule_contract_from_probes(remote_peers.into_iter().zip(probes))
    })
}

pub fn operator_rule_contract_from_probes<'a>(
    probes: impl IntoIterator<Item = (&'a PeerInfo, S3Result<bool>)>,
) -> OperatorRuleContract {
    for (peer, probe) in probes {
        match probe {
            Ok(true) => {}
            Ok(false) => return OperatorRuleContract::Legacy,
            Err(err) => {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "derived_rule_contract_probe_failed",
                    peer = %peer.endpoint,
                    error = %err,
                    "admin site replication state"
                );
                return OperatorRuleContract::Legacy;
            }
        }
    }
    OperatorRuleContract::Derived
}

pub fn remote_peer_deployment_ids(state: &SiteReplicationState, local_peer: &PeerInfo) -> HashSet<String> {
    state
        .peers
        .values()
        .filter(|peer| {
            peer.deployment_id != local_peer.deployment_id && !same_identity_endpoint(&peer.endpoint, &local_peer.endpoint)
        })
        .map(|peer| peer.deployment_id.clone())
        .collect()
}

/// Deployment ids of every site in the cluster, this one included: the set
/// a peer's derived rules can name (its rule towards this site carries this
/// site's id). Empty when site replication is not enabled.
pub fn site_replication_deployment_ids(host: &'static dyn SiteReplicationHost) -> BoxFuture<'static, S3Result<HashSet<String>>> {
    Box::pin(async move {
        let state = load_site_replication_state(host).await?;
        if !state.enabled() {
            return Ok(HashSet::new());
        }
        Ok(state.peers.values().map(|peer| peer.deployment_id.clone()).collect())
    })
}

/// Deployment ids of the remote peers this site's reconciler derives a
/// `site-repl-<id>` rule for; empty when site replication is not enabled.
/// Read on the replica-delete path so only rules naming a current peer are
/// treated as reconciler-owned.
pub fn site_replication_remote_peer_deployment_ids(
    host: &'static dyn SiteReplicationHost,
) -> BoxFuture<'static, S3Result<HashSet<String>>> {
    Box::pin(async move {
        let state = load_site_replication_state(host).await?;
        if !state.enabled() {
            return Ok(HashSet::new());
        }
        Ok(remote_peer_deployment_ids(&state, &current_local_runtime_peer(host, &state)))
    })
}

pub(crate) fn load_site_replication_state_no_lock<'a>(
    tx: &'a dyn ConfigObjectReadTx,
) -> BoxFuture<'a, S3Result<SiteReplicationState>> {
    Box::pin(async move { Ok(load_state_with_origins_no_lock(tx).await?.0) })
}

pub(crate) fn load_state_with_origins_no_lock(
    tx: &dyn ConfigObjectReadTx,
) -> BoxFuture<'_, S3Result<(SiteReplicationState, Option<RegisteredDataOrigins>)>> {
    Box::pin(async move {
        match tx.read_no_lock(SITE_REPLICATION_STATE_PATH).await {
            Ok(Some(data)) => load_validated_state(&data, tx.read_no_lock(ENDPOINTS_PATH)).await,
            Ok(None) => Ok((SiteReplicationState::default(), None)),
            Err(err) => Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                format!("failed to load site replication state: {err}"),
            )),
        }
    })
}

pub(crate) fn load_site_replication_state_no_lock_write<'a>(
    tx: &'a dyn ConfigObjectWriteTx,
) -> BoxFuture<'a, S3Result<(SiteReplicationState, Option<RegisteredDataOrigins>)>> {
    Box::pin(async move {
        match tx.read_no_lock(SITE_REPLICATION_STATE_PATH).await {
            Ok(Some(data)) => load_validated_state(&data, tx.read_no_lock(ENDPOINTS_PATH)).await,
            Ok(None) => Ok((SiteReplicationState::default(), None)),
            Err(err) => Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                format!("failed to load site replication state: {err}"),
            )),
        }
    })
}

/// Persist or clear under an already-held state object lock. Reject identity
/// conflicts before either operation, including a collapse to one peer.
pub fn persist_site_replication_state_no_lock<'a>(
    tx: &'a dyn ConfigObjectWriteTx,
    state: SiteReplicationState,
) -> BoxFuture<'a, S3Result<()>> {
    persist_state_with_origins(tx, state, None)
}

fn persist_state_with_origins(
    tx: &dyn ConfigObjectWriteTx,
    mut state: SiteReplicationState,
    origins: Option<RegisteredDataOrigins>,
) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        state.peers = identity::normalize_persisted_peers(state.peers)?;
        if !state.peers.is_empty() {
            let origins = match origins {
                Some(origins) => origins,
                None => load_registered_origins(tx.read_no_lock(ENDPOINTS_PATH)).await?,
            };
            origins.validate(&state.peers)?;
        }
        if state.peers.len() <= 1
            && state.pending_rotation.is_none()
            && !state.removal_pending()
            && state.rotation_receipts.is_empty()
            && state.additions.is_empty()
            && state.remove_v2_receipts.is_empty()
            && state.removal_v2_fence.is_none()
        {
            tx.delete_no_lock(SITE_REPLICATION_STATE_PATH)
                .await
                .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("clear state failed: {err}")))
        } else {
            let data = serde_json::to_vec(&state)
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize state failed: {e}")))?;
            tx.save_no_lock(SITE_REPLICATION_STATE_PATH, data)
                .await
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("save state failed: {e}")))
        }
    })
}

/// What a state transaction closure decided to do with the state it was
/// handed. `Unchanged` skips the write entirely: the ack markers and the
/// pending-clearing paths run on every retry and mostly find their pending id
/// already gone, and the retry queue shares this object — rewriting it byte
/// for byte only makes those misses contend with the writers that do have
/// something to say.
pub enum StateCommit<T> {
    Changed(T),
    Unchanged(T),
}

type BoxedStateValue = Box<dyn Any + Send>;
type ErasedStateUpdate = Box<dyn FnOnce(&mut SiteReplicationState) -> S3Result<StateCommit<BoxedStateValue>> + Send>;

fn downcast_state_value<T: Send + 'static>(boxed: BoxedStateValue) -> S3Result<T> {
    boxed
        .downcast::<T>()
        .map(|value| *value)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "site replication state update type mismatch"))
}

enum StateUpdate {
    Operational(ErasedStateUpdate),
    Topology(ErasedStateUpdate),
}

fn update_site_replication_state_when_changed_erased(
    host: &'static dyn SiteReplicationHost,
    update: StateUpdate,
) -> BoxFuture<'static, S3Result<BoxedStateValue>> {
    with_site_replication_state_lock(host, move |tx| async move {
        let (mut state, mut origins) = load_site_replication_state_no_lock_write(tx.as_ref()).await?;
        let update = match update {
            StateUpdate::Operational(update) => update,
            StateUpdate::Topology(update) => {
                // An empty peer map can still carry a pending removal. Check
                // both objects before any mutation, including a state delete.
                let registry = match origins {
                    Some(loaded) => loaded,
                    None => load_registered_origins(tx.read_no_lock(ENDPOINTS_PATH)).await?,
                };
                registry.check_revision_floors(tx.as_ref()).await?;
                origins = Some(registry);
                update
            }
        };
        let listed = state.peers.clone();
        match update(&mut state)? {
            StateCommit::Changed(result) => {
                carry_over_replaced_ids(&mut state, &listed);
                persist_state_with_origins(tx.as_ref(), state, origins).await?;
                Ok(result)
            }
            StateCommit::Unchanged(result) => Ok(result),
        }
    })
    .boxed()
}

/// Early versions listed a peer that had not reported its deployment ID under
/// one derived from its endpoint. An edit, an add or a join replaces it by the
/// real ID. Carry the records of the peer over in the same commit: nothing else
/// delivers or settles what stays under an ID that is no longer listed.
///
/// `listed` are the peers before the update. Only the address connects the two
/// IDs, so nothing is carried over when it changes as well, or when the real ID
/// was already in use at another address.
fn carry_over_replaced_ids(state: &mut SiteReplicationState, listed: &BTreeMap<String, PeerInfo>) {
    for (id, before) in listed {
        if !is_derived_deployment_id(id) || state.peers.contains_key(id) {
            continue;
        }
        let same_address = |peer: &PeerInfo| same_identity_endpoint(&peer.endpoint, &before.endpoint);
        let replacement = state.peers.values().find(|peer| {
            same_address(peer)
                && !is_derived_deployment_id(&peer.deployment_id)
                && listed.get(&peer.deployment_id).is_none_or(same_address)
        });
        if let Some(peer) = replacement.cloned() {
            carry_over_peer_records(state, id, &peer);
        }
    }
}

/// Move everything that is kept under the ID `from` to the current ID of `peer`.
fn carry_over_peer_records(state: &mut SiteReplicationState, from: &str, peer: &PeerInfo) {
    let to = &peer.deployment_id;
    let rename_peer = |peers: &mut BTreeMap<String, PeerInfo>| {
        if let Some(mut renamed) = peers.remove(from) {
            renamed.deployment_id.clone_from(to);
            peers.entry(to.clone()).or_insert(renamed);
        }
    };
    let rename_ack = |acked: &mut BTreeSet<String>| {
        if acked.remove(from) {
            acked.insert(to.clone());
        }
    };
    let pending_refresh = pending_endpoint_refresh(state);
    // Listing every field makes a new one that is kept by peer ID show up here.
    let SiteReplicationState {
        name: _,
        service_account_access_key: _,
        service_account_secret_key: _,
        service_account_parent: _,
        peers: _,
        updated_at: _,
        resync_status,
        pending_rotation,
        rotation_receipts: _,
        ordinary_removals: _,
        additions: _,
        pending_remove,
        // A durable removal is bound to its plan by a digest. No identity is
        // replaced while one is pending.
        pending_remove_v2: _,
        remove_v2_receipts: _,
        removal_v2_fence: _,
        pending_endpoint_refresh,
        retry_queue,
        iam_deletion_replays,
        pending_iam_removal: _,
        sync_state_initialized: _,
        edit_generation: _,
        applied_edit_generations,
        iam_deletion_marks: _,
        retry_queue_normalized: _,
    } = state;
    for event in retry_queue.iter_mut().filter(|event| event.peer_deployment_id == from) {
        event.peer_deployment_id.clone_from(to);
        event.peer_endpoint.clone_from(&peer.endpoint);
    }
    crate::retry::normalize_collapsed_retry_queue_paths(retry_queue);
    for record in iam_deletion_replays
        .iter_mut()
        .filter(|record| record.peer_deployment_id == from)
    {
        record.peer_deployment_id.clone_from(to);
        record.peer_endpoint.clone_from(&peer.endpoint);
    }
    if let Some(applied) = applied_edit_generations.remove(from) {
        let mark = applied_edit_generations.entry(to.clone()).or_default();
        *mark = (*mark).max(applied);
    }
    if let Some(status) = resync_status.remove(from) {
        resync_status.entry(to.clone()).or_insert(status);
    }
    if let Some(pending) = pending_rotation {
        rename_peer(&mut pending.peers);
        rename_ack(&mut pending.acked_deployment_ids);
    }
    if let Some(pending) = pending_remove {
        rename_peer(&mut pending.original_peers);
        rename_ack(&mut pending.acked_deployment_ids);
    }
    if let Some(mut pending) = pending_refresh {
        if pending.peer.deployment_id == from {
            pending.peer.deployment_id.clone_from(to);
        }
        rename_peer(&mut pending.remote_peers);
        rename_ack(&mut pending.acked_deployment_ids);
        *pending_endpoint_refresh = Some(pending);
    }
}

/// The site-replication state RMW transaction: load, mutate, persist — all
/// under the distributed state-object write lock (see `state_lock`). No peer
/// network calls and no other config locks inside `update`; anything that has
/// to talk to a peer belongs between two transactions, with the precondition
/// re-checked inside the second one.
pub fn update_site_replication_state<T, F>(host: &'static dyn SiteReplicationHost, update: F) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationState) -> S3Result<T> + Send + 'static,
{
    Box::pin(async move {
        let erased: ErasedStateUpdate =
            Box::new(move |state| update(state).map(|value| StateCommit::Changed(Box::new(value) as BoxedStateValue)));
        let boxed = update_site_replication_state_when_changed_erased(host, StateUpdate::Operational(erased)).await?;
        downcast_state_value(boxed)
    })
}

/// The state transaction for work that has to await inside it: an IAM write
/// that must be ordered with the staleness verdict taken before it and the
/// deletion mark committed after it (backlog#2291). Same boundary as
/// [`update_site_replication_state`] — load and persist under the
/// distributed state-object write lock, so two nodes of this site cannot
/// interleave their verdicts and writes — and the same rules inside: no peer
/// network calls and no other config locks. The closure hands the state back
/// as `Some` when it changed it; `None` skips the write.
pub fn with_site_replication_state_transaction<T, F, Fut>(
    host: &'static dyn SiteReplicationHost,
    transaction: F,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(SiteReplicationState) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<(T, Option<SiteReplicationState>)>> + Send + 'static,
{
    Box::pin(async move {
        with_site_replication_state_lock(host, move |tx| async move {
            let (state, origins) = load_site_replication_state_no_lock_write(tx.as_ref()).await?;
            let listed = state.peers.clone();
            let (result, changed) = transaction(state).await?;
            if let Some(mut state) = changed {
                carry_over_replaced_ids(&mut state, &listed);
                persist_state_with_origins(tx.as_ref(), state, origins).await?;
            }
            Ok(result)
        })
        .await
    })
}

/// [`update_site_replication_state`] for closures that may find nothing to
/// do — see [`StateCommit`].
pub fn update_site_replication_state_when_changed<T, F>(
    host: &'static dyn SiteReplicationHost,
    update: F,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationState) -> S3Result<StateCommit<T>> + Send + 'static,
{
    Box::pin(async move {
        let boxed =
            update_site_replication_state_when_changed_erased(host, StateUpdate::Operational(erase_state_update(update))).await?;
        downcast_state_value(boxed)
    })
}

/// Admit a topology mutation only while every previously registered deployment
/// has a current management binding. Ordinary data delivery and registration
/// recovery deliberately do not depend on the health of unrelated bindings.
pub fn update_site_replication_topology_when_changed<T, F>(
    host: &'static dyn SiteReplicationHost,
    update: F,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationState) -> S3Result<StateCommit<T>> + Send + 'static,
{
    Box::pin(async move {
        let boxed =
            update_site_replication_state_when_changed_erased(host, StateUpdate::Topology(erase_state_update(update))).await?;
        downcast_state_value(boxed)
    })
}

fn erase_state_update<T, F>(update: F) -> ErasedStateUpdate
where
    T: Send + 'static,
    F: FnOnce(&mut SiteReplicationState) -> S3Result<StateCommit<T>> + Send + 'static,
{
    Box::new(move |state| {
        update(state).map(|commit| match commit {
            StateCommit::Changed(value) => StateCommit::Changed(Box::new(value) as BoxedStateValue),
            StateCommit::Unchanged(value) => StateCommit::Unchanged(Box::new(value) as BoxedStateValue),
        })
    })
}

/// Forwarded origin supplied by a trusted proxy for the current request.
///
/// Callers set these fields only when the socket peer is a configured trusted
/// proxy; raw `X-Forwarded-*`, `Forwarded`, and `Host` headers are never
/// forwarded into the persisted site endpoint on their own.
#[derive(Debug, Clone, Copy, Default)]
pub struct TrustedProxyOrigin<'a> {
    pub scheme: Option<&'a str>,
    pub host: Option<&'a str>,
}

fn normalized_origin_scheme(value: Option<&str>) -> Option<String> {
    let value = value?.trim();
    if value.eq_ignore_ascii_case("http") || value.eq_ignore_ascii_case("https") {
        Some(value.to_ascii_lowercase())
    } else {
        None
    }
}

fn valid_origin_authority(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty()
        || value
            .chars()
            .any(|ch| ch.is_whitespace() || matches!(ch, '/' | '\\' | '@' | '#' | '?'))
    {
        return None;
    }
    let parsed = Url::parse(&format!("http://{value}")).ok()?;
    if parsed.host_str().is_none()
        || parsed.port() == Some(0)
        || parsed.path() != "/"
        || parsed.query().is_some()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return None;
    }
    Some(value.to_string())
}

fn is_known_local_authority(host: &dyn SiteReplicationHost, scheme: &str, authority: &str) -> bool {
    let Ok(parsed) = Url::parse(&format!("{scheme}://{authority}")) else {
        return false;
    };
    // A local hostname alone does not establish that the requested port serves RustFS.
    let Some(port) = parsed.port_or_known_default() else {
        return false;
    };
    if port != host.current_runtime_port() && Some(port) != runtime_console_port(host) {
        return false;
    }
    let loopback = match parsed.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => return false,
    };
    loopback
        || host
            .local_endpoint_hosts()
            .iter()
            .any(|configured| Url::parse(&format!("{scheme}://{configured}")).is_ok_and(|local| local.host() == parsed.host()))
}

pub fn request_endpoint(
    host: &dyn SiteReplicationHost,
    uri: &Uri,
    headers: &HeaderMap,
    trusted_origin: TrustedProxyOrigin<'_>,
) -> String {
    let scheme = normalized_origin_scheme(trusted_origin.scheme)
        .or_else(|| {
            if runtime_tls_enabled(host) {
                Some("https".to_string())
            } else {
                uri.scheme_str()
                    .filter(|scheme| scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
                    .map(str::to_ascii_lowercase)
            }
        })
        .unwrap_or_else(|| "http".to_string());

    let requested_host = headers
        .get(http::header::HOST)
        .and_then(|value| value.to_str().ok())
        .or_else(|| uri.authority().map(|value| value.as_str()));
    let host_part = trusted_origin
        .host
        .and_then(valid_origin_authority)
        .or_else(|| {
            requested_host
                .and_then(valid_origin_authority)
                .filter(|authority| is_known_local_authority(host, &scheme, authority))
        })
        .or_else(|| {
            host.local_endpoint_host_port()
                .and_then(|host_port| valid_origin_authority(&host_port))
        })
        .unwrap_or_else(|| format!("127.0.0.1:{}", host.current_runtime_port()));

    format!("{scheme}://{host_part}")
}

pub fn runtime_console_port(host: &dyn SiteReplicationHost) -> Option<u16> {
    let console_address = host.runtime_console_address();

    let parse_target = if console_address.starts_with(':') {
        format!("127.0.0.1{console_address}")
    } else {
        console_address
    };

    Url::parse(&format!("http://{parse_target}"))
        .ok()
        .and_then(|parsed| parsed.port_or_known_default())
}

pub fn site_replication_local_endpoint(
    host: &dyn SiteReplicationHost,
    uri: &Uri,
    headers: &HeaderMap,
    trusted_origin: TrustedProxyOrigin<'_>,
) -> String {
    let endpoint = request_endpoint(host, uri, headers, trusted_origin);
    match Url::parse(&endpoint) {
        Ok(mut parsed) => {
            if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
                return request_endpoint(host, &Uri::from_static("/"), &HeaderMap::new(), TrustedProxyOrigin::default());
            }
            if parsed.port_or_known_default() == runtime_console_port(host)
                && parsed.set_port(Some(host.current_runtime_port())).is_ok()
            {
                parsed.to_string().trim_end_matches('/').to_string()
            } else {
                endpoint
            }
        }
        Err(_) => request_endpoint(host, &Uri::from_static("/"), &HeaderMap::new(), TrustedProxyOrigin::default()),
    }
}

pub fn current_local_runtime_endpoint(host: &dyn SiteReplicationHost) -> String {
    site_replication_local_endpoint(host, &Uri::from_static("/"), &HeaderMap::new(), TrustedProxyOrigin::default())
}

pub fn infer_site_name(endpoint: &str) -> String {
    endpoint
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .split('/')
        .next()
        .unwrap_or_default()
        .split(':')
        .next()
        .unwrap_or_default()
        .to_string()
}

pub fn stored_peer_tls_settings(stored_peer: Option<&PeerInfo>) -> (bool, String) {
    stored_peer
        .map(|peer| (peer.skip_tls_verify, peer.ca_cert_pem.clone()))
        .unwrap_or_default()
}

/// The local peer record as the given state describes it. Split out of
/// `current_local_peer` so a state transaction can rebuild it against the
/// state it just loaded: the request the endpoint came from cannot cross into
/// the transaction closure, but the endpoint itself can.
pub fn local_peer_at_endpoint(host: &dyn SiteReplicationHost, endpoint: String, state: &SiteReplicationState) -> PeerInfo {
    let deployment_id = host
        .current_deployment_id()
        .unwrap_or_else(|| deployment_id_for_endpoint(&endpoint));
    let stored_peer = state.peers.get(&deployment_id);
    let (skip_tls_verify, ca_cert_pem) = stored_peer_tls_settings(stored_peer);

    PeerInfo {
        endpoint: endpoint.clone(),
        name: if state.name.is_empty() {
            stored_peer
                .map(|peer| peer.name.clone())
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| infer_site_name(&endpoint))
        } else {
            state.name.clone()
        },
        deployment_id,
        sync_state: stored_peer.map(|peer| peer.sync_state.clone()).unwrap_or(SyncStatus::Unknown),
        default_bandwidth: stored_peer.map(|peer| peer.default_bandwidth.clone()).unwrap_or_default(),
        replicate_ilm_expiry: stored_peer.is_some_and(|peer| peer.replicate_ilm_expiry),
        object_naming_mode: stored_peer.map(|peer| peer.object_naming_mode.clone()).unwrap_or_default(),
        skip_tls_verify,
        ca_cert_pem,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    }
}

pub fn current_local_runtime_peer(host: &dyn SiteReplicationHost, state: &SiteReplicationState) -> PeerInfo {
    local_peer_at_endpoint(host, current_local_runtime_endpoint(host), state)
}

pub fn normalize_peer_map_by_identity(peers: BTreeMap<String, PeerInfo>) -> BTreeMap<String, PeerInfo> {
    normalize_peer_map_by_identity_with(peers, normalize_peer_info)
}

pub fn normalize_peer_info(mut peer: PeerInfo) -> PeerInfo {
    if peer.deployment_id.is_empty() {
        peer.deployment_id = deployment_id_for_endpoint(&peer.endpoint);
    }
    if peer.name.is_empty() {
        peer.name = infer_site_name(&peer.endpoint);
    }
    if peer.api_version.is_none() {
        peer.api_version = Some(SITE_REPL_API_VERSION.to_string());
    }
    peer
}

pub fn site_replicator_service_account_secret<'a>(
    host: &'static dyn SiteReplicationHost,
    access_key: &'a str,
) -> BoxFuture<'a, S3Result<String>> {
    Box::pin(async move { host.get_site_replicator_service_account_secret(access_key).await })
}

pub fn legacy_site_replicator_state_secret(state: &SiteReplicationState) -> Option<String> {
    (state.service_account_access_key == SITE_REPLICATOR_SERVICE_ACCOUNT && !state.service_account_secret_key.is_empty())
        .then(|| state.service_account_secret_key.clone())
}

pub fn pending_endpoint_refresh(state: &SiteReplicationState) -> Option<PendingEndpointRefresh> {
    state.pending_endpoint_refresh.clone().or_else(|| {
        state
            .retry_queue
            .iter()
            .find(|event| event.path == SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH)
            .and_then(|event| serde_json::from_str(&event.last_error).ok())
    })
}

/// The wall clock in unix nanoseconds, clamped into u64. A pre-1970 (or
/// post-2554) clock yields 0, which makes the hybrid allocation below
/// degrade to the plain `previous + 1` counter — monotone, never panicking.
pub fn edit_generation_wall_clock() -> u64 {
    u64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap_or(0)
}

/// Allocate the next peer-edit generation as a hybrid logical clock:
/// `max(wall clock in unix nanoseconds, previous + 1)`.
pub fn next_peer_edit_generation(state: &mut SiteReplicationState) -> u64 {
    state.edit_generation = edit_generation_wall_clock().max(state.edit_generation.saturating_add(1));
    state.edit_generation
}

/// Build the peer-edit request path carrying the fencing token. The bare
/// constant stays the retry-queue key: the query only fences the wire
/// delivery, and a per-generation key would make every retry event unique.
/// Without a local deployment id there is nothing to fence against, so the
/// unstamped path is sent and the receiver keeps its pre-fence behaviour.
pub fn peer_edit_path_with_fence(origin: Option<&str>, generation: u64) -> String {
    let Some(origin) = origin.filter(|origin| !origin.is_empty()) else {
        return SITE_REPLICATION_PEER_EDIT_PATH.to_string();
    };
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair(SITE_REPLICATION_EDIT_ORIGIN_QUERY, origin)
        .append_pair(SITE_REPLICATION_EDIT_GENERATION_QUERY, &generation.to_string())
        .finish();
    format!("{SITE_REPLICATION_PEER_EDIT_PATH}?{query}")
}
