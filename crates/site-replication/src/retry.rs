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
use futures::{FutureExt as _, StreamExt, stream};

pub const SITE_REPLICATION_RETRY_QUEUE_LIMIT: usize = 256;

/// Attempts before an entry reports as `failed` in retryStats. Visibility
/// only: a `failed` entry stays drain-eligible, and the reachability probe
/// short-circuits its backoff once the peer answers again — so an early
/// `failed` mark is a timely operator signal, not a dead end.
pub const SITE_REPLICATION_RETRY_FAILED_AFTER: u32 = 3;

pub const SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH: &str = "internal:endpoint-target-refresh";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SiteReplicationRetryEvent {
    pub id: String,
    pub peer_deployment_id: String,
    pub peer_endpoint: String,
    pub path: String,
    pub retry_count: u32,
    pub failed: bool,
    pub last_error: String,
    #[serde(default, with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<OffsetDateTime>,
    /// Peer-edit generation whose delivery failed, when the failing send
    /// carried one. Settling a *later* success for the same (peer, path) must
    /// not erase a failure recorded for a NEWER generation — see
    /// [`settle_site_replication_retry_events`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edit_generation: Option<u64>,
    /// The latest delivery failure happened before an authenticated peer
    /// response was received (connect, DNS, TLS, or a connection closed
    /// without a response, which is how a load balancer in front of a stopped
    /// site answers). Such failures may bypass the expensive replay backoff
    /// only after a cheap devnull reachability probe proves the peer is back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub peer_unreachable: bool,
    /// Whether every failure folded into this collapsed IAM entry had its
    /// deletion body (if it was a deletion) recorded in
    /// [`SiteReplicationState::iam_deletion_replays`]. Only then may a
    /// successful deletion replay plus a stable snapshot resend settle the
    /// entry. Every entry this binary creates starts recorded: the IAM
    /// change hook records deletion bodies, and the other creators (the add
    /// bootstrap's snapshot send, the drain's own replay) never carry a
    /// deletion. A legacy entry persisted by a binary that predates recording
    /// (serde default `false`), or one degraded by record overflow, keeps the
    /// escalation semantics because an unrecorded deletion may hide in it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deletions_recorded: bool,
    /// The buckets that an entry for many buckets owes the peer. The peer may have deleted others
    /// meanwhile, and sending those would bring them back. A node of a version without this field
    /// drops it when it writes the state, so an empty set does not stand for all buckets.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub owed_buckets: BTreeSet<String>,
    /// An entry for many buckets owes the peer every bucket that exists when it is replayed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub owes_all_buckets: bool,
}

// A data address can move with a deployment or be reassigned to another
// deployment. An unbound historical row must wait for reconciliation.
fn same_retry_deployment(recorded: &str, current: &str) -> bool {
    !recorded.is_empty() && recorded == current
}

pub fn retry_event_matches(event: &SiteReplicationRetryEvent, peer: &PeerInfo, path: &str) -> bool {
    event.path == path && same_retry_deployment(&event.peer_deployment_id, &peer.deployment_id)
}

pub const SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH: &str = "internal:retry-snapshot:iam";

pub const SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH: &str = "internal:retry-snapshot:bucket-metadata";

/// Stands for the bucket operations a peer missed when they are too many to list one by one: the
/// peer is owed the buckets that the entry names, or all, with their metadata and replication setup.
pub const SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH: &str = "internal:retry-snapshot:buckets";

/// An entry for many buckets that has lost which ones. It is never replayed, because sending all
/// would bring back those that the peer has deleted. A path of its own keeps it apart from what the
/// peer is known to be owed. Only a repair settles it.
pub const SITE_REPLICATION_RETRY_UNKNOWN_BUCKETS_PATH: &str = "internal:retry-snapshot:unknown-buckets";

const SITE_REPLICATION_RETRY_UNKNOWN_BUCKETS_ERROR: &str =
    "it is no longer known which buckets this peer has missed — run site replication repair to settle";

/// The error of a replay that left out a bucket because this site cannot read its metadata.
const SITE_REPLICATION_RETRY_UNREADABLE_BUCKET_ERROR: &str = "bucket metadata cannot be read on this site";

pub fn collapsed_retry_queue_path(path: &str) -> Option<&'static str> {
    let base_path = path.split_once('?').map(|(base, _)| base).unwrap_or(path);
    match base_path {
        "/rustfs/admin/v3/site-replication/peer/iam-item"
        | SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH
        | SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH => Some(SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH),
        "/rustfs/admin/v3/site-replication/peer/bucket-meta"
        | "/rustfs/admin/peer/v5/siteReplication/bucketMetadata"
        | SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH => Some(SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH),
        _ => None,
    }
}

pub fn normalize_collapsed_retry_queue_paths(queue: &mut Vec<SiteReplicationRetryEvent>) -> bool {
    let mut changed = false;
    let mut normalized: Vec<SiteReplicationRetryEvent> = Vec::with_capacity(queue.len());
    let mut by_delivery = HashMap::with_capacity(queue.len());
    for mut event in queue.drain(..) {
        // Upgrade durable retry keys once, before deduplication. Old URLs
        // are never used for transport, even when recovering after a stop.
        let (base, suffix) = event.path.split_at(event.path.find('?').unwrap_or(event.path.len()));
        if let Some(path) = match base {
            "/rustfs/admin/v3/site-replication/peer/bucket-ops" => Some(SITE_REPLICATION_PEER_BUCKET_OPS_PATH),
            "/rustfs/admin/v3/site-replication/peer/edit" => Some(SITE_REPLICATION_PEER_EDIT_PATH),
            _ => None,
        } {
            event.path = format!("{path}{suffix}");
            changed = true;
        }
        if let Some(path) = collapsed_retry_queue_path(&event.path)
            && event.path != path
        {
            event.path = path.to_string();
            changed = true;
        }
        if event.path == SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH && event.owed_buckets.is_empty() && !event.owes_all_buckets
        {
            event.path = SITE_REPLICATION_RETRY_UNKNOWN_BUCKETS_PATH.to_string();
            event.last_error = SITE_REPLICATION_RETRY_UNKNOWN_BUCKETS_ERROR.to_string();
            event.retry_count = event.retry_count.max(SITE_REPLICATION_RETRY_FAILED_AFTER);
            event.failed = true;
            changed = true;
        }

        // This now runs on every state read. Keep the first position for
        // each bound delivery without merging historical, unbound rows.
        let index = if event.peer_deployment_id.is_empty() {
            normalized.len()
        } else {
            *by_delivery
                .entry((event.peer_deployment_id.clone(), event.path.clone()))
                .or_insert(normalized.len())
        };
        if index == normalized.len() {
            normalized.push(event);
            continue;
        }

        changed = true;
        let existing = &mut normalized[index];
        let event_is_newer = match (event.updated_at, existing.updated_at) {
            (Some(event), Some(existing)) => event >= existing,
            (Some(_), None) => true,
            _ => false,
        };
        // Merged rows may span binaries: a row written without deletion
        // recording taints the merged entry, so only both-recorded merges
        // stay settleable.
        let deletions_recorded = existing.deletions_recorded && event.deletions_recorded;
        // A delayed failure from an older edit may have the newest timestamp.
        // Its diagnostics must not lower the generation required to settle.
        let edit_generation = existing.edit_generation.max(event.edit_generation);
        let owes_all_buckets = existing.owes_all_buckets || event.owes_all_buckets;
        let mut owed_buckets = std::mem::take(&mut event.owed_buckets);
        owed_buckets.append(&mut existing.owed_buckets);
        if owes_all_buckets {
            owed_buckets.clear();
        }
        if event_is_newer {
            let retry_count = existing.retry_count.max(event.retry_count);
            *existing = event;
            existing.retry_count = retry_count;
        } else {
            existing.retry_count = existing.retry_count.max(event.retry_count);
        }
        existing.deletions_recorded = deletions_recorded;
        existing.edit_generation = edit_generation;
        existing.owed_buckets = owed_buckets;
        existing.owes_all_buckets = owes_all_buckets;
        existing.failed = existing.retry_count >= SITE_REPLICATION_RETRY_FAILED_AFTER;
    }
    *queue = normalized;
    changed
}

pub fn migrate_collapsed_retry_queue_paths(host: &'static dyn SiteReplicationHost) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        // Avoid acquiring an exclusive distributed lock on every reconcile tick
        // when there are no legacy collapsed retry-queue paths to normalize.
        let mut preview = load_site_replication_state(host).await?;
        if preview.retry_queue.is_empty()
            || (!preview.retry_queue_normalized && !normalize_collapsed_retry_queue_paths(&mut preview.retry_queue))
        {
            return Ok(());
        }
        update_site_replication_state_when_changed(host, |state| {
            let changed = state.retry_queue_normalized || normalize_collapsed_retry_queue_paths(&mut state.retry_queue);
            state.retry_queue_normalized = false;
            Ok(if changed {
                StateCommit::Changed(())
            } else {
                StateCommit::Unchanged(())
            })
        })
        .await
    })
}

#[cfg(any(test, feature = "test-util"))]
pub fn dequeue_site_replication_retry_events(queue: &mut Vec<SiteReplicationRetryEvent>, peer: &PeerInfo, path: &str) -> usize {
    settle_site_replication_retry_events(queue, peer, path, None)
}

/// Repair-path settlement: also clears snapshot-escalated entries. Running a
/// repair is the operator's explicit accountability transfer for the
/// possibly-unreplayed deletion the marker records; ordinary delivery
/// successes must not clear it (see [`settle_site_replication_retry_events`]).
pub fn dequeue_site_replication_retry_events_including_escalated(
    queue: &mut Vec<SiteReplicationRetryEvent>,
    peer: &PeerInfo,
    path: &str,
) -> usize {
    let before = queue.len();
    let collapsed_path = collapsed_retry_queue_path(path);
    queue.retain(|event| {
        !retry_event_matches(event, peer, path)
            && !collapsed_path.is_some_and(|collapsed_path| retry_event_matches(event, peer, collapsed_path))
    });
    before.saturating_sub(queue.len())
}

/// Remove the retry events for (peer, path) that `generation` is entitled to
/// settle. A successful delivery only proves the peer reached the state the
/// delivery carried: while it was in flight another edit can commit, fail its
/// own delivery, and enqueue for the same (peer, path). Erasing that event
/// would leave the peer on the older edit with no retry left, so an event
/// stamped with a NEWER generation survives. `None` settles unconditionally —
/// the broadcast paths that carry no generation, whose retry events live under
/// their own paths and never collide with peer-edit deliveries.
pub fn settle_site_replication_retry_events(
    queue: &mut Vec<SiteReplicationRetryEvent>,
    peer: &PeerInfo,
    path: &str,
    generation: Option<u64>,
) -> usize {
    let before = queue.len();
    let collapsed_path = collapsed_retry_queue_path(path);
    queue.retain(|event| {
        if !retry_event_matches(event, peer, path) {
            return true;
        }
        // A wire-path success identifies no IAM or bucket-metadata entity.
        // This also protects legacy rows until the startup migration moves
        // them under their internal snapshot path.
        if collapsed_path.is_some() {
            return true;
        }
        // A snapshot-escalated entry records a possibly-unreplayed deletion.
        // Collapsed paths are shared by every entity, so a later successful
        // delivery of a DIFFERENT item proves nothing about the deleted one —
        // only a repair settles it (dequeue_..._including_escalated).
        if event.last_error == SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER {
            return true;
        }
        match (generation, event.edit_generation) {
            (Some(settled), Some(failed)) => failed > settled,
            _ => false,
        }
    });
    before.saturating_sub(queue.len())
}

pub fn settle_observed_site_replication_retry_event(
    queue: &mut Vec<SiteReplicationRetryEvent>,
    peer: &PeerInfo,
    observed: &SiteReplicationRetryEvent,
) -> usize {
    let before = queue.len();
    queue.retain(|current| {
        !(retry_event_matches(current, peer, &observed.path)
            && current.id == observed.id
            && current.updated_at == observed.updated_at)
    });
    before.saturating_sub(queue.len())
}

pub(super) fn observed_bucket_configurations(
    queue: &[SiteReplicationRetryEvent],
    peer: &PeerInfo,
    bucket: &str,
) -> Vec<SiteReplicationRetryEvent> {
    queue
        .iter()
        .filter(|event| same_retry_deployment(&event.peer_deployment_id, &peer.deployment_id))
        .filter(|event| {
            matches!(
                classify_site_replication_retry_event(event),
                Some(RetryDrainAction::BucketOpReplay { operation, bucket: name })
                    if operation == SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION && name == bucket
            )
        })
        .cloned()
        .collect()
}

pub(super) fn settle_observed_replay(
    queue: &mut Vec<SiteReplicationRetryEvent>,
    peer: &PeerInfo,
    observed: &SiteReplicationRetryEvent,
    covered: &[SiteReplicationRetryEvent],
) -> bool {
    if settle_observed_site_replication_retry_event(queue, peer, observed) == 0 {
        return false;
    }
    for event in covered {
        settle_observed_site_replication_retry_event(queue, peer, event);
    }
    true
}

/// Make sure `peer` has a collapsed entry for `path` without counting the
/// call as a delivery failure. A bulk local mutation (`import-iam`) needs the
/// entry to exist so the next drain sends the snapshot; routing it through
/// [`upsert_site_replication_retry_event`] would raise `retry_count` on every
/// import and escalate a healthy peer to `failed` after
/// [`SITE_REPLICATION_RETRY_FAILED_AFTER`] of them, with the scheduling note
/// shown to operators as `lastError`.
pub fn ensure_site_replication_retry_event(
    queue: &mut Vec<SiteReplicationRetryEvent>,
    peer: &PeerInfo,
    path: &str,
    reason: &str,
) -> S3Result<Vec<SiteReplicationRetryEvent>> {
    let path = collapsed_retry_queue_path(path).unwrap_or(path);
    if queue.iter().any(|event| retry_event_matches(event, peer, path)) {
        return Ok(Vec::new());
    }
    push_site_replication_retry_event(queue, peer, path, summarize_peer_error_detail(reason), false, None)
}

pub fn upsert_site_replication_retry_event(
    queue: &mut Vec<SiteReplicationRetryEvent>,
    peer: &PeerInfo,
    path: &str,
    error: &str,
    generation: Option<u64>,
) -> S3Result<Vec<SiteReplicationRetryEvent>> {
    let path = collapsed_retry_queue_path(path).unwrap_or(path);
    let now = OffsetDateTime::now_utc();
    let detail = summarize_peer_error_detail(error);
    let peer_unreachable = retry_error_indicates_peer_unreachable(error);
    if let Some(event) = queue.iter_mut().find(|event| retry_event_matches(event, peer, path)) {
        // The id is the event revision used by probe promotion and replay
        // settlement. Refresh it on every failure so an older in-flight
        // success can never acknowledge the newer observation.
        event.id = Uuid::new_v4().to_string();
        event.retry_count = event.retry_count.saturating_add(1);
        event.failed = event.retry_count >= SITE_REPLICATION_RETRY_FAILED_AFTER;
        event.last_error = detail;
        event.updated_at = Some(now);
        event.peer_unreachable = peer_unreachable;
        // Keep the newest generation: an older delivery that fails afterwards
        // must not lower the fence and let its own success settle the event.
        event.edit_generation = event.edit_generation.max(generation);
        return Ok(Vec::new());
    }

    push_site_replication_retry_event(queue, peer, path, detail, peer_unreachable, generation)
}

/// Replace the replayable bucket operations of every peer that has more than one by a single entry
/// that owes the peer their buckets. Nothing else creates a missed bucket on a peer later, so these
/// entries must not be dropped to make room.
fn collapse_bucket_op_retry_events(queue: &mut Vec<SiteReplicationRetryEvent>) {
    let is_bucket_op = |event: &SiteReplicationRetryEvent| {
        matches!(
            classify_site_replication_retry_event(event),
            Some(RetryDrainAction::BucketOpReplay { .. })
        )
    };
    let mut owed: BTreeMap<String, Vec<SiteReplicationRetryEvent>> = BTreeMap::new();
    for event in queue.iter().filter(|event| is_bucket_op(event)) {
        owed.entry(event.peer_deployment_id.clone()).or_default().push(event.clone());
    }
    owed.retain(|_, events| events.len() > 1);
    queue.retain(|event| !(is_bucket_op(event) && owed.contains_key(&event.peer_deployment_id)));
    for (peer_deployment_id, events) in owed {
        let owed_buckets: BTreeSet<String> = events.iter().filter_map(|event| retry_bucket_name(&event.path)).collect();
        let Some(newest) = events.into_iter().max_by_key(|event| event.updated_at) else {
            continue;
        };
        if let Some(existing) = queue.iter_mut().find(|event| {
            event.peer_deployment_id == peer_deployment_id && event.path == SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH
        }) {
            owe_buckets(existing, Some(owed_buckets));
            // A replay that is under way has not sent these. It must not settle the entry.
            existing.id = Uuid::new_v4().to_string();
            existing.updated_at = existing.updated_at.max(newest.updated_at);
            continue;
        }
        queue.push(SiteReplicationRetryEvent {
            id: Uuid::new_v4().to_string(),
            path: SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH.to_string(),
            edit_generation: None,
            owed_buckets,
            ..newest
        });
    }
}

/// `None` stands for all buckets.
fn owe_buckets(event: &mut SiteReplicationRetryEvent, buckets: Option<BTreeSet<String>>) {
    match buckets {
        Some(buckets) if !event.owes_all_buckets => event.owed_buckets.extend(buckets),
        Some(_) => {}
        None => {
            event.owes_all_buckets = true;
            event.owed_buckets.clear();
        }
    }
}

fn push_site_replication_retry_event(
    queue: &mut Vec<SiteReplicationRetryEvent>,
    peer: &PeerInfo,
    path: &str,
    detail: String,
    peer_unreachable: bool,
    generation: Option<u64>,
) -> S3Result<Vec<SiteReplicationRetryEvent>> {
    if queue.len() >= SITE_REPLICATION_RETRY_QUEUE_LIMIT {
        collapse_bucket_op_retry_events(queue);
    }
    let slots_needed = queue
        .len()
        .saturating_add(1)
        .saturating_sub(SITE_REPLICATION_RETRY_QUEUE_LIMIT);
    let mut evict_indices = queue
        .iter()
        .enumerate()
        .filter_map(|(index, event)| retry_event_is_safely_replayable(event).then_some(index))
        .take(slots_needed)
        .collect::<Vec<_>>();
    if evict_indices.len() != slots_needed {
        return Err(S3Error::with_message(
            S3ErrorCode::ServiceUnavailable,
            "site replication retry queue is full of non-evictable liabilities; repair them before recording more failures"
                .to_string(),
        ));
    }
    let mut evicted = Vec::with_capacity(evict_indices.len());
    while let Some(index) = evict_indices.pop() {
        evicted.push(queue.remove(index));
    }
    evicted.reverse();
    queue.push(SiteReplicationRetryEvent {
        id: Uuid::new_v4().to_string(),
        peer_deployment_id: peer.deployment_id.clone(),
        peer_endpoint: peer.endpoint.clone(),
        path: path.to_string(),
        retry_count: 1,
        failed: false,
        last_error: detail,
        updated_at: Some(OffsetDateTime::now_utc()),
        edit_generation: generation,
        peer_unreachable,
        // See the field doc: only a row persisted by an older binary is
        // unrecorded. Stamping at creation is what lets an entry first
        // created by the bootstrap snapshot send settle after a later
        // deletion is replayed, instead of escalating forever
        // (backlog#2367 A-3).
        deletions_recorded: true,
        owed_buckets: BTreeSet::new(),
        owes_all_buckets: false,
    });
    Ok(evicted)
}

pub fn is_destructive_bucket_retry_path(path: &str) -> bool {
    matches!(
        retry_bucket_operation(path).as_deref(),
        Some("delete-bucket" | "force-delete-bucket" | "purge-deleted-bucket")
    )
}

fn retry_event_is_safely_replayable(event: &SiteReplicationRetryEvent) -> bool {
    if is_destructive_bucket_retry_path(&event.path) {
        return false;
    }
    matches!(
        classify_site_replication_retry_event(event),
        Some(RetryDrainAction::PeerEdit | RetryDrainAction::BucketOpReplay { .. })
    )
}

pub fn retry_error_indicates_peer_unreachable(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    let Some((_, request)) = error.split_once("peer request to ") else {
        return false;
    };
    let Some((_, failure)) = request.split_once(" failed ") else {
        return false;
    };
    ["(connect):", "(dns resolution):", "(tls handshake):", "(request):"]
        .iter()
        .any(|class| failure.starts_with(class))
}

/// Whether `error` is the peer's own answer to a request. Any other failure (no connection, a
/// timeout, a broken response) says that the next request will not fare better.
pub fn peer_answered_request(error: &str) -> bool {
    error
        .split_once("peer request to ")
        .and_then(|(_, request)| request.split_once(" failed "))
        .is_some_and(|(_, failure)| failure.starts_with("with "))
}

pub fn retry_stats_for_state(state: &SiteReplicationState) -> Option<SRRetryStats> {
    if state.retry_queue.is_empty() {
        return None;
    }

    Some(SRRetryStats {
        pending: state.retry_queue.iter().filter(|event| !event.failed).count(),
        failed: state.retry_queue.iter().filter(|event| event.failed).count(),
        last_error: state
            .retry_queue
            .iter()
            .rev()
            .find_map(|event| (!event.last_error.is_empty()).then(|| event.last_error.clone()))
            .unwrap_or_default(),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    })
}

pub fn enqueue_site_replication_retry_event<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    path: &'a str,
    error: &'a S3Error,
) -> BoxFuture<'a, ()> {
    enqueue_site_replication_retry_event_for_generation(host, peer, path, error, None)
}

pub fn enqueue_site_replication_retry_event_for_generation<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    path: &'a str,
    error: &'a S3Error,
    generation: Option<u64>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let peer_owned = peer.clone();
        let path_owned = path.to_string();
        let error_text = error.to_string();
        let result = update_site_replication_state(host, move |state| {
            // A peer that left the state can never drain its entries again
            // (remove_sites already pruned them); recording a late failure for it
            // would only pollute retry_stats until the queue cap evicts it.
            if state.peers.contains_key(&peer_owned.deployment_id) {
                upsert_site_replication_retry_event(&mut state.retry_queue, &peer_owned, &path_owned, &error_text, generation)?;
            }
            Ok(())
        })
        .await;

        if let Err(err) = result {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                peer = %peer.endpoint,
                path,
                error = ?err,
                "failed to persist site replication retry event"
            );
        }
    })
}

/// Owe `peer` the whole current state after an initial sync to it broke off: what was not sent
/// yet has no entry of its own.
pub fn enqueue_site_replication_full_snapshot<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    error: &'a S3Error,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        enqueue_site_replication_retry_event(host, peer, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH, error).await;
        let buckets: Option<BTreeSet<String>> = match host.list_buckets().await {
            Ok(buckets) if buckets.is_empty() => return,
            Ok(buckets) => Some(buckets.into_iter().map(|bucket| bucket.name).collect()),
            Err(_) => None,
        };
        let owned_peer = peer.clone();
        let error_text = error.to_string();
        let result = update_site_replication_state(host, move |state| {
            if !state.peers.contains_key(&owned_peer.deployment_id) {
                return Ok(());
            }
            let path = SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH;
            upsert_site_replication_retry_event(&mut state.retry_queue, &owned_peer, path, &error_text, None)?;
            // A full queue is collapsed first, which can add a second entry with this path.
            for event in &mut state.retry_queue {
                if retry_event_matches(event, &owned_peer, path) {
                    owe_buckets(event, buckets.clone());
                }
            }
            Ok(())
        })
        .await;
        if let Err(err) = result {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                peer = %peer.endpoint,
                path = SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH,
                error = ?err,
                "failed to persist site replication retry event"
            );
        }
    })
}

/// Returns the number of peers whose snapshot entry is escalated and therefore
/// will not carry this scheduling: the marker records a deletion that a
/// snapshot cannot replay, and only a repair settles it, so clearing it to make
/// the entry drainable again would drop that liability.
pub fn record_iam_snapshot_retries(state: &mut SiteReplicationState, local_peer: &PeerInfo, reason: &str) -> S3Result<usize> {
    let peers = state
        .peers
        .values()
        .filter(|peer| {
            peer.deployment_id != local_peer.deployment_id && !same_identity_endpoint(&peer.endpoint, &local_peer.endpoint)
        })
        .cloned()
        .collect::<Vec<_>>();
    let mut escalated = 0usize;
    for peer in peers {
        if let Some(event) = state
            .retry_queue
            .iter()
            .find(|event| retry_event_matches(event, &peer, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH))
        {
            if event.last_error == SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER {
                escalated += 1;
            }
            continue;
        }
        ensure_site_replication_retry_event(&mut state.retry_queue, &peer, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH, reason)?;
        // A new schedule has not failed a delivery. Only an actual failure
        // starts backoff. Re-scheduling an existing row preserves that delay.
        if let Some(event) = state.retry_queue.last_mut() {
            event.updated_at = None;
        }
    }
    Ok(escalated)
}

/// Schedule one collapsed full-IAM snapshot per remote peer after a bulk
/// local mutation such as `import-iam`.
pub fn enqueue_site_replication_iam_snapshot<'a>(
    host: &'static dyn SiteReplicationHost,
    reason: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let state = load_site_replication_state(host).await?;
        if !state.enabled() {
            return Ok(());
        }
        let local_peer = current_local_runtime_peer(host, &state);
        let reason = reason.to_string();
        let escalated =
            update_site_replication_state(host, move |state| record_iam_snapshot_retries(state, &local_peer, &reason)).await?;
        if escalated > 0 {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                escalated,
                result = "iam_snapshot_not_scheduled_for_escalated_peer",
                "site replication peers hold an escalated IAM entry; the snapshot waits for a repair"
            );
        }
        Ok(())
    })
}

pub const SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH: &str = "/rustfs/admin/peer/v5/siteReplication/iamItem";

/// Per-peer cap on recorded deletion bodies. Beyond it the peer's collapsed
/// IAM entry degrades to the escalation semantics (an unrecorded deletion may
/// exist), so the list stays bounded without silently dropping liability.
pub const SITE_REPLICATION_IAM_DELETION_REPLAY_LIMIT_PER_PEER: usize = 256;

/// One IAM deletion event whose delivery to `peer` failed, kept verbatim so
/// the retry drain can replay it before the snapshot resend. `entity`
/// collapses repeated deletions of the same entity into the newest body.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SiteReplicationIamDeletionReplay {
    pub id: String,
    pub peer_deployment_id: String,
    pub peer_endpoint: String,
    pub entity: String,
    pub item: Value,
    #[serde(default, with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    pub recorded_at: Option<OffsetDateTime>,
}

pub fn iam_deletion_replay_matches(record: &SiteReplicationIamDeletionReplay, peer: &PeerInfo) -> bool {
    same_retry_deployment(&record.peer_deployment_id, &peer.deployment_id)
}

/// The entity a deletion-shaped IAM item removes, or `None` for items that
/// create or update state (those are faithfully replayed by the snapshot
/// resend and need no record). Group member removal keys on the removed
/// member set: two removals from the same group are distinct events, not a
/// newer revision of one another.
pub fn iam_item_deletion_entity(item: &SRIAMItem) -> Option<String> {
    match item.r#type.as_str() {
        rustfs_madmin::SR_IAM_ITEM_CONSOLE_LOGOUT => item
            .console_logout
            .as_ref()
            .map(|event| format!("oidc-console-logout:{}", event.id)),
        "policy" if item.policy.is_none() => Some(iam_policy_deletion_mark_entity(&item.name)),
        "iam-user" => item
            .iam_user
            .as_ref()
            .filter(|user| user.is_delete_req)
            .map(|user| iam_user_deletion_mark_entity(&user.access_key)),
        "group-info" => item
            .group_info
            .as_ref()
            .filter(|group| group.update_req.is_remove)
            .map(|group| {
                let mut members = group.update_req.members.clone();
                members.sort_unstable();
                format!("group-remove:{}:{}", group.update_req.group, members.join(","))
            }),
        "policy-mapping" => item
            .policy_mapping
            .as_ref()
            .filter(|mapping| mapping.policy.is_empty())
            .map(|mapping| iam_policy_mapping_deletion_mark_entity(&mapping.user_or_group, mapping.user_type, mapping.is_group)),
        "service-account" => item
            .svc_acc_change
            .as_ref()
            .and_then(|change| change.delete.as_ref())
            .map(|delete| format!("svc-acc:{}", delete.access_key)),
        _ => None,
    }
}

/// The entities whose deletion a deletion-shaped IAM item commits, keyed the
/// way the receive-side staleness gate looks them up once the local record is
/// gone (backlog#2291); empty for creates and updates. Group member removal
/// yields one entity per removed member so a stale re-add of that member can
/// be judged, and a group delete (no members) yields the group itself.
pub fn iam_item_deletion_mark_entities(item: &SRIAMItem) -> Vec<String> {
    // The receiving IAM index keeps the expiring cutoff for late STS grants.
    // Only failed deliveries need a record in site replication state.
    if item.r#type == rustfs_madmin::SR_IAM_ITEM_CONSOLE_LOGOUT {
        return Vec::new();
    }
    if item.r#type == "group-info" {
        let Some(update) = item
            .group_info
            .as_ref()
            .map(|group| &group.update_req)
            .filter(|update| update.is_remove)
        else {
            return Vec::new();
        };
        if update.members.is_empty() {
            return vec![iam_group_deletion_mark_entity(&update.group)];
        }
        return update
            .members
            .iter()
            .map(|member| iam_group_member_deletion_mark_entity(&update.group, member))
            .collect();
    }
    iam_item_deletion_entity(item).into_iter().collect()
}

pub fn iam_policy_deletion_mark_entity(name: &str) -> String {
    format!("policy:{name}")
}

pub fn iam_user_deletion_mark_entity(access_key: &str) -> String {
    format!("iam-user:{access_key}")
}

/// `user_type` is the SR wire integer, as carried by the item on both sides.
pub fn iam_policy_mapping_deletion_mark_entity(user_or_group: &str, user_type: i64, is_group: bool) -> String {
    format!("policy-mapping:{user_or_group}:{user_type}:{is_group}")
}

pub fn iam_group_deletion_mark_entity(group: &str) -> String {
    format!("group:{group}")
}

pub fn iam_group_member_deletion_mark_entity(group: &str, member: &str) -> String {
    format!("group-member:{group}:{member}")
}

/// Persist the deletion marks of `item` (its source `updated_at` per entity
/// of [`iam_item_deletion_mark_entities`]) through the state transaction.
/// No-op for creates/updates and for items without a source timestamp
/// (older peers): a mark without a source clock could not be ordered against
/// later items. Called before a local deletion is broadcast and after a
/// replicated deletion is applied, so both sides out-rank a stale grant that
/// arrives later.
pub fn record_iam_deletion_marks_for_item<'a>(
    host: &'static dyn SiteReplicationHost,
    item: &'a SRIAMItem,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let entities = iam_item_deletion_mark_entities(item);
        let Some(deleted_at) = item.updated_at.filter(|_| !entities.is_empty()) else {
            return Ok(());
        };
        commit_iam_deletion_marks(host, entities, deleted_at).await
    })
}

/// [`record_iam_deletion_marks`] under the state transaction; the write is
/// skipped when no mark moves.
pub fn commit_iam_deletion_marks(
    host: &'static dyn SiteReplicationHost,
    entities: Vec<String>,
    deleted_at: OffsetDateTime,
) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        update_site_replication_state_when_changed(host, move |state| {
            Ok(if record_iam_deletion_marks(state, &entities, deleted_at) {
                StateCommit::Changed(())
            } else {
                StateCommit::Unchanged(())
            })
        })
        .await
    })
}

/// Failure bookkeeping for one IAM item delivery: upsert the collapsed retry
/// event and, when the item is a deletion, record its body for replay. Both
/// live in the same state so the caller commits them in one transaction — a
/// retry entry can never exist whose deletion body was lost to a separate
/// failed write.
pub fn record_failed_iam_delivery(
    state: &mut SiteReplicationState,
    peer: &PeerInfo,
    item: &SRIAMItem,
    error: &str,
) -> S3Result<()> {
    upsert_site_replication_retry_event(&mut state.retry_queue, peer, SITE_REPLICATION_PEER_IAM_ITEM_WIRE_PATH, error, None)?;
    record_iam_deletion_replay(state, peer, item)
}

/// Stage the removal for a scheduled snapshot without counting a failed delivery.
pub fn record_iam_deletion_replay(state: &mut SiteReplicationState, peer: &PeerInfo, item: &SRIAMItem) -> S3Result<()> {
    let Some(entity) = iam_item_deletion_entity(item) else {
        return Ok(());
    };
    let item_value = match serde_json::to_value(item) {
        Ok(value) => value,
        Err(_) => {
            degrade_iam_retry_event_to_escalation(state, peer);
            return Ok(());
        }
    };
    let now = OffsetDateTime::now_utc();
    if let Some(existing) = state
        .iam_deletion_replays
        .iter_mut()
        .find(|record| iam_deletion_replay_matches(record, peer) && record.entity == entity)
    {
        // This id is the replay-record revision. A settlement that sent the
        // previous body must not remove a same-entity deletion that failed
        // while its snapshot was in flight.
        existing.id = Uuid::new_v4().to_string();
        existing.item = item_value;
        existing.recorded_at = Some(now);
        return Ok(());
    }

    let per_peer = state
        .iam_deletion_replays
        .iter()
        .filter(|record| iam_deletion_replay_matches(record, peer))
        .count();
    if per_peer >= SITE_REPLICATION_IAM_DELETION_REPLAY_LIMIT_PER_PEER {
        // The record set is no longer complete for this peer; the entry must
        // escalate rather than settle. Drop the oldest record to stay
        // bounded — remaining records are still replayed best-effort.
        degrade_iam_retry_event_to_escalation(state, peer);
        if let Some(oldest) = state
            .iam_deletion_replays
            .iter()
            .enumerate()
            .filter(|(_, record)| iam_deletion_replay_matches(record, peer))
            .min_by_key(|(_, record)| record.recorded_at)
            .map(|(index, _)| index)
        {
            state.iam_deletion_replays.remove(oldest);
        }
    }
    state.iam_deletion_replays.push(SiteReplicationIamDeletionReplay {
        id: Uuid::new_v4().to_string(),
        peer_deployment_id: peer.deployment_id.clone(),
        peer_endpoint: peer.endpoint.clone(),
        entity,
        item: item_value,
        recorded_at: Some(now),
    });
    Ok(())
}

pub fn degrade_iam_retry_event_to_escalation(state: &mut SiteReplicationState, peer: &PeerInfo) {
    if let Some(event) = state
        .retry_queue
        .iter_mut()
        .find(|event| retry_event_matches(event, peer, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH))
    {
        event.deletions_recorded = false;
    }
}

pub fn iam_deletion_replays_for_peer(state: &SiteReplicationState, peer: &PeerInfo) -> Vec<SiteReplicationIamDeletionReplay> {
    let mut records: Vec<SiteReplicationIamDeletionReplay> = state
        .iam_deletion_replays
        .iter()
        .filter(|record| iam_deletion_replay_matches(record, peer))
        .cloned()
        .collect();
    // Oldest first, so a later deletion of a recreated entity lands after
    // the earlier one.
    records.sort_by_key(|record| record.recorded_at);
    records
}

/// Settle the entry behind `path` after a repair delivered its tasks. A repair sends the current
/// state and therefore no recorded IAM deletion: while one is owed, the entry stays and is handed
/// to the drain, which replays it. The same goes for a removal of which nobody has found out yet
/// whether it was carried out. Everything else the repair has covered.
///
/// `left_out` tells that the repair could not read some buckets. What is owed for them is not covered.
pub fn settle_repaired_site_replication_retry_events(
    state: &mut SiteReplicationState,
    peer: &PeerInfo,
    path: &str,
    left_out: bool,
) {
    if left_out && collapsed_retry_queue_path(path) == Some(SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH) {
        return;
    }
    if collapsed_retry_queue_path(path) == Some(SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH)
        && (state.pending_iam_removal.is_some() || !iam_deletion_replays_for_peer(state, peer).is_empty())
        && let Some(event) = state
            .retry_queue
            .iter_mut()
            .find(|event| retry_event_matches(event, peer, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH))
    {
        event.failed = false;
        event.retry_count = 1;
        event.last_error = "repaired; recorded IAM deletions still have to be replayed".to_string();
        event.deletions_recorded = true;
        return;
    }
    dequeue_site_replication_retry_events_including_escalated(&mut state.retry_queue, peer, path);
}

pub fn record_failed_site_replication_iam_delivery<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    item: &'a SRIAMItem,
    error: &'a S3Error,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let peer_owned = peer.clone();
        let item_owned = item.clone();
        let error_text = error.to_string();
        let deletion_entity = iam_item_deletion_entity(item);
        let result = update_site_replication_state(host, move |state| {
            // A departed peer can never drain its entries again (remove_sites
            // already pruned them) — mirror enqueue_site_replication_retry_event.
            if state.peers.contains_key(&peer_owned.deployment_id) {
                record_failed_iam_delivery(state, &peer_owned, &item_owned, &error_text)?;
            }
            Ok(())
        })
        .await;

        match result {
            Ok(()) => {
                if let Some(entity) = deletion_entity {
                    warn!(
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        peer = %peer.endpoint,
                        deployment_id = %peer.deployment_id,
                        entity = %entity,
                        result = "iam_deletion_recorded_for_replay",
                        "IAM deletion delivery to peer failed; recorded for retry-drain replay"
                    );
                }
            }
            Err(err) => {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    peer = %peer.endpoint,
                    deployment_id = %peer.deployment_id,
                    error = ?err,
                    "failed to persist site replication IAM delivery failure"
                );
            }
        }
    })
}

/// Post-replay settlement for a collapsed IAM entry: remove the replayed
/// deletion records and, when the entry's whole liability is provably
/// replayed (`deletions_recorded` and no residual records), remove the entry.
/// Anything else falls back to the escalation marker, and a failure stamped
/// after `snapshot_updated_at` keeps the entry drain-eligible untouched.
/// Returns whether the entry was fully settled.
pub fn settle_replayed_iam_retry_events(
    state: &mut SiteReplicationState,
    peer: &PeerInfo,
    observed: &SiteReplicationRetryEvent,
    replayed_record_ids: &[String],
) -> bool {
    state
        .iam_deletion_replays
        .retain(|record| !(iam_deletion_replay_matches(record, peer) && replayed_record_ids.contains(&record.id)));

    if collapsed_retry_queue_path(&observed.path) != Some(SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH) {
        return false;
    }
    let Some(index) = state
        .retry_queue
        .iter()
        .position(|event| retry_event_matches(event, peer, SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH))
    else {
        return false;
    };
    let event = &state.retry_queue[index];
    let newer_failure_recorded = event.id != observed.id || event.updated_at != observed.updated_at;
    if newer_failure_recorded && event.last_error != SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER {
        // The newer failure's own deletion (if any) has its own record; the
        // next drain pass replays it.
        return false;
    }
    let residual_records = state
        .iam_deletion_replays
        .iter()
        .any(|record| iam_deletion_replay_matches(record, peer));
    if event.deletions_recorded && !residual_records {
        state.retry_queue.remove(index);
        return true;
    }
    escalate_site_replication_retry_events_up_to(&mut state.retry_queue, peer, &observed.path, observed.updated_at);
    false
}

pub fn settle_replayed_site_replication_iam_retry_event<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    observed: &'a SiteReplicationRetryEvent,
    replayed_record_ids: Vec<String>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let peer_owned = peer.clone();
        let observed_owned = observed.clone();
        let result = update_site_replication_state(host, move |state| {
            Ok(settle_replayed_iam_retry_events(
                state,
                &peer_owned,
                &observed_owned,
                &replayed_record_ids,
            ))
        })
        .await;

        match result {
            Ok(true) => {
                info!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    peer = %peer.endpoint,
                    deployment_id = %peer.deployment_id,
                    result = "iam_retry_event_settled",
                    "recorded IAM deletions replayed and snapshot stable; collapsed retry entry settled"
                );
            }
            Ok(false) => {}
            Err(err) => {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    peer = %peer.endpoint,
                    deployment_id = %peer.deployment_id,
                    path = %observed.path,
                    error = ?err,
                    "failed to settle replayed site replication IAM retry event"
                );
            }
        }
    })
}

/// Drop a deletion record whose body no longer deserializes (it can never be
/// replayed) and degrade the peer's entry to escalation so the liability
/// stays operator-visible instead of silently settling.
pub fn drop_corrupt_iam_deletion_replay<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    record_id: &'a str,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let peer_owned = peer.clone();
        let record_id_owned = record_id.to_string();
        let result = update_site_replication_state(host, move |state| {
            state.iam_deletion_replays.retain(|record| record.id != record_id_owned);
            degrade_iam_retry_event_to_escalation(state, &peer_owned);
            Ok(())
        })
        .await;

        if let Err(err) = result {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                peer = %peer.endpoint,
                deployment_id = %peer.deployment_id,
                record_id,
                error = ?err,
                "failed to drop corrupt site replication IAM deletion record"
            );
        }
    })
}

pub fn retry_bucket_operation(path: &str) -> Option<String> {
    let (base_path, query) = path.split_once('?')?;
    if base_path != SITE_REPLICATION_PEER_BUCKET_OPS_PATH {
        return None;
    }

    form_urlencoded::parse(query.as_bytes()).find_map(|(key, value)| (key == "operation").then(|| value.into_owned()))
}

pub fn retry_event_replayed_by_bootstrap(event: &SiteReplicationRetryEvent) -> bool {
    matches!(
        retry_bucket_operation(&event.path).as_deref(),
        Some(SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING | SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION)
    )
}

/// Exponential backoff base for the background retry drain, aligned with the
/// reconcile cadence (`RECONCILE_INTERVAL`).
pub const SITE_REPLICATION_RETRY_DRAIN_BASE_BACKOFF_SECS: i64 = 600;

/// Backoff ceiling for *replay attempts*: a permanently failed peer still
/// gets a full replay daily. Reachability is separately probed every tick
/// ([`promote_reachable_deferred_retry_events`]), so a peer that recovers
/// converges at the next tick instead of waiting out this ceiling.
pub const SITE_REPLICATION_RETRY_DRAIN_MAX_BACKOFF_SECS: i64 = 86_400;

/// Bound replay writes after the peer-state read to one complete bucket bootstrap chain:
/// make, at most nine metadata records, then replication configuration.
/// Larger snapshots and topology edits remain queued for operator repair.
pub const SITE_REPLICATION_RETRY_DRAIN_MAX_REQUESTS_PER_PEER: usize = 11;

/// Bound sockets for every retry pass. The lightweight pass also admits at
/// most this many peer request chains per round, bounding its lock hold time.
pub const SITE_REPLICATION_RETRY_DRAIN_PEER_CONCURRENCY: usize = 4;

/// Rotate the bounded lightweight window instead of always admitting the
/// lexicographically first peers. Advancing by one full window per scheduler
/// round gives every queued peer a turn within `ceil(peer_count / limit)`
/// rounds, even when earlier peers each have a large bucket backlog.
pub fn lightweight_retry_peer_rotation(peer_count: usize, round: i64) -> usize {
    if peer_count == 0 {
        return 0;
    }
    let window = SITE_REPLICATION_RETRY_DRAIN_PEER_CONCURRENCY.min(peer_count);
    (round.rem_euclid(peer_count as i64) as usize * window) % peer_count
}

/// The path that replays a bucket deletion. It names an operation of its own: a peer that does not
/// compare the time of the deletion with that of its bucket does not know the operation and refuses
/// it, and the entry stays.
/// `recreated_at` is the time of the bucket that has the name here again. The peer keeps a bucket with settings made since.
pub(crate) fn replayed_bucket_delete_path(path: &str, recreated_at: Option<OffsetDateTime>) -> String {
    let mut path = path.replace(
        &format!("operation={SITE_REPLICATION_BUCKET_OP_DELETE}"),
        &format!("operation={SITE_REPLICATION_BUCKET_OP_REPLAY_DELETE}"),
    );
    if let Some(at) = recreated_at.and_then(|at| at.format(&time::format_description::well_known::Rfc3339).ok()) {
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("recreatedAt", &at)
            .finish();
        path = format!("{path}&{query}");
    }
    path
}

/// The order in which one peer's entries are replayed: a bucket has to exist on the peer, and one
/// that is gone here has to be gone there, before a snapshot can deliver the metadata of all.
pub(crate) fn retry_replay_order(event: &SiteReplicationRetryEvent) -> u8 {
    match classify_site_replication_retry_event(event) {
        Some(RetryDrainAction::PeerEdit) => 0,
        Some(RetryDrainAction::IamSnapshot) => 1,
        Some(RetryDrainAction::BucketDeleteReplay { .. }) => 2,
        Some(RetryDrainAction::BucketOpReplay { operation, .. })
            if operation == SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING =>
        {
            3
        }
        Some(RetryDrainAction::BucketsSnapshot { .. }) => 4,
        Some(RetryDrainAction::BucketOpReplay { .. }) => 5,
        Some(RetryDrainAction::BucketMetadataSnapshot) => 6,
        None => u8::MAX,
    }
}

/// A replay shape the retry machinery can derive from persisted state. The
/// lightweight 30-second scheduler admits only bounded bucket-op chains;
/// snapshot and topology-wide work remains operator territory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryDrainAction {
    /// Constant-path IAM item deliveries collapse into one queue entry per
    /// peer and their bodies are not persisted; the only faithful replay is
    /// the current IAM snapshot from the bootstrap plan.
    IamSnapshot,
    /// Same collapse for bucket-meta deliveries: replay the bucket metadata
    /// snapshot from the bootstrap plan.
    BucketMetadataSnapshot,
    /// Replay these buckets with their metadata and replication setup. `None` stands for all.
    BucketsSnapshot { buckets: Option<BTreeSet<String>> },
    /// A self-contained bucket op the bootstrap plan can re-derive for its
    /// bucket (`make-with-versioning` / `configure-replication`).
    BucketOpReplay { operation: String, bucket: String },
    /// Delete a bucket on the peer that no longer exists here. The peer refuses if the bucket holds
    /// objects or was created after the deletion.
    BucketDeleteReplay { bucket: String },
    /// Re-send the current peer records under a fresh edit generation.
    PeerEdit,
}

pub fn is_lightweight_retry_drain_action(action: &RetryDrainAction) -> bool {
    matches!(
        action,
        RetryDrainAction::BucketOpReplay { .. } | RetryDrainAction::BucketDeleteReplay { .. }
    )
}

#[derive(Clone)]
pub enum RetrySnapshot {
    Iam(Vec<SRIAMItem>),
    BucketMetadata(Vec<SRBucketMeta>),
    Buckets {
        make_ops: Vec<String>,
        metadata: Vec<SRBucketMeta>,
        configure_ops: Vec<String>,
    },
}

impl RetrySnapshot {
    pub fn from_plan(action: &RetryDrainAction, plan: &SiteReplicationBootstrapPlan) -> Option<Self> {
        match action {
            RetryDrainAction::IamSnapshot => Some(Self::Iam(plan.iam_items.clone())),
            RetryDrainAction::BucketMetadataSnapshot => Some(Self::BucketMetadata(plan.bucket_items.clone())),
            RetryDrainAction::BucketsSnapshot { buckets } => {
                let owed = |bucket: &str| buckets.as_ref().is_none_or(|buckets| buckets.contains(bucket));
                let owed_ops = |paths: &[String]| -> Vec<String> {
                    let owed_op = |path: &&String| retry_bucket_name(path).is_some_and(|bucket| owed(&bucket));
                    paths.iter().filter(owed_op).cloned().collect()
                };
                Some(Self::Buckets {
                    make_ops: owed_ops(&plan.bucket_make_ops),
                    metadata: plan.bucket_items.iter().filter(|item| owed(&item.bucket)).cloned().collect(),
                    configure_ops: owed_ops(&plan.bucket_configure_ops),
                })
            }
            _ => None,
        }
    }

    pub fn fingerprint(&self) -> S3Result<Vec<Vec<u8>>> {
        let mut payloads = match self {
            Self::Iam(items) => items.iter().map(canonical_json_vec).collect::<Result<Vec<_>, _>>(),
            Self::BucketMetadata(items) => items.iter().map(canonical_json_vec).collect::<Result<Vec<_>, _>>(),
            Self::Buckets {
                make_ops,
                metadata,
                configure_ops,
            } => metadata
                .iter()
                .map(canonical_json_vec)
                .chain(make_ops.iter().chain(configure_ops).map(|path| Ok(path.as_bytes().to_vec())))
                .collect::<Result<Vec<_>, _>>(),
        }
        .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize retry snapshot failed: {err}")))?;
        payloads.sort_unstable();
        Ok(payloads)
    }

    pub fn replay_after_change(previous: &Self, fresh: &Self, observed_at: OffsetDateTime) -> Self {
        match (previous, fresh) {
            (Self::Iam(previous), Self::Iam(fresh)) => {
                let fresh_keys: HashSet<IamSnapshotKey> = fresh.iter().filter_map(iam_snapshot_key).collect();
                let mut replay = fresh.clone();
                for item in previous {
                    if iam_snapshot_key(item).is_some_and(|key| !fresh_keys.contains(&key)) {
                        replay.extend(iam_snapshot_tombstones(item, observed_at));
                    }
                }
                Self::Iam(replay)
            }
            (Self::BucketMetadata(previous), Self::BucketMetadata(fresh)) => {
                let fresh_keys: HashSet<(&str, &str)> = fresh
                    .iter()
                    .map(|item| (item.bucket.as_str(), item.r#type.as_str()))
                    .collect();
                let mut replay = fresh.clone();
                for item in previous {
                    if !fresh_keys.contains(&(item.bucket.as_str(), item.r#type.as_str())) {
                        replay.push(bucket_metadata_snapshot_tombstone(item, observed_at));
                    }
                }
                Self::BucketMetadata(replay)
            }
            _ => fresh.clone(),
        }
    }

    /// Send every item, also past one that the peer rejects: a bucket the peer does not have must
    /// not keep the changes of all other buckets from it. Reports the first rejection at the end.
    pub fn send<'a>(
        &'a self,
        host: &'static dyn SiteReplicationHost,
        peer: &'a PeerInfo,
        transport: &'a PeerTransport,
        access_key: &'a str,
        secret_key: &'a str,
    ) -> BoxFuture<'a, S3Result<bool>> {
        Box::pin(async move {
            let tasks: Vec<_> = match self {
                Self::Iam(items) => items.iter().map(SiteReplicationRepairTask::Iam).collect(),
                Self::BucketMetadata(items) => items.iter().map(SiteReplicationRepairTask::BucketMetadata).collect(),
                Self::Buckets {
                    make_ops,
                    metadata,
                    configure_ops,
                } => make_ops
                    .iter()
                    .map(|path| SiteReplicationRepairTask::BucketMake(path))
                    .chain(metadata.iter().map(SiteReplicationRepairTask::BucketMetadata))
                    .chain(configure_ops.iter().map(|path| SiteReplicationRepairTask::Replication(path)))
                    .collect(),
            };
            let mut rejection = None;
            for task in &tasks {
                match send_retry_task_if_peer_current(host, peer, task, transport, access_key, secret_key).await {
                    Ok(true) => {}
                    Ok(false) => return Ok(false),
                    Err(err) if peer_answered_request(&err.to_string()) => {
                        rejection.get_or_insert(err);
                    }
                    Err(err) => return Err(err),
                }
            }
            rejection.map_or(Ok(true), Err)
        })
    }
}

pub fn send_retry_task_if_peer_current<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    task: &'a SiteReplicationRepairTask<'a>,
    transport: &'a PeerTransport,
    access_key: &'a str,
    secret_key: &'a str,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let body = match task {
            SiteReplicationRepairTask::Iam(item) => serde_json::to_value(item),
            SiteReplicationRepairTask::BucketMetadata(item) => serde_json::to_value(item),
            SiteReplicationRepairTask::BucketMake(_) | SiteReplicationRepairTask::Replication(_) => Ok(serde_json::json!({})),
        }
        .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize retry task failed: {err}")))?;
        send_retry_request_if_peer_current(host, peer, transport, task.path(), access_key, secret_key, body).await
    })
}

// The batch transport pins the intended registration, not its pooled client.
// Read the registration once with the latest topology, checking the independent
// revision floor without taking another config lock.
async fn current_retry_connection(
    tx: &dyn ConfigObjectReadTx,
    peer: &PeerInfo,
    expected: &PeerConnection,
) -> S3Result<Option<(SiteReplicationState, PeerConnection)>> {
    let id = Uuid::parse_str(&peer.deployment_id).ok().filter(|id| !id.is_nil());
    let ((state, origins), required) = tokio::try_join!(state::load_state_with_origins_no_lock(tx), async {
        if id.is_none() {
            return Ok(None);
        }
        tx.read_no_lock(admin_endpoint::REQUIRED_REVISIONS_PATH).await.map_err(|_| {
            S3Error::with_message(S3ErrorCode::InternalError, "failed to read site replication registration revisions")
        })
    })?;
    let Some(current) = state
        .peers
        .get(&peer.deployment_id)
        .filter(|current| same_identity_endpoint(&current.endpoint, &peer.endpoint))
    else {
        return Ok(None);
    };
    let connection = if let Some(id) = id
        && let Some(origins) = origins
        && let Some(binding) = origins.into_endpoint(required.as_deref(), id)?
    {
        binding.admin_connection(current)?
    } else {
        return Ok(None);
    };
    Ok((&connection == expected).then_some((state, connection)))
}

pub fn send_retry_request_if_peer_current<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    transport: &'a PeerTransport,
    path: &'a str,
    access_key: &'a str,
    secret_key: &'a str,
    body: Value,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let peer_owned = peer.clone();
        let expected = transport.connection.clone();
        let current = state_lock::with_site_replication_read_tx(host, move |tx| async move {
            current_retry_connection(tx.as_ref(), &peer_owned, &expected).await
        })
        .await?;
        let Some((state, connection)) = current else {
            return Ok(false);
        };
        // A replay receiver may take its own site's state write transaction
        // (IAM item apply, peer edit). Releasing this site's read lock before
        // the request prevents simultaneous A -> B and B -> A retries from
        // waiting on each other's write lock. Peer edits carry a generation
        // fence in `path`, and IAM items are judged by their source stamp.
        let wire_path = bucket_op_wire_path(host, &state, path);
        PeerAdminRequest::put(host, &connection, &wire_path, access_key)
            .send(secret_key, &body)
            .await?;
        Ok(true)
    })
}

#[derive(Hash, PartialEq, Eq)]
pub enum IamSnapshotKey {
    Policy(String),
    User(String),
    Group(String),
    PolicyMapping { target: String, user_type: i64, is_group: bool },
    ServiceAccount(String),
}

pub fn iam_snapshot_key(item: &SRIAMItem) -> Option<IamSnapshotKey> {
    match item.r#type.as_str() {
        "policy" => Some(IamSnapshotKey::Policy(item.name.clone())),
        "iam-user" => item
            .iam_user
            .as_ref()
            .map(|user| IamSnapshotKey::User(user.access_key.clone())),
        "group-info" => item
            .group_info
            .as_ref()
            .map(|group| IamSnapshotKey::Group(group.update_req.group.clone())),
        "policy-mapping" => item.policy_mapping.as_ref().map(|mapping| IamSnapshotKey::PolicyMapping {
            target: mapping.user_or_group.clone(),
            user_type: mapping.user_type,
            is_group: mapping.is_group,
        }),
        "service-account" => item
            .svc_acc_change
            .as_ref()
            .and_then(|change| change.create.as_ref())
            .map(|create| IamSnapshotKey::ServiceAccount(create.access_key.clone())),
        _ => None,
    }
}

pub fn iam_snapshot_tombstones(item: &SRIAMItem, observed_at: OffsetDateTime) -> Vec<SRIAMItem> {
    let mut tombstone = item.clone();
    tombstone.updated_at = Some(observed_at);
    match item.r#type.as_str() {
        "policy" => tombstone.policy = None,
        "iam-user" => {
            if let Some(user) = tombstone.iam_user.as_mut() {
                user.is_delete_req = true;
                user.user_req = None;
            }
        }
        "group-info" => {
            let Some(group) = tombstone.group_info.as_mut() else {
                return Vec::new();
            };
            group.update_req.is_remove = true;
            if group.update_req.members.is_empty() {
                return vec![tombstone];
            }
            let mut delete = tombstone.clone();
            if let Some(group) = delete.group_info.as_mut() {
                group.update_req.members.clear();
            }
            return vec![tombstone, delete];
        }
        "policy-mapping" => {
            if let Some(mapping) = tombstone.policy_mapping.as_mut() {
                mapping.policy.clear();
            }
        }
        "service-account" => {
            let Some(access_key) = item
                .svc_acc_change
                .as_ref()
                .and_then(|change| change.create.as_ref())
                .map(|create| create.access_key.clone())
            else {
                return Vec::new();
            };
            tombstone.svc_acc_change = Some(SRSvcAccChange {
                delete: Some(SRSvcAccDelete {
                    access_key,
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                }),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            });
        }
        _ => return Vec::new(),
    }
    vec![tombstone]
}

pub fn bucket_metadata_snapshot_tombstone(item: &SRBucketMeta, observed_at: OffsetDateTime) -> SRBucketMeta {
    SRBucketMeta {
        r#type: item.r#type.clone(),
        bucket: item.bucket.clone(),
        updated_at: Some(observed_at),
        expiry_updated_at: Some(observed_at),
        api_version: item.api_version.clone(),
        derived_rule_contract: item.derived_rule_contract,
        ..Default::default()
    }
}

pub const SITE_REPLICATION_RETRY_SNAPSHOT_STABILITY_ATTEMPTS: usize = 3;

pub fn classify_site_replication_retry_event(event: &SiteReplicationRetryEvent) -> Option<RetryDrainAction> {
    if event.path == SITE_REPLICATION_RETRY_BUCKET_METADATA_SNAPSHOT_PATH {
        // The snapshot carries removed configs too, so a replay owes nothing. That includes an
        // entry that an older version left behind with the marker: replay it once more.
        return Some(RetryDrainAction::BucketMetadataSnapshot);
    }
    if event.path == SITE_REPLICATION_RETRY_BUCKETS_SNAPSHOT_PATH {
        if event.owes_all_buckets {
            return Some(RetryDrainAction::BucketsSnapshot { buckets: None });
        }
        return (!event.owed_buckets.is_empty()).then(|| RetryDrainAction::BucketsSnapshot {
            buckets: Some(event.owed_buckets.clone()),
        });
    }
    if event.path == SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH
        && event.last_error != SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER
    {
        return Some(RetryDrainAction::IamSnapshot);
    }
    if event.path.starts_with("internal:") {
        // Marker records store payloads in `last_error` (legacy
        // pending-endpoint-refresh backup and snapshot liabilities); they are
        // not drainable delivery failures.
        return None;
    }
    if event.last_error == SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER {
        // Already snapshot-replayed once for this failure episode; a possible
        // deletion cannot be replayed from a snapshot, so re-sending daily
        // proves nothing. A new hook failure overwrites the marker.
        return None;
    }
    let base_path = event.path.split_once('?').map(|(base, _)| base).unwrap_or(&event.path);
    match base_path {
        "/rustfs/admin/peer/v5/siteReplication/iamItem" => Some(RetryDrainAction::IamSnapshot),
        "/rustfs/admin/peer/v5/siteReplication/bucketMetadata" => Some(RetryDrainAction::BucketMetadataSnapshot),
        SITE_REPLICATION_PEER_EDIT_PATH => Some(RetryDrainAction::PeerEdit),
        SITE_REPLICATION_PEER_BUCKET_OPS_PATH => {
            let operation = retry_bucket_operation(&event.path)?;
            if operation == SITE_REPLICATION_BUCKET_OP_DELETE && event.path.contains("&deletedAt=") {
                let bucket = retry_bucket_name(&event.path)?;
                return Some(RetryDrainAction::BucketDeleteReplay { bucket });
            }
            if !matches!(
                operation.as_str(),
                SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING | SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION
            ) {
                // A forced delete is operator territory: the peer may have
                // accepted objects since, and removing them is irreversible.
                // So is a delete that an older version recorded without its
                // time, which could hit a bucket created again since.
                return None;
            }
            let bucket = retry_bucket_name(&event.path)?;
            Some(RetryDrainAction::BucketOpReplay { operation, bucket })
        }
        _ => None,
    }
}

pub fn retry_bucket_name(path: &str) -> Option<String> {
    retry_path_value(path, "bucket")
}

fn retry_path_value(path: &str, name: &str) -> Option<String> {
    let (_, query) = path.split_once('?')?;
    form_urlencoded::parse(query.as_bytes())
        .find_map(|(key, value)| (key == name && !value.is_empty()).then(|| value.into_owned()))
}

fn retry_bucket_deleted_at(path: &str) -> Option<OffsetDateTime> {
    let deleted_at = retry_path_value(path, "deletedAt")?;
    OffsetDateTime::parse(&deleted_at, &time::format_description::well_known::Rfc3339).ok()
}

/// How long a recorded bucket deletion may take before it counts as failed.
const BUCKET_DELETE_INTENT_ABANDONED_AFTER: time::Duration = time::Duration::minutes(10);

/// Whether `existing` is not the bucket that the deletion in `path` was about.
pub fn bucket_was_created_after(existing: &BucketSummary, path: &str) -> bool {
    existing
        .created
        .zip(retry_bucket_deleted_at(path))
        .is_some_and(|(created, deleted_at)| created > deleted_at)
}

pub fn bucket_op_retry_replay_tasks<'a>(
    plan: &'a SiteReplicationBootstrapPlan,
    operation: &str,
    bucket: &str,
) -> S3Result<Vec<SiteReplicationRepairTask<'a>>> {
    let matches_bucket = |path: &&String| retry_bucket_name(path).as_deref() == Some(bucket);
    match operation {
        SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING => {
            let mut tasks = plan
                .bucket_make_ops
                .iter()
                .filter(matches_bucket)
                .map(|path| SiteReplicationRepairTask::BucketMake(path.as_str()))
                .collect::<Vec<_>>();
            if tasks.is_empty() {
                return Ok(tasks);
            }
            let configure_tasks = plan
                .bucket_configure_ops
                .iter()
                .filter(matches_bucket)
                .map(|path| SiteReplicationRepairTask::Replication(path.as_str()))
                .collect::<Vec<_>>();
            if configure_tasks.is_empty() {
                return Err(S3Error::with_message(
                    S3ErrorCode::InternalError,
                    format!("site replication retry plan has no configure operation for bucket {bucket:?}"),
                ));
            }
            tasks.extend(
                plan.bucket_items
                    .iter()
                    .filter(|item| item.bucket == bucket)
                    .map(SiteReplicationRepairTask::BucketMetadata),
            );
            tasks.extend(configure_tasks);
            Ok(tasks)
        }
        SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION => Ok(plan
            .bucket_configure_ops
            .iter()
            .filter(matches_bucket)
            .map(|path| SiteReplicationRepairTask::Replication(path.as_str()))
            .collect()),
        _ => Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            format!("unsupported site replication retry bucket operation {operation:?}"),
        )),
    }
}

pub fn retry_drain_request_count(action: &RetryDrainAction, plan: Option<&SiteReplicationBootstrapPlan>) -> usize {
    match action {
        RetryDrainAction::BucketOpReplay { operation, bucket } => plan
            .and_then(|plan| bucket_op_retry_replay_tasks(plan, operation, bucket).ok())
            .map_or(0, |tasks| tasks.len()),
        RetryDrainAction::BucketDeleteReplay { .. } => 1,
        RetryDrainAction::IamSnapshot
        | RetryDrainAction::BucketMetadataSnapshot
        | RetryDrainAction::BucketsSnapshot { .. }
        | RetryDrainAction::PeerEdit => usize::MAX,
    }
}

/// A collapsed IAM event whose deletions were not all recorded is escalated
/// with this marker after a stable snapshot resend instead of being cleared:
/// the snapshot contains no task for a failed deletion, so remote absence
/// remains operator-visible. Collapsed failures use an internal queue path so
/// ordinary successes and older nodes cannot settle an unrelated entity's
/// liability.
pub const SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER: &str = "snapshot replayed; a failed deletion cannot be replayed from a snapshot — run site replication repair or re-deliver to settle";

/// Escalate a collapsed retry event after its snapshot resend succeeded,
/// unless a newer failure was recorded after `snapshot_updated_at` (that
/// failure belongs to a newer local commit the snapshot did not contain and
/// must keep the entry drain-eligible).
pub fn escalate_site_replication_retry_events_up_to(
    queue: &mut Vec<SiteReplicationRetryEvent>,
    peer: &PeerInfo,
    path: &str,
    snapshot_updated_at: Option<OffsetDateTime>,
) -> usize {
    let Some(marker_path) = collapsed_retry_queue_path(path) else {
        return 0;
    };

    if path != marker_path {
        queue.retain(|event| {
            if !retry_event_matches(event, peer, path) {
                return true;
            }
            matches!((event.updated_at, snapshot_updated_at), (Some(current), Some(seen)) if current > seen)
                || matches!((event.updated_at, snapshot_updated_at), (Some(_), None))
        });
    }

    let marker_index = queue.iter().position(|event| retry_event_matches(event, peer, marker_path));
    let marker_index = marker_index.unwrap_or_else(|| {
        queue.push(SiteReplicationRetryEvent {
            id: Uuid::new_v4().to_string(),
            peer_deployment_id: peer.deployment_id.clone(),
            peer_endpoint: peer.endpoint.clone(),
            path: marker_path.to_string(),
            updated_at: snapshot_updated_at,
            ..Default::default()
        });
        queue.len() - 1
    });
    let event = &mut queue[marker_index];
    let newer_failure_recorded = match (event.updated_at, snapshot_updated_at) {
        (Some(current), Some(seen)) => current > seen,
        (Some(_), None) => true,
        (None, _) => false,
    };
    if newer_failure_recorded && event.last_error != SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER {
        return 0;
    }
    event.failed = true;
    event.retry_count = event.retry_count.max(SITE_REPLICATION_RETRY_FAILED_AFTER);
    event.last_error = SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER.to_string();
    event.updated_at = Some(OffsetDateTime::now_utc());
    1
}

/// Whether the drain may attempt this event now.
pub fn site_replication_retry_backoff_elapsed(event: &SiteReplicationRetryEvent, now: OffsetDateTime) -> bool {
    let Some(updated_at) = event.updated_at else {
        return true;
    };
    // 600 * 2^8 already exceeds the daily ceiling; capping the shift keeps
    // the arithmetic overflow-free for any persisted retry_count.
    let exponent = event.retry_count.saturating_sub(1).min(8);
    let delay = (SITE_REPLICATION_RETRY_DRAIN_BASE_BACKOFF_SECS << exponent).min(SITE_REPLICATION_RETRY_DRAIN_MAX_BACKOFF_SECS);
    now.unix_timestamp().saturating_sub(updated_at.unix_timestamp()) >= delay
}

/// Backoff evaluation time for the heavyweight tick: halfway to the next
/// tick. Backoffs are multiples of the tick interval, so an entry stamped δ
/// seconds after a tick is `600 − δ` old at the next one and slipped a whole
/// extra interval for every δ > 0 — a first replay landed at T+1200 rather
/// than T+600 (backlog#2367 A-1). Evaluating at the midpoint bounds the slip
/// to half an interval either way; timestamps written back stay real time.
pub fn heavyweight_retry_drain_horizon(now: OffsetDateTime) -> OffsetDateTime {
    heavyweight_retry_drain_horizon_for(now, RECONCILE_INTERVAL)
}

pub fn heavyweight_retry_drain_horizon_for(now: OffsetDateTime, reconcile_interval: Duration) -> OffsetDateTime {
    let half_interval = reconcile_interval / 2;
    now + time::Duration::seconds(i64::try_from(half_interval.as_secs()).unwrap_or(i64::MAX))
}

/// What the lightweight 30-second pass may act on. It replays bounded bucket
/// ops only, but probes every backed-off class: promotion is a state flip
/// the heavyweight tick then replays, so an IAM or bucket-metadata snapshot
/// owed to a peer that came back is resent at the next tick instead of
/// after its own backoff has fully elapsed (backlog#2367 A-1).
pub fn lightweight_retry_drain_partition(
    state: &SiteReplicationState,
    now: OffsetDateTime,
) -> (Vec<SiteReplicationRetryEvent>, Vec<SiteReplicationRetryEvent>) {
    let mut actionable = actionable_site_replication_retry_events(state, now);
    actionable.retain(|event| {
        classify_site_replication_retry_event(event).is_some_and(|action| is_lightweight_retry_drain_action(&action))
    });
    (actionable, deferred_site_replication_retry_events(state, now))
}

fn retry_peer_is_registered(state: &SiteReplicationState, event: &SiteReplicationRetryEvent) -> bool {
    !event.peer_deployment_id.is_empty() && state.peers.contains_key(&event.peer_deployment_id)
}

/// The subset of the retry queue the background drain is allowed to touch.
pub fn actionable_site_replication_retry_events(
    state: &SiteReplicationState,
    now: OffsetDateTime,
) -> Vec<SiteReplicationRetryEvent> {
    // A make replays the full bucket plan. Its configure must not run first
    // when only that row was promoted, or if the make fails again this tick.
    let replayable = state
        .retry_queue
        .iter()
        .filter(|event| retry_peer_is_registered(state, event))
        .filter_map(|event| Some((event, classify_site_replication_retry_event(event)?)))
        .collect::<Vec<_>>();
    let pending_makes = replayable
        .iter()
        .filter_map(|(event, action)| match action {
            RetryDrainAction::BucketOpReplay { operation, bucket }
                if operation == SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING =>
            {
                Some((event.peer_deployment_id.as_str(), bucket.as_str()))
            }
            _ => None,
        })
        .collect::<HashSet<_>>();
    replayable
        .iter()
        .filter(|(event, _)| site_replication_retry_backoff_elapsed(event, now))
        .filter(|(event, action)| {
            !matches!(action, RetryDrainAction::BucketOpReplay { operation, bucket }
                if operation == SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION
                    && pending_makes.contains(&(event.peer_deployment_id.as_str(), bucket.as_str())))
        })
        .map(|(event, _)| (*event).clone())
        .collect()
}

/// Replayable events currently held back only by backoff. The exponential
/// backoff exists to spare a *dead* peer the expensive replay (plan build,
/// snapshot resend) — it must not delay convergence to a peer that has
/// already RECOVERED, or a failure window ends in up to a day of silent
/// divergence (backlog#2071). Peer connection failures may be probed before
/// the normal replay backoff elapses; request timeouts and application
/// failures still wait at least one base interval so a reachable peer that
/// keeps rejecting a replay is not hammered faster than before.
pub fn deferred_site_replication_retry_events(
    state: &SiteReplicationState,
    now: OffsetDateTime,
) -> Vec<SiteReplicationRetryEvent> {
    state
        .retry_queue
        .iter()
        .filter(|event| classify_site_replication_retry_event(event).is_some())
        .filter(|event| retry_peer_is_registered(state, event))
        .filter(|event| !site_replication_retry_backoff_elapsed(event, now))
        // The cause is on this site, so an answer of the peer says nothing about it.
        .filter(|event| !event.last_error.contains(SITE_REPLICATION_RETRY_UNREADABLE_BUCKET_ERROR))
        .filter(|event| {
            event.updated_at.is_none_or(|updated_at| {
                event.peer_unreachable
                    // Older binaries do not persist `peer_unreachable`. Parse
                    // only the locally-produced outer transport-error shape so
                    // rolling upgrades retain fast recovery without trusting
                    // an HTTP error body containing the same words.
                    || retry_error_indicates_peer_unreachable(&event.last_error)
                    || now.unix_timestamp().saturating_sub(updated_at.unix_timestamp())
                        >= SITE_REPLICATION_RETRY_DRAIN_BASE_BACKOFF_SECS
            })
        })
        .cloned()
        .collect()
}

/// Peer link-check upload drain: a bodiless-in-spirit POST every peer accepts
/// with the replication service account, discarding the payload. The cheapest
/// authenticated proof that the peer is reachable again.
pub const SITE_REPLICATION_PEER_DEVNULL_PATH: &str = "/rustfs/admin/peer/v5/siteReplication/speedTest";

pub fn probe_site_replication_peer_reachable<'a>(
    host: &'static dyn SiteReplicationHost,
    runtime: &'a SiteReplicationRuntime,
    peer: &'a PeerInfo,
) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        let Ok(transport) = PeerTransport::for_runtime_peer(host, peer).await else {
            return false;
        };
        PeerAdminRequest::post(
            host,
            &transport.connection,
            SITE_REPLICATION_PEER_DEVNULL_PATH,
            &runtime.state.service_account_access_key,
        )
        .with_client(&transport.client)
        .send(&runtime.service_account_secret_key, &serde_json::json!({}))
        .await
        .is_ok()
    })
}

/// Probe the peers whose whole backlog is deferred and promote the backlog of
/// every peer that answers. A probe failure advances nothing: retry counts
/// only move on real delivery attempts, so the per-event backoff is intact
/// when the peer is genuinely down.
pub fn mark_reachable_deferred_retry_events(state: &mut SiteReplicationState, recovered: &[SiteReplicationRetryEvent]) -> usize {
    let mut promoted = 0;
    for recovered in recovered {
        if let Some(current) = state.retry_queue.iter_mut().find(|current| {
            current.id == recovered.id
                && current.peer_deployment_id == recovered.peer_deployment_id
                && current.path == recovered.path
                && current.updated_at == recovered.updated_at
        }) {
            current.updated_at = None;
            current.peer_unreachable = false;
            promoted += 1;
        }
    }
    promoted
}

pub fn promote_reachable_deferred_retry_events<'a>(
    host: &'static dyn SiteReplicationHost,
    runtime: &'a SiteReplicationRuntime,
    actionable: &'a [SiteReplicationRetryEvent],
    deferred: Vec<SiteReplicationRetryEvent>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let due_peers: HashSet<String> = actionable.iter().map(|event| event.peer_deployment_id.clone()).collect();
        let mut deferred_by_peer: BTreeMap<String, Vec<SiteReplicationRetryEvent>> = BTreeMap::new();
        for event in deferred {
            if due_peers.contains(&event.peer_deployment_id) {
                // The peer is being dialed this tick anyway; its other events keep
                // their own backoff.
                continue;
            }
            deferred_by_peer
                .entry(event.peer_deployment_id.clone())
                .or_default()
                .push(event);
        }
        let probes = deferred_by_peer.into_iter().filter_map(|(deployment_id, events)| {
            let peer = runtime.state.peers.get(&deployment_id)?;
            if deployment_id == runtime.local_peer.deployment_id
                || same_identity_endpoint(&peer.endpoint, &runtime.local_peer.endpoint)
            {
                return None;
            }
            Some(async move {
                let reachable = probe_site_replication_peer_reachable(host, runtime, peer).await;
                (deployment_id, peer.endpoint.clone(), events, reachable)
            })
        });
        let mut recovered = Vec::new();
        let probe_results = stream::iter(probes)
            .buffer_unordered(SITE_REPLICATION_RETRY_DRAIN_PEER_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        for (deployment_id, peer_endpoint, events, reachable) in probe_results {
            if reachable {
                info!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "retry_backoff_probe_promoted",
                    peer = %peer_endpoint,
                    deployment_id = %deployment_id,
                    promoted = events.len(),
                    "peer reachable again; promoting backed-off retry events for replay"
                );
                recovered.extend(events);
            }
        }
        if recovered.is_empty() {
            return Ok(());
        }
        update_site_replication_state_when_changed(host, move |state| {
            let promoted = mark_reachable_deferred_retry_events(state, &recovered);
            Ok(if promoted == 0 {
                StateCommit::Unchanged(())
            } else {
                StateCommit::Changed(())
            })
        })
        .await
    })
}

/// Operator-visible per-tick alert for retry entries that no longer converge
/// on their own: `failed` deliveries deep in backoff and snapshot-escalated
/// markers awaiting a repair, or entries without a known deployment.
pub fn log_site_replication_retry_liabilities(state: &SiteReplicationState) {
    let escalated = state
        .retry_queue
        .iter()
        .filter(|event| event.last_error == SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER)
        .count();
    let failed = state
        .retry_queue
        .iter()
        .filter(|event| event.failed && event.last_error != SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER)
        .count();
    let unresolved = state
        .retry_queue
        .iter()
        .filter(|event| !retry_peer_is_registered(state, event))
        .count();
    if failed == 0 && escalated == 0 && unresolved == 0 {
        return;
    }
    let pending = state.retry_queue.len().saturating_sub(failed + escalated);
    let oldest_updated_at = state
        .retry_queue
        .iter()
        .filter(|event| {
            event.failed
                || event.last_error == SITE_REPLICATION_RETRY_SNAPSHOT_REPLAYED_MARKER
                || !retry_peer_is_registered(state, event)
        })
        .filter_map(|event| event.updated_at)
        .min();
    warn!(
        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
        component = LOG_COMPONENT_ADMIN,
        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
        result = "retry_liabilities_outstanding",
        failed,
        escalated,
        pending,
        unresolved,
        oldest_updated_at = ?oldest_updated_at,
        recorded_deletions = state.iam_deletion_replays.len(),
        "site replication deliveries need attention"
    );
}

/// Background consumer for the retry queue, run from the reconcile tick.
pub fn drain_site_replication_retry_queue(host: &'static dyn SiteReplicationHost) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        if let Err(err) = drain_site_replication_retry_queue_inner(host).await {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "retry_drain_failed",
                error = ?err,
                "admin site replication state"
            );
        }
    })
}

/// Fast outage-recovery pass used by the 30-second scheduler. It limits work
/// to one bounded bucket-op chain per peer, builds no site-wide snapshot, and
/// runs reachability probes concurrently with replay for other peers.
pub fn drain_site_replication_retry_queue_lightweight(host: &'static dyn SiteReplicationHost) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        if let Err(err) = drain_site_replication_retry_queue_lightweight_inner(host).await {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "retry_drain_failed",
                error = ?err,
                "admin site replication state"
            );
        }
    })
}

fn map_drain_lock_error(err: ConfigLockError) -> S3Error {
    match err {
        ConfigLockError::NotInit => S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()),
        ConfigLockError::Storage { s3_error, .. } => s3_error,
    }
}

fn drain_site_replication_retry_queue_lightweight_inner(
    host: &'static dyn SiteReplicationHost,
) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        let Some(runtime) = runtime_site_replication_targets(host).await? else {
            return Ok(());
        };
        log_site_replication_retry_liabilities(&runtime.state);
        if runtime.state.pending_endpoint_refresh.is_some()
            || runtime.state.removal_pending()
            || runtime.state.pending_rotation.is_some()
        {
            return Ok(());
        }
        let now = OffsetDateTime::now_utc();
        let (actionable, deferred) = lightweight_retry_drain_partition(&runtime.state, now);
        if actionable.is_empty() && deferred.is_empty() {
            return Ok(());
        }
        if !host.is_storage_ready() {
            return Ok(());
        }

        // Probes are read-only and can consume the full request timeout. Keep
        // them outside repair coordination; promotion is fenced by event id and
        // timestamp, and the locked reload below decides what may actually send.
        promote_reachable_deferred_retry_events(host, &runtime, &actionable, deferred).await?;

        let op: ConfigWriteLockOp = Box::new(move |_write_tx| {
            async move {
                let Some(runtime) = runtime_site_replication_targets(host).await? else {
                    return Ok(Box::new(()) as BoxedAny);
                };
                if runtime.state.pending_endpoint_refresh.is_some()
                    || runtime.state.removal_pending()
                    || runtime.state.pending_rotation.is_some()
                {
                    return Ok(Box::new(()) as BoxedAny);
                }
                let now = OffsetDateTime::now_utc();
                let (actionable, _) = lightweight_retry_drain_partition(&runtime.state, now);
                if actionable.is_empty() {
                    return Ok(Box::new(()) as BoxedAny);
                }
                drain_site_replication_retry_queue_lightweight_locked(host, Arc::new(runtime), actionable, now).await?;
                Ok(Box::new(()) as BoxedAny)
            }
            .boxed()
        });
        host.with_config_write_lock(SITE_REPLICATION_REPAIR_EXECUTION_LOCK_PATH.to_string(), op)
            .await
            .map_err(map_drain_lock_error)??;
        Ok(())
    })
}

pub fn drain_site_replication_retry_queue_inner(host: &'static dyn SiteReplicationHost) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        let Some(runtime) = runtime_site_replication_targets(host).await? else {
            return Ok(());
        };
        // The alert must fire even when nothing is drainable this tick —
        // escalated markers are exactly the entries the drain skips.
        log_site_replication_retry_liabilities(&runtime.state);
        let horizon = heavyweight_retry_drain_horizon_for(OffsetDateTime::now_utc(), host.reconcile_interval());
        let actionable = actionable_site_replication_retry_events(&runtime.state, horizon);
        let deferred = deferred_site_replication_retry_events(&runtime.state, horizon);
        if actionable.is_empty() && deferred.is_empty() {
            return Ok(());
        }
        if !host.is_storage_ready() {
            return Ok(());
        }
        if runtime.state.pending_endpoint_refresh.is_some()
            || runtime.state.removal_pending()
            || runtime.state.pending_rotation.is_some()
        {
            // The tick-level gate ran before the reconcilers; a multi-step flow
            // (endpoint refresh commits its pending marker without the lifecycle
            // guard) may have started since. Re-check on the fresh state.
            return Ok(());
        }

        // Persist successful recovery probes without monopolizing repair
        // coordination. The locked reload below observes those promotions and
        // replays them in this same round.
        promote_reachable_deferred_retry_events(host, &runtime, &actionable, deferred).await?;

        drain_under_repair_lock(host, false).await
    })
}

/// Deliver the durable snapshot after a user creation. Use the normal
/// settlement protocol without promoting unrelated deferred repairs.
pub fn drain_site_replication_iam_snapshot(host: &'static dyn SiteReplicationHost) -> BoxFuture<'static, S3Result<()>> {
    drain_under_repair_lock(host, true)
}

pub(crate) fn repair_drain_events(
    state: &SiteReplicationState,
    now: OffsetDateTime,
    interval: Duration,
    iam_only: bool,
) -> Vec<SiteReplicationRetryEvent> {
    // The midpoint compensates for periodic ticks only. A user request
    // must never advance a failed delivery's backoff.
    let horizon = if iam_only {
        now
    } else {
        heavyweight_retry_drain_horizon_for(now, interval)
    };
    let mut actionable = actionable_site_replication_retry_events(state, horizon);
    if iam_only {
        actionable.retain(|event| event.path == SITE_REPLICATION_RETRY_IAM_SNAPSHOT_PATH);
    }
    actionable
}

fn drain_under_repair_lock(host: &'static dyn SiteReplicationHost, iam_only: bool) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        if !host.is_storage_ready() {
            return Ok(());
        }
        // Serialize against operator repair execution.
        let op: ConfigWriteLockOp = Box::new(move |_write_tx| {
            async move {
                // Runtime and queue snapshots captured before this distributed lock
                // are only admission hints. Another node may have settled the event,
                // or a local bucket may have been deleted, while this node waited.
                let Some(runtime) = runtime_site_replication_targets(host).await? else {
                    return Ok(Box::new(()) as BoxedAny);
                };
                if runtime.state.pending_endpoint_refresh.is_some()
                    || runtime.state.removal_pending()
                    || runtime.state.pending_rotation.is_some()
                {
                    return Ok(Box::new(()) as BoxedAny);
                }
                let runtime = if runtime.state.pending_iam_removal.is_some() {
                    host.recover_iam_removal().await?;
                    let Some(fresh) = runtime_site_replication_targets(host).await? else {
                        return Ok(Box::new(()) as BoxedAny);
                    };
                    if fresh.state.pending_iam_removal.is_some()
                        || fresh.state.pending_endpoint_refresh.is_some()
                        || fresh.state.removal_pending()
                        || fresh.state.pending_rotation.is_some()
                    {
                        return Ok(Box::new(()) as BoxedAny);
                    }
                    fresh
                } else {
                    runtime
                };
                let actionable =
                    repair_drain_events(&runtime.state, OffsetDateTime::now_utc(), host.reconcile_interval(), iam_only);
                if actionable.is_empty() {
                    return Ok(Box::new(()) as BoxedAny);
                }
                drain_site_replication_retry_queue_locked(host, runtime, actionable).await?;
                Ok(Box::new(()) as BoxedAny)
            }
            .boxed()
        });
        host.with_config_write_lock(SITE_REPLICATION_REPAIR_EXECUTION_LOCK_PATH.to_string(), op)
            .await
            .map_err(map_drain_lock_error)??;
        Ok(())
    })
}

fn drain_site_replication_retry_queue_lightweight_locked(
    host: &'static dyn SiteReplicationHost,
    runtime: Arc<SiteReplicationRuntime>,
    events: Vec<SiteReplicationRetryEvent>,
    now: OffsetDateTime,
) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        let mut events_by_peer: BTreeMap<String, Vec<SiteReplicationRetryEvent>> = BTreeMap::new();
        for event in events {
            events_by_peer
                .entry(event.peer_deployment_id.clone())
                .or_default()
                .push(event);
        }

        let mut peer_groups = events_by_peer
            .into_iter()
            .filter_map(|(deployment_id, peer_events)| {
                let peer = runtime.state.peers.get(&deployment_id)?.clone();
                if deployment_id == runtime.local_peer.deployment_id
                    || same_identity_endpoint(&peer.endpoint, &runtime.local_peer.endpoint)
                {
                    return None;
                }
                Some((peer, peer_events))
            })
            .collect::<Vec<_>>();
        let interval_secs = host.retry_drain_interval().as_secs() as i64;
        let round = now.unix_timestamp().div_euclid(interval_secs);
        let rotation = lightweight_retry_peer_rotation(peer_groups.len(), round);
        peer_groups.rotate_left(rotation);

        let peer_replays = peer_groups
            .into_iter()
            .map(|(peer, peer_events)| {
                let runtime = Arc::clone(&runtime);
                async move {
                    let Some((event, action, bucket)) = peer_events.into_iter().find_map(|event| {
                        let action = classify_site_replication_retry_event(&event)?;
                        let bucket = match &action {
                            RetryDrainAction::BucketOpReplay { bucket, .. } | RetryDrainAction::BucketDeleteReplay { bucket } => {
                                bucket.clone()
                            }
                            _ => return None,
                        };
                        Some((event, action, bucket))
                    }) else {
                        return (0, 0);
                    };
                    let plan = match site_replication_bucket_retry_plan(
                        host,
                        &bucket,
                        site_replication_state_replicates_ilm_expiry(&runtime.state),
                    )
                    .await
                    {
                        Ok(plan) => plan,
                        Err(err) => {
                            enqueue_site_replication_retry_event(host, &peer, &event.path, &err).await;
                            return (0, 1);
                        }
                    };
                    if retry_drain_request_count(&action, Some(&plan)) > SITE_REPLICATION_RETRY_DRAIN_MAX_REQUESTS_PER_PEER {
                        return (0, 0);
                    }
                    let transport = match PeerTransport::for_replay(
                        host,
                        &peer,
                        &runtime.state.service_account_access_key,
                        &runtime.service_account_secret_key,
                    )
                    .await
                    {
                        Ok(transport) => transport,
                        Err(err) => {
                            enqueue_site_replication_retry_event(host, &peer, &event.path, &err).await;
                            return (0, 1);
                        }
                    };
                    match drain_one_site_replication_retry_event(host, &runtime, &peer, &transport, &event, action, Some(&plan))
                        .await
                    {
                        Ok(true) => (1, 0),
                        Ok(false) => (0, 0),
                        Err(_) => (0, 1),
                    }
                }
            })
            .take(SITE_REPLICATION_RETRY_DRAIN_PEER_CONCURRENCY);

        let mut settled = 0usize;
        let mut failures = 0usize;
        let replay_results = stream::iter(peer_replays)
            .buffer_unordered(SITE_REPLICATION_RETRY_DRAIN_PEER_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        for (peer_settled, peer_failures) in replay_results {
            settled += peer_settled;
            failures += peer_failures;
        }
        if settled > 0 || failures > 0 {
            info!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "retry_drain_settled",
                settled,
                failures,
                "admin site replication state"
            );
        }
        Ok(())
    })
}

// Retry settlement may run on a different node before it has received the
// cache refresh. Use the durable credentials for membership as well as data.
// Do not expand filtered, operator-selected repair plans this way.
pub(crate) fn retry_snapshot_plan(
    mut info: SRInfo,
    credentials: &SiteReplicationIamCredentials,
) -> S3Result<SiteReplicationBootstrapPlan> {
    for key in credentials.users.keys() {
        info.user_info_map.entry(key.clone()).or_default();
    }
    let plan = site_replication_bootstrap_plan(&info, credentials)?;
    warn_about_unreadable_buckets(&plan);
    Ok(plan)
}

pub fn drain_site_replication_retry_queue_locked(
    host: &'static dyn SiteReplicationHost,
    runtime: SiteReplicationRuntime,
    events: Vec<SiteReplicationRetryEvent>,
) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        let needs_plan = events
            .iter()
            .any(|event| !matches!(classify_site_replication_retry_event(event), Some(RetryDrainAction::PeerEdit)));
        // The plan is a full local snapshot (buckets + IAM); build it once per
        // tick and only when a snapshot resend is actually due.
        let plan = if needs_plan {
            let info = build_sr_info(host, &runtime.state, &runtime.local_peer).await?;
            Some(retry_snapshot_plan(info, &build_sr_iam_credentials(host).await?)?)
        } else {
            None
        };

        let mut events_by_peer: BTreeMap<String, Vec<SiteReplicationRetryEvent>> = BTreeMap::new();
        for event in events {
            events_by_peer
                .entry(event.peer_deployment_id.clone())
                .or_default()
                .push(event);
        }
        for peer_events in events_by_peer.values_mut() {
            peer_events.sort_by_key(retry_replay_order);
        }

        let runtime = Arc::new(runtime);
        let plan = plan.map(Arc::new);
        let peer_replays = events_by_peer.into_iter().filter_map(|(deployment_id, peer_events)| {
            let peer = runtime.state.peers.get(&deployment_id)?.clone();
            if deployment_id == runtime.local_peer.deployment_id
                || same_identity_endpoint(&peer.endpoint, &runtime.local_peer.endpoint)
            {
                return None;
            }
            let runtime = Arc::clone(&runtime);
            let plan = plan.as_ref().map(Arc::clone);
            Some(async move {
                let mut settled = 0usize;
                let mut failures = 0usize;
                let transport = match PeerTransport::for_replay(
                    host,
                    &peer,
                    &runtime.state.service_account_access_key,
                    &runtime.service_account_secret_key,
                )
                .await
                {
                    Ok(transport) => transport,
                    Err(err) => {
                        // Record the attempt so backoff advances for an unreachable
                        // peer instead of re-dialing it every tick.
                        for event in &peer_events {
                            enqueue_site_replication_retry_event(host, &peer, &event.path, &err).await;
                        }
                        return (0, peer_events.len());
                    }
                };
                for event in peer_events {
                    let Some(action) = classify_site_replication_retry_event(&event) else {
                        continue;
                    };
                    match drain_one_site_replication_retry_event(
                        host,
                        &runtime,
                        &peer,
                        &transport,
                        &event,
                        action,
                        plan.as_deref(),
                    )
                    .await
                    {
                        Ok(true) => settled += 1,
                        Ok(false) => {}
                        Err(_) => failures += 1,
                    }
                }
                (settled, failures)
            })
        });

        let mut settled = 0usize;
        let mut failures = 0usize;
        let replay_results = stream::iter(peer_replays)
            .buffer_unordered(SITE_REPLICATION_RETRY_DRAIN_PEER_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        for (peer_settled, peer_failures) in replay_results {
            settled += peer_settled;
            failures += peer_failures;
        }

        if settled > 0 || failures > 0 {
            info!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "retry_drain_settled",
                settled,
                failures,
                "admin site replication state"
            );
        }
        Ok(())
    })
}

/// Deliver a committed topology to one peer, using the same deployment and
/// current-connection checks as durable replay. The generation and records
/// come from the same commit. A failed or superseded delivery leaves its
/// pre-committed retry event in place.
pub fn deliver_committed_peer_edit<'a>(
    host: &'static dyn SiteReplicationHost,
    origin: &'a str,
    generation: u64,
    peer: &'a PeerInfo,
    records: &'a [PeerInfo],
    access_key: &'a str,
    secret_key: &'a str,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let transport = PeerTransport::for_replay(host, peer, access_key, secret_key).await?;
        let path = peer_edit_path_with_fence(Some(origin), generation);
        for record in records {
            let body = serde_json::to_value(record)
                .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "serialize peer edit failed"))?;
            if !send_retry_request_if_peer_current(host, peer, &transport, &path, access_key, secret_key, body).await? {
                return Ok(false);
            }
        }
        dequeue_site_replication_retry_event_for_generation(host, peer, SITE_REPLICATION_PEER_EDIT_PATH, Some(generation)).await;
        Ok(true)
    })
}

/// Replay one retry event against its peer. Returns `Ok(true)` when the
/// event was settled (delivered, or provably stale), `Ok(false)` when it was
/// skipped, and `Err` after a failed delivery (already re-queued with an
/// incremented retry count).
pub fn drain_one_site_replication_retry_event<'a>(
    host: &'static dyn SiteReplicationHost,
    runtime: &'a SiteReplicationRuntime,
    peer: &'a PeerInfo,
    transport: &'a PeerTransport,
    event: &'a SiteReplicationRetryEvent,
    action: RetryDrainAction,
    plan: Option<&'a SiteReplicationBootstrapPlan>,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let access_key = &runtime.state.service_account_access_key;
        let secret_key = &runtime.service_account_secret_key;
        match action.clone() {
            RetryDrainAction::IamSnapshot
            | RetryDrainAction::BucketMetadataSnapshot
            | RetryDrainAction::BucketsSnapshot { .. } => {
                let Some(plan) = plan else {
                    return Ok(false);
                };
                // Replay recorded IAM deletion bodies BEFORE the snapshot: an
                // entity deleted and later recreated locally is restored by the
                // snapshot that follows, so the replay can never end below the
                // current local state (backlog#2071).
                let is_iam = matches!(action, RetryDrainAction::IamSnapshot);
                let mut replayed_record_ids = Vec::new();
                let mut refused_deletions = Vec::new();
                if is_iam {
                    for record in iam_deletion_replays_for_peer(&runtime.state, peer) {
                        let Ok(item) = serde_json::from_value::<SRIAMItem>(record.item.clone()) else {
                            drop_corrupt_iam_deletion_replay(host, peer, &record.id).await;
                            continue;
                        };
                        match send_retry_task_if_peer_current(
                            host,
                            peer,
                            &SiteReplicationRepairTask::Iam(&item),
                            transport,
                            access_key,
                            secret_key,
                        )
                        .await
                        {
                            Ok(true) => replayed_record_ids.push(record.id),
                            Ok(false) => return Ok(false),
                            // The peer may still refer to the entity, as with a policy that was
                            // replaced before it was deleted. The snapshot moves the reference.
                            Err(err) if peer_answered_request(&err.to_string()) => refused_deletions.push((record.id, item)),
                            Err(err) => {
                                enqueue_site_replication_retry_event(host, peer, &event.path, &err).await;
                                return Err(err);
                            }
                        }
                    }
                }
                let mut current_snapshot = RetrySnapshot::from_plan(&action, plan).expect("snapshot action has a snapshot");
                let mut replay = current_snapshot.clone();
                for _ in 0..SITE_REPLICATION_RETRY_SNAPSHOT_STABILITY_ATTEMPTS {
                    let current_fingerprint = current_snapshot.fingerprint()?;
                    match replay.send(host, peer, transport, access_key, secret_key).await {
                        Ok(true) => {}
                        Ok(false) => return Ok(false),
                        Err(err) => {
                            enqueue_site_replication_retry_event(host, peer, &event.path, &err).await;
                            return Err(err);
                        }
                    }
                    if !refused_deletions.is_empty() {
                        for (record_id, item) in std::mem::take(&mut refused_deletions) {
                            let task = SiteReplicationRepairTask::Iam(&item);
                            match send_retry_task_if_peer_current(host, peer, &task, transport, access_key, secret_key).await {
                                Ok(true) => replayed_record_ids.push(record_id),
                                Ok(false) => return Ok(false),
                                Err(err) => {
                                    enqueue_site_replication_retry_event(host, peer, &event.path, &err).await;
                                    return Err(err);
                                }
                            }
                        }
                        // A snapshot has to follow the last deletion, see above.
                        continue;
                    }
                    let fresh_info = build_sr_info(host, &runtime.state, &runtime.local_peer).await?;
                    let fresh_plan = retry_snapshot_plan(fresh_info, &build_sr_iam_credentials(host).await?)?;
                    let unread = fresh_plan.unreadable_buckets.iter().find(|bucket| match &action {
                        RetryDrainAction::IamSnapshot => false,
                        RetryDrainAction::BucketsSnapshot { buckets: Some(owed) } => owed.contains(*bucket),
                        _ => true,
                    });
                    if let Some(bucket) = unread {
                        // What could not be read was not sent either, and must not look removed. Counting
                        // the attempt keeps every pass from sending all other buckets again.
                        let err = S3Error::with_message(
                            S3ErrorCode::InternalError,
                            format!("{SITE_REPLICATION_RETRY_UNREADABLE_BUCKET_ERROR}: {bucket}"),
                        );
                        enqueue_site_replication_retry_event(host, peer, &event.path, &err).await;
                        return Err(err);
                    }
                    let fresh_snapshot = RetrySnapshot::from_plan(&action, &fresh_plan).expect("snapshot action has a snapshot");
                    if fresh_snapshot.fingerprint()? == current_fingerprint {
                        if is_iam {
                            settle_replayed_site_replication_iam_retry_event(host, peer, event, replayed_record_ids).await;
                            return Ok(true);
                        }
                        return Ok(dequeue_observed_site_replication_retry_event(host, peer, event).await);
                    }
                    replay = RetrySnapshot::replay_after_change(&current_snapshot, &fresh_snapshot, OffsetDateTime::now_utc());
                    current_snapshot = fresh_snapshot;
                }
                Ok(false)
            }
            RetryDrainAction::BucketOpReplay { operation, bucket } => {
                let Some(plan) = plan else {
                    return Ok(false);
                };
                if plan.unreadable_buckets.contains(&bucket) {
                    return Ok(false);
                }
                // Replay from the CURRENT plan, never the recorded path: the
                // recorded query can carry an expired one-shot bootstrap token or
                // a stale createdAt.
                let tasks = match bucket_op_retry_replay_tasks(plan, &operation, &bucket) {
                    Ok(tasks) => tasks,
                    Err(err) => {
                        enqueue_site_replication_retry_event(host, peer, &event.path, &err).await;
                        return Err(err);
                    }
                };
                if tasks.is_empty() {
                    // The bucket left the plan (deleted, or replication no longer
                    // configured): the recorded intent is stale, settle it.
                    return Ok(dequeue_observed_site_replication_retry_event(host, peer, event).await);
                }
                for task in &tasks {
                    match send_retry_task_if_peer_current(host, peer, task, transport, access_key, secret_key).await {
                        Ok(true) => {}
                        Ok(false) => return Ok(false),
                        Err(err) => {
                            enqueue_site_replication_retry_event(host, peer, &event.path, &err).await;
                            return Err(err);
                        }
                    }
                }
                // A completed make includes configuration. Acknowledge only the
                // companion rows seen before sending, in the same state write.
                let covered = if operation == SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING {
                    observed_bucket_configurations(&runtime.state.retry_queue, peer, &bucket)
                } else {
                    Vec::new()
                };
                Ok(dequeue_observed_replay(host, peer, event, covered).await)
            }
            RetryDrainAction::BucketDeleteReplay { bucket } => {
                // Sent also if a bucket of this name exists here again. The peer still has the old one
                // then, with its policy, and the creation alone does not replace it.
                let existing = host.get_bucket_info(&bucket).await?;
                if let Some(existing) = &existing
                    && !bucket_was_created_after(existing, &event.path)
                {
                    // The deletion is recorded before it is carried out. Here it is still under way, or it
                    // failed and this site keeps the bucket.
                    let abandoned = event
                        .updated_at
                        .is_none_or(|recorded| recorded + BUCKET_DELETE_INTENT_ABANDONED_AFTER < OffsetDateTime::now_utc());
                    if abandoned {
                        // Also if the deletion was carried out and a peer that missed it has made the bucket again.
                        warn!(
                            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                            peer = %peer.endpoint,
                            bucket = %bucket,
                            result = "bucket_delete_replay_abandoned",
                            "admin site replication state"
                        );
                    }
                    return Ok(abandoned && dequeue_observed_site_replication_retry_event(host, peer, event).await);
                }
                match send_retry_request_if_peer_current(
                    host,
                    peer,
                    transport,
                    &replayed_bucket_delete_path(&event.path, existing.as_ref().and_then(|bucket| bucket.created)),
                    access_key,
                    secret_key,
                    serde_json::json!({}),
                )
                .await
                {
                    Ok(true) => {}
                    Ok(false) => return Ok(false),
                    Err(err) if err.to_string().contains("NoSuchBucket") => {}
                    // Objects of the new bucket have reached the old one on the peer, which goes on as the new one. What
                    // is left of the old one are the settings that the new one does not have.
                    Err(err) if err.to_string().contains("BucketNotEmpty") && existing.is_some() => {
                        let created = existing.and_then(|bucket| bucket.created);
                        let (Some(plan), Some(created)) = (plan, created) else {
                            return Ok(false);
                        };
                        if plan.unreadable_buckets.contains(&bucket) {
                            return Ok(false);
                        }
                        let replicate_ilm_expiry = site_replication_state_replicates_ilm_expiry(&runtime.state);
                        for item in absent_bucket_config_items(plan, &bucket, created, replicate_ilm_expiry) {
                            let task = SiteReplicationRepairTask::BucketMetadata(&item);
                            match send_retry_task_if_peer_current(host, peer, &task, transport, access_key, secret_key).await {
                                Ok(true) => {}
                                Ok(false) => return Ok(false),
                                Err(err) => {
                                    enqueue_site_replication_retry_event(host, peer, &event.path, &err).await;
                                    return Err(err);
                                }
                            }
                        }
                        return Ok(dequeue_observed_site_replication_retry_event(host, peer, event).await);
                    }
                    Err(err) => {
                        enqueue_site_replication_retry_event(host, peer, &event.path, &err).await;
                        return Err(err);
                    }
                }
                if host.get_bucket_info(&bucket).await?.is_none() {
                    return Ok(dequeue_observed_site_replication_retry_event(host, peer, event).await);
                }
                // The delete has overtaken a creation of the same name. Owe the peer the bucket in the same
                // write that settles the delete.
                let (owed_peer, observed) = (peer.clone(), event.clone());
                let make_path = make_with_versioning_bucket_op_path(&bucket, None, false);
                let queued_path = make_path.clone();
                update_site_replication_state(host, move |state| {
                    if state.peers.contains_key(&owed_peer.deployment_id) {
                        settle_observed_site_replication_retry_event(&mut state.retry_queue, &owed_peer, &observed);
                        upsert_site_replication_retry_event(
                            &mut state.retry_queue,
                            &owed_peer,
                            &queued_path,
                            "bucket was created again after its deletion",
                            None,
                        )?;
                    }
                    Ok(())
                })
                .await?;
                // Until then the peer refuses every write to the bucket, so do not wait for the next pass.
                let tasks = plan
                    .filter(|plan| !plan.unreadable_buckets.contains(&bucket))
                    .and_then(|plan| {
                        bucket_op_retry_replay_tasks(plan, SITE_REPLICATION_BUCKET_OP_MAKE_WITH_VERSIONING, &bucket).ok()
                    })
                    .unwrap_or_default();
                for task in &tasks {
                    if !matches!(
                        send_retry_task_if_peer_current(host, peer, task, transport, access_key, secret_key).await,
                        Ok(true)
                    ) {
                        return Ok(true);
                    }
                }
                if !tasks.is_empty() {
                    dequeue_site_replication_retry_event(host, peer, &make_path).await;
                }
                Ok(true)
            }
            RetryDrainAction::PeerEdit => {
                // The recorded generation is stale by definition — the receiver
                // fences it. Allocate a fresh generation and re-send the current
                // peer records (a superset of the failed body; the receiver
                // upserts), all inside one state transaction so the fence and the
                // bodies agree.
                let target_id = peer.deployment_id.clone();
                let (generation, bodies) = update_site_replication_state(host, move |state| {
                    if !state.peers.contains_key(&target_id) {
                        return Ok((None, Vec::new()));
                    }
                    Ok((Some(next_peer_edit_generation(state)), state.peers.values().cloned().collect::<Vec<_>>()))
                })
                .await?;
                let Some(generation) = generation else {
                    // Peer left between the snapshot and now; the queue entry was
                    // already pruned by remove_sites.
                    return Ok(false);
                };
                let local_deployment_id = Some(runtime.local_peer.deployment_id.as_str()).filter(|id| !id.is_empty());
                let edit_path = peer_edit_path_with_fence(local_deployment_id, generation);
                let delivery_fence = local_deployment_id.is_some().then_some(generation);
                for body in &bodies {
                    let body = serde_json::to_value(body).map_err(|err| {
                        S3Error::with_message(S3ErrorCode::InternalError, format!("serialize retry peer edit failed: {err}"))
                    })?;
                    match send_retry_request_if_peer_current(host, peer, transport, &edit_path, access_key, secret_key, body)
                        .await
                    {
                        Ok(true) => {}
                        Ok(false) => return Ok(false),
                        Err(err) => {
                            enqueue_site_replication_retry_event_for_generation(
                                host,
                                peer,
                                SITE_REPLICATION_PEER_EDIT_PATH,
                                &err,
                                delivery_fence,
                            )
                            .await;
                            return Err(err);
                        }
                    }
                }
                dequeue_site_replication_retry_event_for_generation(host, peer, SITE_REPLICATION_PEER_EDIT_PATH, delivery_fence)
                    .await;
                Ok(true)
            }
        }
    })
}

/// Remove a retry event for (peer, path) from the queue on successful delivery.
/// This is a no-op (load + no-op persist skipped) when no matching entry exists,
/// avoiding unnecessary I/O on the common path.
pub fn dequeue_site_replication_retry_event<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    path: &'a str,
) -> BoxFuture<'a, ()> {
    dequeue_site_replication_retry_event_for_generation(host, peer, path, None)
}

pub fn dequeue_observed_site_replication_retry_event<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    observed: &'a SiteReplicationRetryEvent,
) -> BoxFuture<'a, bool> {
    dequeue_observed_replay(host, peer, observed, Vec::new())
}

fn dequeue_observed_replay<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    observed: &'a SiteReplicationRetryEvent,
    covered: Vec<SiteReplicationRetryEvent>,
) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        let result = async {
            let mut probe = load_site_replication_state(host).await?;
            if settle_observed_site_replication_retry_event(&mut probe.retry_queue, peer, observed) == 0 {
                return Ok(false);
            }
            let peer_owned = peer.clone();
            let observed_owned = observed.clone();
            update_site_replication_state(host, move |state| {
                Ok(settle_observed_replay(&mut state.retry_queue, &peer_owned, &observed_owned, &covered))
            })
            .await
        }
        .await;

        match result {
            Ok(settled) => settled,
            Err(err) => {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "retry_event_dequeue_failed",
                    peer = %peer.endpoint,
                    deployment_id = %peer.deployment_id,
                    path = %observed.path,
                    error = ?err,
                    "failed to dequeue observed site replication retry event"
                );
                false
            }
        }
    })
}

pub fn dequeue_site_replication_retry_event_for_generation<'a>(
    host: &'static dyn SiteReplicationHost,
    peer: &'a PeerInfo,
    path: &'a str,
    generation: Option<u64>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let result = async {
            // Fast path: this sits on every successful hook broadcast, so probe
            // with a plain read first and only enter the locked RMW on a hit
            // (the transaction re-checks under the lock).
            let mut probe = load_site_replication_state(host).await?;
            if settle_site_replication_retry_events(&mut probe.retry_queue, peer, path, generation) == 0 {
                return Ok(());
            }
            let peer_owned = peer.clone();
            let path_owned = path.to_string();
            update_site_replication_state(host, move |state| {
                settle_site_replication_retry_events(&mut state.retry_queue, &peer_owned, &path_owned, generation);
                Ok(())
            })
            .await?;
            Ok::<_, S3Error>(())
        }
        .await;

        if let Err(err) = result {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                peer = %peer.endpoint,
                deployment_id = %peer.deployment_id,
                path,
                error = ?err,
                "failed to dequeue site replication retry event"
            );
        }
    })
}

#[cfg(test)]
#[tokio::test]
#[serial_test::serial]
async fn retry_transport_peer_edit_defers_an_old_registration_and_sends_after_unlock() {
    use crate::tests::{RETRY_CONFIG, TEST_HOST, retry_config, retry_peer, spawn_reached_probe_peer};
    use std::sync::atomic::Ordering;

    let (old_endpoint, old_reached, old_server) = spawn_reached_probe_peer().await;
    let (endpoint, reached, server) = spawn_reached_probe_peer().await;
    let peer = retry_peer();
    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        let stale = RETRY_CONFIG
            .scope(retry_config(&peer, &old_endpoint, 1), PeerTransport::for_runtime_peer(&TEST_HOST, &peer))
            .await
            .expect("first registration");
        let mut current = retry_config(&peer, &endpoint, 2);
        current.edit_received = Some(reached.clone());
        RETRY_CONFIG
            .scope(current, async {
                let fresh = PeerTransport::for_runtime_peer(&TEST_HOST, &peer)
                    .await
                    .expect("updated registration");
                for (transport, expected) in [(&stale, false), (&fresh, true)] {
                    let sent = send_retry_request_if_peer_current(
                        &TEST_HOST,
                        &peer,
                        transport,
                        SITE_REPLICATION_PEER_EDIT_PATH,
                        "test-access",
                        "test-secret",
                        serde_json::json!({}),
                    )
                    .await
                    .expect("check registration before edit");
                    assert_eq!(sent, expected);
                    assert_eq!(reached.load(Ordering::SeqCst), sent);
                    assert!(!old_reached.load(Ordering::SeqCst));
                }
            })
            .await;
    })
    .await;
    old_server.abort();
    server.abort();
}
