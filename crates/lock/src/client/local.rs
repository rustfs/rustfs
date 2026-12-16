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

use parking_lot::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::collections::{HashMap, VecDeque};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::sys::{LockClock as _, LockInstant, LockRuntime};
use crate::{
    CACHE_FENCE_SHARD_COUNT, CacheFenceStamp, FastLockGuard, GlobalLockManager, LockClient, LockId, LockInfo, LockManager,
    LockPriority, LockRequest, LockResponse, LockStats, LockStatus, LockType, ObjectKey, ObjectLockInfo, Result,
    types::cache_fence_shard_index,
};

/// Default shard count for guard storage (must be power of 2)
const DEFAULT_GUARD_SHARD_COUNT: usize = 64;
/// Default interval for reaping expired local lease guards.
/// Kept independent of `fast_lock::CLEANUP_INTERVAL` (which sweeps idle state pools)
/// so expired leases are released promptly even when the cluster is quiescent.
pub(crate) const DEFAULT_LEASE_REAPER_INTERVAL: Duration = Duration::from_millis(200);
/// How long an explicitly released or cancelled `LockId` stays tombstoned in its
/// guard shard so late-arriving retransmitted `Lock` / `LockBatch` RPCs (for
/// example from Linux TCP exponential RTO backoff after a partition heals) are
/// rejected instead of installing orphaned zombie locks.
///
/// Sized to `330s` — strictly longer than `SIGNATURE_VALID_DURATION` (`300s`) in
/// `http_auth` plus a `30s` safety margin — and paired with the fail-closed
/// inbound `signed_at` freshness bound in `NodeService::{handle_lock,handle_lock_batch}`
/// so a delayed `Lock` RPC cannot be granted after its cancellation tombstone
/// could have expired.
pub const CANCELLED_LOCK_TOMBSTONE_TTL: Duration = Duration::from_secs(330);
/// Per-shard capacity bound for tombstones created when `release` arrives for a
/// `LockId` that is not currently held (speculative cancellation arriving ahead
/// of a delayed `Lock` RPC). Kept isolated from steady-state held releases so
/// hot bucket traffic cannot evict cancelled-before-arrival tombstones.
///
/// Sizing: across 64 guard shards, `16_384` entries/shard holds up to `1_048_576`
/// cancelled-before-arrival `LockId`s over the 330s tombstone/auth window (~3,177
/// speculative cancellations/sec sustained on this voter) while capping worst-case
/// memory under partition storms.
const MAX_CANCELLED_ABSENT_TOMBSTONES_PER_SHARD: usize = 16_384;
/// Per-shard capacity bound for tombstones created when `release` removes a
/// currently held guard (guards against duplicate/replayed `Lock` frames while
/// bounding memory under high lock turnover).
///
/// Sizing: across 64 guard shards, `8_192` entries/shard holds up to `524_288`
/// recently released `LockId`s over the 330s tombstone/auth window (~1,588 steady
/// releases/sec sustained on this voter) without competing for slots with
/// `cancelled_absent_tombstones`.
const MAX_RELEASED_TOMBSTONES_PER_SHARD: usize = 8_192;
const EVENT_NAMESPACE_LOCK_ACQUIRE: &str = "namespace_lock_acquire";
const EVENT_NAMESPACE_LOCK_RELEASE: &str = "namespace_lock_release";
const EVENT_LOCK_GUARD_RECLAIMED: &str = "lock_guard_reclaimed";
const EVENT_LOCK_CANCELLED_ID_REJECTED: &str = "lock_cancelled_id_rejected";
const LOG_COMPONENT_LOCK: &str = "lock";
const LOG_SUBSYSTEM_NAMESPACE: &str = "namespace";

type GuardShard = Arc<GuardRegistry>;
type GuardStorage = Arc<Vec<GuardShard>>;

/// Bounded FIFO + TTL tombstone cache for cancelled or released `LockId`s.
///
/// Every insertion uses the same constant TTL, so expiration timestamps in
/// `order` are monotonically non-decreasing: TTL pruning pops only from the
/// front in amortized O(1) without scanning live entries, and capacity eviction
/// drops the oldest entry in O(1).
#[derive(Debug, Default)]
struct TombstoneCache {
    deadlines: HashMap<LockId, LockInstant>,
    order: VecDeque<(LockId, LockInstant)>,
}

impl TombstoneCache {
    fn contains_live(&self, lock_id: &LockId, now: LockInstant) -> bool {
        self.deadlines.get(lock_id).is_some_and(|&expires_at| expires_at > now)
    }

    fn sweep_due(&self, now: LockInstant) -> bool {
        self.order.front().is_some_and(|(_, expires_at)| *expires_at <= now)
    }

    fn prune_expired(&mut self, now: LockInstant) {
        while let Some((_, expires_at)) = self.order.front() {
            if *expires_at > now {
                break;
            }
            if let Some((lock_id, popped_expiry)) = self.order.pop_front()
                && self.deadlines.get(&lock_id).is_some_and(|&current| current == popped_expiry)
            {
                self.deadlines.remove(&lock_id);
            }
        }
    }

    fn insert(&mut self, lock_id: LockId, now: LockInstant, ttl: Duration, max_capacity: usize) {
        if max_capacity == 0 {
            return;
        }
        self.prune_expired(now);
        let expires_at = now.checked_add(ttl).unwrap_or(now);
        if self.deadlines.get(&lock_id).is_some_and(|&existing| existing >= expires_at) {
            return;
        }
        if !self.deadlines.contains_key(&lock_id) {
            while self.deadlines.len() >= max_capacity {
                let Some((oldest_id, oldest_expiry)) = self.order.pop_front() else {
                    self.deadlines.clear();
                    break;
                };
                if self
                    .deadlines
                    .get(&oldest_id)
                    .is_some_and(|&current| current == oldest_expiry)
                {
                    self.deadlines.remove(&oldest_id);
                }
            }
        }
        self.deadlines.insert(lock_id.clone(), expires_at);
        self.order.push_back((lock_id, expires_at));
        if self.order.len() > max_capacity.saturating_mul(2) {
            self.order
                .retain(|(id, expiry)| self.deadlines.get(id).is_some_and(|&current| current == *expiry));
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.deadlines.len()
    }
}

#[derive(Debug, Default)]
struct GuardRegistryState {
    entries: HashMap<LockId, LocalGuardEntry>,
    // A lower bound on every registered lease deadline. Removal and refresh
    // may leave it early, so a due sweep recomputes it from the surviving leases.
    next_expiry: Option<LockInstant>,
    // Tombstones for `LockId`s explicitly released while absent (e.g. speculative
    // cleanup arriving before a delayed/retransmitted `Lock` RPC).
    cancelled_absent_tombstones: TombstoneCache,
    // Tombstones for `LockId`s explicitly released while held (guards against
    // duplicate replays without competing for capacity with absent tombstones).
    released_tombstones: TombstoneCache,
    #[cfg(test)]
    expiry_scans: usize,
}

impl GuardRegistryState {
    fn insert(&mut self, lock_id: LockId, entry: LocalGuardEntry) -> Option<LocalGuardEntry> {
        self.next_expiry = Some(
            self.next_expiry
                .map_or(entry.deadline, |deadline| deadline.min(entry.deadline)),
        );
        self.entries.insert(lock_id, entry)
    }

    fn remove(&mut self, lock_id: &LockId) -> Option<LocalGuardEntry> {
        let entry = self.entries.remove(lock_id);
        if self.entries.is_empty() {
            self.next_expiry = None;
        }
        entry
    }

    fn remove_entry(&mut self, lock_id: &LockId) -> Option<(LockId, LocalGuardEntry)> {
        let entry = self.entries.remove_entry(lock_id);
        if self.entries.is_empty() {
            self.next_expiry = None;
        }
        entry
    }

    fn record_cancelled_absent_tombstone(&mut self, lock_id: LockId, now: LockInstant) {
        self.cancelled_absent_tombstones.insert(
            lock_id,
            now,
            CANCELLED_LOCK_TOMBSTONE_TTL,
            MAX_CANCELLED_ABSENT_TOMBSTONES_PER_SHARD,
        );
    }

    fn record_released_tombstone(&mut self, lock_id: LockId, now: LockInstant) {
        self.released_tombstones
            .insert(lock_id, now, CANCELLED_LOCK_TOMBSTONE_TTL, MAX_RELEASED_TOMBSTONES_PER_SHARD);
    }

    fn is_lock_id_tombstoned(&self, lock_id: &LockId, now: LockInstant) -> bool {
        self.cancelled_absent_tombstones.contains_live(lock_id, now) || self.released_tombstones.contains_live(lock_id, now)
    }

    #[cfg(test)]
    fn tombstone_sweep_due(&self) -> bool {
        self.tombstone_sweep_due_at(LockRuntime::default().now_instant())
    }

    fn tombstone_sweep_due_at(&self, now: LockInstant) -> bool {
        self.cancelled_absent_tombstones.sweep_due(now) || self.released_tombstones.sweep_due(now)
    }

    fn prune_expired_tombstones_at(&mut self, now: LockInstant) {
        self.cancelled_absent_tombstones.prune_expired(now);
        self.released_tombstones.prune_expired(now);
    }

    fn refresh(
        &mut self,
        lock_id: &LockId,
        now_sys: SystemTime,
        now_inst: LockInstant,
        is_retired: impl FnOnce(&str, uuid::Uuid) -> bool,
    ) -> bool {
        let Some(entry) = self.entries.get_mut(lock_id) else {
            return false;
        };
        if entry.guard.is_released()
            || entry.is_expired(now_inst)
            || entry
                .owner_incarnation
                .is_some_and(|incarnation| is_retired(entry.guard.owner().as_ref(), incarnation))
        {
            return false;
        }
        entry.refresh(now_sys, now_inst);
        self.next_expiry = Some(
            self.next_expiry
                .map_or(entry.deadline, |deadline| deadline.min(entry.deadline)),
        );
        true
    }

    fn sweep_due(&self, now: LockInstant) -> bool {
        self.next_expiry.is_some_and(|deadline| deadline <= now)
    }

    fn extract_expired(&mut self, now: LockInstant) -> Vec<LocalGuardEntry> {
        if !self.sweep_due(now) {
            return Vec::new();
        }
        #[cfg(test)]
        {
            self.expiry_scans += 1;
        }
        let mut next_expiry: Option<LockInstant> = None;
        let expired = self
            .entries
            .extract_if(|_, entry| {
                if entry.deadline <= now {
                    true
                } else {
                    next_expiry = Some(next_expiry.map_or(entry.deadline, |deadline| deadline.min(entry.deadline)));
                    false
                }
            })
            .map(|(_, entry)| entry)
            .collect();
        self.next_expiry = next_expiry;
        expired
    }

    fn extract_by_owner_incarnation(&mut self, owner: &str, old_incarnation: uuid::Uuid) -> Vec<LocalGuardEntry> {
        if self.entries.is_empty() {
            return Vec::new();
        }
        let mut next_expiry: Option<LockInstant> = None;
        let matching = self
            .entries
            .extract_if(|_, entry| {
                if entry.guard.owner().as_ref().eq_ignore_ascii_case(owner) && entry.owner_incarnation == Some(old_incarnation) {
                    true
                } else {
                    next_expiry = Some(next_expiry.map_or(entry.deadline, |deadline| deadline.min(entry.deadline)));
                    false
                }
            })
            .map(|(_, entry)| entry)
            .collect();
        self.next_expiry = next_expiry;
        matching
    }

    fn extract_by_owner_without_incarnation(&mut self, owner: &str) -> Vec<LocalGuardEntry> {
        if self.entries.is_empty() {
            return Vec::new();
        }
        let mut next_expiry: Option<LockInstant> = None;
        let matching = self
            .entries
            .extract_if(|_, entry| {
                if entry.guard.owner().as_ref().eq_ignore_ascii_case(owner) && entry.owner_incarnation.is_none() {
                    true
                } else {
                    next_expiry = Some(next_expiry.map_or(entry.deadline, |deadline| deadline.min(entry.deadline)));
                    false
                }
            })
            .map(|(_, entry)| entry)
            .collect();
        self.next_expiry = next_expiry;
        matching
    }

    fn has_retired_owner_guard_for_resource(
        &self,
        resource: &crate::ObjectKey,
        owner: &str,
        retired_incarnations: &[uuid::Uuid],
    ) -> bool {
        if self.entries.is_empty() || retired_incarnations.is_empty() {
            return false;
        }
        self.entries.values().any(|entry| {
            entry.guard.key() == resource
                && entry.guard.owner().as_ref().eq_ignore_ascii_case(owner)
                && entry
                    .owner_incarnation
                    .is_some_and(|incarnation| retired_incarnations.contains(&incarnation))
        })
    }

    fn extract_retired_owner_guards_for_resource(
        &mut self,
        resource: &crate::ObjectKey,
        owner: &str,
        retired_incarnations: &[uuid::Uuid],
    ) -> Vec<LocalGuardEntry> {
        if self.entries.is_empty() || retired_incarnations.is_empty() {
            return Vec::new();
        }
        let mut next_expiry: Option<LockInstant> = None;
        let matching = self
            .entries
            .extract_if(|_, entry| {
                if entry.guard.key() == resource
                    && entry.guard.owner().as_ref().eq_ignore_ascii_case(owner)
                    && entry
                        .owner_incarnation
                        .is_some_and(|incarnation| retired_incarnations.contains(&incarnation))
                {
                    true
                } else {
                    next_expiry = Some(next_expiry.map_or(entry.deadline, |deadline| deadline.min(entry.deadline)));
                    false
                }
            })
            .map(|(_, entry)| entry)
            .collect();
        self.next_expiry = next_expiry;
        matching
    }
}

const MAX_RETIRED_INCARNATIONS_PER_OWNER: usize = 64;

#[derive(Debug, Default)]
struct OwnerIncarnationState {
    retired: Vec<uuid::Uuid>,
    active: Option<(uuid::Uuid, Option<i64>)>,
}

impl OwnerIncarnationState {
    fn push_retired(&mut self, incarnation: uuid::Uuid) {
        if !self.retired.contains(&incarnation) {
            if self.retired.len() >= MAX_RETIRED_INCARNATIONS_PER_OWNER {
                self.retired.remove(0);
            }
            self.retired.push(incarnation);
        }
    }
}

static LIVE_GUARD_STORAGES: std::sync::LazyLock<parking_lot::Mutex<Vec<std::sync::Weak<Vec<GuardShard>>>>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(Vec::new()));

static OWNER_INCARNATION_STATE: std::sync::LazyLock<RwLock<HashMap<String, OwnerIncarnationState>>> =
    std::sync::LazyLock::new(|| RwLock::new(HashMap::new()));

fn normalize_incarnation_owner(owner: &str) -> String {
    owner.trim().to_ascii_lowercase()
}

/// Synchronously mark `(owner, old_incarnation)` as retired so in-flight or late
/// lock requests from a restarted peer's previous incarnation cannot be admitted
/// or refreshed, without disturbing locks granted to the peer's newer incarnation.
pub fn retire_local_owner_incarnation(owner: &str, old_incarnation: uuid::Uuid) {
    let key = normalize_incarnation_owner(owner);
    if key.is_empty() {
        return;
    }
    let mut states = OWNER_INCARNATION_STATE.write();
    let state = states.entry(key).or_default();
    state.push_retired(old_incarnation);
    if state.active.is_some_and(|(active_id, _)| active_id == old_incarnation) {
        state.active = None;
    }
}

#[derive(PartialEq, Eq)]
enum OwnerIncarnationStatus {
    Retired,
    NoActiveOwner,
    ActiveOwnerKnown,
}

fn owner_incarnation_status(
    states: &RwLock<HashMap<String, OwnerIncarnationState>>,
    owner: &str,
    incarnation: uuid::Uuid,
) -> OwnerIncarnationStatus {
    let key = normalize_incarnation_owner(owner);
    let states = states.read();
    match states.get(&key) {
        Some(state) if state.retired.contains(&incarnation) => OwnerIncarnationStatus::Retired,
        Some(state) if state.active.is_some() => OwnerIncarnationStatus::ActiveOwnerKnown,
        _ => OwnerIncarnationStatus::NoActiveOwner,
    }
}

/// Check whether `(owner, incarnation)` has already been retired without
/// promoting `incarnation` or disturbing any active incarnation.
pub fn is_local_owner_incarnation_retired(owner: &str, incarnation: uuid::Uuid) -> bool {
    !incarnation.is_nil()
        && owner_incarnation_status(&OWNER_INCARNATION_STATE, owner, incarnation) == OwnerIncarnationStatus::Retired
}

enum InboundLockIncarnationCheck {
    Allowed { retired_to_reclaim: Vec<uuid::Uuid> },
    RejectedRetired,
}

fn check_owner_incarnation_for_lock_admission(owner: &str, incarnation: uuid::Uuid) -> InboundLockIncarnationCheck {
    if incarnation.is_nil() {
        return InboundLockIncarnationCheck::Allowed {
            retired_to_reclaim: Vec::new(),
        };
    }
    let key = normalize_incarnation_owner(owner);
    if key.is_empty() {
        return InboundLockIncarnationCheck::Allowed {
            retired_to_reclaim: Vec::new(),
        };
    }
    let states = OWNER_INCARNATION_STATE.read();
    let Some(state) = states.get(&key) else {
        return InboundLockIncarnationCheck::Allowed {
            retired_to_reclaim: Vec::new(),
        };
    };
    if state.retired.contains(&incarnation) {
        return InboundLockIncarnationCheck::RejectedRetired;
    }
    // Only the active incarnation (or an admitted incarnation when no active
    // incarnation is pinned) may reclaim already-retired guards for this owner.
    // An unseen non-active incarnation fails closed without reclaiming guards.
    if state.active.is_some_and(|(active_id, _)| active_id != incarnation) {
        return InboundLockIncarnationCheck::Allowed {
            retired_to_reclaim: Vec::new(),
        };
    }
    InboundLockIncarnationCheck::Allowed {
        retired_to_reclaim: state.retired.clone(),
    }
}

/// Synchronously promote a cryptographically authenticated peer `new_incarnation`
/// (proven via HMAC boot-epoch challenge/response) as `owner`'s active incarnation,
/// retiring the previous active incarnation if it differed.
///
/// Returns `Some(old_incarnation)` when a different previously active incarnation
/// was retired and its local guards should be reclaimed. A retired incarnation is
/// never un-retired.
pub fn promote_authenticated_owner_incarnation(owner: &str, new_incarnation: uuid::Uuid) -> Option<uuid::Uuid> {
    if new_incarnation.is_nil() {
        return None;
    }
    let key = normalize_incarnation_owner(owner);
    if key.is_empty() {
        return None;
    }
    let mut states = OWNER_INCARNATION_STATE.write();
    let state = states.entry(key).or_default();
    if state.retired.contains(&new_incarnation) {
        return None;
    }
    match state.active {
        Some((active_id, _)) if active_id == new_incarnation => None,
        Some((old_id, _)) => {
            state.push_retired(old_id);
            state.active = Some((new_incarnation, None));
            Some(old_id)
        }
        None => {
            state.active = Some((new_incarnation, None));
            None
        }
    }
}

/// Reclaim local guards belonging to stale incarnations of `owner` after
/// [`promote_authenticated_owner_incarnation`] cryptographically proved
/// `new_incarnation`.
///
/// Sweeps retired incarnations and orphaned guards registered before the first
/// active owner was known. A different, unconfirmed epoch may be a later restart.
pub async fn reclaim_stale_local_guards_for_authenticated_incarnation(
    owner: &str,
    new_incarnation: uuid::Uuid,
    retired_active: Option<uuid::Uuid>,
) -> (usize, Vec<uuid::Uuid>) {
    if new_incarnation.is_nil() {
        return (0, Vec::new());
    }
    let key = normalize_incarnation_owner(owner);
    if key.is_empty() {
        return (0, Vec::new());
    }

    let mut stale_incarnations = Vec::new();
    if let Some(old_id) = retired_active
        && old_id != new_incarnation
    {
        stale_incarnations.push(old_id);
    }
    for storage in live_guard_storages() {
        for found in collect_other_incarnations_in_storage(&storage, owner, new_incarnation).await {
            if !stale_incarnations.contains(&found) {
                stale_incarnations.push(found);
            }
        }
    }
    if stale_incarnations.is_empty() {
        return (0, Vec::new());
    }

    let confirmed_stale = {
        let mut states = OWNER_INCARNATION_STATE.write();
        let Some(state) = states.get_mut(&key) else {
            return (0, Vec::new());
        };
        let is_still_active = state.active.is_some_and(|(active_id, _)| active_id == new_incarnation);
        let mut confirmed = Vec::with_capacity(stale_incarnations.len());
        for old_id in stale_incarnations {
            if old_id == new_incarnation {
                continue;
            }
            if Some(old_id) == retired_active || is_still_active {
                state.push_retired(old_id);
                confirmed.push(old_id);
            }
        }
        confirmed
    };

    let mut total_reclaimed = 0usize;
    for old_id in &confirmed_stale {
        total_reclaimed = total_reclaimed.saturating_add(reclaim_all_local_guards_for_owner_incarnation(owner, *old_id).await);
    }
    (total_reclaimed, confirmed_stale)
}

/// Synchronously reclaim local guards belonging to stale incarnations of `owner`
/// after [`promote_authenticated_owner_incarnation`] cryptographically proved
/// `new_incarnation`.
///
/// Runs synchronously without requiring an active Tokio runtime handle so
/// authenticated boot-epoch promotions never drop or defer stale-guard reclaim.
pub fn reclaim_stale_local_guards_for_authenticated_incarnation_sync(
    owner: &str,
    new_incarnation: uuid::Uuid,
    retired_active: Option<uuid::Uuid>,
) -> (usize, Vec<uuid::Uuid>) {
    if new_incarnation.is_nil() {
        return (0, Vec::new());
    }
    let key = normalize_incarnation_owner(owner);
    if key.is_empty() {
        return (0, Vec::new());
    }

    let mut stale_incarnations = Vec::new();
    if let Some(old_id) = retired_active
        && old_id != new_incarnation
    {
        stale_incarnations.push(old_id);
    }
    for storage in live_guard_storages() {
        for found in collect_other_incarnations_in_storage_sync(&storage, owner, new_incarnation) {
            if !stale_incarnations.contains(&found) {
                stale_incarnations.push(found);
            }
        }
    }
    if stale_incarnations.is_empty() {
        return (0, Vec::new());
    }

    let confirmed_stale = {
        let mut states = OWNER_INCARNATION_STATE.write();
        let Some(state) = states.get_mut(&key) else {
            return (0, Vec::new());
        };
        let is_still_active = state.active.is_some_and(|(active_id, _)| active_id == new_incarnation);
        let mut confirmed = Vec::with_capacity(stale_incarnations.len());
        for old_id in stale_incarnations {
            if old_id == new_incarnation {
                continue;
            }
            if Some(old_id) == retired_active || is_still_active {
                state.push_retired(old_id);
                confirmed.push(old_id);
            }
        }
        confirmed
    };

    let mut total_reclaimed = 0usize;
    for old_id in &confirmed_stale {
        for storage in live_guard_storages() {
            total_reclaimed = total_reclaimed
                .saturating_add(LocalClient::reclaim_storage_guards_for_owner_incarnation_sync(&storage, owner, *old_id));
        }
    }
    (total_reclaimed, confirmed_stale)
}

fn collect_reclaimable_incarnations(
    guards: &GuardRegistryState,
    owner: &str,
    active_incarnation: uuid::Uuid,
    others: &mut Vec<uuid::Uuid>,
) {
    for entry in guards.entries.values() {
        if let Some(incarnation) = entry.owner_incarnation
            && incarnation != active_incarnation
            && entry.guard.owner().as_ref().eq_ignore_ascii_case(owner)
            && !others.contains(&incarnation)
            && (entry.registered_without_active_owner || is_local_owner_incarnation_retired(owner, incarnation))
        {
            others.push(incarnation);
        }
    }
}

fn collect_other_incarnations_in_storage_sync(
    storage: &GuardStorage,
    owner: &str,
    active_incarnation: uuid::Uuid,
) -> Vec<uuid::Uuid> {
    let mut others = Vec::new();
    for shard in storage.iter() {
        let guards = shard.read_sync();
        collect_reclaimable_incarnations(&guards, owner, active_incarnation, &mut others);
    }
    others
}

async fn collect_other_incarnations_in_storage(
    storage: &GuardStorage,
    owner: &str,
    active_incarnation: uuid::Uuid,
) -> Vec<uuid::Uuid> {
    let mut others = Vec::new();
    for shard in storage.iter() {
        let guards = shard.read().await;
        collect_reclaimable_incarnations(&guards, owner, active_incarnation, &mut others);
    }
    others
}

enum InboundIncarnationTransition {
    NoChange,
    InitializedFirstObservation,
}

/// Observe an authenticated inbound `Lock` / `LockBatch` RPC's `(owner, incarnation)`.
///
/// - Only intended for inbound `Lock` / `LockBatch` admission (never `Refresh`,
///   `Unlock`, or `UnlockBatch`).
/// - Retired incarnations arriving late never disturb the active incarnation
///   (and subsequent admission in `LocalClient::acquire_lock_until` rejects them).
/// - On first observation for `owner` (when no incarnation is active yet, e.g.
///   startup or immediately after explicit retirement), records `incarnation` as
///   active and discovers & reclaims preexisting guards belonging to other
///   incarnations.
/// - Once an active incarnation already exists for `owner`, a different unseen
///   incarnation arriving on an inbound RPC NEVER retires the active incarnation
///   or reclaims its guards based on wall-clock timestamps (whether `signed_at`
///   is missing, older, equal, or later due to clock skew or reordering). Active
///   incarnation promotion stays exclusively on the cryptographically authenticated
///   boot-epoch / capability path ([`promote_authenticated_owner_incarnation`] /
///   [`retire_local_owner_incarnation`]).
///
/// Returns `(reclaimed_guard_count, retired_incarnations)`.
pub async fn observe_inbound_owner_incarnation_and_reclaim(
    owner: &str,
    incarnation: uuid::Uuid,
    signed_at: Option<i64>,
) -> (usize, Vec<uuid::Uuid>) {
    if incarnation.is_nil() {
        return (0, Vec::new());
    }
    let key = normalize_incarnation_owner(owner);
    if key.is_empty() {
        return (0, Vec::new());
    }

    // Fast path under shared read lock for steady-state requests from the active incarnation,
    // late retired incarnations, or unseen different incarnations while an active one exists.
    {
        let states = OWNER_INCARNATION_STATE.read();
        if let Some(state) = states.get(&key) {
            if state.retired.contains(&incarnation) {
                return (0, Vec::new());
            }
            if let Some((active_id, active_ts)) = state.active {
                if active_id != incarnation {
                    return (0, Vec::new());
                }
                if signed_at.is_none() || active_ts.is_some_and(|prev| signed_at.is_some_and(|cur| cur <= prev)) {
                    return (0, Vec::new());
                }
            }
        }
    }

    let transition = {
        let mut states = OWNER_INCARNATION_STATE.write();
        let state = states.entry(key.clone()).or_default();
        if state.retired.contains(&incarnation) {
            InboundIncarnationTransition::NoChange
        } else {
            match state.active {
                Some((active_id, active_ts)) if active_id == incarnation => {
                    if let Some(cur_ts) = signed_at
                        && active_ts.is_none_or(|prev| cur_ts > prev)
                    {
                        state.active = Some((active_id, Some(cur_ts)));
                    }
                    InboundIncarnationTransition::NoChange
                }
                Some(_) => {
                    // Fail closed: never retire or evict a live active incarnation from
                    // unverified inbound wall-clock timestamps (missing, older, equal,
                    // or later skewed seconds).
                    InboundIncarnationTransition::NoChange
                }
                None => {
                    state.active = Some((incarnation, signed_at));
                    InboundIncarnationTransition::InitializedFirstObservation
                }
            }
        }
    };

    match transition {
        InboundIncarnationTransition::NoChange => (0, Vec::new()),
        InboundIncarnationTransition::InitializedFirstObservation => {
            let mut stale_incarnations = Vec::new();
            for storage in live_guard_storages() {
                for found in collect_other_incarnations_in_storage(&storage, owner, incarnation).await {
                    if !stale_incarnations.contains(&found) {
                        stale_incarnations.push(found);
                    }
                }
            }
            if stale_incarnations.is_empty() {
                return (0, Vec::new());
            }
            let confirmed_stale = {
                let mut states = OWNER_INCARNATION_STATE.write();
                let Some(state) = states.get_mut(&key) else {
                    return (0, Vec::new());
                };
                if state.active.is_some_and(|(active_id, _)| active_id == incarnation) {
                    let mut confirmed = Vec::with_capacity(stale_incarnations.len());
                    for old_id in stale_incarnations {
                        if old_id != incarnation {
                            state.push_retired(old_id);
                            confirmed.push(old_id);
                        }
                    }
                    confirmed
                } else {
                    Vec::new()
                }
            };
            let mut total_reclaimed = 0usize;
            for old_id in &confirmed_stale {
                total_reclaimed =
                    total_reclaimed.saturating_add(reclaim_all_local_guards_for_owner_incarnation(owner, *old_id).await);
            }
            (total_reclaimed, confirmed_stale)
        }
    }
}

fn live_guard_storages() -> Vec<GuardStorage> {
    let mut list = LIVE_GUARD_STORAGES.lock();
    let mut upgraded = Vec::with_capacity(list.len());
    list.retain(|weak| {
        if let Some(arc) = weak.upgrade() {
            upgraded.push(arc);
            true
        } else {
            false
        }
    });
    upgraded
}

/// Reclaim already-expired local lock guards (`deadline <= Instant::now()`) across
/// every live `LocalClient` in this process without disturbing unexpired leases
/// (including live sub-second leases whose truncated `ttl_secs` is `0`).
pub async fn reclaim_expired_local_guards() -> usize {
    let mut total = 0usize;
    for storage in live_guard_storages() {
        total = total.saturating_add(LocalClient::reclaim_expired_guards(&storage).await);
    }
    total
}

/// Reclaim all active local lock guards owned by `(owner, old_incarnation)` across
/// every live `LocalClient` in this process (used when an internode peer proves a
/// new `boot_epoch` after restart).
pub async fn reclaim_all_local_guards_for_owner_incarnation(owner: &str, old_incarnation: uuid::Uuid) -> usize {
    if owner.is_empty() {
        return 0;
    }
    retire_local_owner_incarnation(owner, old_incarnation);
    let mut total = 0usize;
    for storage in live_guard_storages() {
        total = total
            .saturating_add(LocalClient::reclaim_storage_guards_for_owner_incarnation(&storage, owner, old_incarnation).await);
    }
    total
}

/// Reclaim all active local lock guards owned by `owner` that carry `owner_incarnation == None`
/// (orphaned locks acquired while `owner` was running a legacy release such as `v1.0.7` before
/// upgrading to an incarnation-stamping release).
pub async fn reclaim_all_local_guards_for_owner_without_incarnation(owner: &str) -> usize {
    if owner.is_empty() {
        return 0;
    }
    let mut total = 0usize;
    for storage in live_guard_storages() {
        total = total.saturating_add(LocalClient::reclaim_storage_guards_for_owner_without_incarnation(&storage, owner).await);
    }
    total
}

/// Registry access never reserves the table for a task that has not resumed.
/// Only short synchronous map operations hold the native lock; contention
/// waits on a notification without blocking an executor thread.
#[derive(Debug, Default)]
struct GuardRegistry {
    entries: RwLock<GuardRegistryState>,
    changed: Notify,
}

struct GuardRegistryWake<'a>(&'a Notify);

impl Drop for GuardRegistryWake<'_> {
    fn drop(&mut self) {
        self.0.notify_waiters();
    }
}

struct GuardRegistryAccess<'a, G> {
    // Field drop order unlocks the table before waking its waiters, including
    // when a map operation unwinds. Physical guards are removed before Drop.
    guard: G,
    _wake: GuardRegistryWake<'a>,
}

impl<G: Deref> Deref for GuardRegistryAccess<'_, G> {
    type Target = G::Target;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl<G: DerefMut> DerefMut for GuardRegistryAccess<'_, G> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

impl GuardRegistry {
    fn access<G>(&self, guard: G) -> GuardRegistryAccess<'_, G> {
        GuardRegistryAccess {
            guard,
            _wake: GuardRegistryWake(&self.changed),
        }
    }

    fn read_sync(&self) -> GuardRegistryAccess<'_, RwLockReadGuard<'_, GuardRegistryState>> {
        self.access(self.entries.read())
    }

    fn write_sync(&self) -> GuardRegistryAccess<'_, RwLockWriteGuard<'_, GuardRegistryState>> {
        self.access(self.entries.write())
    }

    async fn read(&self) -> GuardRegistryAccess<'_, RwLockReadGuard<'_, GuardRegistryState>> {
        tokio::task::consume_budget().await;
        if let Some(guard) = self.entries.try_read() {
            return self.access(guard);
        }
        loop {
            tokio::task::consume_budget().await;
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(guard) = self.entries.try_read() {
                return self.access(guard);
            }
            notified.await;
        }
    }

    async fn write(&self) -> GuardRegistryAccess<'_, RwLockWriteGuard<'_, GuardRegistryState>> {
        tokio::task::consume_budget().await;
        if let Some(guard) = self.entries.try_write() {
            return self.access(guard);
        }
        loop {
            tokio::task::consume_budget().await;
            // Register before rechecking so an unlock between the first
            // failed try and this wait cannot leave the task asleep.
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(guard) = self.entries.try_write() {
                return self.access(guard);
            }
            notified.await;
        }
    }
}

/// Local lock client using FastLock with sharded guard storage for better concurrency
#[derive(Debug)]
pub struct LocalClient {
    /// Sharded guard storage to reduce lock contention
    guard_storage: GuardStorage,
    /// Mask for fast shard index calculation (shard_count - 1)
    shard_mask: usize,
    /// Optional lock manager (if None, uses global singleton)
    manager: Option<Arc<GlobalLockManager>>,
    /// Clock and RNG runtime (zero-sized in production builds).
    runtime: LockRuntime,
    /// Node-isolated incarnation state table used only under DST mode.
    #[cfg(feature = "dst")]
    owner_incarnations: Option<Arc<RwLock<HashMap<String, OwnerIncarnationState>>>>,
    reaper_started: AtomicBool,
    reaper_interval: Duration,
    cache_fence_boot_id: uuid::Uuid,
    cache_fence_generations: Box<[AtomicU64]>,
}

struct LocalGrant {
    info: LockInfo,
    cache_fence_stamp: Option<CacheFenceStamp>,
}

#[derive(Debug)]
struct LocalGuardEntry {
    guard: FastLockGuard,
    owner_incarnation: Option<uuid::Uuid>,
    // Only a grant that predates owner tracking can be reclaimed as an orphan.
    // A different epoch admitted while an owner is active may be a later restart.
    registered_without_active_owner: bool,
    acquired_at: SystemTime,
    last_refreshed: SystemTime,
    expires_at: SystemTime,
    deadline: LockInstant,
    ttl: Duration,
}

/// The shared acquisition algorithm reports facts before either API formats them.
enum LocalAcquireFailure {
    Timeout,
    Conflict {
        current_owner: Arc<str>,
        current_mode: crate::LockMode,
    },
    InvalidResource,
    StaleIncarnation,
    Cancelled,
}

impl LocalAcquireFailure {
    fn into_response(self, request: &LockRequest) -> LockResponse {
        match self {
            Self::Timeout => LockResponse::failure("Lock acquisition timeout", request.acquire_timeout),
            Self::Conflict {
                current_owner,
                current_mode,
            } => LockResponse::failure(
                format!("Lock conflict: resource held by {current_owner} in {current_mode:?} mode"),
                Duration::ZERO,
            ),
            Self::InvalidResource => {
                LockResponse::failure("Lock id resource does not match the requested resource", Duration::ZERO)
            }
            Self::StaleIncarnation => LockResponse::failure("Lock owner incarnation is retired", Duration::ZERO),
            Self::Cancelled => LockResponse::failure("Lock request already cancelled", Duration::ZERO),
        }
    }

    fn into_batch_outcome(self, request: &LockRequest) -> super::BatchAcquireOutcome {
        use super::BatchAcquireOutcome;
        match self {
            Self::Timeout => BatchAcquireOutcome::RetryableNoGrant {
                error: crate::LockError::timeout(request.resource.to_string(), request.acquire_timeout),
            },
            Self::Conflict { current_owner, .. } => BatchAcquireOutcome::RetryableNoGrant {
                error: crate::LockError::already_locked(request.resource.to_string(), current_owner.to_string()),
            },
            Self::InvalidResource | Self::StaleIncarnation | Self::Cancelled => BatchAcquireOutcome::TerminalNoGrant {
                error: crate::LockError::invalid_handle(request.lock_id.to_string()),
            },
        }
    }
}

impl LocalGuardEntry {
    fn new(
        guard: FastLockGuard,
        ttl: Duration,
        owner_incarnation: Option<uuid::Uuid>,
        acquired_at: SystemTime,
        monotonic_now: LockInstant,
    ) -> Self {
        Self {
            guard,
            owner_incarnation,
            registered_without_active_owner: false,
            acquired_at,
            last_refreshed: acquired_at,
            expires_at: acquired_at.checked_add(ttl).unwrap_or(acquired_at),
            deadline: monotonic_now.checked_add(ttl).unwrap_or(monotonic_now),
            ttl,
        }
    }

    fn is_expired(&self, now: LockInstant) -> bool {
        self.deadline <= now
    }

    fn refresh(&mut self, now: SystemTime, monotonic_now: LockInstant) {
        self.expires_at = now.checked_add(self.ttl).unwrap_or(now);
        self.last_refreshed = now;
        self.deadline = monotonic_now.checked_add(self.ttl).unwrap_or(monotonic_now);
    }
}

impl LocalClient {
    fn owner_incarnation_status_in(&self, owner: &str, incarnation: uuid::Uuid) -> OwnerIncarnationStatus {
        let states = &*OWNER_INCARNATION_STATE;
        #[cfg(feature = "dst")]
        let states = self.owner_incarnations.as_deref().unwrap_or(states);
        owner_incarnation_status(states, owner, incarnation)
    }

    fn check_owner_incarnation_for_lock_admission_in(&self, owner: &str, incarnation: uuid::Uuid) -> InboundLockIncarnationCheck {
        #[cfg(feature = "dst")]
        if let Some(states) = &self.owner_incarnations {
            if incarnation.is_nil() {
                return InboundLockIncarnationCheck::Allowed {
                    retired_to_reclaim: Vec::new(),
                };
            }
            let key = normalize_incarnation_owner(owner);
            if key.is_empty() {
                return InboundLockIncarnationCheck::Allowed {
                    retired_to_reclaim: Vec::new(),
                };
            }
            let states = states.read();
            let Some(state) = states.get(&key) else {
                return InboundLockIncarnationCheck::Allowed {
                    retired_to_reclaim: Vec::new(),
                };
            };
            if state.retired.contains(&incarnation) {
                return InboundLockIncarnationCheck::RejectedRetired;
            }
            if state.active.is_some_and(|(active_id, _)| active_id != incarnation) {
                return InboundLockIncarnationCheck::Allowed {
                    retired_to_reclaim: Vec::new(),
                };
            }
            return InboundLockIncarnationCheck::Allowed {
                retired_to_reclaim: state.retired.clone(),
            };
        }
        check_owner_incarnation_for_lock_admission(owner, incarnation)
    }

    fn log_local_timeout_with_holder(&self, request: &LockRequest, started: LockInstant) {
        if request.suppress_contention_logs || request.acquire_timeout < Duration::from_secs(1) {
            return;
        }
        let lock_manager = self.get_lock_manager();
        let holder = crate::client::format_lock_holder_diagnostic_at(
            lock_manager.get_lock_info(&request.resource).as_ref(),
            self.runtime.now_system(),
        );
        tracing::warn!(
            event = EVENT_NAMESPACE_LOCK_ACQUIRE,
            component = LOG_COMPONENT_LOCK,
            subsystem = LOG_SUBSYSTEM_NAMESPACE,
            state = "local_timeout",
            resource = %request.resource,
            mode = ?request.lock_type,
            owner = %request.owner,
            timeout_ms = u64::try_from(request.acquire_timeout.as_millis()).unwrap_or(u64::MAX),
            elapsed_ms = u64::try_from(self.runtime.elapsed(started).as_millis()).unwrap_or(u64::MAX),
            local_holder = %holder,
            "Local lock voter timed out waiting for lock holder"
        );
    }

    async fn acquire_lock_until(
        &self,
        request: &LockRequest,
        acquire_deadline: LockInstant,
    ) -> std::result::Result<LocalGrant, LocalAcquireFailure> {
        let started = self.runtime.now_instant();
        let result = self.acquire_lock_until_inner(request, acquire_deadline, started).await;
        if matches!(result, Err(LocalAcquireFailure::Timeout)) {
            self.log_local_timeout_with_holder(request, started);
        }
        result
    }

    async fn acquire_lock_until_inner(
        &self,
        request: &LockRequest,
        acquire_deadline: LockInstant,
        started: LockInstant,
    ) -> std::result::Result<LocalGrant, LocalAcquireFailure> {
        self.ensure_reaper();
        if request.lock_id.resource != request.resource {
            return Err(LocalAcquireFailure::InvalidResource);
        }
        let retired_to_reclaim = match request.owner_incarnation {
            Some(incarnation) => match self.check_owner_incarnation_for_lock_admission_in(&request.owner, incarnation) {
                InboundLockIncarnationCheck::Allowed { retired_to_reclaim } => retired_to_reclaim,
                InboundLockIncarnationCheck::RejectedRetired => return Err(LocalAcquireFailure::StaleIncarnation),
            },
            None => Vec::new(),
        };
        let lock_manager = self.get_lock_manager();
        let reclaimed_before_acquire = match self
            .preflight_acquire_shard(&request.lock_id, &request.owner, &retired_to_reclaim, acquire_deadline)
            .await
        {
            Ok(reclaimed) => reclaimed,
            Err(LocalAcquireFailure::Cancelled) => {
                Self::log_cancelled_lock_rejected(request, "preflight");
                return Err(LocalAcquireFailure::Cancelled);
            }
            Err(failure) => return Err(failure),
        };
        let reclaim_elapsed = self.runtime.elapsed(started);

        let owner_arc: Arc<str> = Arc::from(request.owner.as_str());
        let build_lock_request = |acquire_timeout| match request.lock_type {
            LockType::Exclusive => crate::ObjectLockRequest::new_write(request.resource.clone(), owner_arc.clone())
                .with_acquire_timeout(acquire_timeout),
            LockType::Shared => crate::ObjectLockRequest::new_read(request.resource.clone(), owner_arc.clone())
                .with_acquire_timeout(acquire_timeout),
        };

        let mut retried_after_reclaim = reclaimed_before_acquire > 0;
        loop {
            let remaining = acquire_deadline.saturating_duration_since(self.runtime.now_instant());
            if remaining.is_zero() {
                return Err(LocalAcquireFailure::Timeout);
            }
            let manager_started = self.runtime.now_instant();
            // The backend uses its own relative wait; enforce the caller's
            // absolute budget across that entire future as well. Dropping an
            // uncompleted manager acquisition releases its publication ticket.
            let acquired = match self
                .runtime
                .timeout_at(acquire_deadline, lock_manager.acquire_lock_fast(build_lock_request(remaining)))
                .await
            {
                Ok(acquired) => acquired,
                Err(()) => return Err(LocalAcquireFailure::Timeout),
            };
            match acquired {
                Ok(guard) => {
                    let manager_elapsed = self.runtime.elapsed(manager_started);
                    let registration_started = self.runtime.now_instant();
                    let physical_guard_id = guard.guard_id();
                    let lock_id = request.lock_id.clone();
                    let mut entry = LocalGuardEntry::new(
                        guard,
                        request.ttl,
                        request.owner_incarnation,
                        self.runtime.now_system(),
                        self.runtime.now_instant(),
                    );
                    let acquired_at = entry.acquired_at;
                    let expires_at = entry.expires_at;

                    let (replaced_entry, registration_wait, registration_mutation, registry_entries, registry_capacity) = {
                        let shard = self.get_shard(&lock_id);
                        let Ok(mut guards) = self.runtime.timeout_at(acquire_deadline, shard.write()).await else {
                            return Err(LocalAcquireFailure::Timeout);
                        };
                        let now_reg = self.runtime.now_instant();
                        // A ready table cannot publish a grant after the peer
                        // budget expired while its acquisition task was idle.
                        if now_reg >= acquire_deadline {
                            drop(guards);
                            return Err(LocalAcquireFailure::Timeout);
                        }
                        // Recheck retirement under the shard write lock so a
                        // concurrent peer restart cannot admit a stale grant
                        // after `retire_local_owner_incarnation` returns.
                        if let Some(incarnation) = request.owner_incarnation {
                            match self.owner_incarnation_status_in(&request.owner, incarnation) {
                                OwnerIncarnationStatus::Retired => {
                                    drop(guards);
                                    drop(entry);
                                    return Err(LocalAcquireFailure::StaleIncarnation);
                                }
                                OwnerIncarnationStatus::NoActiveOwner => entry.registered_without_active_owner = true,
                                OwnerIncarnationStatus::ActiveOwnerKnown => {}
                            }
                        }
                        // Recheck cancelled LockId tombstones under the same
                        // shard write lock used by `release()` so a concurrent
                        // cancel/unlock and late-arriving lock request for the
                        // exact same LockId are strictly serialized.
                        if guards.is_lock_id_tombstoned(&lock_id, now_reg) {
                            drop(guards);
                            drop(entry);
                            Self::log_cancelled_lock_rejected(request, "registration");
                            return Err(LocalAcquireFailure::Cancelled);
                        }
                        let registration_wait = self.runtime.elapsed(registration_started);
                        let mutation_started = self.runtime.now_instant();
                        let replaced_entry = guards.insert(lock_id.clone(), entry);
                        (
                            replaced_entry,
                            registration_wait,
                            self.runtime.elapsed(mutation_started),
                            guards.entries.len(),
                            guards.entries.capacity(),
                        )
                    };
                    // Repeated shared requests can replace an entry. Releasing
                    // its physical guard must not reenter locks under the table.
                    drop(replaced_entry);

                    let registration_elapsed = self.runtime.elapsed(registration_started);
                    let total_elapsed = self.runtime.elapsed(started);
                    if total_elapsed >= Duration::from_millis(100) {
                        tracing::trace!(
                            target: "rustfs_lock::namespace_owner",
                            event = EVENT_NAMESPACE_LOCK_ACQUIRE,
                            component = LOG_COMPONENT_LOCK,
                            subsystem = LOG_SUBSYSTEM_NAMESPACE,
                            state = "local_completed",
                            resource = %request.resource,
                            lock_id = %lock_id,
                            mode = ?request.lock_type,
                            physical_guard_id,
                            reclaim_ms = reclaim_elapsed.as_millis(),
                            manager_ms = manager_elapsed.as_millis(),
                            registration_ms = registration_elapsed.as_millis(),
                            registration_wait_ms = registration_wait.as_millis(),
                            registration_mutation_ms = registration_mutation.as_millis(),
                            registry_entries,
                            registry_capacity,
                            acquire_ms = total_elapsed.as_millis(),
                            "Namespace local lock acquisition completed slowly"
                        );
                    }

                    let lock_info = LockInfo {
                        id: lock_id,
                        resource: request.resource.clone(),
                        lock_type: request.lock_type,
                        status: crate::types::LockStatus::Acquired,
                        owner: request.owner.clone(),
                        acquired_at,
                        expires_at,
                        last_refreshed: acquired_at,
                        metadata: request.metadata.clone(),
                        priority: request.priority,
                        wait_start_time: None,
                    };
                    return Ok(LocalGrant {
                        info: lock_info,
                        cache_fence_stamp: self.cache_fence_stamp_for_grant(
                            &request.resource,
                            request.lock_type,
                            request.cache_fence_stamp_requested,
                        ),
                    });
                }
                Err(crate::fast_lock::LockResult::Timeout) => {
                    if !retried_after_reclaim {
                        let remaining = acquire_deadline.saturating_duration_since(self.runtime.now_instant());
                        if !remaining.is_zero()
                            && let Ok(Err(failure)) = self
                                .runtime
                                .timeout(remaining, self.reclaim_expired_and_retired_guards_for_request(request))
                                .await
                        {
                            return Err(failure);
                        }
                        retried_after_reclaim = true;
                        continue;
                    }
                    return Err(LocalAcquireFailure::Timeout);
                }
                Err(crate::fast_lock::LockResult::Conflict {
                    current_owner,
                    current_mode,
                }) => {
                    if !retried_after_reclaim {
                        let remaining = acquire_deadline.saturating_duration_since(self.runtime.now_instant());
                        if !remaining.is_zero()
                            && let Ok(Err(failure)) = self
                                .runtime
                                .timeout(remaining, self.reclaim_expired_and_retired_guards_for_request(request))
                                .await
                        {
                            return Err(failure);
                        }
                        retried_after_reclaim = true;
                        continue;
                    }
                    return Err(LocalAcquireFailure::Conflict {
                        current_owner,
                        current_mode,
                    });
                }
                Err(crate::fast_lock::LockResult::Acquired) => {
                    unreachable!("Acquired should not be an error")
                }
            }
        }
    }

    /// Create new local client with default shard count
    pub fn new() -> Self {
        Self::with_shard_count(DEFAULT_GUARD_SHARD_COUNT)
    }

    /// Create new local client with custom shard count
    /// Shard count must be a power of 2 for efficient masking
    pub fn with_shard_count(shard_count: usize) -> Self {
        assert!(shard_count.is_power_of_two(), "Shard count must be power of 2");

        let guard_storage: Vec<GuardShard> = (0..shard_count).map(|_| Arc::new(GuardRegistry::default())).collect();

        Self::with_storage(Arc::new(guard_storage), None, DEFAULT_LEASE_REAPER_INTERVAL, LockRuntime::default())
    }

    /// Create a local lock client bound to an isolated deterministic simulation clock.
    #[cfg(feature = "dst")]
    pub fn with_dst_clock(clock: crate::sys::DstLockClock) -> Self {
        let manager = Arc::new(GlobalLockManager::with_dst_clock(clock.clone()));
        Self::with_manager_and_dst_clock(manager, clock)
    }

    /// Create a local lock client backed by `manager` and bound to `clock`.
    #[cfg(feature = "dst")]
    pub fn with_manager_and_dst_clock(manager: Arc<GlobalLockManager>, clock: crate::sys::DstLockClock) -> Self {
        Self::with_manager_reaper_and_dst_clock(manager, DEFAULT_LEASE_REAPER_INTERVAL, clock)
    }

    /// Create a local lock client with custom reaper cadence and deterministic clock.
    #[cfg(feature = "dst")]
    pub fn with_manager_reaper_and_dst_clock(
        manager: Arc<GlobalLockManager>,
        reaper_interval: Duration,
        clock: crate::sys::DstLockClock,
    ) -> Self {
        let guard_storage = (0..DEFAULT_GUARD_SHARD_COUNT)
            .map(|_| Arc::new(GuardRegistry::default()))
            .collect();
        Self::with_storage(Arc::new(guard_storage), Some(manager), reaper_interval, LockRuntime::from_dst(clock))
    }

    fn with_storage(
        guard_storage: GuardStorage,
        manager: Option<Arc<GlobalLockManager>>,
        reaper_interval: Duration,
        runtime: LockRuntime,
    ) -> Self {
        let shard_count = guard_storage.len();
        debug_assert!(shard_count.is_power_of_two());
        if !runtime.is_dst() {
            let mut list = LIVE_GUARD_STORAGES.lock();
            list.retain(|weak| weak.strong_count() > 0);
            list.push(Arc::downgrade(&guard_storage));
        }
        let cache_fence_boot_id = runtime.gen_uuid_v4();
        #[cfg(feature = "dst")]
        let owner_incarnations = runtime.is_dst().then(|| Arc::new(RwLock::new(HashMap::new())));
        Self {
            guard_storage,
            shard_mask: shard_count - 1,
            manager,
            runtime,
            #[cfg(feature = "dst")]
            owner_incarnations,
            reaper_started: AtomicBool::new(false),
            reaper_interval,
            cache_fence_boot_id,
            cache_fence_generations: (0..CACHE_FENCE_SHARD_COUNT)
                .map(|_| AtomicU64::new(0))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        }
    }

    /// Return the runtime handle bound to this local lock client.
    #[cfg(feature = "dst")]
    pub(crate) fn runtime(&self) -> &LockRuntime {
        &self.runtime
    }

    /// Reclaim all guards held by `(owner, old_incarnation)` on this `LocalClient`.
    pub async fn reclaim_guards_for_owner_incarnation(&self, owner: &str, old_incarnation: uuid::Uuid) -> usize {
        #[cfg(feature = "dst")]
        if let Some(states) = &self.owner_incarnations {
            let key = normalize_incarnation_owner(owner);
            if !key.is_empty() {
                let mut states = states.write();
                let state = states.entry(key).or_default();
                state.push_retired(old_incarnation);
                if state.active.is_some_and(|(active_id, _)| active_id == old_incarnation) {
                    state.active = None;
                }
            }
            return Self::reclaim_storage_guards_for_owner_incarnation(&self.guard_storage, owner, old_incarnation).await;
        }
        retire_local_owner_incarnation(owner, old_incarnation);
        Self::reclaim_storage_guards_for_owner_incarnation(&self.guard_storage, owner, old_incarnation).await
    }

    async fn reclaim_storage_guards_for_owner_incarnation(
        storage: &GuardStorage,
        owner: &str,
        old_incarnation: uuid::Uuid,
    ) -> usize {
        let mut total_reclaimed = 0usize;
        for shard in storage.iter() {
            let has_match = shard.read().await.entries.values().any(|entry| {
                entry.guard.owner().as_ref().eq_ignore_ascii_case(owner) && entry.owner_incarnation == Some(old_incarnation)
            });
            if !has_match {
                continue;
            }
            let extracted = {
                let mut guards = shard.write().await;
                guards.extract_by_owner_incarnation(owner, old_incarnation)
            };
            // Drop physical guards outside the shard lock immediately so contention on a later
            // shard cannot delay releasing reclaimed guards extracted from earlier shards.
            total_reclaimed += Self::release_reclaimed_guards_unlogged(extracted);
        }
        Self::log_reclaimed_guards(total_reclaimed);
        total_reclaimed
    }

    fn reclaim_storage_guards_for_owner_incarnation_sync(
        storage: &GuardStorage,
        owner: &str,
        old_incarnation: uuid::Uuid,
    ) -> usize {
        let mut total_reclaimed = 0usize;
        for shard in storage.iter() {
            let has_match = shard.read_sync().entries.values().any(|entry| {
                entry.guard.owner().as_ref().eq_ignore_ascii_case(owner) && entry.owner_incarnation == Some(old_incarnation)
            });
            if !has_match {
                continue;
            }
            let extracted = {
                let mut guards = shard.write_sync();
                guards.extract_by_owner_incarnation(owner, old_incarnation)
            };
            // Drop physical guards outside the shard lock immediately so contention on a later
            // shard cannot delay releasing reclaimed guards extracted from earlier shards.
            total_reclaimed += Self::release_reclaimed_guards_unlogged(extracted);
        }
        Self::log_reclaimed_guards(total_reclaimed);
        total_reclaimed
    }

    async fn reclaim_storage_guards_for_owner_without_incarnation(storage: &GuardStorage, owner: &str) -> usize {
        let mut total_reclaimed = 0usize;
        for shard in storage.iter() {
            let has_match = shard
                .read()
                .await
                .entries
                .values()
                .any(|entry| entry.guard.owner().as_ref().eq_ignore_ascii_case(owner) && entry.owner_incarnation.is_none());
            if !has_match {
                continue;
            }
            let extracted = {
                let mut guards = shard.write().await;
                guards.extract_by_owner_without_incarnation(owner)
            };
            total_reclaimed += Self::release_reclaimed_guards_unlogged(extracted);
        }
        Self::log_reclaimed_guards(total_reclaimed);
        total_reclaimed
    }

    fn cache_fence_stamp_for_grant(
        &self,
        resource: &crate::ObjectKey,
        lock_type: LockType,
        stamp_requested: bool,
    ) -> Option<CacheFenceStamp> {
        match lock_type {
            LockType::Exclusive => {
                let shard_index = cache_fence_shard_index(resource);
                let generation = &self.cache_fence_generations[usize::from(shard_index)];
                let _ = generation
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |current| current.checked_add(1))
                    .ok()?
                    .checked_add(1)?;
                None
            }
            LockType::Shared if stamp_requested => {
                let shard_index = cache_fence_shard_index(resource);
                let generation = &self.cache_fence_generations[usize::from(shard_index)];
                CacheFenceStamp::new(self.cache_fence_boot_id, shard_index, generation.load(Ordering::Acquire))
            }
            LockType::Shared => None,
        }
    }

    /// Create new local client with a specific lock manager
    /// This allows simulating multi-node environments where each node has its own lock backend
    pub fn with_manager(manager: Arc<GlobalLockManager>) -> Self {
        let runtime = manager.runtime();
        let guard_storage = (0..DEFAULT_GUARD_SHARD_COUNT)
            .map(|_| Arc::new(GuardRegistry::default()))
            .collect();
        Self::with_storage(Arc::new(guard_storage), Some(manager), DEFAULT_LEASE_REAPER_INTERVAL, runtime)
    }

    #[cfg(test)]
    pub(crate) fn with_manager_and_reaper_interval(manager: Arc<GlobalLockManager>, reaper_interval: Duration) -> Self {
        let runtime = manager.runtime();
        let guard_storage = (0..DEFAULT_GUARD_SHARD_COUNT)
            .map(|_| Arc::new(GuardRegistry::default()))
            .collect();
        Self::with_storage(Arc::new(guard_storage), Some(manager), reaper_interval, runtime)
    }

    /// Get the lock manager (injected manager if available, otherwise global singleton)
    pub fn get_lock_manager(&self) -> Arc<GlobalLockManager> {
        self.manager.clone().unwrap_or_else(crate::get_global_lock_manager)
    }

    /// Guard entries for one resource share a shard so acquisition only checks
    /// that shard's expiration deadline.
    fn get_resource_shard_index(&self, resource: &crate::ObjectKey) -> usize {
        resource.shard_index(self.shard_mask)
    }

    /// Get the shard for a given lock ID
    fn get_shard(&self, lock_id: &LockId) -> &GuardShard {
        let index = self.get_resource_shard_index(&lock_id.resource);
        &self.guard_storage[index]
    }

    fn log_cancelled_lock_rejected(request: &LockRequest, stage: &'static str) {
        tracing::debug!(
            event = EVENT_LOCK_CANCELLED_ID_REJECTED,
            component = LOG_COMPONENT_LOCK,
            subsystem = LOG_SUBSYSTEM_NAMESPACE,
            state = "rejected",
            stage,
            resource = %request.resource,
            lock_id = %request.lock_id,
            owner = %request.owner,
            mode = ?request.lock_type,
            "Rejected late lock acquisition for already-cancelled LockId"
        );
    }

    async fn preflight_acquire_shard(
        &self,
        lock_id: &LockId,
        owner: &str,
        retired_incarnations: &[uuid::Uuid],
        acquire_deadline: LockInstant,
    ) -> std::result::Result<usize, LocalAcquireFailure> {
        if acquire_deadline <= self.runtime.now_instant() {
            return Err(LocalAcquireFailure::Timeout);
        }
        let shard = self.get_shard(lock_id);
        let (sweep_due, retired_due) = {
            let Ok(guards) = self.runtime.timeout_at(acquire_deadline, shard.read()).await else {
                return Err(LocalAcquireFailure::Timeout);
            };
            let now = self.runtime.now_instant();
            if guards.is_lock_id_tombstoned(lock_id, now) {
                return Err(LocalAcquireFailure::Cancelled);
            }
            (
                guards.sweep_due(now),
                guards.has_retired_owner_guard_for_resource(&lock_id.resource, owner, retired_incarnations),
            )
        };
        if !sweep_due && !retired_due {
            return Ok(0);
        }
        let reclaimed_entries = {
            let Ok(mut guards) = self.runtime.timeout_at(acquire_deadline, shard.write()).await else {
                return Err(LocalAcquireFailure::Timeout);
            };
            let now = self.runtime.now_instant();
            if guards.is_lock_id_tombstoned(lock_id, now) {
                return Err(LocalAcquireFailure::Cancelled);
            }
            let mut entries = if guards.sweep_due(now) {
                guards.extract_expired(now)
            } else {
                Vec::new()
            };
            if !retired_incarnations.is_empty() {
                entries.extend(guards.extract_retired_owner_guards_for_resource(&lock_id.resource, owner, retired_incarnations));
            }
            entries
        };
        let reclaimed_for_resource = reclaimed_entries
            .iter()
            .filter(|entry| entry.guard.key() == &lock_id.resource)
            .count();
        Self::release_reclaimed_guards(reclaimed_entries);
        Ok(reclaimed_for_resource)
    }

    async fn reclaim_expired_and_retired_guards_for_request(
        &self,
        request: &LockRequest,
    ) -> std::result::Result<usize, LocalAcquireFailure> {
        let retired_incarnations = match request.owner_incarnation {
            Some(incarnation) => match self.check_owner_incarnation_for_lock_admission_in(&request.owner, incarnation) {
                InboundLockIncarnationCheck::Allowed { retired_to_reclaim } => retired_to_reclaim,
                InboundLockIncarnationCheck::RejectedRetired => return Err(LocalAcquireFailure::StaleIncarnation),
            },
            None => Vec::new(),
        };
        let shard = &self.guard_storage[self.get_resource_shard_index(&request.resource)];
        let (sweep_due, retired_due) = {
            let guards = shard.read().await;
            let now = self.runtime.now_instant();
            (
                guards.sweep_due(now),
                guards.has_retired_owner_guard_for_resource(&request.resource, &request.owner, &retired_incarnations),
            )
        };
        if !sweep_due && !retired_due {
            return Ok(0);
        }

        let reclaimed_entries = {
            let mut guards = shard.write().await;
            let now = self.runtime.now_instant();
            let mut entries = if guards.sweep_due(now) {
                guards.extract_expired(now)
            } else {
                Vec::new()
            };
            if !retired_incarnations.is_empty() {
                entries.extend(guards.extract_retired_owner_guards_for_resource(
                    &request.resource,
                    &request.owner,
                    &retired_incarnations,
                ));
            }
            entries
        };
        let reclaimed_for_resource = reclaimed_entries
            .iter()
            .filter(|entry| entry.guard.key() == &request.resource)
            .count();
        Self::release_reclaimed_guards(reclaimed_entries);
        Ok(reclaimed_for_resource)
    }

    #[cfg(test)]
    async fn reclaim_expired_guards_for_resource(&self, resource: &crate::ObjectKey) -> usize {
        let shard = &self.guard_storage[self.get_resource_shard_index(resource)];
        if !shard.read().await.sweep_due(self.runtime.now_instant()) {
            return 0;
        }

        let expired_entries = {
            let mut guards = shard.write().await;
            guards.extract_expired(self.runtime.now_instant())
        };
        let reclaimed_for_resource = expired_entries.iter().filter(|entry| entry.guard.key() == resource).count();
        Self::release_reclaimed_guards(expired_entries);
        reclaimed_for_resource
    }

    /// Reclaim all expired guards stored in this `LocalClient` according to its bound clock.
    pub async fn reclaim_expired(&self) -> usize {
        Self::reclaim_expired_guards_with_runtime(&self.guard_storage, &self.runtime).await
    }

    async fn reclaim_expired_guards(storage: &GuardStorage) -> usize {
        Self::reclaim_expired_guards_with_runtime(storage, &LockRuntime::default()).await
    }

    async fn reclaim_expired_guards_with_runtime(storage: &GuardStorage, runtime: &LockRuntime) -> usize {
        let mut total_reclaimed = 0;
        for shard in storage.iter() {
            let (leases_due, tombstones_due) = {
                let guards = shard.read().await;
                let now = runtime.now_instant();
                (guards.sweep_due(now), guards.tombstone_sweep_due_at(now))
            };
            if !leases_due && !tombstones_due {
                continue;
            }
            let expired_entries = {
                let mut guards = shard.write().await;
                let now = runtime.now_instant();
                let expired = if guards.sweep_due(now) {
                    guards.extract_expired(now)
                } else {
                    Vec::new()
                };
                if guards.tombstone_sweep_due_at(now) {
                    guards.prune_expired_tombstones_at(now);
                }
                expired
            };
            // Drop physical guards outside the shard lock immediately so contention on a later
            // shard cannot delay releasing expired guards extracted from earlier shards.
            total_reclaimed += Self::release_reclaimed_guards_unlogged(expired_entries);
        }
        Self::log_reclaimed_guards(total_reclaimed);
        total_reclaimed
    }

    fn release_reclaimed_guards_unlogged(entries: impl IntoIterator<Item = LocalGuardEntry>) -> usize {
        let mut reclaimed = 0;
        for mut entry in entries {
            let _ = entry.guard.release();
            rustfs_io_metrics::record_lock_reclaimed();
            reclaimed += 1;
        }
        reclaimed
    }

    fn log_reclaimed_guards(reclaimed: usize) {
        if reclaimed > 0 {
            tracing::debug!(
                event = EVENT_LOCK_GUARD_RECLAIMED,
                component = LOG_COMPONENT_LOCK,
                subsystem = LOG_SUBSYSTEM_NAMESPACE,
                state = "reclaimed",
                count = reclaimed,
                "Expired lock guards reclaimed"
            );
        }
    }

    fn release_reclaimed_guards(entries: impl IntoIterator<Item = LocalGuardEntry>) -> usize {
        let reclaimed = Self::release_reclaimed_guards_unlogged(entries);
        Self::log_reclaimed_guards(reclaimed);
        reclaimed
    }

    fn ensure_reaper(&self) {
        if self.reaper_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let storage = Arc::downgrade(&self.guard_storage);
        let interval = self.reaper_interval;
        let runtime = self.runtime.clone();
        tokio::spawn(async move {
            let mut ticker = runtime.interval_skip(interval);
            loop {
                ticker.tick().await;
                let Some(storage) = storage.upgrade() else {
                    break;
                };
                Self::reclaim_expired_guards_with_runtime(&storage, &runtime).await;
            }
        });
    }

    async fn acquire_locks_batch_until_internal(
        &self,
        requests: &[LockRequest],
        deadline: LockInstant,
    ) -> Vec<super::BatchAcquireOutcome> {
        // Every item shares the entry time, including items first polled later.
        let started = self.runtime.now_instant();
        futures::future::join_all(requests.iter().map(|request| {
            let item_deadline = deadline.min(started.checked_add(request.acquire_timeout).unwrap_or(started));
            async move {
                match self.acquire_lock_until(request, item_deadline).await {
                    Ok(grant) => super::BatchAcquireOutcome::Granted {
                        lock_info: Some(Box::new(grant.info)),
                        wait_time: Duration::ZERO,
                        cache_fence_stamp: grant.cache_fence_stamp,
                    },
                    Err(failure) => failure.into_batch_outcome(request),
                }
            }
        }))
        .await
    }
}

impl Default for LocalClient {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl LockClient for LocalClient {
    async fn acquire_lock(&self, request: &LockRequest) -> Result<LockResponse> {
        let started = self.runtime.now_instant();
        let deadline = started.checked_add(request.acquire_timeout).unwrap_or(started);
        Ok(match self.acquire_lock_until(request, deadline).await {
            Ok(grant) => match grant.cache_fence_stamp {
                Some(stamp) => LockResponse::success_with_cache_fence_stamp(grant.info, Duration::ZERO, stamp),
                None => LockResponse::success(grant.info, Duration::ZERO),
            },
            Err(failure) => failure.into_response(request),
        })
    }

    async fn acquire_locks_batch_until(&self, requests: &[LockRequest], deadline: Instant) -> Vec<super::BatchAcquireOutcome> {
        #[cfg(not(feature = "dst"))]
        let lock_deadline = deadline;
        #[cfg(feature = "dst")]
        let lock_deadline = if self.runtime.is_dst() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let now = self.runtime.now_instant();
            now.checked_add(remaining).unwrap_or(now)
        } else {
            LockInstant::from_tokio(deadline)
        };
        self.acquire_locks_batch_until_internal(requests, lock_deadline).await
    }

    #[cfg(feature = "dst")]
    async fn acquire_locks_batch_until_sim(
        &self,
        requests: &[LockRequest],
        deadline: LockInstant,
    ) -> Vec<super::BatchAcquireOutcome> {
        self.acquire_locks_batch_until_internal(requests, deadline).await
    }

    async fn release(&self, lock_id: &LockId) -> Result<bool> {
        self.ensure_reaper();
        let shard = self.get_shard(lock_id);
        let guard = {
            let mut guards = shard.write().await;
            let now = self.runtime.now_instant();
            if let Some((owned_lock_id, entry)) = guards.remove_entry(lock_id) {
                guards.record_released_tombstone(owned_lock_id, now);
                Some(entry)
            } else {
                guards.record_cancelled_absent_tombstone(lock_id.clone(), now);
                None
            }
        };
        if let Some(guard) = guard {
            // Guard automatically releases the lock when dropped
            let physical_guard_id = (!guard.guard.is_disabled()).then(|| guard.guard.guard_id());
            drop(guard.guard);
            if let Some(physical_guard_id) = physical_guard_id {
                tracing::trace!(
                    target: "rustfs_lock::namespace_owner",
                    event = EVENT_NAMESPACE_LOCK_RELEASE,
                    component = LOG_COMPONENT_LOCK,
                    subsystem = LOG_SUBSYSTEM_NAMESPACE,
                    state = "mapped",
                    peer_kind = "local",
                    lock_id = %lock_id,
                    process_id = std::process::id(),
                    physical_guard_id,
                    "Namespace peer lock mapped to physical guard"
                );
            }
            Ok(true)
        } else {
            // Lock not found or already released
            Ok(false)
        }
    }

    async fn cleanup_grant(&self, lock_id: &LockId) -> Result<super::LockCleanupOutcome> {
        self.release(lock_id).await.map(|released| {
            if released {
                super::LockCleanupOutcome::Released
            } else {
                super::LockCleanupOutcome::AlreadyAbsent
            }
        })
    }

    async fn refresh(&self, lock_id: &LockId) -> Result<bool> {
        let shard = self.get_shard(lock_id);
        let expired_entry = {
            let mut guards = shard.write().await;
            let now_sys = self.runtime.now_system();
            let now_inst = self.runtime.now_instant();
            if guards.refresh(lock_id, now_sys, now_inst, |owner, incarnation| {
                self.owner_incarnation_status_in(owner, incarnation) == OwnerIncarnationStatus::Retired
            }) {
                None
            } else if let Some(entry) = guards.remove(lock_id) {
                Some(entry)
            } else {
                return Ok(false);
            }
        };

        if let Some(entry) = expired_entry {
            Self::release_reclaimed_guards([entry]);
            Ok(false)
        } else {
            Ok(true)
        }
    }

    async fn force_release(&self, lock_id: &LockId) -> Result<bool> {
        self.release(lock_id).await
    }

    async fn check_status(&self, lock_id: &LockId) -> Result<Option<LockInfo>> {
        let shard = self.get_shard(lock_id);
        let guards = shard.read().await;
        if let Some(entry) = guards.entries.get(lock_id) {
            let lock_type = match entry.guard.mode() {
                crate::LockMode::Shared => LockType::Shared,
                crate::LockMode::Exclusive => LockType::Exclusive,
            };
            let status = if entry.guard.is_released() {
                LockStatus::ForceReleased
            } else if entry.is_expired(self.runtime.now_instant()) {
                LockStatus::Expired
            } else {
                LockStatus::Acquired
            };
            Ok(Some(LockInfo {
                id: lock_id.clone(),
                resource: lock_id.resource.clone(),
                lock_type,
                status,
                owner: entry.guard.owner().to_string(),
                acquired_at: entry.acquired_at,
                expires_at: entry.expires_at,
                last_refreshed: entry.last_refreshed,
                metadata: self.runtime.default_lock_metadata(),
                priority: LockPriority::Normal,
                wait_start_time: None,
            }))
        } else {
            Ok(None)
        }
    }

    async fn list_lock_leases(&self) -> Vec<crate::LockLeaseInfo> {
        let now = self.runtime.now_instant();
        let mut leases = Vec::new();
        for shard in self.guard_storage.iter() {
            let guards = shard.read().await;
            leases.reserve(guards.entries.len());
            leases.extend(guards.entries.iter().map(|(lock_id, entry)| crate::LockLeaseInfo {
                resource: lock_id.resource.clone(),
                lock_type: match entry.guard.mode() {
                    crate::LockMode::Shared => LockType::Shared,
                    crate::LockMode::Exclusive => LockType::Exclusive,
                },
                owner: entry.guard.owner().to_string(),
                acquired_at: entry.acquired_at,
                remaining_ttl: entry.deadline.saturating_duration_since(now),
                guard_id: (!entry.guard.is_disabled()).then(|| entry.guard.guard_id()),
            }));
        }
        leases
    }

    async fn get_stats(&self) -> Result<LockStats> {
        Ok(self.runtime.default_lock_stats())
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }

    async fn is_online(&self) -> bool {
        true
    }

    async fn is_local(&self) -> bool {
        true
    }

    fn local_holder_snapshot(&self, resource: &ObjectKey) -> Option<ObjectLockInfo> {
        self.get_lock_manager().get_lock_info(resource)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{GlobalLockManager, LockClient, LockManager, LockRequest, LockType};
    use futures::FutureExt;
    use std::task::Poll;
    use tokio::time::{timeout, timeout_at};

    #[tokio::test(start_paused = true)]
    async fn typed_batch_preserves_free_key_grants_beside_a_contended_key() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let hot = crate::ObjectKey::new("bucket", "hot");
        let holder = request(hot.clone(), "holder", Duration::from_secs(30));
        assert!(client.acquire_lock(&holder).await.expect("hold contended key").success);
        let requests = [
            request(crate::ObjectKey::new("bucket", "free"), "batch", Duration::from_secs(30)),
            request(hot, "batch", Duration::from_secs(30)),
        ];
        let outcomes = client
            .acquire_locks_batch_until(&requests, Instant::now() + Duration::from_secs(1))
            .await;
        assert_eq!(outcomes.len(), 2);
        assert!(matches!(outcomes[0], super::super::BatchAcquireOutcome::Granted { .. }));
        assert!(matches!(outcomes[1], super::super::BatchAcquireOutcome::RetryableNoGrant { .. }));
        assert!(
            client
                .check_status(&requests[0].lock_id)
                .await
                .expect("check free grant")
                .is_some()
        );
        assert!(
            client
                .check_status(&requests[1].lock_id)
                .await
                .expect("check rejected attempt")
                .is_none()
        );
        assert!(client.release(&holder.lock_id).await.expect("release holder"));
        assert!(client.release(&requests[0].lock_id).await.expect("release free key"));
        assert!(client.list_lock_leases().await.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn typed_batch_manager_wait_obeys_absolute_deadline_without_releasing_holder() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        let resource = crate::ObjectKey::new("bucket", "manager-deadline");
        let holder = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(resource.clone(), "holder"))
            .await
            .expect("hold the physical lock independently of a backend lease");
        let requests = [request(resource.clone(), "batch", Duration::from_secs(30)).with_acquire_timeout(Duration::from_secs(5))];
        let started = Instant::now();
        let deadline = started + Duration::from_millis(100);
        let outcomes = timeout_at(deadline + Duration::from_millis(1), client.acquire_locks_batch_until(&requests, deadline))
            .await
            .expect("the manager wait must finish at the absolute caller deadline");
        assert!(started.elapsed() <= Duration::from_millis(100));
        assert!(matches!(
            outcomes.as_slice(),
            [super::super::BatchAcquireOutcome::RetryableNoGrant { .. }]
        ));
        assert!(client.list_lock_leases().await.is_empty(), "no failed attempt is registered");
        assert_eq!(
            manager
                .as_fast_lock_manager()
                .expect("enabled manager")
                .get_shard(&resource)
                .active_guard_count(),
            1,
            "the original holder is never released by a timed-out attempt"
        );
        drop(holder);
        let successor = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(resource.clone(), "successor"))
            .await
            .expect("no cancelled manager waiter may take the released lock later");
        drop(successor);
        assert_eq!(
            manager
                .as_fast_lock_manager()
                .expect("enabled manager")
                .get_shard(&resource)
                .active_guard_count(),
            0
        );
    }

    #[tokio::test(start_paused = true)]
    async fn typed_batch_rejects_late_poll_without_resetting_the_caller_deadline() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let requests = [
            request(crate::ObjectKey::new("bucket", "late"), "batch", Duration::from_secs(30))
                .with_acquire_timeout(Duration::from_secs(5)),
        ];
        let deadline = Instant::now() + Duration::from_millis(20);
        let acquire = client.acquire_locks_batch_until(&requests, deadline);
        tokio::time::advance(Duration::from_millis(21)).await;
        assert!(matches!(
            acquire.await.as_slice(),
            [super::super::BatchAcquireOutcome::RetryableNoGrant {
                error: crate::LockError::Timeout { .. }
            }]
        ));
        assert!(client.list_lock_leases().await.is_empty(), "an expired item must never register a grant");
    }

    #[tokio::test(start_paused = true)]
    async fn typed_batch_registration_timeout_drops_the_unpublished_physical_guard() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        client.reaper_started.store(true, Ordering::Release);
        let resource = crate::ObjectKey::new("bucket", "typed-registration-timeout");
        let blocker = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(resource.clone(), "holder"))
            .await
            .expect("hold physical lock until preflight completes");
        let requests = [request(resource.clone(), "batch", Duration::from_secs(30)).with_acquire_timeout(Duration::from_secs(5))];
        let deadline = Instant::now() + Duration::from_millis(20);
        let mut acquire = Box::pin(tokio::task::unconstrained(client.acquire_locks_batch_until(&requests, deadline)));
        assert!(matches!(futures::poll!(&mut acquire), Poll::Pending));
        let (release_table, table_owner) = hold_guard_shard(client.get_shard(&requests[0].lock_id).clone());
        drop(blocker);
        assert!(matches!(futures::poll!(&mut acquire), Poll::Pending));
        assert_eq!(
            manager
                .as_fast_lock_manager()
                .expect("enabled manager")
                .get_shard(&resource)
                .active_guard_count(),
            1
        );
        tokio::time::advance(Duration::from_millis(21)).await;
        let result = acquire.await;
        assert!(matches!(result.as_slice(), [super::super::BatchAcquireOutcome::RetryableNoGrant { .. }]));
        assert_eq!(
            manager
                .as_fast_lock_manager()
                .expect("enabled manager")
                .get_shard(&resource)
                .active_guard_count(),
            0,
            "NoGrant must only be returned after the unpublished physical guard is dropped"
        );
        release_table.send(()).expect("release table");
        table_owner.join().expect("table owner finishes");
        assert!(client.list_lock_leases().await.is_empty());
    }

    #[test]
    fn legacy_acquisition_messages_remain_compatible() {
        let request = request(crate::ObjectKey::new("bucket", "legacy"), "owner", Duration::from_secs(30));
        assert_eq!(
            LocalAcquireFailure::Timeout.into_response(&request).error.as_deref(),
            Some("Lock acquisition timeout")
        );
        assert_eq!(
            LocalAcquireFailure::Conflict {
                current_owner: Arc::from("holder"),
                current_mode: crate::LockMode::Exclusive
            }
            .into_response(&request)
            .error
            .as_deref(),
            Some("Lock conflict: resource held by holder in Exclusive mode")
        );
    }

    fn request(resource: crate::ObjectKey, owner: &str, ttl: Duration) -> LockRequest {
        LockRequest::new(resource, LockType::Exclusive, owner)
            .with_ttl(ttl)
            .with_acquire_timeout(Duration::from_millis(80))
    }

    #[tokio::test(start_paused = true)]
    async fn unexpired_shared_acquisitions_and_reaper_do_not_scan_guard_entries() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        client.reaper_started.store(true, Ordering::Release);
        let resource = crate::ObjectKey::new("bucket", "unexpired-shared-registry");
        let mut requests = Vec::with_capacity(512);
        for _ in 0..512 {
            let request = LockRequest::new(resource.clone(), LockType::Shared, "reader");
            assert!(client.acquire_lock(&request).await.expect("register shared lease").success);
            requests.push(request);
        }
        assert_eq!(LocalClient::reclaim_expired_guards(&client.guard_storage).await, 0);
        {
            let registry = client.get_shard(&requests[0].lock_id).read().await;
            assert_eq!(registry.entries.len(), 512);
            assert_eq!(registry.expiry_scans, 0, "live lease acquisition and reaping must use the deadline hint");
            assert!(registry.next_expiry.is_some());
        }
        for request in &requests {
            assert!(client.release(&request.lock_id).await.expect("release shared lease"));
        }
        let registry = client.get_shard(&requests[0].lock_id).read().await;
        assert!(registry.entries.is_empty());
        assert_eq!(registry.next_expiry, None, "the final release must clear the deadline hint");
    }

    #[tokio::test(start_paused = true)]
    async fn same_shard_expiration_sweep_only_counts_the_requested_resource() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        client.reaper_started.store(true, Ordering::Release);
        let resource = crate::ObjectKey::new("bucket", "live-sweep-trigger");
        let shard_index = client.get_resource_shard_index(&resource);
        let other_resource = (0..4096)
            .map(|index| crate::ObjectKey::new("bucket", format!("expired-same-shard-{index}")))
            .find(|candidate| client.get_resource_shard_index(candidate) == shard_index)
            .expect("find an independent resource in the same guard shard");
        let live = request(resource.clone(), "live", Duration::from_secs(30));
        let expired = request(other_resource.clone(), "expired", Duration::from_secs(5));
        assert!(client.acquire_lock(&live).await.expect("register live lease").success);
        assert!(client.acquire_lock(&expired).await.expect("register earlier lease").success);
        tokio::time::advance(Duration::from_secs(5)).await;

        assert_eq!(client.reclaim_expired_guards_for_resource(&resource).await, 0);
        assert!(
            client
                .check_status(&expired.lock_id)
                .await
                .expect("expired lease status")
                .is_none()
        );
        assert!(client.check_status(&live.lock_id).await.expect("live lease status").is_some());
        let replacement = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(other_resource, "replacement"))
            .await
            .expect("the sweep must release the other resource's expired physical guard");
        drop(replacement);
        assert_eq!(client.reclaim_expired_guards_for_resource(&resource).await, 0);
        assert_eq!(client.get_shard(&live.lock_id).read().await.expiry_scans, 1);
        assert!(client.release(&live.lock_id).await.expect("release live lease"));
    }

    #[tokio::test(start_paused = true)]
    async fn refreshed_and_removed_earliest_leases_only_trigger_one_sweep_per_deadline() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        client.reaper_started.store(true, Ordering::Release);
        let resource = crate::ObjectKey::new("bucket", "refresh-expiry-hint");
        let short = LockRequest::new(resource.clone(), LockType::Shared, "short").with_ttl(Duration::from_secs(10));
        let long = LockRequest::new(resource.clone(), LockType::Shared, "long").with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&short).await.expect("short lease").success);
        assert!(client.acquire_lock(&long).await.expect("long lease").success);
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(client.refresh(&short.lock_id).await.expect("extend the earliest deadline"));
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(client.reclaim_expired_guards_for_resource(&resource).await, 0);
        assert_eq!(client.reclaim_expired_guards_for_resource(&resource).await, 0);
        assert_eq!(client.get_shard(&short.lock_id).read().await.expiry_scans, 1);

        assert!(
            client
                .release(&short.lock_id)
                .await
                .expect("remove the earliest surviving lease")
        );
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(client.reclaim_expired_guards_for_resource(&resource).await, 0);
        assert_eq!(client.reclaim_expired_guards_for_resource(&resource).await, 0);
        assert_eq!(client.get_shard(&long.lock_id).read().await.expiry_scans, 2);

        tokio::time::advance(Duration::from_secs(15)).await;
        assert_eq!(client.reclaim_expired_guards_for_resource(&resource).await, 1);
        let registry = client.get_shard(&long.lock_id).read().await;
        assert_eq!(registry.expiry_scans, 3);
        assert!(registry.entries.is_empty());
        assert_eq!(registry.next_expiry, None);
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_shared_id_replacement_preserves_earlier_expiration_and_reaper_cleanup() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        client.reaper_started.store(true, Ordering::Release);
        let resource = crate::ObjectKey::new("bucket", "replace-expiry-hint");
        let original = LockRequest::new(resource.clone(), LockType::Shared, "owner").with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&original).await.expect("register original lease").success);
        let replacement = original.clone().with_ttl(Duration::from_secs(5));
        assert!(
            client
                .acquire_lock(&replacement)
                .await
                .expect("replace the same grant identity")
                .success
        );
        assert_eq!(client.get_shard(&original.lock_id).read().await.entries.len(), 1);
        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        assert_eq!(backend.get_shard(&resource).active_guard_count(), 1);

        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(LocalClient::reclaim_expired_guards(&client.guard_storage).await, 1);
        assert_eq!(backend.get_shard(&resource).active_guard_count(), 0);
        assert!(
            client
                .check_status(&original.lock_id)
                .await
                .expect("replaced lease status")
                .is_none()
        );
        let registry = client.get_shard(&original.lock_id).read().await;
        assert_eq!(registry.expiry_scans, 1);
        assert_eq!(registry.next_expiry, None);
    }

    fn hold_guard_shard(shard: GuardShard) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(0);
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build the independent guard-table owner runtime");
            let guard = runtime.block_on(shard.write());
            entered_tx.send(()).expect("signal that the guard table is occupied");
            // A dropped controller also releases the table on test failure.
            let _ = release_rx.recv_timeout(Duration::from_secs(3));
            drop(guard);
        });
        entered_rx
            .recv_timeout(Duration::from_secs(3))
            .expect("guard-table owner must enter before the tested operation");
        (release_tx, thread)
    }

    #[tokio::test(start_paused = true)]
    async fn unpolled_registry_writer_does_not_block_compatible_acquisition() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        client.reaper_started.store(true, Ordering::Release);
        let first = LockRequest::new(crate::ObjectKey::new("bucket", ""), LockType::Shared, "first");
        assert!(client.acquire_lock(&first).await.expect("first shared lock").success);
        let (release_table, table_owner) = hold_guard_shard(client.get_shard(&first.lock_id).clone());
        let mut pending_release = Box::pin(client.release(&first.lock_id));
        assert!(matches!(futures::poll!(&mut pending_release), Poll::Pending));
        release_table.send(()).expect("release the occupied table");
        table_owner.join().expect("guard-table owner must finish");

        // The earlier writer is deliberately not polled: an unoccupied
        // bookkeeping table must remain usable by a currently running peer.
        let second = LockRequest::new(first.resource.clone(), LockType::Shared, "second");
        let response = client
            .acquire_lock(&second)
            .now_or_never()
            .expect("a sleeping registry writer must not reserve the available table")
            .expect("compatible shared acquisition should return a response");
        assert!(response.success);
        assert_eq!(
            manager
                .as_fast_lock_manager()
                .expect("enabled physical lock backend")
                .get_shard(&first.resource)
                .active_guard_count(),
            2
        );
        assert!(
            pending_release
                .await
                .expect("the earlier writer still releases its exact grant")
        );
        assert!(client.release(&second.lock_id).await.expect("release the second grant"));
        assert_eq!(
            manager
                .as_fast_lock_manager()
                .expect("enabled physical lock backend")
                .get_shard(&first.resource)
                .active_guard_count(),
            0
        );
    }

    #[tokio::test(start_paused = true)]
    async fn acquisition_deadline_rejects_registration_after_physical_grant() {
        for unlock_before_poll in [false, true] {
            let manager = Arc::new(GlobalLockManager::new());
            let client = LocalClient::with_manager(manager.clone());
            client.reaper_started.store(true, Ordering::Release);
            let resource = crate::ObjectKey::new("bucket", "registration-deadline");
            let blocker = manager
                .acquire_lock(crate::ObjectLockRequest::new_write(resource.clone(), "blocker"))
                .await
                .expect("hold the physical lock until guard-table preflight finishes");
            let request =
                request(resource.clone(), "owner", Duration::from_secs(30)).with_acquire_timeout(Duration::from_millis(20));
            let mut acquire = Box::pin(tokio::task::unconstrained(client.acquire_lock(&request)));
            assert!(matches!(futures::poll!(&mut acquire), Poll::Pending));
            let (release_table, table_owner) = hold_guard_shard(client.get_shard(&request.lock_id).clone());
            drop(blocker);
            assert!(matches!(futures::poll!(&mut acquire), Poll::Pending));
            assert_eq!(
                manager
                    .as_fast_lock_manager()
                    .expect("enabled physical lock backend")
                    .get_shard(&resource)
                    .active_guard_count(),
                1,
                "the tested future owns a physical grant"
            );
            tokio::time::advance(Duration::from_millis(21)).await;
            if unlock_before_poll {
                release_table.send(()).expect("make registration ready after its deadline");
                table_owner.join().expect("guard-table owner must finish");
                assert!(!acquire.await.expect("expired registration response").success);
            } else {
                let response = timeout(Duration::from_millis(100), &mut acquire)
                    .await
                    .expect("registration must honor its deadline while the table remains occupied")
                    .expect("expired registration response");
                assert!(!response.success);
                release_table.send(()).expect("release the occupied table");
                table_owner.join().expect("guard-table owner must finish");
            }
            assert!(
                client
                    .check_status(&request.lock_id)
                    .await
                    .expect("check the expired identity")
                    .is_none()
            );
            assert_eq!(
                manager
                    .as_fast_lock_manager()
                    .expect("enabled physical lock backend")
                    .get_shard(&resource)
                    .active_guard_count(),
                0,
                "expired registration must release its grant"
            );
            assert!(
                manager
                    .acquire_lock(crate::ObjectLockRequest::new_write(resource, "next-owner"))
                    .await
                    .is_ok(),
                "the next owner must not inherit an abandoned physical grant"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_registration_releases_the_unpublished_physical_grant() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        client.reaper_started.store(true, Ordering::Release);
        let resource = crate::ObjectKey::new("bucket", "cancel-registration");
        let blocker = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(resource.clone(), "blocker"))
            .await
            .expect("hold the physical lock through registry preflight");
        let request = request(resource.clone(), "cancelled", Duration::from_secs(30));
        let mut acquire = Box::pin(tokio::task::unconstrained(client.acquire_lock(&request)));
        assert!(matches!(futures::poll!(&mut acquire), Poll::Pending));
        let (release_table, table_owner) = hold_guard_shard(client.get_shard(&request.lock_id).clone());
        drop(blocker);
        assert!(matches!(futures::poll!(&mut acquire), Poll::Pending));
        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        assert_eq!(backend.get_shard(&resource).active_guard_count(), 1);
        drop(acquire);
        assert_eq!(backend.get_shard(&resource).active_guard_count(), 0);
        assert!(
            manager
                .acquire_lock(crate::ObjectLockRequest::new_write(resource, "next-owner"))
                .await
                .is_ok(),
            "cancellation must release the physical lock without waiting for the table"
        );
        release_table.send(()).expect("release the occupied table");
        table_owner.join().expect("guard-table owner must finish");
        assert!(
            client
                .check_status(&request.lock_id)
                .await
                .expect("check cancelled identity")
                .is_none()
        );
        assert!(client.list_lock_leases().await.is_empty());
    }

    #[tokio::test]
    async fn cancelling_a_registry_waiter_keeps_other_waiters_live() {
        let shard = Arc::new(GuardRegistry::default());
        let (release_table, table_owner) = hold_guard_shard(shard.clone());
        let mut cancelled = Box::pin(shard.write());
        let mut survivor = Box::pin(shard.read());
        assert!(matches!(futures::poll!(&mut cancelled), Poll::Pending));
        assert!(matches!(futures::poll!(&mut survivor), Poll::Pending));
        drop(cancelled);
        release_table.send(()).expect("wake registry waiters");
        table_owner.join().expect("guard-table owner must finish");
        let access = timeout(Duration::from_millis(100), survivor)
            .await
            .expect("a cancelled waiter must not consume another waiter's unlock notification");
        assert!(access.entries.is_empty());
    }

    #[tokio::test]
    async fn uncontended_registry_access_retains_cooperative_scheduling() {
        let shard = GuardRegistry::default();
        let mut yielded = false;
        for _ in 0..1024 {
            match shard.read().now_or_never() {
                Some(access) => drop(access),
                None => {
                    yielded = true;
                    break;
                }
            }
        }
        assert!(yielded, "a loop of ready registry operations must still yield to other executor tasks");
    }

    #[tokio::test]
    async fn repeated_shared_identity_replaces_only_its_previous_physical_guard() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        let request = LockRequest::new(crate::ObjectKey::new("bucket", ""), LockType::Shared, "owner");
        assert!(client.acquire_lock(&request).await.expect("first shared grant").success);
        assert!(client.acquire_lock(&request).await.expect("repeated shared identity").success);
        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        assert_eq!(backend.get_shard(&request.resource).active_guard_count(), 1);
        assert_eq!(client.list_lock_leases().await.len(), 1);
        assert!(client.release(&request.lock_id).await.expect("release the replacement grant"));
        assert_eq!(backend.get_shard(&request.resource).active_guard_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hot_shared_registry_keeps_refresh_reaper_and_snapshots_live() {
        for width in [64, 128] {
            let manager = Arc::new(GlobalLockManager::new());
            let client = Arc::new(LocalClient::with_manager_and_reaper_interval(manager.clone(), Duration::from_millis(1)));
            let resource = crate::ObjectKey::new("bucket", "");
            let expired = LockRequest::new(resource.clone(), LockType::Shared, "expired").with_ttl(Duration::ZERO);
            assert!(client.acquire_lock(&expired).await.expect("expired seed grant").success);
            let acquired = Arc::new(tokio::sync::Barrier::new(width + 1));
            let observed = Arc::new(Notify::new());
            let mut tasks = tokio::task::JoinSet::new();
            for index in 0..width {
                let client = client.clone();
                let resource = resource.clone();
                let acquired = acquired.clone();
                let observed = observed.clone();
                tasks.spawn(async move {
                    for iteration in 0..8 {
                        let request = LockRequest::new(resource.clone(), LockType::Shared, format!("load-{index}"));
                        assert!(client.acquire_lock(&request).await.expect("concurrent shared grant").success);
                        if iteration == 0 {
                            let notification = observed.notified();
                            tokio::pin!(notification);
                            notification.as_mut().enable();
                            acquired.wait().await;
                            notification.await;
                        } else {
                            tokio::task::yield_now().await;
                        }
                        assert!(client.refresh(&request.lock_id).await.expect("refresh concurrent grant"));
                        assert!(
                            client
                                .check_status(&request.lock_id)
                                .await
                                .expect("read concurrent grant")
                                .is_some()
                        );
                        assert!(client.release(&request.lock_id).await.expect("release concurrent grant"));
                    }
                });
            }
            timeout(Duration::from_secs(5), acquired.wait())
                .await
                .expect("all shared grants must reach the snapshot gate");
            let snapshot = client.list_lock_leases().await;
            assert_eq!(snapshot.iter().filter(|lease| lease.owner.starts_with("load-")).count(), width);
            observed.notify_waiters();
            let mut completed = 0;
            timeout(Duration::from_secs(5), async {
                while let Some(result) = tasks.join_next().await {
                    result.expect("all shared grant workers must finish");
                    completed += 1;
                    let _ = client.list_lock_leases().await;
                }
            })
            .await
            .expect("refresh, cleanup, and concurrent snapshots must make progress");
            assert_eq!(completed, width);
            wait_until_reaped(&client, &expired.lock_id).await;
            assert!(client.list_lock_leases().await.is_empty());
            assert!(
                manager
                    .as_fast_lock_manager()
                    .expect("enabled physical lock backend")
                    .list_locks()
                    .is_empty()
            );
        }
    }

    async fn wait_until_reaped(client: &LocalClient, lock_id: &LockId) {
        for _ in 0..80 {
            if client.check_status(lock_id).await.unwrap().is_none() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("lock guard was not reaped before test deadline");
    }

    #[tokio::test]
    async fn acquire_does_not_wait_on_unrelated_guard_shards() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_secs(60));
        client.reaper_started.store(true, Ordering::Release);
        let resource = crate::ObjectKey::new("bucket", "resource-shard-hot-path");
        let target_shard = client.get_resource_shard_index(&resource);

        let mut unrelated_writes = Vec::new();
        for (index, shard) in client.guard_storage.iter().enumerate() {
            if index != target_shard {
                unrelated_writes.push(shard.write().await);
            }
        }

        let lock_request = request(resource, "owner", Duration::from_secs(30));
        let response = client
            .acquire_lock(&lock_request)
            .now_or_never()
            .expect("an acquire must not sweep unrelated guard shards")
            .expect("local acquire should return a response");
        assert!(response.success);

        drop(unrelated_writes);
        assert!(client.release(&lock_request.lock_id).await.unwrap());
    }

    #[tokio::test]
    async fn reclaim_expired_guard_only_writes_the_resource_shard() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_secs(60));
        client.reaper_started.store(true, Ordering::Release);
        let resource = crate::ObjectKey::new("bucket", "resource-shard-expired");
        let target_shard = client.get_resource_shard_index(&resource);
        let expired = request(resource.clone(), "expired-owner", Duration::ZERO);
        assert!(client.acquire_lock(&expired).await.unwrap().success);

        let mut unrelated_writes = Vec::new();
        for (index, shard) in client.guard_storage.iter().enumerate() {
            if index != target_shard {
                unrelated_writes.push(shard.write().await);
            }
        }

        let replacement = request(resource, "replacement-owner", Duration::from_secs(30));
        let response = client
            .acquire_lock(&replacement)
            .now_or_never()
            .expect("expired guard reclaim must only write the resource shard")
            .expect("local acquire should return a response");
        assert!(response.success);

        drop(unrelated_writes);
        assert!(client.release(&replacement.lock_id).await.unwrap());
    }

    #[tokio::test]
    async fn acquire_deadline_includes_resource_shard_reclaim_wait() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_secs(60));
        client.reaper_started.store(true, Ordering::Release);
        let resource = crate::ObjectKey::new("bucket", "resource-shard-deadline");
        let target_shard = client.get_resource_shard_index(&resource);
        let (release_table, table_owner) = hold_guard_shard(client.guard_storage[target_shard].clone());
        let lock_request = request(resource, "owner", Duration::from_secs(30)).with_acquire_timeout(Duration::from_millis(10));

        let response = tokio::time::timeout(Duration::from_millis(100), client.acquire_lock(&lock_request))
            .await
            .expect("acquire should return after its reclaim budget expires")
            .expect("local acquire should return a response");
        assert!(!response.success);
        release_table.send(()).expect("release the occupied resource table");
        table_owner.join().expect("guard-table owner must finish");
    }

    #[tokio::test]
    async fn acquire_rejects_a_lock_id_for_another_resource() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let mut lock_request = request(crate::ObjectKey::new("bucket", "requested"), "owner", Duration::from_secs(30));
        lock_request.lock_id.resource = crate::ObjectKey::new("bucket", "other");

        let response = client.acquire_lock(&lock_request).await.unwrap();
        assert!(!response.success);
        assert!(response.error.unwrap().contains("does not match"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn expired_guard_is_reaped_without_resource_reacquire() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager_and_reaper_interval(manager.clone(), Duration::from_millis(5));
        let request = request(crate::ObjectKey::new("bucket", "unique-chunk"), "owner-a", Duration::from_millis(10));
        let lock_id = request.lock_id.clone();

        assert!(client.acquire_lock(&request).await.unwrap().success);
        assert!(client.check_status(&lock_id).await.unwrap().is_some());
        tokio::time::sleep(Duration::from_millis(15)).await;
        wait_until_reaped(&client, &lock_id).await;
        assert!(
            client.list_lock_leases().await.is_empty(),
            "reaped guards must disappear from lease diagnostics"
        );

        let direct = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(request.resource.clone(), "owner-b"))
            .await;
        assert!(direct.is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sibling_client_cannot_reclaim_but_owner_reaper_releases_shared_lock() {
        let manager = Arc::new(GlobalLockManager::new());
        let owner = LocalClient::with_manager_and_reaper_interval(manager.clone(), Duration::from_millis(5));
        let contender = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_millis(5));
        let request_a = request(crate::ObjectKey::new("bucket", "shared-resource"), "owner-a", Duration::from_millis(10));
        assert!(owner.acquire_lock(&request_a).await.unwrap().success);

        let request_b = request(request_a.resource.clone(), "owner-b", Duration::from_millis(20))
            .with_acquire_timeout(Duration::from_millis(5));
        assert!(!contender.acquire_lock(&request_b).await.unwrap().success);

        tokio::time::sleep(Duration::from_millis(25)).await;
        assert!(owner.check_status(&request_a.lock_id).await.unwrap().is_none());
        assert!(contender.acquire_lock(&request_b).await.unwrap().success);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refresh_wins_before_deadline_and_reaper_wins_after_deadline() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_millis(5));
        let request = request(crate::ObjectKey::new("bucket", "refresh-race"), "owner-a", Duration::from_millis(25));
        let lock_id = request.lock_id.clone();
        assert!(client.acquire_lock(&request).await.unwrap().success);

        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(client.refresh(&lock_id).await.unwrap());
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(client.check_status(&lock_id).await.unwrap().is_some());
        wait_until_reaped(&client, &lock_id).await;
    }

    #[tokio::test(start_paused = true)]
    async fn lease_snapshot_tracks_refresh_without_resetting_acquisition_time() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_secs(60));
        client.reaper_started.store(true, Ordering::Release);
        let lock_request = request(crate::ObjectKey::new("bucket", "lease-snapshot"), "owner-a", Duration::from_secs(30));
        let lock_id = lock_request.lock_id.clone();

        assert!(
            client
                .acquire_lock(&lock_request)
                .await
                .expect("lease-backed lock should acquire")
                .success
        );
        let initial = client.list_lock_leases().await.pop().expect("acquired lock should be listed");
        let initial_status = client
            .check_status(&lock_id)
            .await
            .expect("initial lock status should be readable")
            .expect("newly acquired lock should remain held");
        assert_eq!(initial_status.last_refreshed, initial_status.acquired_at);

        tokio::time::advance(Duration::from_secs(20)).await;
        let aging = client
            .list_lock_leases()
            .await
            .pop()
            .expect("held lock should remain listed before refresh");
        assert_eq!(aging.remaining_ttl, Duration::from_secs(10));
        let aging_status = client
            .check_status(&lock_id)
            .await
            .expect("aging lock status should be readable")
            .expect("aging lock should remain held");
        assert_eq!(aging_status.last_refreshed, initial_status.last_refreshed);

        assert!(client.refresh(&lock_id).await.expect("refresh should return a result"));

        let refreshed = client
            .list_lock_leases()
            .await
            .pop()
            .expect("refreshed lock should be listed");
        let status = client
            .check_status(&lock_id)
            .await
            .expect("lock status should be readable")
            .expect("refreshed lock should remain held");

        assert_eq!(refreshed.acquired_at, initial.acquired_at);
        assert_eq!(refreshed.guard_id, initial.guard_id);
        assert_eq!(status.acquired_at, initial.acquired_at);
        assert!(status.last_refreshed > initial_status.last_refreshed);
        assert_eq!(refreshed.remaining_ttl, Duration::from_secs(30));

        tokio::time::advance(Duration::from_secs(30)).await;
        let expired = client
            .list_lock_leases()
            .await
            .pop()
            .expect("unreaped lease should remain listed");
        assert_eq!(expired.remaining_ttl, Duration::ZERO);
    }

    #[tokio::test]
    async fn refresh_rejects_a_force_revoked_grant_and_preserves_its_successor() {
        let backend = Arc::new(crate::FastObjectLockManager::new());
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::Enabled(backend.clone())));
        let resource = crate::ObjectKey::new("bucket", "refresh-after-force-unlock");
        let old = request(resource.clone(), "owner", Duration::from_secs(60));
        let successor = request(resource.clone(), "owner", Duration::from_secs(60));

        assert!(client.acquire_lock(&old).await.expect("first grant").success);
        assert_eq!(backend.force_unlock(&resource), 1);
        assert!(client.acquire_lock(&successor).await.expect("successor grant").success);
        assert_eq!(
            client
                .check_status(&old.lock_id)
                .await
                .expect("status lookup")
                .expect("old lease")
                .status,
            LockStatus::ForceReleased
        );

        assert!(!client.refresh(&old.lock_id).await.expect("reject revoked lease"));
        assert!(client.check_status(&old.lock_id).await.expect("status lookup").is_none());
        assert!(client.refresh(&successor.lock_id).await.expect("renew current lease"));
        assert!(backend.get_lock_info(&resource).is_some());
        assert!(client.release(&successor.lock_id).await.expect("release successor"));
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_after_expiry_releases_guard_without_reviving_it() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_secs(60));
        client.reaper_started.store(true, Ordering::Release);
        let lock_request = request(
            crate::ObjectKey::new("bucket", "refresh-after-expiry"),
            "owner-a",
            Duration::from_secs(10),
        );
        let lock_id = lock_request.lock_id.clone();

        assert!(
            client
                .acquire_lock(&lock_request)
                .await
                .expect("initial owner should acquire the lock")
                .success
        );
        tokio::time::advance(Duration::from_secs(11)).await;

        assert!(
            !client
                .refresh(&lock_id)
                .await
                .expect("expired refresh should return a result"),
            "an expired guard must not be refreshed"
        );
        assert!(
            client
                .check_status(&lock_id)
                .await
                .expect("expired guard status should be readable")
                .is_none(),
            "expired guard should be removed after refresh"
        );

        let contender = request(
            crate::ObjectKey::new("bucket", "refresh-after-expiry"),
            "owner-b",
            Duration::from_secs(10),
        );
        assert!(
            client
                .acquire_lock(&contender)
                .await
                .expect("contender should receive an acquisition result")
                .success,
            "released guard must be acquirable by a new owner"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn zero_ttl_is_reaped_and_oversized_ttl_does_not_panic() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_millis(5));

        let zero = request(crate::ObjectKey::new("bucket", "zero-ttl"), "owner-zero", Duration::ZERO);
        let zero_id = zero.lock_id.clone();
        assert!(client.acquire_lock(&zero).await.unwrap().success);
        wait_until_reaped(&client, &zero_id).await;

        let huge = request(crate::ObjectKey::new("bucket", "huge-ttl"), "owner-huge", Duration::MAX);
        let huge_id = huge.lock_id.clone();
        assert!(client.acquire_lock(&huge).await.unwrap().success);
        wait_until_reaped(&client, &huge_id).await;
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_retry_preserves_total_deadline() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_secs(60));
        let first = request(crate::ObjectKey::new("bucket", "deadline-budget"), "owner-a", Duration::from_millis(10));
        assert!(client.acquire_lock(&first).await.unwrap().success);

        let second =
            request(first.resource.clone(), "owner-b", Duration::from_millis(30)).with_acquire_timeout(Duration::from_millis(60));
        let started = Instant::now();
        let response = client.acquire_lock(&second).await.unwrap();
        assert!(!response.success, "the first attempt consumed the caller's acquire budget");
        assert!(
            (Duration::from_millis(60)..Duration::from_millis(100)).contains(&started.elapsed()),
            "contention must consume the acquire budget exactly once"
        );
        let recovered = client.acquire_lock(&second).await.unwrap();
        assert!(recovered.success, "the reclaimed guard must be available to the next request");
    }

    #[tokio::test]
    async fn cache_fence_stamp_advances_only_for_exclusive_grants() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let resource = crate::ObjectKey::new("bucket", "cache-fence");
        let ordinary = LockRequest::new(resource.clone(), LockType::Shared, "ordinary-reader");
        let ordinary_response = client.acquire_lock(&ordinary).await.expect("ordinary shared grant");
        assert!(
            ordinary_response.cache_fence_stamp.is_none(),
            "ordinary shared locks preserve their wire shape"
        );
        assert!(client.release(&ordinary.lock_id).await.expect("release ordinary reader"));

        let first_read = LockRequest::new(resource.clone(), LockType::Shared, "reader-a").request_cache_fence_stamp();
        let first = client
            .acquire_lock(&first_read)
            .await
            .expect("first shared grant")
            .cache_fence_stamp
            .expect("new local voter supplies a stamp");
        assert!(client.release(&first_read.lock_id).await.expect("release first reader"));

        let write = LockRequest::new(resource.clone(), LockType::Exclusive, "writer");
        let write_response = client.acquire_lock(&write).await.expect("exclusive grant");
        assert!(
            write_response.cache_fence_stamp.is_none(),
            "exclusive grants advance without adding response bytes"
        );
        assert!(client.release(&write.lock_id).await.expect("release writer"));

        let second_read = LockRequest::new(resource, LockType::Shared, "reader-b").request_cache_fence_stamp();
        let second = client
            .acquire_lock(&second_read)
            .await
            .expect("second shared grant")
            .cache_fence_stamp
            .expect("second shared grant supplies a stamp");
        assert_eq!(second.voter_boot_id(), first.voter_boot_id());
        assert_eq!(second.shard_index(), first.shard_index());
        assert_eq!(second.generation(), first.generation() + 1);
    }

    #[tokio::test]
    async fn cache_fence_voter_restart_changes_boot_identity() {
        let resource = crate::ObjectKey::new("bucket", "restart");
        let request = LockRequest::new(resource, LockType::Shared, "reader").request_cache_fence_stamp();
        let first = LocalClient::with_manager(Arc::new(GlobalLockManager::new()))
            .acquire_lock(&request)
            .await
            .expect("first voter grant")
            .cache_fence_stamp
            .expect("first voter stamp");
        let second = LocalClient::with_manager(Arc::new(GlobalLockManager::new()))
            .acquire_lock(&request)
            .await
            .expect("restarted voter grant")
            .cache_fence_stamp
            .expect("restarted voter stamp");
        assert_ne!(first.voter_boot_id(), second.voter_boot_id());
    }

    #[tokio::test]
    async fn cache_fence_generation_overflow_permanently_withholds_proof() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let resource = crate::ObjectKey::new("bucket", "overflow");
        let shard = cache_fence_shard_index(&resource);
        client.cache_fence_generations[usize::from(shard)].store(u64::MAX - 1, Ordering::Release);

        let write = LockRequest::new(resource.clone(), LockType::Exclusive, "writer");
        let response = client
            .acquire_lock(&write)
            .await
            .expect("overflowing exclusive grant remains a valid lock");
        assert!(response.success);
        assert!(response.cache_fence_stamp.is_none(), "exhausted generation cannot authorize cache use");
        assert!(client.release(&write.lock_id).await.expect("release overflow writer"));

        let read = LockRequest::new(resource, LockType::Shared, "reader").request_cache_fence_stamp();
        let response = client
            .acquire_lock(&read)
            .await
            .expect("shared grant after overflow remains a valid lock");
        assert!(response.success);
        assert!(
            response.cache_fence_stamp.is_none(),
            "overflowed shard stays fail closed until voter restart"
        );
    }

    #[tokio::test]
    async fn cache_fence_hash_collision_causes_only_conservative_invalidation() {
        let mut seen = std::collections::HashMap::new();
        let (first_key, second_key) = (0..=CACHE_FENCE_SHARD_COUNT)
            .find_map(|index| {
                let key = crate::ObjectKey::new("bucket", format!("collision-{index}"));
                let shard = cache_fence_shard_index(&key);
                seen.insert(shard, key.clone()).map(|previous| (previous, key))
            })
            .expect("4097 keys must contain a collision across 4096 shards");
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));

        let first_read = LockRequest::new(first_key.clone(), LockType::Shared, "reader-a").request_cache_fence_stamp();
        let before = client
            .acquire_lock(&first_read)
            .await
            .expect("first collision reader")
            .cache_fence_stamp
            .expect("first collision stamp");
        assert!(
            client
                .release(&first_read.lock_id)
                .await
                .expect("release first collision reader")
        );

        let other_write = LockRequest::new(second_key, LockType::Exclusive, "writer");
        assert!(client.acquire_lock(&other_write).await.expect("colliding writer").success);
        assert!(client.release(&other_write.lock_id).await.expect("release colliding writer"));

        let second_read = LockRequest::new(first_key, LockType::Shared, "reader-b").request_cache_fence_stamp();
        let after = client
            .acquire_lock(&second_read)
            .await
            .expect("second collision reader")
            .cache_fence_stamp
            .expect("second collision stamp");
        assert_eq!(after.generation(), before.generation() + 1);
    }

    #[tokio::test(start_paused = true)]
    async fn default_reaper_reclaims_expired_read_lock_without_reacquire_or_diagnostics() {
        assert_eq!(DEFAULT_LEASE_REAPER_INTERVAL, Duration::from_millis(200));
        assert_eq!(LocalClient::new().reaper_interval, DEFAULT_LEASE_REAPER_INTERVAL);

        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        let resource = crate::ObjectKey::new("jepsen-xpool-worm", ".rustfs-table/warehouses/default/publication.lock");
        let read_req =
            LockRequest::new(resource.clone(), LockType::Shared, "peer-n6").with_ttl(crate::fast_lock::DEFAULT_LOCK_TIMEOUT);
        assert!(
            client
                .acquire_lock(&read_req)
                .await
                .expect("acquire default-ttl shared lock")
                .success
        );

        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        tokio::time::advance(Duration::from_secs(29)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            backend.get_shard(&resource).active_guard_count(),
            1,
            "unexpired read lock must remain held before its 30s lease deadline"
        );

        // Advance just past the 30s lease plus one 200ms reaper interval without calling
        // list_lock_leases() or issuing any acquire on the same shard.
        tokio::time::advance(Duration::from_millis(1_250)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            backend.get_shard(&resource).active_guard_count(),
            0,
            "default 200ms reaper must release the physical guard within 250ms after expiry"
        );
        assert!(
            client
                .check_status(&read_req.lock_id)
                .await
                .expect("check reaped read lock status")
                .is_none()
        );
        let writer = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(resource, "writer"))
            .await
            .expect("conflicting writer must succeed immediately once the expired read guard is reaped");
        drop(writer);
    }

    #[tokio::test(start_paused = true)]
    async fn default_reaper_preserves_refreshed_read_lock_and_reclaims_after_extended_deadline() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        let resource = crate::ObjectKey::new("jepsen-xpool-worm", "");
        let read_req =
            LockRequest::new(resource.clone(), LockType::Shared, "peer-n6").with_ttl(crate::fast_lock::DEFAULT_LOCK_TIMEOUT);
        assert!(
            client
                .acquire_lock(&read_req)
                .await
                .expect("acquire default-ttl bucket read lock")
                .success
        );

        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        tokio::time::advance(Duration::from_secs(20)).await;
        assert!(
            client
                .refresh(&read_req.lock_id)
                .await
                .expect("refresh shared lease before deadline")
        );

        // Cross the original 30s deadline (which triggers one due-hint rescan on the shard)
        // and verify the refreshed lease remains held until t=50s.
        tokio::time::advance(Duration::from_secs(15)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            backend.get_shard(&resource).active_guard_count(),
            1,
            "refreshed read lock must survive past its original deadline"
        );
        assert!(
            client
                .check_status(&read_req.lock_id)
                .await
                .expect("read refreshed lease status")
                .is_some()
        );

        tokio::time::advance(Duration::from_secs(17)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            backend.get_shard(&resource).active_guard_count(),
            0,
            "default 1s reaper must release the physical guard promptly after the refreshed deadline"
        );
        let writer = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(resource, "writer"))
            .await
            .expect("conflicting writer must succeed after the refreshed lease expires");
        drop(writer);
    }

    #[tokio::test(start_paused = true)]
    async fn reaper_releases_earlier_shard_before_waiting_on_contended_later_shard() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        client.reaper_started.store(true, Ordering::Release);

        let mut early_resource = None;
        let mut later_resource = None;
        for index in 0..4096 {
            let candidate = crate::ObjectKey::new("bucket", format!("shard-order-{index}"));
            let shard_idx = client.get_resource_shard_index(&candidate);
            if shard_idx == 0 && early_resource.is_none() {
                early_resource = Some(candidate);
            } else if shard_idx > 0 && later_resource.is_none() {
                later_resource = Some(candidate);
            }
            if early_resource.is_some() && later_resource.is_some() {
                break;
            }
        }
        let early_resource = early_resource.expect("find resource hashed to shard 0");
        let later_resource = later_resource.expect("find resource hashed to a later shard");
        let later_shard_idx = client.get_resource_shard_index(&later_resource);

        let early_req =
            LockRequest::new(early_resource.clone(), LockType::Shared, "owner-early").with_ttl(Duration::from_secs(5));
        let later_req =
            LockRequest::new(later_resource.clone(), LockType::Shared, "owner-later").with_ttl(Duration::from_secs(5));
        assert!(
            client
                .acquire_lock(&early_req)
                .await
                .expect("acquire early shard lock")
                .success
        );
        assert!(
            client
                .acquire_lock(&later_req)
                .await
                .expect("acquire later shard lock")
                .success
        );

        tokio::time::advance(Duration::from_secs(5)).await;

        let (release_later, later_owner) = hold_guard_shard(client.guard_storage[later_shard_idx].clone());
        let mut sweep = Box::pin(LocalClient::reclaim_expired_guards(&client.guard_storage));
        assert!(
            matches!(futures::poll!(&mut sweep), Poll::Pending),
            "sweep must pause while the later shard is contended"
        );

        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        assert_eq!(
            backend.get_shard(&early_resource).active_guard_count(),
            0,
            "expired physical guard from earlier shard must already be released outside the shard lock"
        );
        let writer = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(early_resource, "writer"))
            .await
            .expect("writer on earlier shard must not be blocked by later shard contention");
        drop(writer);

        release_later.send(()).expect("release contended later shard");
        later_owner.join().expect("later shard owner must finish");
        assert_eq!(sweep.await, 2);
        assert_eq!(backend.get_shard(&later_resource).active_guard_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn default_reaper_reclaims_expired_read_lock_under_hot_shard_contention_within_budget() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = Arc::new(LocalClient::with_manager(manager.clone()));
        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        let expired_resource = crate::ObjectKey::new("jepsen-xpool-worm", "expired-hot-target");
        let hot_shard = client.get_resource_shard_index(&expired_resource);
        let contending_resource = (0..4096)
            .map(|index| crate::ObjectKey::new("jepsen-xpool-worm", format!("hot-peer-{index}")))
            .find(|candidate| {
                candidate != &expired_resource
                    && client.get_resource_shard_index(candidate) == hot_shard
                    && !Arc::ptr_eq(backend.get_shard(candidate), backend.get_shard(&expired_resource))
            })
            .expect("find sibling resource sharing the hot guard shard on a distinct backend shard");

        // Pre-register sibling leases on the same guard shard and continuously refresh/inspect
        // them. Unlike acquire_lock(), refresh() contends on the shard write lock without running
        // eager reclaim, so only the background 1s reaper can release `expired_resource`.
        let mut sibling_ids = Vec::with_capacity(8);
        for worker_idx in 0..8 {
            let req = LockRequest::new(contending_resource.clone(), LockType::Shared, format!("hot-{worker_idx}"))
                .with_ttl(Duration::from_secs(30));
            assert!(
                client
                    .acquire_lock(&req)
                    .await
                    .expect("register contending sibling read lock")
                    .success
            );
            sibling_ids.push(req.lock_id);
        }

        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = tokio::task::JoinSet::new();
        for lock_id in sibling_ids.clone() {
            let client = client.clone();
            let stop = stop.clone();
            workers.spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    assert!(client.refresh(&lock_id).await.expect("hot worker refresh"));
                    let _ = client.check_status(&lock_id).await.expect("hot worker status");
                    tokio::task::yield_now().await;
                }
            });
        }

        let ttl = Duration::from_millis(100);
        let expired_req = LockRequest::new(expired_resource.clone(), LockType::Shared, "peer-n6").with_ttl(ttl);
        let acquired_at = Instant::now();
        assert!(
            client
                .acquire_lock(&expired_req)
                .await
                .expect("acquire target read lock on hot shard")
                .success
        );

        let expiry_at = acquired_at + ttl;
        let deadline = expiry_at + Duration::from_secs(3);
        while backend.get_lock_info(&expired_resource).is_some() {
            assert!(
                Instant::now() < deadline,
                "default 1s reaper failed to release expired read guard within 3s under hot-shard contention"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(backend.get_shard(&expired_resource).active_guard_count(), 0);

        let writer = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(expired_resource, "writer"))
            .await
            .expect("writer must succeed once the expired read guard is physically released");
        drop(writer);

        stop.store(true, Ordering::Relaxed);
        while let Some(joined) = workers.join_next().await {
            joined.expect("hot-shard worker must exit cleanly");
        }
        for lock_id in sibling_ids {
            assert!(client.release(&lock_id).await.expect("release contending sibling read lock"));
        }
        assert_eq!(backend.get_shard(&contending_resource).active_guard_count(), 0);
    }

    #[tokio::test]
    async fn reclaim_all_local_guards_for_owner_incarnation_fences_old_epoch_and_preserves_new_epoch() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let restarted_owner = format!("restarted-peer-{}:9000", uuid::Uuid::new_v4());
        let healthy_owner = format!("healthy-peer-{}:9000", uuid::Uuid::new_v4());
        let old_epoch = uuid::Uuid::new_v4();
        let new_epoch = uuid::Uuid::new_v4();

        // 1. Old incarnation acquires a write lock before the peer restarts.
        let stale_write_key = crate::ObjectKey::new("bucket", "cross-pool-write-old");
        let stale_write = LockRequest::new(stale_write_key.clone(), LockType::Exclusive, &restarted_owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&stale_write).await.expect("stale write grant").success);

        // 2. Peer restarts and its new incarnation acquires a write lock BEFORE the async sweep runs.
        let fresh_write_key = crate::ObjectKey::new("bucket", "cross-pool-write-new");
        let fresh_write = LockRequest::new(fresh_write_key.clone(), LockType::Exclusive, &restarted_owner)
            .with_owner_incarnation(new_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&fresh_write).await.expect("fresh write grant").success);

        // 3. Legacy/local guard for the same owner with no incarnation tag, plus an unrelated healthy peer.
        let legacy_write_key = crate::ObjectKey::new("bucket", "cross-pool-write-legacy");
        let legacy_write =
            LockRequest::new(legacy_write_key.clone(), LockType::Exclusive, &restarted_owner).with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&legacy_write).await.expect("legacy write grant").success);

        let healthy_write_key = crate::ObjectKey::new("bucket", "healthy-write");
        let healthy_write = LockRequest::new(healthy_write_key.clone(), LockType::Exclusive, &healthy_owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(
            client
                .acquire_lock(&healthy_write)
                .await
                .expect("healthy write grant")
                .success
        );

        // Synchronously retire old_epoch and sweep only (restarted_owner, old_epoch).
        retire_local_owner_incarnation(&restarted_owner, old_epoch);
        let reclaimed = reclaim_all_local_guards_for_owner_incarnation(&restarted_owner.to_ascii_uppercase(), old_epoch).await;
        assert_eq!(reclaimed, 1, "expected only the retired incarnation's guard to be reclaimed");

        // Stale key is immediately available to new writers.
        let contender = LockRequest::new(stale_write_key, LockType::Exclusive, &healthy_owner)
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            client
                .acquire_lock(&contender)
                .await
                .expect("contender after reclaim")
                .success,
            "reclaimed cross-pool write lock must immediately admit new writers"
        );
        assert!(client.release(&contender.lock_id).await.expect("release contender"));

        // Late RPC carrying the retired old_epoch must be rejected immediately.
        let late_stale_key = crate::ObjectKey::new("bucket", "cross-pool-write-late-old");
        let late_stale = LockRequest::new(late_stale_key.clone(), LockType::Exclusive, &restarted_owner)
            .with_owner_incarnation(old_epoch)
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            !client.acquire_lock(&late_stale).await.expect("late stale attempt").success,
            "retired incarnation must not be granted new locks"
        );
        let late_outcomes = client
            .acquire_locks_batch_until(std::slice::from_ref(&late_stale), Instant::now() + Duration::from_millis(50))
            .await;
        assert!(
            matches!(late_outcomes.as_slice(), [super::super::BatchAcquireOutcome::TerminalNoGrant { .. }]),
            "retired incarnation batch acquire must fail terminally without grant"
        );

        // New incarnation's lock, legacy untagged lock, and unrelated peer's lock must all remain intact.
        for (label, key) in [
            ("new incarnation", fresh_write_key),
            ("legacy untagged", legacy_write_key),
            ("unrelated peer", healthy_write_key),
        ] {
            let blocked =
                LockRequest::new(key, LockType::Exclusive, "other-peer:9000").with_acquire_timeout(Duration::from_millis(20));
            assert!(
                !client.acquire_lock(&blocked).await.expect("blocked check").success,
                "{label} guard must remain held after reclaiming old_epoch"
            );
        }

        // New incarnation can still acquire additional locks after old_epoch is retired.
        let fresh_after_retire = LockRequest::new(late_stale_key, LockType::Exclusive, &restarted_owner)
            .with_owner_incarnation(new_epoch)
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            client
                .acquire_lock(&fresh_after_retire)
                .await
                .expect("fresh incarnation after retire")
                .success,
            "new incarnation must continue acquiring locks cleanly"
        );

        assert!(client.release(&fresh_after_retire.lock_id).await.expect("release fresh2"));
        assert!(client.release(&fresh_write.lock_id).await.expect("release fresh"));
        assert!(client.release(&legacy_write.lock_id).await.expect("release legacy"));
        assert!(client.release(&healthy_write.lock_id).await.expect("release healthy"));
    }

    #[tokio::test]
    async fn reclaim_all_local_guards_for_owner_without_incarnation_reclaims_legacy_and_preserves_tagged() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let upgraded_owner = format!("upgraded-peer-{}:9000", uuid::Uuid::new_v4());
        let other_owner = format!("other-peer-{}:9000", uuid::Uuid::new_v4());
        let new_epoch = uuid::Uuid::new_v4();

        let legacy_key = crate::ObjectKey::new("bucket", "legacy-v107-lock");
        let legacy_req =
            LockRequest::new(legacy_key.clone(), LockType::Exclusive, &upgraded_owner).with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&legacy_req).await.expect("legacy grant").success);

        let tagged_key = crate::ObjectKey::new("bucket", "tagged-main-lock");
        let tagged_req = LockRequest::new(tagged_key.clone(), LockType::Exclusive, &upgraded_owner)
            .with_owner_incarnation(new_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&tagged_req).await.expect("tagged grant").success);

        let other_legacy_key = crate::ObjectKey::new("bucket", "other-owner-legacy-lock");
        let other_req =
            LockRequest::new(other_legacy_key.clone(), LockType::Exclusive, &other_owner).with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&other_req).await.expect("other grant").success);

        let reclaimed = reclaim_all_local_guards_for_owner_without_incarnation(&upgraded_owner).await;
        assert_eq!(reclaimed, 1, "only untagged legacy guard for upgraded_owner must be reclaimed");

        let contender =
            LockRequest::new(legacy_key, LockType::Exclusive, &other_owner).with_acquire_timeout(Duration::from_millis(50));
        assert!(client.acquire_lock(&contender).await.expect("contender").success);
        assert!(client.release(&contender.lock_id).await.expect("release contender"));

        for held_key in [tagged_key, other_legacy_key] {
            let probe = LockRequest::new(held_key, LockType::Exclusive, "probe-owner:9000")
                .with_acquire_timeout(Duration::from_millis(20));
            assert!(!client.acquire_lock(&probe).await.expect("probe").success);
        }

        assert!(client.release(&tagged_req.lock_id).await.expect("release tagged"));
        assert!(client.release(&other_req.lock_id).await.expect("release other"));
    }

    #[tokio::test]
    async fn reclaim_expired_local_guards_reaps_expired_and_preserves_live_subsecond() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        // Disable the background 1s reaper on this client so only the explicit sweep can reap.
        client.reaper_started.store(true, Ordering::Release);
        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");

        let expired_key = crate::ObjectKey::new("bucket", format!("expired-sweep-{}", uuid::Uuid::new_v4()));
        let live_key = crate::ObjectKey::new("bucket", format!("live-subsecond-{}", uuid::Uuid::new_v4()));

        let expired_req =
            LockRequest::new(expired_key.clone(), LockType::Shared, "peer-expired").with_ttl(Duration::from_millis(20));
        let live_req =
            LockRequest::new(live_key.clone(), LockType::Shared, "peer-live-subsecond").with_ttl(Duration::from_millis(850));

        assert!(client.acquire_lock(&expired_req).await.expect("acquire expired").success);
        assert!(client.acquire_lock(&live_req).await.expect("acquire live subsecond").success);

        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(
            client
                .check_status(&expired_req.lock_id)
                .await
                .expect("status before sweep")
                .expect("unreaped expired guard still present")
                .status,
            LockStatus::Expired
        );
        let live_lease_before = client
            .list_lock_leases()
            .await
            .into_iter()
            .find(|lease| lease.resource == live_key)
            .expect("live subsecond lease present");
        assert_eq!(
            live_lease_before.remaining_ttl.as_secs(),
            0,
            "live sub-second guard truncates to ttl_secs == 0"
        );
        assert!(
            !live_lease_before.remaining_ttl.is_zero(),
            "live sub-second guard still has remaining lifetime"
        );

        let reclaimed = reclaim_expired_local_guards().await;
        assert!(reclaimed >= 1, "explicit expired sweep must reap the expired guard");

        assert!(
            client
                .check_status(&expired_req.lock_id)
                .await
                .expect("expired status after sweep")
                .is_none(),
            "expired guard must be removed from registry"
        );
        assert_eq!(
            backend.get_shard(&expired_key).active_guard_count(),
            0,
            "expired physical guard must be released"
        );

        let writer = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(expired_key, "writer"))
            .await
            .expect("conflicting writer must acquire immediately once expired guard is swept");
        drop(writer);

        assert_eq!(
            client
                .check_status(&live_req.lock_id)
                .await
                .expect("live status after sweep")
                .expect("live sub-second guard must remain registered")
                .status,
            LockStatus::Acquired
        );
        assert_eq!(
            backend.get_shard(&live_key).active_guard_count(),
            1,
            "live sub-second physical guard must remain held"
        );

        assert!(client.release(&live_req.lock_id).await.expect("release live subsecond"));
        assert_eq!(backend.get_shard(&live_key).active_guard_count(), 0);
    }

    #[tokio::test]
    async fn inbound_owner_incarnation_reclaims_old_guards_and_blocks_late_retired_incarnation() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let peer_owner = format!("inbound-restarted-peer-{}:9000", uuid::Uuid::new_v4());
        let healthy_owner = format!("inbound-healthy-peer-{}:9000", uuid::Uuid::new_v4());
        let old_epoch = uuid::Uuid::new_v4();
        let new_epoch = uuid::Uuid::new_v4();

        // 1. Initial inbound observation + grant under old_epoch.
        let (reclaimed_init, retired_init) =
            observe_inbound_owner_incarnation_and_reclaim(&peer_owner, old_epoch, Some(1000)).await;
        assert_eq!(reclaimed_init, 0);
        assert!(retired_init.is_empty());

        let old_key = crate::ObjectKey::new("bucket", "inbound-old-guard");
        let old_req = LockRequest::new(old_key.clone(), LockType::Exclusive, &peer_owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&old_req).await.expect("old epoch acquire").success);

        let legacy_key = crate::ObjectKey::new("bucket", "inbound-legacy-guard");
        let legacy_req = LockRequest::new(legacy_key.clone(), LockType::Exclusive, &peer_owner).with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&legacy_req).await.expect("legacy acquire").success);

        let healthy_key = crate::ObjectKey::new("bucket", "inbound-healthy-guard");
        let healthy_req = LockRequest::new(healthy_key.clone(), LockType::Exclusive, &healthy_owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&healthy_req).await.expect("healthy acquire").success);

        // 2. Unverified inbound Lock RPC with a different incarnation must NOT retire old_epoch
        //    purely from wall-clock timestamps.
        let (reclaimed_unverified, retired_unverified) =
            observe_inbound_owner_incarnation_and_reclaim(&peer_owner.to_ascii_uppercase(), new_epoch, Some(1005)).await;
        assert_eq!(
            reclaimed_unverified, 0,
            "unverified inbound timestamp must not reclaim live active incarnation"
        );
        assert!(retired_unverified.is_empty());
        assert!(!is_local_owner_incarnation_retired(&peer_owner, old_epoch));

        // 3. Authenticated boot-epoch transition (case-insensitive owner) promotes new_epoch
        //    and immediately retires & reclaims old_epoch's orphaned guard.
        let retired_active = promote_authenticated_owner_incarnation(&peer_owner.to_ascii_uppercase(), new_epoch);
        assert_eq!(retired_active, Some(old_epoch));
        let (reclaimed_restart, retired_restart) =
            reclaim_stale_local_guards_for_authenticated_incarnation(&peer_owner.to_ascii_uppercase(), new_epoch, retired_active)
                .await;
        assert_eq!(
            reclaimed_restart, 1,
            "authenticated restart must immediately reclaim old_epoch's orphaned guard"
        );
        assert_eq!(retired_restart, vec![old_epoch]);

        // Reclaimed key is immediately acquirable by the restarted peer's new_epoch.
        let new_req = LockRequest::new(old_key.clone(), LockType::Exclusive, &peer_owner)
            .with_owner_incarnation(new_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            client.acquire_lock(&new_req).await.expect("new epoch acquire").success,
            "new incarnation must immediately acquire key freed from its previous incarnation"
        );

        // 4. Delayed late RPC carrying retired old_epoch must NOT reclaim new_epoch and must be rejected.
        let (reclaimed_late, retired_late) =
            observe_inbound_owner_incarnation_and_reclaim(&peer_owner, old_epoch, Some(1006)).await;
        assert_eq!(reclaimed_late, 0, "retired incarnation must never reclaim newer incarnation");
        assert!(retired_late.is_empty());

        let late_req = LockRequest::new(crate::ObjectKey::new("bucket", "inbound-late-old"), LockType::Exclusive, &peer_owner)
            .with_owner_incarnation(old_epoch)
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            !client.acquire_lock(&late_req).await.expect("late old epoch acquire").success,
            "retired old incarnation must be rejected by LocalClient"
        );

        // New incarnation's guard, legacy untagged guard, and unrelated peer's guard must remain held.
        for (label, key) in [
            ("new incarnation", old_key),
            ("legacy untagged", legacy_key),
            ("unrelated healthy peer", healthy_key),
        ] {
            let probe =
                LockRequest::new(key, LockType::Exclusive, "probe-owner:9000").with_acquire_timeout(Duration::from_millis(20));
            assert!(
                !client.acquire_lock(&probe).await.expect("probe check").success,
                "{label} guard must remain held"
            );
        }

        assert!(client.release(&new_req.lock_id).await.expect("release new"));
        assert!(client.release(&legacy_req.lock_id).await.expect("release legacy"));
        assert!(client.release(&healthy_req.lock_id).await.expect("release healthy"));
    }

    #[tokio::test]
    async fn inbound_owner_incarnation_fails_closed_on_missing_equal_and_later_timestamps() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let owner_with_ts = format!("inbound-ts-peer-{}:9000", uuid::Uuid::new_v4());
        let active_epoch = uuid::Uuid::new_v4();
        let missing_ts_epoch = uuid::Uuid::new_v4();
        let equal_ts_epoch = uuid::Uuid::new_v4();
        let later_ts_epoch = uuid::Uuid::new_v4();

        // Establish active_epoch at t=2000 and acquire an exclusive guard.
        let (reclaimed_init, retired_init) =
            observe_inbound_owner_incarnation_and_reclaim(&owner_with_ts, active_epoch, Some(2000)).await;
        assert_eq!(reclaimed_init, 0);
        assert!(retired_init.is_empty());

        let active_key = crate::ObjectKey::new("bucket", "inbound-fail-closed-active");
        let active_req = LockRequest::new(active_key, LockType::Exclusive, &owner_with_ts)
            .with_owner_incarnation(active_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&active_req).await.expect("active acquire").success);

        // Missing signed_at (`None`), equal unix-second (`Some(2000)`), and later wall-clock
        // timestamp (`Some(2005)`) from unseen incarnations must ALL fail closed without
        // retiring active_epoch or reclaiming its guard.
        for (label, candidate_epoch, candidate_ts) in [
            ("missing signed_at", missing_ts_epoch, None),
            ("equal signed_at", equal_ts_epoch, Some(2000)),
            ("later signed_at", later_ts_epoch, Some(2005)),
        ] {
            let (reclaimed, retired) =
                observe_inbound_owner_incarnation_and_reclaim(&owner_with_ts, candidate_epoch, candidate_ts).await;
            assert_eq!(reclaimed, 0, "{label} must not reclaim active incarnation guards");
            assert!(retired.is_empty(), "{label} must not retire active incarnation");
            assert!(
                !is_local_owner_incarnation_retired(&owner_with_ts, active_epoch),
                "{label} must leave active incarnation unretired"
            );
            assert!(
                client
                    .check_status(&active_req.lock_id)
                    .await
                    .expect("check active guard")
                    .is_some(),
                "{label} must preserve active guard"
            );
        }

        // Also test when the active incarnation itself was first recorded with missing `signed_at` (`None`).
        let owner_without_ts = format!("inbound-nots-peer-{}:9000", uuid::Uuid::new_v4());
        let active_nots_epoch = uuid::Uuid::new_v4();
        let challenger_a = uuid::Uuid::new_v4();
        let challenger_b = uuid::Uuid::new_v4();
        let _ = observe_inbound_owner_incarnation_and_reclaim(&owner_without_ts, active_nots_epoch, None).await;
        let nots_key = crate::ObjectKey::new("bucket", "inbound-fail-closed-nots");
        let nots_req = LockRequest::new(nots_key, LockType::Exclusive, &owner_without_ts)
            .with_owner_incarnation(active_nots_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&nots_req).await.expect("nots acquire").success);

        for (label, candidate_epoch, candidate_ts) in [
            ("none vs none", challenger_a, None),
            ("none vs some", challenger_b, Some(3000)),
        ] {
            let (reclaimed, retired) =
                observe_inbound_owner_incarnation_and_reclaim(&owner_without_ts, candidate_epoch, candidate_ts).await;
            assert_eq!(reclaimed, 0, "{label} must not reclaim active incarnation guards");
            assert!(retired.is_empty(), "{label} must not retire active incarnation");
            assert!(
                !is_local_owner_incarnation_retired(&owner_without_ts, active_nots_epoch),
                "{label} must leave active incarnation unretired"
            );
            assert!(
                client
                    .check_status(&nots_req.lock_id)
                    .await
                    .expect("check nots guard")
                    .is_some(),
                "{label} must preserve active guard"
            );
        }

        // Authenticated promotion cleanly retires active_epoch and reclaims its guard.
        let promoted_epoch = uuid::Uuid::new_v4();
        let retired_active = promote_authenticated_owner_incarnation(&owner_with_ts, promoted_epoch);
        assert_eq!(retired_active, Some(active_epoch));
        let (reclaimed_auth, retired_auth) =
            reclaim_stale_local_guards_for_authenticated_incarnation(&owner_with_ts, promoted_epoch, retired_active).await;
        assert_eq!(reclaimed_auth, 1);
        assert_eq!(retired_auth, vec![active_epoch]);
        assert!(is_local_owner_incarnation_retired(&owner_with_ts, active_epoch));
        assert!(
            client
                .check_status(&active_req.lock_id)
                .await
                .expect("check reclaimed guard")
                .is_none()
        );

        assert!(client.release(&nots_req.lock_id).await.expect("release nots guard"));
    }

    #[tokio::test]
    async fn inbound_owner_incarnation_ignores_older_timestamp_and_reclaims_preexisting_guards() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let peer_owner = format!("inbound-preexisting-peer-{}:9000", uuid::Uuid::new_v4());
        let preexisting_epoch = uuid::Uuid::new_v4();
        let active_epoch = uuid::Uuid::new_v4();
        let unseen_older_epoch = uuid::Uuid::new_v4();

        // Seed a preexisting guard directly via LocalClient before any inbound observation.
        let stale_key = crate::ObjectKey::new("bucket", "inbound-preexisting-stale");
        let stale_req = LockRequest::new(stale_key.clone(), LockType::Exclusive, &peer_owner)
            .with_owner_incarnation(preexisting_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&stale_req).await.expect("preexisting acquire").success);

        // First inbound observation with active_epoch at t=2000 discovers & reclaims preexisting_epoch.
        let (reclaimed, retired) = observe_inbound_owner_incarnation_and_reclaim(&peer_owner, active_epoch, Some(2000)).await;
        assert_eq!(reclaimed, 1);
        assert_eq!(retired, vec![preexisting_epoch]);

        let active_key = crate::ObjectKey::new("bucket", "inbound-active-live");
        let active_req = LockRequest::new(active_key.clone(), LockType::Exclusive, &peer_owner)
            .with_owner_incarnation(active_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&active_req).await.expect("active acquire").success);

        // Unseen older RPC signed strictly earlier (t=1999 < 2000) must NOT reclaim active_epoch.
        let (reclaimed_older, retired_older) =
            observe_inbound_owner_incarnation_and_reclaim(&peer_owner, unseen_older_epoch, Some(1999)).await;
        assert_eq!(reclaimed_older, 0);
        assert!(retired_older.is_empty());

        let probe =
            LockRequest::new(active_key, LockType::Exclusive, "probe-owner:9000").with_acquire_timeout(Duration::from_millis(20));
        assert!(
            !client.acquire_lock(&probe).await.expect("probe active").success,
            "out-of-order older signed timestamp must not reclaim active incarnation's guard"
        );

        assert!(client.release(&active_req.lock_id).await.expect("release active"));
    }

    #[tokio::test]
    async fn release_on_absent_lock_id_tombstones_late_acquire_attempt() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        let resource = crate::ObjectKey::new("jepsen", "coh-0");
        let late_single = LockRequest::new(resource.clone(), LockType::Exclusive, "peer-n4")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        let late_batch = LockRequest::new(resource.clone(), LockType::Shared, "peer-n4")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));

        // Speculative cleanup arrives BEFORE the delayed/retransmitted Lock RPCs.
        assert_eq!(
            client
                .cleanup_grant(&late_single.lock_id)
                .await
                .expect("absent cleanup grant"),
            super::super::LockCleanupOutcome::AlreadyAbsent
        );
        assert!(
            !client
                .release(&late_batch.lock_id)
                .await
                .expect("absent release for batch lock"),
            "absent release must still return false"
        );

        // Late-arriving single Lock RPC with the cancelled LockId must be rejected immediately.
        let single_resp = client.acquire_lock(&late_single).await.expect("late single acquire");
        assert!(!single_resp.success, "late single lock request for tombstoned LockId must be rejected");
        assert!(
            single_resp
                .error
                .as_deref()
                .is_some_and(|err| err.contains("already cancelled")),
            "expected cancellation error, got {:?}",
            single_resp.error
        );

        // Late-arriving batch Lock RPC with a cancelled LockId must fail terminally without grant.
        let batch_outcomes = client
            .acquire_locks_batch_until(std::slice::from_ref(&late_batch), Instant::now() + Duration::from_millis(50))
            .await;
        assert!(
            matches!(batch_outcomes.as_slice(), [super::super::BatchAcquireOutcome::TerminalNoGrant { .. }]),
            "late batch lock request for tombstoned LockId must return TerminalNoGrant, got {batch_outcomes:?}"
        );
        assert!(client.list_lock_leases().await.is_empty());
        assert_eq!(backend.get_shard(&resource).active_guard_count(), 0);

        // A fresh LockRequest with a new LockId on the exact same resource succeeds immediately.
        let fresh = LockRequest::new(resource.clone(), LockType::Exclusive, "peer-n4")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(client.acquire_lock(&fresh).await.expect("fresh lock").success);
        assert_eq!(backend.get_shard(&resource).active_guard_count(), 1);
        assert!(client.release(&fresh.lock_id).await.expect("release fresh"));
        assert_eq!(backend.get_shard(&resource).active_guard_count(), 0);
    }

    #[tokio::test]
    async fn release_on_held_lock_id_tombstones_duplicate_retransmit() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        let resource = crate::ObjectKey::new("jepsen", "coh-1");
        let req = LockRequest::new(resource.clone(), LockType::Exclusive, "peer-n2")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));

        assert!(client.acquire_lock(&req).await.expect("initial acquire").success);
        assert!(client.release(&req.lock_id).await.expect("release held lock"));
        assert_eq!(backend.get_shard(&resource).active_guard_count(), 0);

        // Replaying the exact same LockId after explicit release must be rejected.
        let replay = client.acquire_lock(&req).await.expect("replayed acquire");
        assert!(!replay.success, "duplicate/replayed Lock request after release must be rejected");
        assert!(
            replay.error.as_deref().is_some_and(|err| err.contains("already cancelled")),
            "expected cancellation error on replay, got {:?}",
            replay.error
        );
        assert!(client.list_lock_leases().await.is_empty());
        assert_eq!(backend.get_shard(&resource).active_guard_count(), 0);

        // A fresh LockId on the same resource still acquires normally.
        let successor = LockRequest::new(resource.clone(), LockType::Exclusive, "peer-n2")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(client.acquire_lock(&successor).await.expect("successor acquire").success);
        assert!(client.release(&successor.lock_id).await.expect("release successor"));
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_release_during_contention_wait_rejects_acquired_guard_at_registration() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager.clone());
        client.reaper_started.store(true, Ordering::Release);
        let backend = manager.as_fast_lock_manager().expect("enabled physical lock backend");
        let resource = crate::ObjectKey::new("jepsen", "coh-race");

        let holder = manager
            .acquire_lock(crate::ObjectLockRequest::new_write(resource.clone(), "holder"))
            .await
            .expect("hold physical lock so late request waits past preflight");
        let late_req =
            request(resource.clone(), "late-owner", Duration::from_secs(30)).with_acquire_timeout(Duration::from_secs(5));
        let mut late_acquire = Box::pin(tokio::task::unconstrained(client.acquire_lock(&late_req)));
        // First poll passes preflight (not tombstoned yet) and blocks inside fast_lock.
        assert!(matches!(futures::poll!(&mut late_acquire), Poll::Pending));

        // Cancel/unlock arrives while late_req is still waiting for the physical lock.
        assert!(
            !client
                .release(&late_req.lock_id)
                .await
                .expect("concurrent release while acquire waits"),
            "lock is not registered yet so release reports absent and installs tombstone"
        );

        // Release holder: fast_lock grants physical guard to late_req, which must detect
        // the tombstone under shard.write(), drop the physical guard, and return Cancelled.
        drop(holder);
        let resp = late_acquire.await.expect("late acquire completes");
        assert!(
            !resp.success,
            "in-flight acquire cancelled during contention wait must not publish a zombie guard"
        );
        assert!(resp.error.as_deref().is_some_and(|err| err.contains("already cancelled")));
        assert!(client.list_lock_leases().await.is_empty());
        assert_eq!(
            backend.get_shard(&resource).active_guard_count(),
            0,
            "physical guard must be dropped immediately when registration rejects a tombstoned LockId"
        );

        let next = request(resource, "next-owner", Duration::from_secs(30));
        assert!(client.acquire_lock(&next).await.expect("next owner acquire").success);
        assert!(client.release(&next.lock_id).await.expect("release next"));
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_lock_id_tombstone_expires_after_ttl() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager);
        let resource = crate::ObjectKey::new("jepsen", "tombstone-ttl");

        let absent_req = request(resource.clone(), "absent-owner", Duration::from_secs(30));
        assert!(!client.release(&absent_req.lock_id).await.expect("absent release"));

        let held_req = request(resource.clone(), "held-owner", Duration::from_secs(30));
        assert!(client.acquire_lock(&held_req).await.expect("acquire held").success);
        assert!(client.release(&held_req.lock_id).await.expect("release held"));

        {
            let shard = client.get_shard(&absent_req.lock_id).read().await;
            assert_eq!(shard.cancelled_absent_tombstones.len(), 1);
            assert_eq!(shard.released_tombstones.len(), 1);
            assert_eq!(shard.expiry_scans, 0);
        }

        // Just before TTL expiry, tombstones remain live and reject late acquires.
        tokio::time::advance(CANCELLED_LOCK_TOMBSTONE_TTL - Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(!client.acquire_lock(&absent_req).await.expect("still tombstoned").success);
        assert!(!client.acquire_lock(&held_req).await.expect("still tombstoned").success);

        // Advance past CANCELLED_LOCK_TOMBSTONE_TTL + reaper interval: reaper must prune both maps cleanly.
        tokio::time::advance(Duration::from_secs(1) + DEFAULT_LEASE_REAPER_INTERVAL + Duration::from_millis(50)).await;
        tokio::task::yield_now().await;

        let shard = client.get_shard(&absent_req.lock_id).read().await;
        assert_eq!(
            shard.cancelled_absent_tombstones.len(),
            0,
            "expired absent tombstones must be pruned by the reaper"
        );
        assert_eq!(
            shard.released_tombstones.len(),
            0,
            "expired released tombstones must be pruned by the reaper"
        );
        assert!(!shard.tombstone_sweep_due());
        assert_eq!(shard.expiry_scans, 0, "tombstone pruning must not trigger unnecessary lease expiry scans");
    }

    #[tokio::test(start_paused = true)]
    async fn hot_normal_releases_cannot_evict_cancelled_absent_tombstones() {
        let manager = Arc::new(GlobalLockManager::new());
        let client = LocalClient::with_manager(manager);
        client.reaper_started.store(true, Ordering::Release);
        let hot_bucket = crate::ObjectKey::new("jepsen", "");

        let cancelled_req = LockRequest::new(hot_bucket.clone(), LockType::Shared, "partitioned-peer")
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            !client
                .release(&cancelled_req.lock_id)
                .await
                .expect("record cancelled absent tombstone")
        );

        // Saturate the same shard's normal held-release tombstone cache well past its capacity.
        for i in 0..(MAX_RELEASED_TOMBSTONES_PER_SHARD + 256) {
            let normal = LockRequest::new(hot_bucket.clone(), LockType::Shared, format!("reader-{i}"))
                .with_ttl(Duration::from_secs(30))
                .with_acquire_timeout(Duration::from_millis(50));
            assert!(client.acquire_lock(&normal).await.expect("normal acquire").success);
            assert!(client.release(&normal.lock_id).await.expect("normal release"));
        }

        {
            let shard = client.get_shard(&cancelled_req.lock_id).read().await;
            assert!(
                shard.released_tombstones.len() <= MAX_RELEASED_TOMBSTONES_PER_SHARD,
                "released tombstones must stay strictly capped"
            );
            assert_eq!(
                shard.cancelled_absent_tombstones.len(),
                1,
                "cancelled-before-arrival tombstones must remain isolated from normal release traffic"
            );
        }

        let late_resp = client.acquire_lock(&cancelled_req).await.expect("late acquire");
        assert!(
            !late_resp.success,
            "late-arriving Lock RPC must still be rejected after heavy normal traffic on the same shard"
        );
    }

    #[tokio::test]
    async fn lock_admission_reclaims_already_retired_same_owner_guards_without_prior_sweep() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let owner = format!("admission-reclaim-peer-{}:9000", uuid::Uuid::new_v4());
        let healthy_owner = format!("admission-healthy-peer-{}:9000", uuid::Uuid::new_v4());
        let old_epoch = uuid::Uuid::new_v4();
        let new_epoch = uuid::Uuid::new_v4();
        let unseen_epoch = uuid::Uuid::new_v4();

        // Establish old_epoch as the active incarnation and hold guards across single + batch keys.
        let (reclaimed_init, retired_init) = observe_inbound_owner_incarnation_and_reclaim(&owner, old_epoch, Some(1000)).await;
        assert_eq!(reclaimed_init, 0);
        assert!(retired_init.is_empty());

        let key_single = crate::ObjectKey::new("bucket", "admission-reclaim-single");
        let key_batch_a = crate::ObjectKey::new("bucket", "admission-reclaim-batch-a");
        let key_batch_b = crate::ObjectKey::new("bucket", "admission-reclaim-batch-b");
        let key_legacy = crate::ObjectKey::new("bucket", "admission-reclaim-legacy");
        let key_healthy = crate::ObjectKey::new("bucket", "admission-reclaim-healthy");

        let old_single = LockRequest::new(key_single.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));
        let old_batch_a = LockRequest::new(key_batch_a.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));
        let old_batch_b = LockRequest::new(key_batch_b.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));
        let legacy_req = LockRequest::new(key_legacy.clone(), LockType::Exclusive, &owner).with_ttl(Duration::from_secs(30));
        let healthy_req = LockRequest::new(key_healthy.clone(), LockType::Exclusive, &healthy_owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));

        for req in [&old_single, &old_batch_a, &old_batch_b, &legacy_req, &healthy_req] {
            assert!(client.acquire_lock(req).await.expect("initial acquire").success);
        }

        // Promote new_epoch (synchronously retiring old_epoch) WITHOUT running any
        // background/full-table reclaim sweep beforehand.
        let retired_active = promote_authenticated_owner_incarnation(&owner.to_ascii_uppercase(), new_epoch);
        assert_eq!(retired_active, Some(old_epoch));
        assert!(is_local_owner_incarnation_retired(&owner, old_epoch));

        // Immediate single Lock from (owner, new_epoch) reclaims its retired old_epoch guard inline.
        let new_single = LockRequest::new(key_single.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(new_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            client.acquire_lock(&new_single).await.expect("new single acquire").success,
            "Lock admission must reclaim already-retired same-owner guard immediately"
        );
        assert!(
            client
                .check_status(&old_single.lock_id)
                .await
                .expect("old single status")
                .is_none()
        );

        // Immediate LockBatch from (owner, new_epoch) reclaims both retired old_epoch guards inline.
        let new_batch = vec![
            LockRequest::new(key_batch_a.clone(), LockType::Exclusive, &owner)
                .with_owner_incarnation(new_epoch)
                .with_ttl(Duration::from_secs(30))
                .with_acquire_timeout(Duration::from_millis(50)),
            LockRequest::new(key_batch_b, LockType::Exclusive, &owner)
                .with_owner_incarnation(new_epoch)
                .with_ttl(Duration::from_secs(30))
                .with_acquire_timeout(Duration::from_millis(50)),
        ];
        let batch_outcomes = client
            .acquire_locks_batch_until(&new_batch, Instant::now() + Duration::from_millis(100))
            .await;
        assert_eq!(batch_outcomes.len(), 2);
        assert!(matches!(batch_outcomes[0], super::super::BatchAcquireOutcome::Granted { .. }));
        assert!(matches!(batch_outcomes[1], super::super::BatchAcquireOutcome::Granted { .. }));
        assert!(
            client
                .check_status(&old_batch_a.lock_id)
                .await
                .expect("old batch a status")
                .is_none()
        );
        assert!(
            client
                .check_status(&old_batch_b.lock_id)
                .await
                .expect("old batch b status")
                .is_none()
        );

        // Unseen incarnation must NOT retire or displace active new_epoch guards.
        let unseen_single = LockRequest::new(key_single.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(unseen_epoch)
            .with_acquire_timeout(Duration::from_millis(30));
        assert!(
            !client.acquire_lock(&unseen_single).await.expect("unseen single").success,
            "unseen incarnation must not displace active new_epoch guard"
        );
        assert!(!is_local_owner_incarnation_retired(&owner, new_epoch));
        assert!(
            client
                .check_status(&new_single.lock_id)
                .await
                .expect("new single still held")
                .is_some()
        );

        let unseen_batch = [LockRequest::new(key_batch_a, LockType::Exclusive, &owner)
            .with_owner_incarnation(unseen_epoch)
            .with_acquire_timeout(Duration::from_millis(30))];
        let unseen_batch_outcomes = client
            .acquire_locks_batch_until(&unseen_batch, Instant::now() + Duration::from_millis(60))
            .await;
        assert!(
            matches!(
                unseen_batch_outcomes.as_slice(),
                [super::super::BatchAcquireOutcome::RetryableNoGrant { .. }]
            ),
            "unseen incarnation batch acquire must fail without displacing active guard, got {unseen_batch_outcomes:?}"
        );

        // Retired old_epoch must remain rejected and unable to displace active new_epoch guards.
        let retired_single = LockRequest::new(key_single, LockType::Exclusive, &owner)
            .with_owner_incarnation(old_epoch)
            .with_acquire_timeout(Duration::from_millis(30));
        let retired_resp = client.acquire_lock(&retired_single).await.expect("retired single");
        assert!(!retired_resp.success);
        assert!(
            retired_resp.error.as_deref().is_some_and(|err| err.contains("retired")),
            "expected retired error, got {:?}",
            retired_resp.error
        );
        let retired_batch_outcomes = client
            .acquire_locks_batch_until(std::slice::from_ref(&retired_single), Instant::now() + Duration::from_millis(30))
            .await;
        assert!(matches!(
            retired_batch_outcomes.as_slice(),
            [super::super::BatchAcquireOutcome::TerminalNoGrant { .. }]
        ));

        // Legacy untagged and unrelated healthy owner guards must remain intact.
        for (label, key) in [("legacy untagged", key_legacy), ("unrelated healthy owner", key_healthy)] {
            let probe =
                LockRequest::new(key, LockType::Exclusive, "probe-owner:9000").with_acquire_timeout(Duration::from_millis(20));
            assert!(
                !client.acquire_lock(&probe).await.expect("probe").success,
                "{label} guard must remain held"
            );
        }

        assert!(client.release(&new_single.lock_id).await.expect("release new single"));
        for req in &new_batch {
            assert!(client.release(&req.lock_id).await.expect("release new batch"));
        }
        assert!(client.release(&legacy_req.lock_id).await.expect("release legacy"));
        assert!(client.release(&healthy_req.lock_id).await.expect("release healthy"));
    }

    #[tokio::test]
    async fn delayed_authenticated_sweep_preserves_later_inbound_grant() {
        for synchronous in [true, false] {
            for promote_before_sweep in [false, true] {
                let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
                let owner = format!("delayed-sweep-{}:9000", uuid::Uuid::new_v4());
                let first = uuid::Uuid::new_v4();
                let next = uuid::Uuid::new_v4();
                let retired = promote_authenticated_owner_incarnation(&owner, first);
                assert_eq!(retired, None);

                // Pause between promotion and cleanup, exactly where another RPC can acquire a guard.
                let request = |key, epoch| {
                    LockRequest::new(crate::ObjectKey::new("bucket", key), LockType::Exclusive, &owner)
                        .with_owner_incarnation(epoch)
                        .with_ttl(Duration::from_secs(30))
                        .with_acquire_timeout(Duration::from_millis(100))
                };
                let first_req = request("first", first);
                let next_req = request("next", next);
                assert!(client.acquire_lock(&first_req).await.expect("first grant").success);
                assert_eq!(observe_inbound_owner_incarnation_and_reclaim(&owner, next, Some(1005)).await, (0, vec![]));
                assert!(client.acquire_lock(&next_req).await.expect("later inbound grant").success);
                if promote_before_sweep {
                    assert_eq!(promote_authenticated_owner_incarnation(&owner, next), Some(first));
                }
                let result = if synchronous {
                    reclaim_stale_local_guards_for_authenticated_incarnation_sync(&owner, first, retired)
                } else {
                    reclaim_stale_local_guards_for_authenticated_incarnation(&owner, first, retired).await
                };
                assert_eq!(result, (0, vec![]));
                assert!(!is_local_owner_incarnation_retired(&owner, next));
                assert!(client.check_status(&next_req.lock_id).await.expect("later guard").is_some());
                if !promote_before_sweep {
                    assert!(!is_local_owner_incarnation_retired(&owner, first));
                    assert!(
                        client
                            .check_status(&first_req.lock_id)
                            .await
                            .expect("same epoch guard")
                            .is_some()
                    );
                    assert_eq!(promote_authenticated_owner_incarnation(&owner, next), Some(first));
                }

                assert_eq!(
                    reclaim_stale_local_guards_for_authenticated_incarnation_sync(&owner, next, Some(first)),
                    (1, vec![first])
                );
                assert!(client.release(&next_req.lock_id).await.expect("release later grant"));
            }
        }
    }

    #[tokio::test]
    async fn reclaim_stale_local_guards_for_authenticated_incarnation_sync_works_without_tokio_runtime() {
        let client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let owner = format!("sync-reclaim-peer-{}:9000", uuid::Uuid::new_v4());
        let old_epoch = uuid::Uuid::new_v4();
        let new_epoch = uuid::Uuid::new_v4();

        // Seed a preexisting guard before any authenticated boot proof (first_authenticated_boot case).
        let key = crate::ObjectKey::new("bucket", "sync-reclaim-no-rt");
        let old_req = LockRequest::new(key.clone(), LockType::Exclusive, &owner)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(client.acquire_lock(&old_req).await.expect("seed old guard").success);

        let owner_thread = owner.clone();
        let (reclaimed, retired) = std::thread::spawn(move || {
            assert!(
                tokio::runtime::Handle::try_current().is_err(),
                "helper thread must have no Tokio runtime handle"
            );
            let retired_active = promote_authenticated_owner_incarnation(&owner_thread, new_epoch);
            assert_eq!(retired_active, None);
            reclaim_stale_local_guards_for_authenticated_incarnation_sync(&owner_thread, new_epoch, retired_active)
        })
        .join()
        .expect("sync reclaim thread should not panic");

        assert_eq!(reclaimed, 1);
        assert_eq!(retired, vec![old_epoch]);
        assert!(is_local_owner_incarnation_retired(&owner, old_epoch));
        assert!(
            client
                .check_status(&old_req.lock_id)
                .await
                .expect("old guard status")
                .is_none()
        );

        let new_req = LockRequest::new(key, LockType::Exclusive, &owner)
            .with_owner_incarnation(new_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(client.acquire_lock(&new_req).await.expect("new acquire").success);
        assert!(client.release(&new_req.lock_id).await.expect("release new"));
    }

    #[tokio::test(start_paused = true)]
    async fn local_timeout_diagnostic_covers_contention_deadline_shard_lock_and_suppression() {
        use std::fmt::Write as _;
        use std::sync::Mutex as StdMutex;
        use tracing::field::{Field, Visit};
        use tracing::{Event, Metadata, Subscriber, span};

        #[derive(Clone, Default)]
        struct CaptureSubscriber {
            records: Arc<StdMutex<Vec<String>>>,
        }

        struct FieldCollector(String);
        impl Visit for FieldCollector {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                let _ = write!(self.0, "{}={:?} ", field.name(), value);
            }
        }

        impl Subscriber for CaptureSubscriber {
            fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
                span::Id::from_u64(1)
            }
            fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}
            fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}
            fn event(&self, event: &Event<'_>) {
                let mut collector = FieldCollector(format!("level={:?} ", event.metadata().level()));
                event.record(&mut collector);
                self.records
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(collector.0);
            }
            fn enter(&self, _span: &span::Id) {}
            fn exit(&self, _span: &span::Id) {}
        }

        let manager = Arc::new(GlobalLockManager::Enabled(Arc::new(crate::FastObjectLockManager::new())));
        let client = LocalClient::with_manager_and_reaper_interval(manager, Duration::from_secs(600));
        let key = crate::ObjectKey::new("diag-bucket", "local-timeout-key");

        let holder_req = LockRequest::new(key.clone(), LockType::Exclusive, "active-holder-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(Duration::from_secs(300));
        let holder_resp = client.acquire_lock(&holder_req).await.expect("acquire holder lock");
        assert!(holder_resp.success);
        let holder_lock_id = holder_resp.lock_info.expect("holder lock info").id;

        // 1. Normal contention timeout behind an active holder (acquire_timeout >= 1s) must log local_timeout.
        {
            let subscriber = CaptureSubscriber::default();
            let records = Arc::clone(&subscriber.records);
            let waiter = LockRequest::new(key.clone(), LockType::Exclusive, "waiter-contention")
                .with_acquire_timeout(Duration::from_secs(1))
                .with_ttl(Duration::from_secs(30));
            let resp = tracing::instrument::WithSubscriber::with_subscriber(client.acquire_lock(&waiter), subscriber)
                .await
                .expect("contention timeout response");
            assert!(!resp.success, "contended waiter must time out");
            let captured = records.lock().unwrap_or_else(std::sync::PoisonError::into_inner).join("\n");
            assert!(
                captured.contains("Local lock voter timed out waiting for lock holder"),
                "expected local_timeout warning on normal contention timeout, got: {captured}"
            );
            assert!(
                captured.contains("state=\"local_timeout\"") && captured.contains("active-holder-owner"),
                "expected local_timeout state and active holder diagnostic, got: {captured}"
            );
        }

        // 2. Expired-deadline exit (remaining.is_zero() / preflight deadline) must also log local_timeout.
        {
            let subscriber = CaptureSubscriber::default();
            let records = Arc::clone(&subscriber.records);
            let waiter = LockRequest::new(key.clone(), LockType::Exclusive, "waiter-expired-deadline")
                .with_acquire_timeout(Duration::from_secs(2))
                .with_ttl(Duration::from_secs(30));
            let res = tracing::instrument::WithSubscriber::with_subscriber(
                client.acquire_lock_until(&waiter, LockRuntime::from_tokio_instant(Instant::now())),
                subscriber,
            )
            .await;
            assert!(matches!(res, Err(LocalAcquireFailure::Timeout)));
            let captured = records.lock().unwrap_or_else(std::sync::PoisonError::into_inner).join("\n");
            assert!(
                captured.contains("Local lock voter timed out waiting for lock holder")
                    && captured.contains("active-holder-owner"),
                "expected local_timeout warning on expired deadline exit, got: {captured}"
            );
        }

        // 3. Preflight shard-lock deadline exit must emit local_timeout with holder diagnostic.
        {
            let subscriber = CaptureSubscriber::default();
            let records = Arc::clone(&subscriber.records);
            let waiter = LockRequest::new(key.clone(), LockType::Exclusive, "waiter-preflight-shard")
                .with_acquire_timeout(Duration::from_secs(1))
                .with_ttl(Duration::from_secs(30));
            let shard_write_guard = client.get_shard(&waiter.lock_id).write().await;
            let resp = tracing::instrument::WithSubscriber::with_subscriber(client.acquire_lock(&waiter), subscriber)
                .await
                .expect("preflight shard timeout response");
            drop(shard_write_guard);
            assert!(!resp.success, "preflight shard-lock timeout must fail");
            let captured = records.lock().unwrap_or_else(std::sync::PoisonError::into_inner).join("\n");
            assert!(
                captured.contains("Local lock voter timed out waiting for lock holder")
                    && captured.contains("active-holder-owner"),
                "expected local_timeout warning on preflight shard-lock timeout, got: {captured}"
            );
        }

        // 4. Registration shard-lock deadline exit (after physical guard acquisition) must log local_timeout
        //    and drop its physical guard before logging so the resource is not leaked.
        {
            let reg_key = crate::ObjectKey::new("diag-bucket", "local-timeout-registration-shard");
            let subscriber = CaptureSubscriber::default();
            let records = Arc::clone(&subscriber.records);
            let waiter = LockRequest::new(reg_key.clone(), LockType::Exclusive, "waiter-registration-shard")
                .with_acquire_timeout(Duration::from_secs(1))
                .with_ttl(Duration::from_secs(30));
            // Holding a shard read guard allows preflight's shard.read() and backend acquire_lock_fast()
            // to succeed, then deterministically blocks registration's shard.write() until deadline expiry.
            let shard_read_guard = client.get_shard(&waiter.lock_id).read().await;
            let resp = tracing::instrument::WithSubscriber::with_subscriber(client.acquire_lock(&waiter), subscriber)
                .await
                .expect("registration shard timeout response");
            drop(shard_read_guard);
            assert!(!resp.success, "registration shard-lock timeout must fail");
            let captured = records.lock().unwrap_or_else(std::sync::PoisonError::into_inner).join("\n");
            assert!(
                captured.contains("Local lock voter timed out waiting for lock holder") && captured.contains("local_holder=none"),
                "expected local_timeout warning with dropped guard on registration shard timeout, got: {captured}"
            );

            // Verify the dropped physical guard left the resource immediately acquirable.
            let verify_req = LockRequest::new(reg_key, LockType::Exclusive, "post-reg-timeout-owner")
                .with_acquire_timeout(Duration::from_millis(50))
                .with_ttl(Duration::from_secs(30));
            let verify_resp = client.acquire_lock(&verify_req).await.expect("re-acquire after reg timeout");
            assert!(verify_resp.success, "physical guard must have been released on registration timeout");
            assert!(client.release(&verify_req.lock_id).await.expect("release verify lock"));
        }

        // 5. suppress_contention_logs=true must suppress local_timeout on both contention and shard-lock paths.
        {
            let subscriber = CaptureSubscriber::default();
            let records = Arc::clone(&subscriber.records);
            let suppressed_contention = LockRequest::new(key.clone(), LockType::Exclusive, "waiter-suppressed")
                .with_acquire_timeout(Duration::from_secs(1))
                .with_ttl(Duration::from_secs(30))
                .with_suppress_contention_logs(true);
            let resp = tracing::instrument::WithSubscriber::with_subscriber(
                client.acquire_lock(&suppressed_contention),
                subscriber.clone(),
            )
            .await
            .expect("suppressed contention timeout");
            assert!(!resp.success);

            let shard_write_guard = client.get_shard(&suppressed_contention.lock_id).write().await;
            let shard_resp =
                tracing::instrument::WithSubscriber::with_subscriber(client.acquire_lock(&suppressed_contention), subscriber)
                    .await
                    .expect("suppressed shard timeout");
            drop(shard_write_guard);
            assert!(!shard_resp.success);

            let captured = records.lock().unwrap_or_else(std::sync::PoisonError::into_inner).join("\n");
            assert!(
                !captured.contains("Local lock voter timed out waiting for lock holder"),
                "suppressed requests must not emit local_timeout warning, got: {captured}"
            );
        }

        // 6. Short acquire_timeout (< 1s) must not emit local_timeout warning.
        {
            let subscriber = CaptureSubscriber::default();
            let records = Arc::clone(&subscriber.records);
            let short_waiter = LockRequest::new(key.clone(), LockType::Exclusive, "waiter-short-timeout")
                .with_acquire_timeout(Duration::from_millis(500))
                .with_ttl(Duration::from_secs(30));
            let resp = tracing::instrument::WithSubscriber::with_subscriber(client.acquire_lock(&short_waiter), subscriber)
                .await
                .expect("short timeout response");
            assert!(!resp.success);
            let captured = records.lock().unwrap_or_else(std::sync::PoisonError::into_inner).join("\n");
            assert!(
                !captured.contains("Local lock voter timed out waiting for lock holder"),
                "sub-second acquire_timeout must not emit local_timeout warning, got: {captured}"
            );
        }

        assert!(client.release(&holder_lock_id).await.expect("release holder lock"));
    }
}
