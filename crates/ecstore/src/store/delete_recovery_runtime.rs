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

//! Bounded scheduling over the existing on-disk delete journals and receipts.
//! Hints are expendable: startup, returning drives and overflow retain a raw
//! discovery obligation. Only the canonical recovery path decides mutations.

use super::ECStore;
use super::utils::is_reserved_or_invalid_bucket;
use crate::disk::{DeleteTransactionId, Disk, DiskAPI, DiskStore, error::DiskError, local::DiscoverySession};
use futures::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use rand::RngExt as _;
use rustfs_heal_contracts::heal_channel::HealOpts;
use rustfs_madmin::heal_commands::DeleteRecoveryRuntimeStatus;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use uuid::Uuid;

const HINT_CAPACITY: usize = 1_024;
const DISCOVERY_PAGE_SIZE: u32 = 128;
const PAGES_PER_PASS: usize = 8;
const MAX_ACTIVE_DISCOVERY_CURSORS: usize = 32;
const DISCOVERY_PAGE_WAIT: Duration = Duration::from_millis(100);
const DISCOVERY_PAGE_STALL: Duration = Duration::from_secs(30);
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_DELETE_RECOVERY: &str = "delete_recovery";
const EVENT_DELETE_RECOVERY_STATUS: &str = "delete_recovery_status";
const KEYS_PER_PASS: usize = 16;
const RECOVERY_CONCURRENCY: usize = 4;
const INTERVAL: Duration = Duration::from_secs(1);
const INVENTORY_INTERVAL: Duration = Duration::from_secs(30);
const DISCOVERY_BUDGET: Duration = Duration::from_secs(5);
const ANTI_ENTROPY_INTERVAL: Duration = Duration::from_secs(60 * 60);
const PASS_START_BUDGET: Duration = Duration::from_secs(30);
const RETRY_INITIAL: Duration = Duration::from_secs(8);
const RETRY_INITIAL_FAILED: Duration = Duration::from_secs(2);
const RETRY_CAP: Duration = Duration::from_secs(5 * 60);
const CORRUPT_RECHECK: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct DeleteRecoveryKey {
    pub(crate) pool: usize,
    pub(crate) set: usize,
    pub(crate) bucket: String,
    pub(crate) object: String,
    pub(crate) incarnation: Option<Uuid>,
}

#[derive(Clone, Debug)]
pub(crate) struct DeleteRecoveryTicket {
    generation: Uuid,
    admission: Arc<AdmissionGuard>,
}

#[derive(Debug)]
struct AdmissionGuard {
    state: Arc<Mutex<HintState>>,
    key: Arc<DeleteRecoveryKey>,
    settled: AtomicBool,
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        if !self.settled.load(Ordering::Acquire) {
            let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.pending.contains_key(&self.key) {
                // A scan can finish before an evicted request persists its
                // journal. Re-arm after that request finishes or is canceled.
                state.rescan = Some(Uuid::new_v4());
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FailureReason {
    MissingQuorum,
    Blocked,
    Corrupt,
    Failed,
}

#[derive(Clone, Copy, Debug)]
struct RetryBackoff {
    reason: FailureReason,
    ceiling: Duration,
    next_eligible: Instant,
}

impl RetryBackoff {
    fn initial_ceiling(reason: FailureReason) -> Duration {
        match reason {
            FailureReason::Corrupt => CORRUPT_RECHECK,
            FailureReason::Failed => RETRY_INITIAL_FAILED,
            FailureReason::MissingQuorum | FailureReason::Blocked => RETRY_INITIAL,
        }
    }

    fn after(reason: FailureReason, previous: Option<Self>) -> Self {
        let ceiling = if reason == FailureReason::Corrupt {
            CORRUPT_RECHECK
        } else if let Some(previous) = previous.filter(|previous| previous.reason == reason) {
            (previous.ceiling * 2).min(RETRY_CAP)
        } else {
            Self::initial_ceiling(reason)
        };
        // Equal jitter keeps a lower bound even when many keys fail together.
        let delay = rand::rng().random_range(ceiling / 2..=ceiling);
        Self {
            reason,
            ceiling,
            next_eligible: Instant::now() + delay,
        }
    }
}

#[derive(Debug)]
struct PendingHint {
    slot: Uuid,
    // None for a new raw discovery: an older request cannot acknowledge it.
    generation: Option<Uuid>,
    retry: Option<RetryBackoff>,
}

struct RecoveryAttempt {
    state: Arc<Mutex<HintState>>,
    key: Arc<DeleteRecoveryKey>,
    generation: Uuid,
    retry: Option<RetryBackoff>,
    observed_drive_return: Option<Uuid>,
}

impl Drop for RecoveryAttempt {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = state.in_flight.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                state.in_flight.remove(&self.key);
            }
        }
    }
}

#[derive(Debug)]
struct HintState {
    // Observation only. Scheduling remains local to each recovery worker.
    in_flight: HashMap<Arc<DeleteRecoveryKey>, usize>,
    pending: HashMap<Arc<DeleteRecoveryKey>, PendingHint>,
    order: VecDeque<(Arc<DeleteRecoveryKey>, Uuid)>,
    // One marker per configured set observed returning by local inventory.
    drive_returns: HashMap<(usize, usize), Uuid>,
    evicted_retries: HashMap<Arc<DeleteRecoveryKey>, RetryBackoff>,
    rescan: Option<Uuid>,
    started: HashSet<Uuid>,
    #[cfg(test)]
    compaction_visits: usize,
}

impl HintState {
    fn compact_order(&mut self, capacity: usize) {
        // Twice the pending capacity guarantees at least capacity completed
        // entries between compactions, even with a full retry backlog. This
        // amortizes FIFO maintenance across successful delete requests.
        // The queue generation preserves FIFO position across coalescing.
        if self.order.len() < capacity.saturating_mul(2) {
            return;
        }
        #[cfg(test)]
        {
            self.compaction_visits += self.order.len();
        }
        let Self { pending, order, .. } = self;
        order.retain(|(key, slot)| pending.get(key).is_some_and(|entry| entry.slot == *slot));
    }

    fn enqueue(&mut self, capacity: usize, key: Arc<DeleteRecoveryKey>, generation: Option<Uuid>, retry: Option<RetryBackoff>) {
        self.compact_order(capacity);
        let slot = generation.unwrap_or_else(Uuid::new_v4);
        self.order.push_back((key.clone(), slot));
        self.pending.insert(key, PendingHint { slot, generation, retry });
    }
}

pub(crate) struct DeleteRecoveryHints {
    state: Arc<Mutex<HintState>>,
    capacity: usize,
}

impl Default for DeleteRecoveryHints {
    fn default() -> Self {
        Self::with_capacity(HINT_CAPACITY)
    }
}

impl DeleteRecoveryHints {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            state: Arc::new(Mutex::new(HintState {
                in_flight: HashMap::new(),
                pending: HashMap::new(),
                order: VecDeque::new(),
                drive_returns: HashMap::new(),
                evicted_retries: HashMap::new(),
                rescan: Some(Uuid::new_v4()),
                started: HashSet::new(),
                #[cfg(test)]
                compaction_visits: 0,
            })),
            capacity,
        }
    }

    // The queue mutex is held only for in-memory operations and is always
    // released before disk, namespace, bucket lifecycle or movement locks.
    pub(crate) fn register(&self, key: DeleteRecoveryKey) -> Option<DeleteRecoveryTicket> {
        let key = Arc::new(key);
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let generation = Uuid::new_v4();
        state.evicted_retries.remove(&key);
        if let Some(current) = state.pending.get_mut(&key) {
            current.generation = Some(generation);
            current.retry = None;
        } else {
            if state.pending.len() >= self.capacity {
                // Durable evidence remains the authority. Rotate the oldest
                // hint so permanently blocked keys cannot exclude later raw
                // discoveries forever; the next scan revisits evicted keys.
                while let Some((oldest, slot)) = state.order.pop_front() {
                    if state.pending.get(&oldest).is_some_and(|entry| entry.slot == slot) {
                        state.pending.remove(&oldest);
                        break;
                    }
                }
                state.rescan = Some(Uuid::new_v4());
            }
            state.enqueue(self.capacity, key.clone(), Some(generation), None);
        }
        Some(DeleteRecoveryTicket {
            admission: Arc::new(AdmissionGuard {
                state: self.state.clone(),
                key,
                settled: AtomicBool::new(false),
            }),
            generation,
        })
    }

    fn register_discovered(&self, key: DeleteRecoveryKey) -> bool {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.pending.contains_key(&key)
            || state
                .evicted_retries
                .get(&key)
                .is_some_and(|retry| retry.next_eligible > Instant::now())
        {
            return true;
        }
        if state.pending.len() >= self.capacity {
            // Only previously attempted work may yield its slot. Unattempted
            // keys apply backpressure so a fast scan cannot overwrite them.
            let retried = state.order.iter().position(|(key, slot)| {
                state
                    .pending
                    .get(key)
                    .is_some_and(|entry| entry.slot == *slot && entry.retry.is_some())
            });
            let Some(index) = retried else { return false };
            if state.evicted_retries.len() >= self.capacity {
                let now = Instant::now();
                state.evicted_retries.retain(|_, retry| retry.next_eligible > now);
                if state.evicted_retries.len() >= self.capacity {
                    return false;
                }
            }
            if let Some((oldest, _)) = state.order.remove(index)
                && let Some(retry) = state.pending.remove(&oldest).and_then(|entry| entry.retry)
            {
                state.evicted_retries.insert(oldest, retry);
            }
            // This durable key has already been attempted. The hourly sweep
            // revisits it; immediate rescans would loop on permanent failures.
        }
        let retry = state.evicted_retries.remove(&key);
        state.enqueue(self.capacity, Arc::new(key), None, retry);
        true
    }

    pub(crate) fn ack(&self, ticket: &DeleteRecoveryTicket) {
        ticket.admission.settled.store(true, Ordering::Release);
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state
            .pending
            .get(&ticket.admission.key)
            .is_some_and(|entry| entry.generation == Some(ticket.generation))
        {
            state.pending.remove(&ticket.admission.key);
        }
    }

    fn take_available(&self, active: &HashSet<Arc<DeleteRecoveryKey>>) -> Option<RecoveryAttempt> {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        let queued = state.order.len();
        for _ in 0..queued {
            let (key, slot) = state.order.pop_front()?;
            if let Some(entry) = state.pending.get(&key)
                && slot == entry.slot
            {
                if entry.retry.is_some_and(|retry| now < retry.next_eligible) || active.contains(&key) {
                    state.order.push_back((key, slot));
                    continue;
                }
                let generation = entry.generation.unwrap_or(slot);
                let retry = entry.retry;
                let observed_drive_return = state.drive_returns.get(&(key.pool, key.set)).copied();
                state.pending.remove(&key);
                *state.in_flight.entry(key.clone()).or_default() += 1;
                return Some(RecoveryAttempt {
                    state: self.state.clone(),
                    key,
                    generation,
                    retry,
                    observed_drive_return,
                });
            }
        }
        None
    }

    #[cfg(test)]
    fn take(&self, limit: usize) -> Vec<RecoveryAttempt> {
        let active = HashSet::new();
        std::iter::from_fn(|| self.take_available(&active)).take(limit).collect()
    }

    fn requeue(&self, attempt: RecoveryAttempt, failure: Option<FailureReason>) {
        let mut retry = match failure {
            Some(reason) => Some(RetryBackoff::after(reason, attempt.retry)),
            None => attempt.retry,
        };
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // A drive may have returned after admission but before this attempt
        // reported missing quorum. Check under the same lock as wake and enqueue.
        if let Some(retry) = &mut retry
            && retry.reason == FailureReason::MissingQuorum
            && attempt.observed_drive_return != state.drive_returns.get(&(attempt.key.pool, attempt.key.set)).copied()
        {
            retry.next_eligible = Instant::now();
        }
        if let Some(entry) = state.pending.get_mut(&attempt.key) {
            if entry.generation.is_none() {
                // A raw scan saw the same key while it was in flight. Preserve
                // its FIFO position and history, but never delay a newer request.
                entry.retry = retry;
            }
            return;
        }
        if state.pending.len() >= self.capacity {
            // Attempted failures yield until the periodic sweep. Cancellation
            // may precede the first poll, so explicitly hand it back to discovery.
            if failure.is_none() {
                state.rescan = Some(Uuid::new_v4());
            }
            return;
        }
        state.enqueue(self.capacity, attempt.key.clone(), Some(attempt.generation), retry);
    }

    fn wake_quorum_waiters(&self, returning_sets: &HashSet<(usize, usize)>) {
        let now = Instant::now();
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let generation = Uuid::new_v4();
        state
            .drive_returns
            .extend(returning_sets.iter().map(|&set| (set, generation)));
        for (key, entry) in &mut state.pending {
            if let Some(retry) = &mut entry.retry
                && retry.reason == FailureReason::MissingQuorum
                && returning_sets.contains(&(key.pool, key.set))
            {
                retry.next_eligible = now;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn is_pending(&self, key: &DeleteRecoveryKey) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending
            .contains_key(key)
    }

    fn status(&self, store: Uuid) -> Option<DeleteRecoveryRuntimeStatus> {
        let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.started.contains(&store) {
            return None;
        }
        // A foreground delete or a scan can queue the same key during recovery.
        let mut status = DeleteRecoveryRuntimeStatus {
            pending_keys: state.pending.len() + state.in_flight.keys().filter(|key| !state.pending.contains_key(*key)).count(),
            in_flight: state.in_flight.len(),
            rescan_pending: state.rescan.is_some(),
            ..Default::default()
        };
        for retry in state.pending.values().filter_map(|hint| hint.retry) {
            match retry.reason {
                FailureReason::MissingQuorum => status.missing_quorum_waiters += 1,
                FailureReason::Blocked => status.blocked += 1,
                FailureReason::Corrupt => status.corrupt += 1,
                FailureReason::Failed => status.failed += 1,
            }
        }
        Some(status)
    }

    fn pending_len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending
            .len()
    }

    fn request_rescan(&self) {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).rescan = Some(Uuid::new_v4());
    }

    fn rescan(&self) -> Option<Uuid> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).rescan
    }

    fn ack_rescan(&self, generation: Uuid) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.rescan == Some(generation) {
            state.rescan = None;
        }
    }

    fn start(&self, store: Uuid) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .started
            .insert(store)
    }

    /// Remap positional `(pool, set)` delete recovery hints across a committed
    /// topology hot-reload (`old_pool_idx -> new_pool_idx`), pruning removed
    /// pools, resetting worker start registration so the successor generation
    /// spawns its recovery task, and scheduling a rescan for added pools.
    pub(crate) fn reset_on_topology_reload(&self, old_to_new_pool: &HashMap<usize, usize>) {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        state.started.clear();
        state.rescan = Some(Uuid::new_v4());

        let old_drive_returns = std::mem::take(&mut state.drive_returns);
        for ((old_pool, set), gen_id) in old_drive_returns {
            if let Some(&new_pool) = old_to_new_pool.get(&old_pool) {
                state.drive_returns.insert((new_pool, set), gen_id);
            }
        }

        let old_evicted = std::mem::take(&mut state.evicted_retries);
        for (old_key, retry) in old_evicted {
            if let Some(&new_pool) = old_to_new_pool.get(&old_key.pool) {
                let mut remapped = (*old_key).clone();
                remapped.pool = new_pool;
                state.evicted_retries.insert(Arc::new(remapped), retry);
            }
        }

        let old_pending = std::mem::take(&mut state.pending);
        let old_order = std::mem::take(&mut state.order);
        let mut key_map: HashMap<Arc<DeleteRecoveryKey>, Arc<DeleteRecoveryKey>> = HashMap::with_capacity(old_pending.len());
        for (old_key, entry) in old_pending {
            if let Some(&new_pool) = old_to_new_pool.get(&old_key.pool) {
                let new_key = if new_pool == old_key.pool {
                    old_key.clone()
                } else {
                    let mut remapped = (*old_key).clone();
                    remapped.pool = new_pool;
                    Arc::new(remapped)
                };
                key_map.insert(old_key, new_key.clone());
                state.pending.insert(new_key, entry);
            }
        }
        for (old_key, slot) in old_order {
            if let Some(new_key) = key_map.get(&old_key) {
                state.order.push_back((new_key.clone(), slot));
            }
        }
    }
}

#[derive(Clone)]
struct LocalSource {
    pool: usize,
    set: usize,
    disk: DiskStore,
    available: bool,
}

impl LocalSource {
    fn same_disk(&self, other: &Self) -> bool {
        self.pool == other.pool && self.set == other.set && Arc::ptr_eq(&self.disk, &other.disk)
    }
}

struct DiscoveryPage {
    incarnation: Uuid,
    transactions: Vec<DeleteTransactionId>,
    next: Option<DiscoverySession>,
}

#[derive(Default)]
enum BucketDiscovery {
    #[default]
    Unstarted,
    Paused(DiscoverySession),
    InFlight(BoxFuture<'static, crate::disk::error::Result<DiscoveryPage>>),
}

struct BucketScan {
    bucket: String,
    incarnation: Option<Uuid>,
    discovery: BucketDiscovery,
    pending: VecDeque<String>,
}

impl BucketScan {
    fn has_progress(&self) -> bool {
        !matches!(self.discovery, BucketDiscovery::Unstarted) || !self.pending.is_empty()
    }
}

struct DiskScan {
    source: LocalSource,
    buckets: Option<VecDeque<BucketScan>>,
}

impl DiskScan {
    fn front_bucket(&self) -> Option<&BucketScan> {
        self.buckets.as_ref()?.front()
    }
}

fn admit_discovered_keys(hints: &DeleteRecoveryHints, source: &LocalSource, bucket: &mut BucketScan) {
    while let Some(object) = bucket.pending.front() {
        if !hints.register_discovered(DeleteRecoveryKey {
            pool: source.pool,
            set: source.set,
            bucket: bucket.bucket.clone(),
            object: object.clone(),
            incarnation: bucket.incarnation,
        }) {
            break;
        }
        bucket.pending.pop_front();
    }
}

#[derive(Default)]
struct RecoveryPass {
    sources: Vec<LocalSource>,
    next_inventory: Option<Instant>,
    next_sweep: Option<Instant>,
    scans: VecDeque<DiskScan>,
    scan_generation: Option<Uuid>,
    deferred: VecDeque<(Instant, DiskScan)>,
    completed_scans: usize,
}

/// A clean sweep scanned at least one source and left nothing deferred.
fn clean_sweep_completion(deferred_sources: usize, completed_scans: usize) -> Option<usize> {
    (deferred_sources == 0 && completed_scans > 0).then_some(completed_scans)
}

impl RecoveryPass {
    async fn refresh_inventory(&mut self, store: &Arc<ECStore>) {
        if self.next_inventory.is_some_and(|next| Instant::now() < next) {
            return;
        }
        let mut sources = Vec::new();
        for pool in &store.pools {
            for set in &pool.disk_set {
                for disk in set
                    .disk_inventory()
                    .await
                    .into_iter()
                    .flatten()
                    .filter(|disk| disk.is_local())
                {
                    let available = matches!(disk.as_ref(), crate::disk::Disk::Local(wrapper)
                        if wrapper.check_scanner_handle().is_ok());
                    sources.push(LocalSource {
                        pool: set.pool_index,
                        set: set.set_index,
                        disk,
                        available,
                    });
                }
            }
        }
        let contains_source =
            |inventory: &[LocalSource], source: &LocalSource| inventory.iter().any(|current| current.same_disk(source));
        if sources.len() != self.sources.len() || self.sources.iter().any(|source| !contains_source(&sources, source)) {
            let hints = store.ctx.delete_recovery_hints();
            hints.request_rescan();
            self.scans.retain(|scan| contains_source(&sources, &scan.source));
            self.deferred.retain(|(_, scan)| contains_source(&sources, &scan.source));
        }
        if self.next_inventory.is_some() {
            let returning_sets: HashSet<_> = sources
                .iter()
                .filter(|source| {
                    source.available
                        && !self
                            .sources
                            .iter()
                            .any(|previous| previous.available && previous.same_disk(source))
                })
                .map(|source| (source.pool, source.set))
                .collect();
            if !returning_sets.is_empty() {
                store.ctx.delete_recovery_hints().wake_quorum_waiters(&returning_sets);
            }
        }
        self.sources = sources;
        self.next_inventory = Some(Instant::now() + INVENTORY_INTERVAL);
    }

    fn defer(&mut self, mut scan: DiskScan) {
        if let Some(buckets) = scan.buckets.as_mut() {
            for bucket in buckets {
                bucket.discovery = BucketDiscovery::Unstarted;
                bucket.incarnation = None;
            }
        }
        let same_scope = |other: &DiskScan| {
            scan.source.same_disk(&other.source)
                && scan.front_bucket().map(|bucket| &bucket.bucket) == other.front_bucket().map(|bucket| &bucket.bucket)
        };
        if let Some(failed) = scan.front_bucket() {
            // A full sweep may have listed this bucket before the retry failed.
            // Keep the failed scope's backoff for all still-unopened copies.
            self.scans.retain_mut(|queued| {
                if queued.source.same_disk(&scan.source)
                    && let Some(buckets) = queued.buckets.as_mut()
                {
                    buckets.retain(|bucket| bucket.bucket != failed.bucket || bucket.has_progress());
                    !buckets.is_empty()
                } else {
                    true
                }
            });
        }
        if !self.deferred.iter().any(|(_, pending)| same_scope(pending)) {
            self.deferred.push_back((Instant::now() + INVENTORY_INTERVAL, scan));
        }
    }

    async fn discover_page(&mut self, store: &Arc<ECStore>, deadline: Instant, cancel: &CancellationToken) {
        let hints = store.ctx.delete_recovery_hints();
        let active_cursor = |scan: &DiskScan| scan.front_bucket().is_some_and(BucketScan::has_progress);
        if self.scans.iter().filter(|scan| active_cursor(scan)).count() >= MAX_ACTIVE_DISCOVERY_CURSORS {
            // Bound the number of directory stacks we keep open while rotating
            // across disks. Finish existing walks before opening another bucket.
            if let Some(index) = self.scans.iter().position(active_cursor) {
                self.scans.rotate_left(index);
            }
        }
        let Some(mut scan) = self.scans.pop_front() else { return };
        if scan.buckets.is_none() {
            match tokio::time::timeout_at(deadline, scan.source.disk.list_volumes()).await {
                Ok(Ok(volumes)) => {
                    // A retry that has yet to open its bucket can cover the full
                    // scope for this generation, without bypassing its backoff.
                    let unopened_retries: HashSet<_> = self
                        .scans
                        .iter()
                        .chain(self.deferred.iter().map(|(_, retry)| retry))
                        .filter(|retry| retry.source.same_disk(&scan.source))
                        .filter_map(|retry| retry.buckets.as_ref())
                        .flatten()
                        .filter(|bucket| !bucket.has_progress())
                        .map(|bucket| bucket.bucket.as_str())
                        .collect();
                    scan.buckets = Some(
                        volumes
                            .into_iter()
                            .filter(|volume| {
                                !is_reserved_or_invalid_bucket(&volume.name, false)
                                    && !unopened_retries.contains(volume.name.as_str())
                            })
                            .map(|volume| BucketScan {
                                bucket: volume.name,
                                incarnation: None,
                                discovery: BucketDiscovery::Unstarted,
                                pending: VecDeque::new(),
                            })
                            .collect(),
                    );
                }
                _ => {
                    self.defer(scan);
                    return;
                }
            }
        } else if let Some(buckets) = scan.buckets.as_mut()
            && let Some(mut bucket) = buckets.pop_front()
        {
            let had_pending = !bucket.pending.is_empty();
            admit_discovered_keys(hints, &scan.source, &mut bucket);
            if !bucket.pending.is_empty() || (had_pending && matches!(bucket.discovery, BucketDiscovery::Unstarted)) {
                if !bucket.pending.is_empty() {
                    buckets.push_front(bucket);
                }
                if !buckets.is_empty() {
                    self.scans.push_back(scan);
                }
                return;
            }
            // Finish an older cursor before the new sweep revisits that
            // bucket. A different bucket may proceed once the disk is idle.
            if !matches!(bucket.discovery, BucketDiscovery::InFlight(_))
                && self
                    .scans
                    .iter()
                    .filter(|other| other.source.same_disk(&scan.source))
                    .filter_map(DiskScan::front_bucket)
                    .any(|other| {
                        matches!(other.discovery, BucketDiscovery::InFlight(_))
                            || (!bucket.has_progress() && other.bucket == bucket.bucket && other.has_progress())
                    })
            {
                buckets.push_front(bucket);
                self.scans.push_back(scan);
                return;
            }
            if !matches!(bucket.discovery, BucketDiscovery::InFlight(_)) {
                let store = Arc::clone(store);
                let incarnation = bucket.incarnation;
                let disk = Arc::clone(&scan.source.disk);
                let volume = bucket.bucket.clone();
                let cancel = cancel.child_token();
                let session = match std::mem::take(&mut bucket.discovery) {
                    BucketDiscovery::Paused(session) => Some(session),
                    _ => None,
                };
                bucket.discovery = BucketDiscovery::InFlight(Box::pin(async move {
                    let _cancel_on_drop = cancel.clone().drop_guard();
                    let (volume, incarnation) = match incarnation {
                        Some(incarnation) => (volume, incarnation),
                        None => {
                            // Finish the quorum read and release its metadata guard even
                            // while the discovery scheduler is polling other disks.
                            let lookup = AbortOnDropHandle::new(tokio::spawn(async move {
                                let incarnation =
                                    tokio::time::timeout(DISCOVERY_BUDGET, store.bucket_incarnation_id_from_disk(&volume))
                                        .await
                                        .map_err(|_| DiskError::Timeout)?
                                        .map_err(DiskError::other)?;
                                Ok::<_, DiskError>((volume, incarnation))
                            }));
                            lookup.await.map_err(DiskError::other)??
                        }
                    };
                    // A stalled disk must not prevent later sweeps on healthy disks.
                    let (transactions, next) = tokio::time::timeout(DISCOVERY_PAGE_STALL, async move {
                        match disk.as_ref() {
                            Disk::Local(local) => {
                                local
                                    .advance_background_delete_discovery(volume, session, DISCOVERY_PAGE_SIZE, cancel)
                                    .await
                            }
                            #[cfg(feature = "dst")]
                            Disk::Sim(sim) => sim
                                .discover_delete_transactions(&volume, None, None, DISCOVERY_PAGE_SIZE)
                                .await
                                .map(|page| (page.transactions, None)),
                            Disk::Remote(_) => Err(DiskError::DiskNotFound),
                        }
                    })
                    .await
                    .map_err(|_| DiskError::Timeout)??;
                    Ok(DiscoveryPage {
                        incarnation,
                        transactions,
                        next,
                    })
                }));
            }
            if let BucketDiscovery::InFlight(page) = &mut bucket.discovery {
                let wait_until = deadline.min(Instant::now() + DISCOVERY_PAGE_WAIT);
                match tokio::time::timeout_at(wait_until, page.as_mut()).await {
                    Ok(Ok(DiscoveryPage {
                        incarnation,
                        transactions,
                        next,
                    })) => {
                        bucket.incarnation = Some(incarnation);
                        bucket.pending = transactions.into_iter().map(|transaction| transaction.object).collect();
                        bucket.discovery = next.map_or(BucketDiscovery::Unstarted, BucketDiscovery::Paused);
                        admit_discovered_keys(hints, &scan.source, &mut bucket);
                        if !matches!(bucket.discovery, BucketDiscovery::Unstarted) || !bucket.pending.is_empty() {
                            buckets.push_front(bucket);
                        }
                    }
                    Ok(Err(_)) => {
                        self.defer(DiskScan {
                            source: scan.source.clone(),
                            buckets: Some(VecDeque::from([bucket])),
                        });
                    }
                    Err(_) => {
                        // Native calls can run past a scheduling window. Poll the
                        // same page next time, including any evidence it has found.
                        buckets.push_front(bucket);
                    }
                }
            }
        }
        if scan.buckets.as_ref().is_some_and(|buckets| !buckets.is_empty()) {
            self.scans.push_back(scan);
        } else if scan.buckets.is_some() {
            self.completed_scans += 1;
        }
    }

    async fn discover(&mut self, store: &Arc<ECStore>, cancel: &CancellationToken) {
        // ECStore starts before the bucket metadata system is published. Do
        // not turn that bootstrap state into a deferred disk/bucket failure.
        if store.ctx.bucket_metadata_sys().is_none() {
            return;
        }

        let hints = store.ctx.delete_recovery_hints();
        let discovery_deadline = Instant::now() + DISCOVERY_BUDGET;
        tokio::select! {
            _ = cancel.cancelled() => return,
            result = tokio::time::timeout_at(discovery_deadline, self.refresh_inventory(store)) => {
                if result.is_err() { hints.request_rescan(); }
            }
        }
        if self.scan_generation.is_none() {
            if self.next_sweep.is_some_and(|next| Instant::now() >= next) {
                hints.request_rescan();
                self.next_sweep = None;
            }
            if let Some(generation) = hints.rescan() {
                self.scan_generation = Some(generation);
                self.completed_scans = 0;
                // A due retry may already have a live page even though the
                // previous full sweep completed. Keep it ahead of fresh work.
                for source in &self.sources {
                    let inventory_queued = self
                        .scans
                        .iter()
                        .chain(self.deferred.iter().map(|(_, retry)| retry))
                        .any(|scan| scan.buckets.is_none() && scan.source.same_disk(source));
                    if !inventory_queued {
                        self.scans.push_back(DiskScan {
                            source: source.clone(),
                            buckets: None,
                        });
                    }
                }
            }
        }
        for _ in 0..self.deferred.len() {
            let Some((ready, scan)) = self.deferred.pop_front() else { break };
            if ready <= Instant::now() {
                self.scans.push_back(scan);
            } else {
                self.deferred.push_back((ready, scan));
            }
        }
        for _ in 0..PAGES_PER_PASS {
            if self.scans.is_empty() || Instant::now() >= discovery_deadline {
                break;
            }
            tokio::select! {
                _ = cancel.cancelled() => return,
                _ = self.discover_page(store, discovery_deadline, cancel) => {}
            }
        }
        if self.scans.is_empty()
            && let Some(generation) = self.scan_generation.take()
        {
            hints.ack_rescan(generation);
            self.next_sweep = Some(Instant::now() + ANTI_ENTROPY_INTERVAL);
            if let Some(completed_scans) = clean_sweep_completion(self.deferred.len(), self.completed_scans) {
                tracing::info!(
                    event = EVENT_DELETE_RECOVERY_STATUS,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DELETE_RECOVERY,
                    state = "discovery_complete",
                    deferred_sources = 0,
                    pending_keys = hints.pending_len(),
                    completed_scans,
                    "Delete recovery discovery completed a clean full sweep"
                );
            }
            self.completed_scans = 0;
        }
    }

    #[cfg(test)]
    async fn run(&mut self, store: &Arc<ECStore>, cancel: &CancellationToken) {
        self.discover(store, cancel).await;
        recover_hints(store, cancel).await;
    }
}

#[derive(Default, PartialEq, Eq)]
struct RecoveryFailures {
    pending: usize,
    blocked: usize,
    corrupt: usize,
    failed: usize,
}

struct RecoveryWork<'a> {
    store: &'a Arc<ECStore>,
    cancel: &'a CancellationToken,
    tasks: FuturesUnordered<BoxFuture<'a, (Arc<DeleteRecoveryKey>, RecoveryFailures)>>,
    active: HashSet<Arc<DeleteRecoveryKey>>,
    remaining: usize,
    deadline: Instant,
}

impl<'a> RecoveryWork<'a> {
    fn new(store: &'a Arc<ECStore>, cancel: &'a CancellationToken) -> Self {
        Self {
            store,
            cancel,
            tasks: FuturesUnordered::new(),
            active: HashSet::with_capacity(RECOVERY_CONCURRENCY),
            remaining: 0,
            deadline: Instant::now(),
        }
    }

    fn begin_pass(&mut self) {
        self.remaining = self.store.ctx.delete_recovery_hints().pending_len().min(KEYS_PER_PASS);
        self.deadline = Instant::now() + PASS_START_BUDGET;
    }

    fn admit(&mut self) {
        while self.remaining > 0
            && self.active.len() < RECOVERY_CONCURRENCY
            && Instant::now() < self.deadline
            && !self.cancel.is_cancelled()
        {
            let Some(ticket) = self.store.ctx.delete_recovery_hints().take_available(&self.active) else {
                break;
            };
            self.active.insert(ticket.key.clone());
            self.remaining -= 1;
            self.tasks.push(Box::pin(recover_hint(self.store, self.cancel, ticket)));
        }
    }

    async fn next(&mut self) -> Option<RecoveryFailures> {
        let (key, failures) = self.tasks.next().await?;
        self.active.remove(&key);
        Some(failures)
    }
}

impl RecoveryFailures {
    fn add(&mut self, other: Self) {
        self.pending += other.pending;
        self.blocked += other.blocked;
        self.corrupt += other.corrupt;
        self.failed += other.failed;
    }
}

async fn recover_hint(
    store: &Arc<ECStore>,
    cancel: &CancellationToken,
    ticket: RecoveryAttempt,
) -> (Arc<DeleteRecoveryKey>, RecoveryFailures) {
    let key = ticket.key.clone();
    let opts = HealOpts {
        pool: Some(key.pool),
        set: Some(key.set),
        ..Default::default()
    };
    let before_disks = snapshot_set_disk_presence(store, key.pool, key.set).await;
    // The admission budget never truncates an admitted rollback. Canonical
    // recovery retains its configured deadline and disk/namespace ownership.
    let outcome = tokio::select! {
        biased;
        _ = cancel.cancelled() => None,
        result = store.recover_delete_transactions_at_incarnation(
            &key.bucket, Some(&key.object), key.incarnation, &opts,
        ) => Some(result),
    };
    let mut failures = RecoveryFailures::default();
    match outcome {
        Some(Ok(Some(_))) => {
            crate::runtime::sources::notify_scanner_dirty_usage_mutation(
                &key.bucket,
                &key.object,
                crate::runtime::sources::ScannerDirtyUsageMutationSource::TierExpiration,
            );
        }
        Some(Ok(None)) => {}
        // The bucket was deleted or its expected incarnation retired; drop the stale hint.
        Some(Err(crate::error::StorageError::BucketNotFound(_))) => {}
        // The receipts remain discoverable by the inventory sweep. A new foreground
        // ticket can also recheck them after the operator changes the evidence.
        Some(Err(crate::error::StorageError::DeleteRecoveryGenerationConflict { .. })) => failures.blocked = 1,
        Some(Err(error)) => {
            let (count, reason) = match error {
                crate::error::StorageError::ErasureReadQuorum => {
                    // If any disk in this set returned online, recovered through a sub-tick
                    // blip, or was replaced while this attempt was in flight, bump the set's
                    // drive-return marker before requeuing so `requeue` schedules immediate retry.
                    let after_disks = snapshot_set_disk_presence(store, key.pool, key.set).await;
                    if any_disk_returned(&before_disks, &after_disks) {
                        store
                            .ctx
                            .delete_recovery_hints()
                            .wake_quorum_waiters(&HashSet::from([(key.pool, key.set)]));
                    }
                    (&mut failures.pending, FailureReason::MissingQuorum)
                }
                crate::error::StorageError::SlowDown | crate::error::StorageError::DeleteRecoveryLegacyAmbiguous => {
                    (&mut failures.blocked, FailureReason::Blocked)
                }
                crate::error::StorageError::FileCorrupt => {
                    if ticket.retry.is_none_or(|retry| retry.reason != FailureReason::Corrupt) {
                        tracing::warn!(
                            event = EVENT_DELETE_RECOVERY_STATUS,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DELETE_RECOVERY,
                            state = "hint_recovery_corrupt",
                            pool = key.pool,
                            set = key.set,
                            bucket = ?key.bucket,
                            object = ?key.object,
                            "Delete recovery found corrupt evidence"
                        );
                    }
                    (&mut failures.corrupt, FailureReason::Corrupt)
                }
                _ => {
                    tracing::warn!(
                        event = EVENT_DELETE_RECOVERY_STATUS,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DELETE_RECOVERY,
                        state = "hint_recovery_failed",
                        pool = key.pool,
                        set = key.set,
                        bucket = %key.bucket,
                        object = %key.object,
                        error = %error,
                        "Delete recovery hint failed with retryable error"
                    );
                    (&mut failures.failed, FailureReason::Failed)
                }
            };
            *count = 1;
            store.ctx.delete_recovery_hints().requeue(ticket, Some(reason));
        }
        None => store.ctx.delete_recovery_hints().requeue(ticket, None),
    }
    (key, failures)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DiskPresenceSnapshot {
    online: bool,
    recovery_epoch: u64,
    disk_ptr: usize,
}

fn disk_presence_for_delete_recovery(slot: &Option<DiskStore>) -> DiskPresenceSnapshot {
    use crate::disk::health_state::RuntimeDriveHealthState;
    let Some(disk) = slot else {
        return DiskPresenceSnapshot {
            online: false,
            recovery_epoch: 0,
            disk_ptr: 0,
        };
    };
    let online = match disk.as_ref() {
        Disk::Local(wrapper) => {
            wrapper.runtime_state() == RuntimeDriveHealthState::Online && wrapper.check_scanner_handle().is_ok()
        }
        Disk::Remote(remote) => remote.runtime_state() == RuntimeDriveHealthState::Online,
        #[cfg(feature = "dst")]
        Disk::Sim(sim) => !sim.sim().is_offline(),
    };
    DiskPresenceSnapshot {
        online,
        recovery_epoch: disk.online_recovery_epoch(),
        disk_ptr: Arc::as_ptr(disk) as usize,
    }
}

impl ECStore {
    /// An advisory, nonblocking check for a retry of an unversioned partial
    /// write. Missing evidence leaves normal MRF scheduling in charge. This
    /// never proves a deletion or authorizes retiring the obligation.
    pub fn mrf_delete_waiting_for_member(&self, anchor: &rustfs_common::mrf_channel::MrfDurableRepairAnchor) -> bool {
        let (Some(scope), None, rustfs_common::mrf_channel::MrfKind::PartialWrite) =
            (anchor.scope, anchor.version_id, anchor.kind)
        else {
            return false;
        };
        if anchor.bucket_incarnation_id.is_nil()
            || is_reserved_or_invalid_bucket(&anchor.bucket, false)
            || anchor.object.ends_with('/')
        {
            return false;
        }
        let key = DeleteRecoveryKey {
            pool: scope.pool_index as usize,
            set: scope.set_index as usize,
            bucket: anchor.bucket.to_string(),
            object: anchor.object.to_string(),
            incarnation: Some(anchor.bucket_incarnation_id),
        };
        let Some(set) = self.pools.get(key.pool).and_then(|pool| pool.disk_set.get(key.set)) else {
            return false;
        };
        // A registration alone may precede a write or outlive a cancellation.
        // Require the recovery worker's own missing-quorum result for this key.
        let waiting = self.ctx.delete_recovery_hints().state.try_lock().is_ok_and(|state| {
            state
                .pending
                .get(&key)
                .and_then(|hint| hint.retry)
                .is_some_and(|retry| retry.reason == FailureReason::MissingQuorum)
        });
        if !waiting || set.pool_index != key.pool || set.set_index != key.set {
            return false;
        }
        // The hint mutex is released before observing local slot state.
        set.disks.try_read().is_ok_and(|disks| {
            disks.len() == set.set_drive_count && disks.iter().any(|slot| !disk_presence_for_delete_recovery(slot).online)
        })
    }
}

async fn snapshot_set_disk_presence(store: &Arc<ECStore>, pool_idx: usize, set_idx: usize) -> Vec<DiskPresenceSnapshot> {
    let Some(set) = store.pools.get(pool_idx).and_then(|pool| pool.disk_set.get(set_idx)) else {
        return Vec::new();
    };
    set.disk_inventory()
        .await
        .iter()
        .map(disk_presence_for_delete_recovery)
        .collect()
}

fn any_disk_returned(previous: &[DiskPresenceSnapshot], current: &[DiskPresenceSnapshot]) -> bool {
    current.iter().enumerate().any(|(idx, cur)| {
        if !cur.online {
            return false;
        }
        match previous.get(idx) {
            None => true,
            Some(prev) => !prev.online || cur.recovery_epoch != prev.recovery_epoch || cur.disk_ptr != prev.disk_ptr,
        }
    })
}

/// Observe local and remote drive health transitions across every set without
/// network RPCs, waking `MissingQuorum` delete-recovery waiters as soon as any
/// peer drive returns online (including sub-tick blips tracked by
/// `online_recovery_epoch` and handle replacements).
async fn poll_returning_sets_for_quorum_waiters(
    store: &Arc<ECStore>,
    previous_set_online: &mut HashMap<(usize, usize), Vec<DiskPresenceSnapshot>>,
) {
    let mut returning_sets = HashSet::new();
    for pool in &store.pools {
        for set in &pool.disk_set {
            let set_key = (set.pool_index, set.set_index);
            let current: Vec<DiskPresenceSnapshot> = set
                .disk_inventory()
                .await
                .iter()
                .map(disk_presence_for_delete_recovery)
                .collect();
            if let Some(previous) = previous_set_online.get(&set_key)
                && any_disk_returned(previous, &current)
            {
                returning_sets.insert(set_key);
            }
            previous_set_online.insert(set_key, current);
        }
    }
    if !returning_sets.is_empty() {
        store.ctx.delete_recovery_hints().wake_quorum_waiters(&returning_sets);
    }
}

#[cfg(test)]
async fn recover_hints(store: &Arc<ECStore>, cancel: &CancellationToken) -> RecoveryFailures {
    let mut work = RecoveryWork::new(store, cancel);
    work.begin_pass();
    work.admit();
    let mut failures = RecoveryFailures::default();
    while let Some(result) = work.next().await {
        failures.add(result);
        work.admit();
    }
    failures
}

async fn run_recovery(store: &Arc<ECStore>, cancel: &CancellationToken) {
    let mut interval = tokio::time::interval(INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut previous = RecoveryFailures::default();
    let mut failures = RecoveryFailures::default();
    let mut previous_set_online = HashMap::new();
    poll_returning_sets_for_quorum_waiters(store, &mut previous_set_online).await;
    let mut work = RecoveryWork::new(store, cancel);
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                // Poll even not-yet-started jobs so each admitted ticket is
                // returned without acknowledging a newer foreground hint.
                while work.next().await.is_some() {}
                return;
            }
            _ = interval.tick() => {
                poll_returning_sets_for_quorum_waiters(store, &mut previous_set_online).await;
                work.begin_pass();
                if failures != previous {
                    tracing::warn!(
                        event = EVENT_DELETE_RECOVERY_STATUS,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DELETE_RECOVERY,
                        state = "recovery_retry_changed",
                        pending = failures.pending,
                        blocked = failures.blocked,
                        corrupt = failures.corrupt,
                        failed = failures.failed,
                        pending_keys = store.ctx.delete_recovery_hints().pending_len(),
                        "Delete recovery settlement retry state changed"
                    );
                    previous = failures;
                }
                failures = RecoveryFailures::default();
            }
            Some(result) = work.next(), if !work.tasks.is_empty() => {
                let had_pending = result.pending > 0;
                failures.add(result);
                if had_pending {
                    // Re-check immediately so a key that finished an in-flight attempt
                    // right after a drive came online wakes without waiting for the next tick.
                    poll_returning_sets_for_quorum_waiters(store, &mut previous_set_online).await;
                }
            }
        }
        work.admit();
    }
}

impl ECStore {
    /// Returns local hint counts for the current store, or `None` before its worker starts.
    /// An empty queue does not certify that on-disk discovery has completed.
    pub fn delete_recovery_status(&self) -> Option<DeleteRecoveryRuntimeStatus> {
        self.ctx.delete_recovery_hints().status(self.id)
    }
}

pub(super) fn start_delete_recovery(store: Arc<ECStore>, cancel: CancellationToken) {
    if !store.ctx.delete_recovery_hints().start(store.id) {
        return;
    }
    tokio::spawn(async move {
        let discovery = async {
            let mut interval = tokio::time::interval(INTERVAL);
            interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
            let mut pass = RecoveryPass::default();
            let mut previous_deferred = 0;
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    _ = interval.tick() => {},
                }
                pass.discover(&store, &cancel).await;
                let deferred = pass.deferred.len();
                if deferred != previous_deferred {
                    tracing::warn!(
                        event = EVENT_DELETE_RECOVERY_STATUS,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DELETE_RECOVERY,
                        state = "discovery_retry_changed",
                        deferred_sources = deferred,
                        pending_keys = store.ctx.delete_recovery_hints().pending_len(),
                        "Delete recovery discovery retry state changed"
                    );
                    previous_deferred = deferred;
                }
            }
        };
        let recovery = run_recovery(&store, &cancel);
        // Discovery and independent exact keys keep advancing while a slow
        // rollback retains its configured deadline and ownership fences.
        tokio::join!(discovery, recovery);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::disk::{DeleteOptions, DeleteRecoveryAction, STORAGE_FORMAT_FILE};
    use crate::object_api::{ObjectOptions, PutObjReader};
    use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
    use crate::storage_api_contracts::object::{ObjectIO, ObjectOperations};
    use rustfs_filemeta::FileInfo;

    fn key(object: &str) -> DeleteRecoveryKey {
        DeleteRecoveryKey {
            pool: 0,
            set: 0,
            bucket: "bucket".to_owned(),
            object: object.to_owned(),
            incarnation: Some(Uuid::from_u128(1)),
        }
    }

    #[test]
    fn delete_recovery_status_tracks_distinct_keys_through_retries_and_cancellation() {
        let hints = DeleteRecoveryHints::with_capacity(4);
        let store = Uuid::new_v4();
        assert_eq!(hints.status(store), None);
        assert!(hints.start(store));
        let status = || hints.status(store).expect("running worker");
        assert!(status().rescan_pending);
        for name in ["missing", "blocked", "corrupt", "failed"] {
            assert!(hints.register_discovered(key(name)));
        }
        let attempts = hints.take(4);
        assert_eq!(status().in_flight, 4);
        assert_eq!(status().pending_keys, 4);
        assert!(hints.register_discovered(key("missing")));
        assert_eq!(status().pending_keys, 4);
        use FailureReason::{Blocked, Corrupt, Failed, MissingQuorum};
        for (attempt, reason) in attempts.into_iter().zip([MissingQuorum, Blocked, Corrupt, Failed]) {
            hints.requeue(attempt, Some(reason));
        }
        assert_eq!(
            status(),
            DeleteRecoveryRuntimeStatus {
                pending_keys: 4,
                in_flight: 0,
                missing_quorum_waiters: 1,
                blocked: 1,
                corrupt: 1,
                failed: 1,
                rescan_pending: true,
            }
        );
        hints.wake_quorum_waiters(&HashSet::from([(0, 0)]));
        let active = hints.take(1);
        assert_eq!(status().missing_quorum_waiters, 0);
        assert_eq!(status().in_flight, 1);
        // Overlapping worker generations can hold tickets for the same key.
        assert!(hints.register_discovered(key("missing")));
        let successor = hints.take(1);
        assert_eq!(status().in_flight, 1);
        drop(active);
        assert_eq!(status().in_flight, 1);
        assert_eq!(status().pending_keys, 4);
        drop(successor);
        assert_eq!(status().pending_keys, 3);
        assert_eq!(status().in_flight, 0);
        hints.ack_rescan(hints.rescan().expect("startup scan"));
        assert!(!status().rescan_pending);
        hints.reset_on_topology_reload(&HashMap::new());
        assert_eq!(hints.status(store), None);
    }

    #[test]
    fn delete_recovery_hints_coalesce_without_losing_fifo_or_new_generations() {
        let hints = DeleteRecoveryHints::with_capacity(2);
        let first = hints.register(key("a")).expect("first hint");
        hints.register(key("b")).expect("second hint");
        let newer = hints.register(key("a")).expect("coalesced hint");
        hints.ack(&first);
        let taken = hints.take(1);
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].key.object, "a", "coalescing must preserve fairness");
        assert_eq!(taken[0].generation, newer.generation);
        let latest = hints.register(key("a")).expect("hint during recovery");
        hints.ack(&newer);
        hints.requeue(taken.into_iter().next().expect("selected ticket"), Some(FailureReason::Failed));
        let pending = hints.take(2);
        assert_eq!(pending[0].key.object, "b");
        assert_eq!(pending[1].generation, latest.generation, "old recovery cannot replace a newer hint");
    }

    #[test]
    fn delete_recovery_overflow_rearms_after_preparation_and_preserves_new_scan_obligations() {
        let hints = DeleteRecoveryHints::with_capacity(1);
        let overflow = hints.register(key("occupied")).expect("retain request lifetime");
        hints.register(key("later")).expect("evict before preparation");
        let scan = hints.rescan().expect("overflow requests discovery");
        hints.ack_rescan(scan);
        assert!(hints.rescan().is_none());
        drop(overflow);
        let next = hints.rescan().expect("completion after discovery must rearm overflow");
        hints.request_rescan();
        hints.ack_rescan(next);
        assert!(hints.rescan().is_some(), "old scan cannot clear a newer obligation");
        let completed = hints.register(key("completed")).expect("overflow ticket");
        hints.ack(&completed);
        let final_scan = hints.rescan().expect("queued scan");
        hints.ack_rescan(final_scan);
        drop(completed);
        assert!(hints.rescan().is_none(), "synchronous settlement needs no new scan");
    }

    #[tokio::test(start_paused = true)]
    async fn delete_recovery_hints_bound_tombstones_and_retry_after_drain() {
        let hints = DeleteRecoveryHints::with_capacity(2);
        for _ in 0..100 {
            let ticket = hints.register(key("same")).expect("register reusable key");
            hints.ack(&ticket);
        }
        let _a = hints.register(key("a")).expect("a");
        hints.register(key("b")).expect("b");
        assert!(hints.state.lock().expect("hint state").order.len() <= 2);
        let mut tickets = hints.take(2);
        assert_eq!(tickets.len(), 2);
        hints.requeue(tickets.remove(0), Some(FailureReason::Failed));
        assert!(hints.take(2).is_empty(), "a single failing key must not spin");
        tokio::time::advance(RETRY_INITIAL).await;
        assert_eq!(hints.take(2).len(), 1, "failed work survives an empty queue");
    }

    #[tokio::test(start_paused = true)]
    async fn delete_recovery_rediscovery_keeps_evicted_retry_deadline() {
        let hints = DeleteRecoveryHints::with_capacity(1);
        assert!(hints.register_discovered(key("retry")));
        let attempt = hints.take(1).pop().expect("first attempt");
        hints.requeue(attempt, Some(FailureReason::Blocked));

        assert!(hints.register_discovered(key("fresh")));
        assert_eq!(hints.take(1)[0].key.object, "fresh");
        assert!(hints.register_discovered(key("retry")));
        assert!(hints.take(1).is_empty(), "rediscovery cannot bypass the deadline");

        tokio::time::advance(RETRY_INITIAL).await;
        assert!(hints.register_discovered(key("retry")));
        let attempt = hints.take(1).pop().expect("retry is eligible again");
        assert_eq!(attempt.retry.expect("retained backoff").reason, FailureReason::Blocked);
    }

    #[tokio::test(start_paused = true)]
    async fn delete_recovery_backs_off_repeated_reason_and_resets_on_change() {
        use FailureReason::{Blocked, Corrupt, MissingQuorum};
        let hints = DeleteRecoveryHints::with_capacity(2);
        assert!(hints.register_discovered(key("retry")));
        for (reason, max_seconds) in [
            (MissingQuorum, 8),
            (MissingQuorum, 16),
            (MissingQuorum, 32),
            (MissingQuorum, 64),
            (MissingQuorum, 128),
            (MissingQuorum, 256),
            (MissingQuorum, 300),
            (MissingQuorum, 300),
            (Blocked, 8),
            (Corrupt, 900),
            (Corrupt, 900),
            (Blocked, 8),
        ] {
            let attempt = hints.take(1).pop().expect("retry due by upper bound");
            hints.requeue(attempt, Some(reason));
            assert!(hints.register_discovered(key("retry")), "routine rediscovery coalesces");
            let lower_bound = Duration::from_secs(max_seconds / 2);
            let before_due = lower_bound - Duration::from_nanos(1);
            tokio::time::advance(before_due).await;
            assert!(hints.take(1).is_empty(), "{reason:?} must wait at least {lower_bound:?}");
            assert!(hints.register_discovered(key("healthy")));
            assert_eq!(hints.take(1).pop().expect("ready key behind retry").key.object, "healthy");
            tokio::time::advance(Duration::from_secs(max_seconds) - before_due).await;
        }
        assert_eq!(hints.take(1).pop().expect("last retry is eligible").key.object, "retry");
    }

    #[tokio::test(start_paused = true)]
    async fn delete_recovery_only_foreground_generation_supersedes_backoff() {
        let hints = DeleteRecoveryHints::with_capacity(1);
        let original = hints.register(key("same")).expect("foreground hint");
        let attempt = hints.take(1).pop().expect("initial attempt");
        assert!(hints.register_discovered(key("same")), "disk scanned the in-flight key");
        hints.requeue(attempt, Some(FailureReason::Corrupt));
        hints.ack(&original);
        assert_eq!(hints.pending_len(), 1, "stale ACK cannot consume raw evidence");
        assert!(hints.take(1).is_empty(), "concurrent rediscovery cannot bypass corruption backoff");
        let newer = hints.register(key("same")).expect("new generation during backoff");
        assert!(!hints.register_discovered(key("other")), "new generation has not been attempted");
        let attempt = hints.take(1).pop().expect("new generation is immediately eligible");
        assert_eq!(attempt.generation, newer.generation);
        hints.requeue(attempt, Some(FailureReason::Failed));
        hints.ack(&newer);
        assert_eq!(hints.pending_len(), 0, "matching foreground success can retire a deferred retry");
    }

    #[test]
    fn delete_recovery_cancellation_retains_unattempted_work_or_rearms_discovery() {
        let hints = DeleteRecoveryHints::with_capacity(1);
        let scanning = hints.rescan().expect("current scan");
        assert!(hints.register_discovered(key("interrupted")));
        let attempt = hints.take(1).pop().expect("admission");
        hints.requeue(attempt, None);
        assert!(!hints.register_discovered(key("later")), "cancellation is not a failed attempt");
        let returned = hints.take(1).pop().expect("canceled work is immediately runnable");
        assert!(hints.register_discovered(key("later")), "fill the in-flight slot");
        hints.requeue(returned, None);
        hints.ack_rescan(scanning);
        assert!(hints.rescan().is_some(), "a full queue hands canceled work to a new scan");
        assert_eq!(hints.take(1).pop().expect("untouched work").key.object, "later");
    }

    #[tokio::test(start_paused = true)]
    async fn delete_recovery_returning_drive_only_wakes_its_sets_quorum_waiters() {
        let hints = DeleteRecoveryHints::with_capacity(4);
        for (pool, set, object, reason) in [
            (0, 0, "quorum", FailureReason::MissingQuorum),
            (0, 0, "corrupt", FailureReason::Corrupt),
            (0, 1, "other-set", FailureReason::MissingQuorum),
            (1, 0, "other-pool", FailureReason::MissingQuorum),
        ] {
            assert!(hints.register_discovered(DeleteRecoveryKey {
                pool,
                set,
                ..key(object)
            }));
            let attempt = hints.take(1).pop().expect("first attempt");
            hints.requeue(attempt, Some(reason));
        }
        hints.wake_quorum_waiters(&HashSet::from([(0, 0)]));
        let runnable = hints.take(4);
        assert_eq!(runnable.len(), 1);
        assert_eq!(runnable[0].key.object, "quorum");
        assert_eq!(hints.pending_len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn delete_recovery_drive_return_between_take_and_requeue_survives_rediscovery() {
        use FailureReason::{Corrupt, MissingQuorum};
        let hints = DeleteRecoveryHints::with_capacity(5);
        for (set, object) in [
            (0, "in-flight"),
            (0, "rediscovered"),
            (0, "superseded"),
            (0, "corrupt"),
            (1, "other-set"),
        ] {
            assert!(hints.register_discovered(DeleteRecoveryKey { set, ..key(object) }));
        }
        for _ in 0..7 {
            for attempt in hints.take(5) {
                hints.requeue(attempt, Some(MissingQuorum));
            }
            tokio::time::advance(RETRY_CAP).await;
        }
        let admitted = hints.take(5);
        assert_eq!(admitted.len(), 5);
        hints.wake_quorum_waiters(&HashSet::from([(0, 0)]));
        assert!(hints.register_discovered(key("rediscovered")));
        let newer = hints.register(key("superseded")).expect("new foreground request");
        for attempt in admitted {
            let reason = if attempt.key.object == "corrupt" {
                Corrupt
            } else {
                MissingQuorum
            };
            hints.requeue(attempt, Some(reason));
        }

        let ready = hints.take(5);
        assert_eq!(
            ready
                .iter()
                .map(|attempt| attempt.key.object.as_str())
                .collect::<HashSet<_>>(),
            HashSet::from(["in-flight", "rediscovered", "superseded"]),
            "the set return is not lost while absent from pending or coalescing with raw evidence"
        );
        for attempt in ready {
            if attempt.key.object == "superseded" {
                assert_eq!(attempt.generation, newer.generation);
                assert!(attempt.retry.is_none(), "old failure cannot attach to the new generation");
            }
            hints.requeue(attempt, Some(MissingQuorum));
        }
        assert!(
            hints.take(5).is_empty(),
            "attempts admitted after the drive return cannot reuse that signal"
        );
        assert_eq!(hints.pending_len(), 5);
    }

    #[test]
    fn delete_recovery_active_key_preserves_newer_hint_and_yields_to_other_keys() {
        let hints = DeleteRecoveryHints::with_capacity(4);
        let original = hints.register(key("active")).expect("original request");
        let admitted = hints.take(1).pop().expect("admit original generation");
        let active = HashSet::from([admitted.key.clone()]);
        let newer = hints.register(key("active")).expect("new foreground generation");
        hints.register(key("later")).expect("independent key");
        let later = hints.take_available(&active).expect("skip the active key");
        assert_eq!(later.key.object, "later");
        assert!(hints.take_available(&active).is_none(), "a newer generation cannot occupy a second slot");
        hints.ack(&original);
        hints.requeue(admitted, None);
        assert!(hints.is_pending(&key("active")), "old success or cancellation cannot clear newer work");
        let next = hints
            .take_available(&HashSet::new())
            .expect("active key becomes eligible after completion");
        assert_eq!(next.generation, newer.generation, "retry cannot overwrite the foreground generation");
    }

    #[test]
    fn delete_recovery_hint_compaction_stays_amortized_near_capacity() {
        let capacity = HINT_CAPACITY;
        let completed = capacity * 4;
        let hints = DeleteRecoveryHints::with_capacity(capacity);
        let blocked: Vec<_> = (0..capacity - 1)
            .map(|index| hints.register(key(&format!("blocked-{index}"))).expect("blocked hint"))
            .collect();
        hints.ack_rescan(hints.rescan().expect("startup discovery"));
        for _ in 0..completed {
            let ticket = hints.register(key("completed")).expect("healthy delete");
            hints.ack(&ticket);
            let state = hints.state.lock().expect("hint state");
            assert_eq!(state.pending.len(), capacity - 1, "healthy completion cannot evict blocked work");
            assert!(state.order.len() <= capacity * 2, "tombstones remain bounded");
        }
        let visits = hints.state.lock().expect("hint state").compaction_visits;
        eprintln!("compaction visited {visits} tickets for {completed} successful deletes near capacity");
        assert!(
            visits <= (completed + capacity) * 2,
            "queue maintenance must be amortized, not capacity per request"
        );
        assert!(hints.rescan().is_none(), "successful deletes must not cause false overflow");
        let remaining = hints.take(capacity);
        assert_eq!(remaining.len(), blocked.len());
        for (actual, expected) in remaining.iter().zip(&blocked) {
            assert_eq!(actual.generation, expected.generation, "compaction preserves FIFO and generations");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn delete_recovery_saturated_blocked_hints_cannot_exclude_later_discovery() {
        let hints = DeleteRecoveryHints::with_capacity(2);
        hints.register(key("blocked-a")).expect("first blocked key");
        hints.register(key("blocked-b")).expect("second blocked key");
        for ticket in hints.take(2) {
            hints.requeue(ticket, Some(FailureReason::Blocked));
        }
        hints
            .register(key("healthy-later"))
            .expect("later page can replace oldest hint");
        let next = hints.take(2);
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].key.object, "healthy-later");
        assert_eq!(hints.pending_len(), 1, "the surviving blocked key is deferred");
        assert!(hints.rescan().is_some(), "evicted durable work remains a discovery obligation");
    }

    async fn fixture(bucket: &str) -> (Vec<tempfile::TempDir>, Arc<ECStore>, Vec<DiskStore>) {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        // These tests drive discovery and recovery explicitly. Stop the loops
        // started by ECStore::init before adding work or advancing virtual time.
        store.background_cancel_token().expect("fixture background token").cancel();
        tokio::task::yield_now().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create recovery bucket");
        let mut reader = PutObjReader::from_vec(vec![19; 4096]);
        store
            .put_object(
                bucket,
                "object",
                &mut reader,
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("write recovery source");
        let disks = store.pools[0].disk_set[0]
            .disk_inventory()
            .await
            .into_iter()
            .map(|disk| disk.expect("online disk"))
            .collect();
        (dirs, store, disks)
    }

    #[tokio::test]
    async fn mrf_delete_retry_requires_exact_quorum_failure_and_missing_member() {
        use rustfs_common::mrf_channel::{
            MrfDurableRepairAnchor, MrfIngressResult, MrfIntent, MrfKind, MrfScope, try_rearm_mrf_replay_intent,
        };

        let bucket = "mrf-delete-retry";
        let (_dirs, store, disks) = fixture(bucket).await;
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        let mut intent = MrfIntent {
            bucket: Arc::from(bucket),
            object: Arc::from("object"),
            version_id: None,
            kind: MrfKind::PartialWrite,
            scope: Some(MrfScope {
                pool_index: 0,
                set_index: 0,
            }),
            lease: None,
            enqueued_at_ms: 0,
            attempts: 0,
            delete_marker_purge: None,
        };
        assert_eq!(try_rearm_mrf_replay_intent(&mut intent), MrfIngressResult::Enqueued);
        let anchor = MrfDurableRepairAnchor::from_intent(&intent, incarnation).expect("anchor");
        let key = DeleteRecoveryKey {
            bucket: bucket.to_owned(),
            incarnation: Some(incarnation),
            ..key("object")
        };
        let hints = store.ctx.delete_recovery_hints();
        let set = &store.pools[0].disk_set[0];
        set.disks.write().await[0] = None;
        assert!(!store.mrf_delete_waiting_for_member(&anchor), "degraded writes alone still retry");
        for reason in [
            FailureReason::Failed,
            FailureReason::Corrupt,
            FailureReason::Blocked,
            FailureReason::MissingQuorum,
        ] {
            let _ticket = hints.register(key.clone()).expect("register");
            assert!(!store.mrf_delete_waiting_for_member(&anchor), "a new ticket carries no evidence yet");
            let attempt = hints.take_available(&HashSet::new()).expect("new attempt");
            hints.requeue(attempt, Some(reason));
            assert_eq!(store.mrf_delete_waiting_for_member(&anchor), reason == FailureReason::MissingQuorum);
        }
        for other in [
            MrfDurableRepairAnchor {
                bucket_incarnation_id: Uuid::new_v4(),
                ..anchor.clone()
            },
            MrfDurableRepairAnchor {
                bucket: Arc::from("another-bucket"),
                ..anchor.clone()
            },
            MrfDurableRepairAnchor {
                object: Arc::from("another-object"),
                ..anchor.clone()
            },
            MrfDurableRepairAnchor {
                version_id: Some([1; 16]),
                ..anchor.clone()
            },
            MrfDurableRepairAnchor {
                scope: None,
                ..anchor.clone()
            },
        ] {
            assert!(!store.mrf_delete_waiting_for_member(&other), "unrelated work must retry");
        }
        {
            let _guard = hints.state.lock().expect("hold hint queue");
            assert!(!store.mrf_delete_waiting_for_member(&anchor), "never wait for a busy hint queue");
        }
        let mut slots = set.disks.write().await;
        assert!(!store.mrf_delete_waiting_for_member(&anchor), "never wait for a busy inventory");
        slots[0] = Some(disks[0].clone());
        drop(slots);
        assert!(!store.mrf_delete_waiting_for_member(&anchor), "a stale hint cannot delay a recovered set");
    }

    #[tokio::test]
    async fn delete_recovery_inventory_wakes_quorum_waiters_when_handle_recovers_in_place() {
        use crate::disk::health_state::RuntimeDriveHealthState;

        let (_dirs, store, disks) = fixture("runtime-drive-return").await;
        let disk = &disks[0];
        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        let mut pass = RecoveryPass::default();
        pass.refresh_inventory(&store).await;
        assert!(
            pass.sources
                .iter()
                .any(|source| Arc::ptr_eq(&source.disk, disk) && !source.available)
        );

        let hints = store.ctx.delete_recovery_hints();
        assert!(hints.register_discovered(key("waiting-quorum")));
        let attempt = hints.take(1).pop().expect("initial quorum attempt");
        hints.requeue(attempt, Some(FailureReason::MissingQuorum));
        assert!(hints.take(1).is_empty(), "offline drive cannot wake the retry");

        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Online);
        pass.next_inventory = Some(Instant::now());
        pass.refresh_inventory(&store).await;
        assert_eq!(hints.take(1)[0].key.object, "waiting-quorum");
    }

    async fn prepare(store: &Arc<ECStore>, disks: &[DiskStore], bucket: &str) -> Uuid {
        let transaction = Uuid::new_v4();
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");
        for disk in disks {
            disk.delete_version_recoverable(
                bucket,
                "object",
                FileInfo {
                    name: "object".to_owned(),
                    ..Default::default()
                },
                false,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    delete_recovery_bucket_incarnation: Some(incarnation),
                    ..Default::default()
                },
            )
            .await
            .expect("persist preparation");
        }
        transaction
    }

    async fn publish_one(disk: &DiskStore, bucket: &str, transaction: Uuid) {
        let inspection = disk
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("inspect preparation");
        disk.settle_delete_transaction(
            bucket,
            "object",
            transaction,
            inspection.fingerprint,
            DeleteRecoveryAction::PublishCommit,
        )
        .await
        .expect("persist receipt with lost response");
    }

    fn hint_only_pass(store: &Arc<ECStore>) -> RecoveryPass {
        let hints = store.ctx.delete_recovery_hints();
        if let Some(scan) = hints.rescan() {
            hints.ack_rescan(scan);
        }
        RecoveryPass {
            next_inventory: Some(Instant::now() + INVENTORY_INTERVAL),
            ..Default::default()
        }
    }

    async fn register(store: &Arc<ECStore>, bucket: &str) {
        store.ctx.delete_recovery_hints().register(DeleteRecoveryKey {
            bucket: bucket.to_owned(),
            object: "object".to_owned(),
            pool: 0,
            set: 0,
            incarnation: Some(
                store
                    .bucket_incarnation_id_from_disk(bucket)
                    .await
                    .expect("source incarnation"),
            ),
        });
    }

    #[tokio::test]
    async fn delete_recovery_waits_for_metadata_before_consuming_startup_discovery() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        store.background_cancel_token().expect("background token").cancel();
        tokio::task::yield_now().await;
        assert!(store.ctx.bucket_metadata_sys().is_none(), "metadata bootstrap has not completed");
        let hints = store.ctx.delete_recovery_hints();
        hints.request_rescan();
        let generation = hints.rescan().expect("startup discovery obligation");
        let mut pass = RecoveryPass::default();
        pass.discover(&store, &CancellationToken::new()).await;
        assert_eq!(hints.rescan(), Some(generation), "bootstrap cannot consume the discovery obligation");
        assert!(pass.deferred.is_empty(), "bootstrap is not a failed disk scope");
        assert!(pass.next_inventory.is_none(), "bootstrap must not delay the initial inventory");
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        pass.discover(&store, &CancellationToken::new()).await;
        assert!(hints.rescan().is_none(), "the first ready pass fulfills the empty-store scan immediately");
        assert!(pass.deferred.is_empty());
    }

    #[tokio::test]
    async fn delete_recovery_clean_startup_discovers_hidden_preparation() {
        let bucket = "runtime-clean-start";
        let (_dirs, store, disks) = fixture(bucket).await;
        prepare(&store, &disks, bucket).await;
        assert!(
            disks[0]
                .read_all(bucket, &format!("object/{STORAGE_FORMAT_FILE}"))
                .await
                .is_err()
        );
        let mut pass = RecoveryPass::default();
        for _ in 0..8 {
            pass.run(&store, &CancellationToken::new()).await;
        }
        assert!(
            disks[0]
                .read_all(bucket, &format!("object/{STORAGE_FORMAT_FILE}"))
                .await
                .is_ok(),
            "startup must restore an uncommitted hidden object without a client DELETE or dirty shutdown"
        );
        assert!(
            store.ctx.delete_recovery_hints().rescan().is_none(),
            "a successful scan is not repeated each tick"
        );
    }

    #[tokio::test]
    async fn delete_recovery_partial_publication_converges_without_another_delete() {
        let bucket = "runtime-lost-response";
        let (_dirs, store, disks) = fixture(bucket).await;
        let mut pass = hint_only_pass(&store);
        register(&store, bucket).await;
        let transaction = prepare(&store, &disks, bucket).await;
        publish_one(&disks[0], bucket, transaction).await;
        pass.run(&store, &CancellationToken::new()).await;
        for disk in &disks {
            let page = disk
                .discover_delete_transactions(bucket, Some("object"), None, 128)
                .await
                .expect("inspect cleanup");
            assert!(
                page.transactions.is_empty(),
                "partial publication must converge through canonical recovery"
            );
        }
        assert_eq!(store.ctx.delete_recovery_hints().pending_len(), 0);
    }

    #[tokio::test]
    async fn delete_recovery_offline_participant_retains_work_until_return() {
        let bucket = "runtime-offline-return";
        let (_dirs, store, disks) = fixture(bucket).await;
        let mut pass = RecoveryPass::default();
        register(&store, bucket).await;
        let transaction = prepare(&store, &disks, bucket).await;
        publish_one(&disks[0], bucket, transaction).await;
        let set = &store.pools[0].disk_set[0];
        let offline = set.disks.write().await[3].take();
        pass.refresh_inventory(&store).await;
        let cancel = CancellationToken::new();
        assert_eq!(recover_hints(&store, &cancel).await.pending, 1);
        let hints = store.ctx.delete_recovery_hints();
        assert_eq!(hints.pending_len(), 1, "unavailable participant retains work");
        set.disks.write().await[3] = offline;
        pass.next_inventory = Some(Instant::now());
        pass.refresh_inventory(&store).await;
        recover_hints(&store, &cancel).await;
        assert_eq!(hints.pending_len(), 0, "returning participant releases retained work");
        assert!(
            disks[0]
                .discover_delete_transactions(bucket, Some("object"), None, 128)
                .await
                .expect("reclaimed journals")
                .transactions
                .is_empty()
        );
    }

    #[tokio::test]
    async fn delete_recovery_raw_discovery_is_bounded_and_rotates_disks_and_buckets() {
        let bucket = "runtime-page-budget";
        let (_dirs, store, _disks) = fixture(bucket).await;
        for index in 0..8 {
            store
                .make_bucket(&format!("runtime-other-{index}"), &MakeBucketOptions::default())
                .await
                .expect("create scan bucket");
        }
        let mut pass = RecoveryPass::default();
        pass.run(&store, &CancellationToken::new()).await;
        assert_eq!(pass.scans.len(), 4, "one pass cannot consume all bucket pages");
        assert!(pass.deferred.is_empty());
        for scan in &pass.scans {
            let buckets = scan.buckets.as_ref().expect("initialized disk");
            // A slow page stays at the front until a later pass polls it again.
            let active = usize::from(scan.front_bucket().is_some_and(BucketScan::has_progress));
            let mut untouched = buckets.iter().skip(active);
            assert_eq!(untouched.len(), 8, "each disk starts exactly one bucket after volume discovery");
            assert!(untouched.all(|bucket| !bucket.has_progress()));
        }
        for _ in 0..8 {
            pass.run(&store, &CancellationToken::new()).await;
        }
        assert!(pass.scans.is_empty());
        assert!(pass.deferred.is_empty());
        assert!(store.ctx.delete_recovery_hints().rescan().is_none());
    }
    #[tokio::test]
    async fn delete_recovery_slow_bucket_identity_does_not_block_other_disks() {
        let healthy = "runtime-healthy-identity";
        let blocked = "runtime-blocked-identity";
        let (_dirs, store, disks) = fixture(healthy).await;
        store
            .make_bucket(blocked, &MakeBucketOptions::default())
            .await
            .expect("create second bucket");
        prepare(&store, &disks, healthy).await;
        let incarnation = store
            .bucket_incarnation_id_from_disk(healthy)
            .await
            .expect("healthy bucket incarnation");
        let writer = crate::bucket::metadata_sys::acquire_bucket_metadata_transaction_lock_in(&store.ctx, blocked)
            .await
            .expect("hold the blocked bucket's metadata write lock");
        let key = DeleteRecoveryKey {
            pool: 0,
            set: 0,
            bucket: healthy.to_owned(),
            object: "object".to_owned(),
            incarnation: Some(incarnation),
        };
        let mut pass = hint_only_pass(&store);
        pass.scans
            .extend([blocked, healthy].into_iter().enumerate().map(|(index, bucket)| DiskScan {
                source: LocalSource {
                    pool: 0,
                    set: 0,
                    disk: disks[index].clone(),
                    available: true,
                },
                buckets: Some(VecDeque::from([BucketScan {
                    bucket: bucket.to_owned(),
                    incarnation: None,
                    discovery: BucketDiscovery::Unstarted,
                    pending: VecDeque::new(),
                }])),
            }));
        let cancel = CancellationToken::new();
        let hints = store.ctx.delete_recovery_hints();
        assert!(!hints.is_pending(&key), "the key must be discovered by the healthy scan");
        tokio::time::timeout(Duration::from_secs(2), pass.discover(&store, &cancel))
            .await
            .expect("identity lookup yields to independent disk work");

        assert!(hints.is_pending(&key), "the healthy disk discovers its journal while metadata is locked");
        assert!(pass.deferred.is_empty(), "the scheduler keeps the waiting page");
        assert!(matches!(
            pass.scans.front().and_then(DiskScan::front_bucket),
            Some(BucketScan { bucket, discovery: BucketDiscovery::InFlight(_), .. }) if bucket == blocked
        ));

        drop(writer);
        let writer = tokio::time::timeout(
            Duration::from_secs(2),
            crate::bucket::metadata_sys::acquire_bucket_metadata_transaction_lock_in(&store.ctx, blocked),
        )
        .await
        .expect("the parked discovery page must not keep the metadata guard held")
        .expect("reacquire the bucket's metadata write lock");
        drop(writer);
        pass.discover(&store, &cancel).await;
        assert!(pass.scans.is_empty(), "the original identity lookup resumes through the native page");
    }

    #[tokio::test]
    async fn delete_recovery_rescan_keeps_an_inflight_retry_page() {
        let bucket = "runtime-rescan-retry";
        let (_dirs, store, disks) = fixture(bucket).await;
        let source = LocalSource {
            pool: 0,
            set: 0,
            disk: disks[0].clone(),
            available: true,
        };
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");
        let discovered = DeleteRecoveryKey {
            pool: source.pool,
            set: source.set,
            bucket: bucket.to_owned(),
            object: "found-in-retry".to_owned(),
            incarnation: Some(incarnation),
        };
        let mut pass = hint_only_pass(&store);
        pass.sources.push(source.clone());
        pass.scans.push_back(DiskScan {
            source,
            buckets: Some(VecDeque::from([BucketScan {
                bucket: bucket.to_owned(),
                incarnation: Some(incarnation),
                discovery: BucketDiscovery::InFlight(Box::pin(std::future::ready(Ok(DiscoveryPage {
                    incarnation,
                    transactions: vec![DeleteTransactionId {
                        object: discovered.object.clone(),
                        transaction: Uuid::new_v4(),
                    }],
                    next: None,
                })))),
                pending: VecDeque::new(),
            }])),
        });

        let hints = store.ctx.delete_recovery_hints();
        hints.request_rescan();
        pass.discover(&store, &CancellationToken::new()).await;

        assert!(hints.is_pending(&discovered), "a fresh sweep must admit the in-flight retry result");
        assert!(pass.scans.is_empty(), "the fresh sweep also completes");
        assert!(hints.rescan().is_none(), "the new generation is acknowledged");
    }

    #[tokio::test]
    async fn delete_recovery_rescan_respects_the_retry_backoff() {
        let bucket = "runtime-rescan-backoff";
        let (_dirs, store, disks) = fixture(bucket).await;
        prepare(&store, &disks, bucket).await;
        let source = LocalSource {
            pool: 0,
            set: 0,
            disk: disks[0].clone(),
            available: true,
        };
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");
        let discovered = DeleteRecoveryKey {
            pool: source.pool,
            set: source.set,
            bucket: bucket.to_owned(),
            object: "object".to_owned(),
            incarnation: Some(incarnation),
        };
        let mut pass = hint_only_pass(&store);
        pass.sources.push(source.clone());
        pass.scans.push_back(DiskScan {
            source: source.clone(),
            buckets: Some(VecDeque::from([BucketScan {
                bucket: bucket.to_owned(),
                incarnation: None,
                discovery: BucketDiscovery::Unstarted,
                pending: VecDeque::new(),
            }])),
        });
        pass.defer(DiskScan {
            source,
            buckets: Some(VecDeque::from([BucketScan {
                bucket: bucket.to_owned(),
                incarnation: None,
                discovery: BucketDiscovery::Unstarted,
                pending: VecDeque::new(),
            }])),
        });

        let hints = store.ctx.delete_recovery_hints();
        hints.request_rescan();
        let cancel = CancellationToken::new();
        pass.discover(&store, &cancel).await;

        assert!(!hints.is_pending(&discovered), "the full sweep must not bypass the bucket retry");
        assert!(hints.rescan().is_none(), "the deferred bucket does not block the full sweep");
        let (ready, _) = pass.deferred.front_mut().expect("pending bucket retry");
        *ready = Instant::now();
        pass.discover(&store, &cancel).await;

        assert!(hints.is_pending(&discovered), "the due retry still reads the hidden preparation");
        assert!(pass.deferred.is_empty(), "the retry settled its discovery obligation");
    }

    #[tokio::test]
    async fn delete_recovery_blocked_capacity_yields_until_periodic_sweep() {
        let (_dirs, store, _disks) = fixture("runtime-blocked-sweep").await;
        let hints = store.ctx.delete_recovery_hints();
        hints.request_rescan();
        let scanning = hints.rescan().expect("startup discovery obligation");
        for index in 0..HINT_CAPACITY {
            assert!(hints.register_discovered(key(&format!("blocked-{index}"))));
        }
        for ticket in hints.take(KEYS_PER_PASS) {
            hints.requeue(ticket, Some(FailureReason::Blocked));
        }
        for index in 0..KEYS_PER_PASS {
            assert!(
                hints.register_discovered(key(&format!("later-page-{index}"))),
                "attempted failures yield to later discovery"
            );
        }
        let in_flight = hints.take(1).pop().expect("one admitted recovery attempt");
        assert!(hints.register_discovered(key("arrived-during-recovery")));
        hints.requeue(in_flight, Some(FailureReason::Blocked));
        let mut pass = RecoveryPass {
            next_inventory: Some(Instant::now() + ANTI_ENTROPY_INTERVAL),
            scan_generation: Some(scanning),
            ..Default::default()
        };
        pass.discover(&store, &CancellationToken::new()).await;
        assert!(
            hints.rescan().is_none(),
            "attempted failures cannot invalidate the completed scan generation"
        );
        let scheduled = pass.next_sweep.expect("periodic discovery remains scheduled");
        assert!(scheduled >= Instant::now() + ANTI_ENTROPY_INTERVAL - Duration::from_secs(1));
        pass.discover(&store, &CancellationToken::new()).await;
        assert!(pass.scan_generation.is_none());
        assert_eq!(pass.next_sweep, Some(scheduled), "the next tick must wait for the hourly sweep");
        hints
            .register(key("foreground-new-request"))
            .expect("foreground overflow remains tracked");
        let foreground = hints
            .rescan()
            .expect("foreground eviction still requests immediate discovery");
        assert_ne!(foreground, scanning);
        hints.ack_rescan(scanning);
        assert_eq!(hints.rescan(), Some(foreground), "an older scan cannot clear a foreground obligation");
    }

    #[tokio::test]
    async fn delete_recovery_admission_stays_within_each_tick_budget() {
        let bucket = "runtime-admission-budget";
        let (_dirs, store, _disks) = fixture(bucket).await;
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        let hints = store.ctx.delete_recovery_hints();
        let total = KEYS_PER_PASS * 3;
        for index in 0..total {
            hints.register(DeleteRecoveryKey {
                pool: 0,
                set: 0,
                bucket: bucket.to_owned(),
                object: format!("absent-{index}"),
                incarnation: Some(incarnation),
            });
        }
        for pass in 1..=3 {
            let failures = recover_hints(&store, &CancellationToken::new()).await;
            assert!(failures == RecoveryFailures::default(), "absent exact keys settle successfully");
            assert_eq!(
                hints.pending_len(),
                total - pass * KEYS_PER_PASS,
                "only the current admission budget may leave the queue"
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_cancel_returns_every_unpolled_admission() {
        let bucket = "runtime-cancel-admission";
        let (_dirs, store, _disks) = fixture(bucket).await;
        let hints = store.ctx.delete_recovery_hints();
        for index in 0..KEYS_PER_PASS {
            hints.register(key(&format!("queued-{index}")));
        }
        let cancel = CancellationToken::new();
        let mut work = RecoveryWork::new(&store, &cancel);
        work.begin_pass();
        work.admit();
        assert_eq!(work.active.len(), RECOVERY_CONCURRENCY, "admission obeys the concurrency cap");
        assert_eq!(hints.pending_len(), KEYS_PER_PASS - RECOVERY_CONCURRENCY);
        let newer = hints.register(key("queued-0")).expect("foreground request during admission");
        cancel.cancel();
        while let Some(result) = work.next().await {
            assert!(result == RecoveryFailures::default(), "cancellation is not a storage failure");
            work.admit();
        }
        assert!(work.active.is_empty());
        assert_eq!(hints.pending_len(), KEYS_PER_PASS, "every admitted key is retained exactly once");
        let tickets = hints.take(KEYS_PER_PASS);
        assert_eq!(tickets.len(), KEYS_PER_PASS, "cancellation imposes no retry delay");
        assert_eq!(
            tickets
                .iter()
                .find(|ticket| ticket.key.object == "queued-0")
                .expect("newer hint")
                .generation,
            newer.generation
        );
    }

    #[tokio::test]
    async fn delete_recovery_slow_key_does_not_block_later_batches() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("60"))], async {
            let bucket = "runtime-independent-keys";
            let (_dirs, store, disks) = fixture(bucket).await;
            prepare(&store, &disks, bucket).await;
            let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
            let lock = store.handle_new_ns_lock(bucket, "slow-key").await.expect("slow key lock");
            let held = lock
                .get_write_lock(Duration::from_secs(60))
                .await
                .expect("hold only the slow key");
            let hints = store.ctx.delete_recovery_hints();
            for object in std::iter::once("slow-key".to_owned())
                .chain((0..KEYS_PER_PASS * 2).map(|index| format!("healthy-{index}")))
                .chain(std::iter::once("object".to_owned()))
            {
                hints.register(DeleteRecoveryKey {
                    pool: 0,
                    set: 0,
                    bucket: bucket.to_owned(),
                    object,
                    incarnation: Some(incarnation),
                });
            }
            let cancel = CancellationToken::new();
            let worker_store = store.clone();
            let worker_cancel = cancel.clone();
            let worker = tokio::spawn(async move { run_recovery(&worker_store, &worker_cancel).await });
            let started = Instant::now();
            let recovered = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let restored = futures::future::join_all(disks.iter().map(|disk| async move {
                        disk.read_all(bucket, &format!("object/{STORAGE_FORMAT_FILE}")).await.is_ok()
                    }))
                    .await;
                    if restored.into_iter().all(|restored| restored) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            eprintln!(
                "healthy rollback behind {} keys completed={} after {:.3}s while the first key stayed locked",
                KEYS_PER_PASS * 2 + 1,
                recovered.is_ok(),
                started.elapsed().as_secs_f64()
            );
            cancel.cancel();
            worker.await.expect("cancel every admitted recovery");
            drop(held);
            assert!(recovered.is_ok(), "one locked key must not block healthy work beyond the first batch");
            let mut reader = store
                .get_object_reader(bucket, "object", None, http::HeaderMap::new(), &ObjectOptions::default())
                .await
                .expect("read recovered source");
            let mut bytes = Vec::new();
            tokio::io::AsyncReadExt::read_to_end(&mut reader.stream, &mut bytes)
                .await
                .expect("read complete source bytes");
            assert_eq!(bytes, vec![19; 4096], "healthy rollback preserves complete original bytes");
            for disk in &disks {
                assert!(
                    disk.read_all(bucket, &format!("object/{STORAGE_FORMAT_FILE}")).await.is_ok(),
                    "rollback restores each participant"
                );
            }
            assert!(
                hints.is_pending(&DeleteRecoveryKey {
                    pool: 0,
                    set: 0,
                    bucket: bucket.to_owned(),
                    object: "slow-key".to_owned(),
                    incarnation: Some(incarnation),
                }),
                "cancellation retains the slow key for retry"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn delete_recovery_slow_first_key_preserves_unattempted_backpressure() {
        let bucket = "runtime-slow-first";
        let (_dirs, store, _disks) = fixture(bucket).await;
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        let hints = store.ctx.delete_recovery_hints();
        for index in 0..HINT_CAPACITY {
            hints.register(DeleteRecoveryKey {
                pool: 0,
                set: 0,
                bucket: bucket.to_owned(),
                object: format!("waiting-{index}"),
                incarnation: Some(incarnation),
            });
        }
        let gate = store.ctx.data_movement_operation_gate();
        let held = gate.write().await;
        tokio::time::pause();
        let worker_store = store.clone();
        let worker = tokio::spawn(async move { recover_hints(&worker_store, &CancellationToken::new()).await });
        for _ in 0..100 {
            if hints.pending_len() == HINT_CAPACITY - RECOVERY_CONCURRENCY {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            hints.pending_len(),
            HINT_CAPACITY - RECOVERY_CONCURRENCY,
            "only admitted keys leave the queue"
        );
        for index in 0..RECOVERY_CONCURRENCY {
            assert!(
                hints.register_discovered(key(&format!("newly-discovered-{index}"))),
                "one in-flight key releases one slot"
            );
        }
        assert!(!hints.register_discovered(key("must-wait")), "untouched keys must apply backpressure");
        tokio::time::advance(PASS_START_BUDGET + Duration::from_secs(1)).await;
        drop(held);
        worker.await.expect("finish the admitted operation");
        tokio::time::resume();
        let state = hints.state.lock().expect("retained pending work");
        for index in RECOVERY_CONCURRENCY..HINT_CAPACITY {
            let queued = state
                .pending
                .iter()
                .find(|(key, _)| key.object == format!("waiting-{index}"))
                .expect("unattempted key remains queued")
                .1;
            assert!(
                queued.retry.is_none(),
                "budget exhaustion must not grant discovery permission to evict untouched work"
            );
        }
    }

    #[test]
    fn delete_recovery_backpressure_eventually_attempts_every_healthy_key() {
        for total in [4_096, 16_384] {
            let hints = DeleteRecoveryHints::with_capacity(HINT_CAPACITY);
            let mut recovered = HashSet::new();
            let mut next = 0usize;
            let healthy = total - total / 1_024 * KEYS_PER_PASS;
            for _ in 0..(total / KEYS_PER_PASS * 4) {
                for _ in 0..(PAGES_PER_PASS * usize::try_from(DISCOVERY_PAGE_SIZE).expect("page size")) {
                    if !recovered.contains(&next) && !hints.register_discovered(key(&next.to_string())) {
                        break;
                    }
                    next = (next + 1) % total;
                }
                for ticket in hints.take(KEYS_PER_PASS) {
                    let index: usize = ticket.key.object.parse().expect("numeric test key");
                    if index % 1_024 < KEYS_PER_PASS {
                        hints.requeue(ticket, Some(FailureReason::Blocked));
                    } else {
                        recovered.insert(index);
                    }
                }
                assert!(hints.pending_len() <= HINT_CAPACITY);
                if recovered.len() == healthy {
                    break;
                }
            }
            assert_eq!(
                recovered.len(),
                healthy,
                "permanent failures at every page-group boundary cannot starve later keys"
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_blocked_legacy_key_backs_off_without_delaying_other_keys() {
        let bucket = "runtime-legacy-backoff";
        let (dirs, store, disks) = fixture(bucket).await;
        let transaction = Uuid::new_v4();
        for disk in &disks {
            disk.delete_version(
                bucket,
                "object",
                FileInfo {
                    name: "object".to_owned(),
                    ..Default::default()
                },
                false,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    ..Default::default()
                },
            )
            .await
            .expect("leave an undecided historical delete");
        }
        let backups: Vec<_> = dirs
            .iter()
            .map(|dir| {
                dir.path()
                    .join(bucket)
                    .join("object")
                    .join(transaction.to_string())
                    .join("xl.meta.bkp")
            })
            .collect();
        let before: Vec<_> = backups
            .iter()
            .map(|path| std::fs::read(path).expect("read original evidence"))
            .collect();
        register(&store, bucket).await;
        let cancel = CancellationToken::new();
        assert_eq!(recover_hints(&store, &cancel).await.blocked, 1);
        let hints = store.ctx.delete_recovery_hints();
        let healthy = DeleteRecoveryKey {
            object: "absent-key".to_owned(),
            bucket: bucket.to_owned(),
            incarnation: Some(store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity")),
            ..key("absent-key")
        };
        assert!(hints.register_discovered(healthy.clone()));
        assert_eq!(
            recover_hints(&store, &cancel).await.blocked,
            0,
            "do not re-inspect a blocked key on the next pass"
        );
        assert!(!hints.is_pending(&healthy), "the independent key still settles promptly");
        assert_eq!(hints.pending_len(), 1, "the blocked key remains eligible for a later retry");
        for (path, bytes) in backups.iter().zip(before) {
            assert_eq!(std::fs::read(path).expect("retained historical evidence"), bytes);
        }
    }

    #[tokio::test]
    async fn delete_recovery_real_single_and_batch_delete_register_and_ack_cleanup() {
        for batch in [false, true] {
            for held_snapshot in [false, true] {
                let bucket = "runtime-real-delete";
                let (_dirs, store, disks) = fixture(bucket).await;
                let mut reader = PutObjReader::from_vec(vec![37; 1024 * 1024]);
                store
                    .put_object(
                        bucket,
                        "object",
                        &mut reader,
                        &ObjectOptions {
                            write_completion: crate::object_api::WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("external source for snapshot cleanup");
                let _pass = hint_only_pass(&store);
                let mut leases = Vec::new();
                if held_snapshot {
                    for disk in &disks {
                        let info = disk
                            .read_version("", bucket, "object", "", &crate::disk::ReadOptions::default())
                            .await
                            .expect("source data directory");
                        let path = format!("object/{}", info.data_dir.expect("external payload"));
                        let lease = disk.acquire_snapshot_lease(bucket, &path).await.expect("protect cleanup");
                        leases.push((disk.clone(), path, lease));
                    }
                }
                if batch {
                    let (_, errors) = store
                        .delete_objects(
                            bucket,
                            vec![crate::storage_api_contracts::object::ObjectToDelete {
                                object_name: "object".to_owned(),
                                ..Default::default()
                            }],
                            ObjectOptions::default(),
                        )
                        .await;
                    assert!(errors.iter().all(Option::is_none), "logical batch delete succeeds: {errors:?}");
                } else {
                    store
                        .delete_object(bucket, "object", ObjectOptions::default())
                        .await
                        .expect("logical single delete succeeds");
                }
                assert_eq!(
                    store.ctx.delete_recovery_hints().pending_len(),
                    usize::from(held_snapshot),
                    "the real preparation hook retains cleanup; synchronous settlement acknowledges its ticket"
                );
                if held_snapshot {
                    for (disk, path, lease) in leases {
                        disk.release_snapshot_lease(bucket, &path, lease)
                            .await
                            .expect("release deferred payload");
                    }
                    recover_hints(&store, &CancellationToken::new()).await;
                    assert_eq!(
                        store.ctx.delete_recovery_hints().pending_len(),
                        0,
                        "maintenance finishes the real DELETE without manual registration"
                    );
                }
                for disk in &disks {
                    assert!(
                        disk.discover_delete_transactions(bucket, Some("object"), None, 128)
                            .await
                            .expect("no residual delete journal")
                            .transactions
                            .is_empty()
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_continues_current_bucket_before_opening_later_buckets() {
        async fn finish_page(pass: &mut RecoveryPass, store: &Arc<ECStore>, cancel: &CancellationToken) {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                assert!(Instant::now() < deadline, "discovery page did not return");
                pass.discover_page(store, deadline, cancel).await;
                if !matches!(
                    pass.scans
                        .front()
                        .and_then(|scan| scan.buckets.as_ref())
                        .and_then(|buckets| buckets.front())
                        .map(|bucket| &bucket.discovery),
                    Some(BucketDiscovery::InFlight(_))
                ) {
                    break;
                }
            }
        }

        let bucket = "runtime-cursor-progress";
        let (dirs, store, disks) = fixture(bucket).await;
        let other = "runtime-after-large";
        store
            .make_bucket(other, &MakeBucketOptions::default())
            .await
            .expect("next bucket");
        for index in 0..4_130 {
            std::fs::write(dirs[0].path().join(bucket).join(format!("filler-{index}")), []).expect("raw discovery visit budget");
        }
        let mut pass = RecoveryPass::default();
        pass.scans.push_back(DiskScan {
            source: LocalSource {
                pool: 0,
                set: 0,
                disk: disks[0].clone(),
                available: true,
            },
            buckets: Some(VecDeque::from([bucket, other].map(|bucket| BucketScan {
                bucket: bucket.to_owned(),
                incarnation: None,
                discovery: BucketDiscovery::Unstarted,
                pending: VecDeque::new(),
            }))),
        });
        let cancel = CancellationToken::new();
        finish_page(&mut pass, &store, &cancel).await;
        let first = pass.scans[0]
            .buckets
            .as_ref()
            .expect("pending buckets")
            .front()
            .expect("current bucket");
        assert_eq!(first.bucket, bucket);
        assert!(
            matches!(first.discovery, BucketDiscovery::Paused(_)),
            "raw entry budget must leave a continuation"
        );
        let Disk::Local(local) = disks[0].as_ref() else {
            panic!("expected a local drive");
        };
        let lease = local
            .get_disk()
            .lock_delete_discovery_bucket(bucket)
            .await
            .expect("hold bucket lease");
        pass.discover_page(&store, Instant::now(), &cancel).await;
        assert!(
            pass.deferred.is_empty(),
            "the scheduling deadline must not discard a page waiting on the disk"
        );
        assert!(
            matches!(
                pass.scans[0]
                    .buckets
                    .as_ref()
                    .and_then(|buckets| buckets.front())
                    .map(|bucket| &bucket.discovery),
                Some(BucketDiscovery::InFlight(_))
            ),
            "the original page and its continuation stay owned across the deadline"
        );
        let volumes = tokio::time::timeout(
            Duration::from_secs(5),
            crate::disk::with_background_disk_io(cancel.clone(), local.list_volumes()),
        )
        .await
        .expect("another background operation can use the disk while discovery waits for its bucket lease")
        .expect("list volumes under background admission");
        assert!(volumes.iter().any(|volume| volume.name == other));
        drop(lease);
        finish_page(&mut pass, &store, &cancel).await;
        assert_eq!(
            pass.scans[0]
                .buckets
                .as_ref()
                .expect("remaining bucket")
                .front()
                .expect("next bucket")
                .bucket,
            other,
            "the second page completes instead of cycling through unopened buckets"
        );
        let hints = store.ctx.delete_recovery_hints();
        hints.request_rescan();
        pass.scan_generation = Some(hints.rescan().expect("scan obligation before the stall"));
        let incarnation = store
            .bucket_incarnation_id_from_disk(other)
            .await
            .expect("source incarnation");
        pass.scans[0].buckets.as_mut().expect("open inventory")[0].incarnation = Some(incarnation);
        let _lease = local
            .get_disk()
            .lock_delete_discovery_bucket(other)
            .await
            .expect("hold bucket lease");
        tokio::time::pause();
        pass.discover_page(&store, Instant::now(), &cancel).await;
        tokio::time::advance(DISCOVERY_PAGE_STALL).await;
        pass.next_inventory = Some(Instant::now() + INVENTORY_INTERVAL);
        pass.discover(&store, &cancel).await;
        assert_eq!(pass.deferred.len(), 1, "a genuinely stalled source is deferred");
        assert!(pass.scan_generation.is_none(), "the stall cannot pin subsequent sweeps");
    }

    #[tokio::test]
    async fn delete_recovery_discovery_skips_non_bucket_directories() {
        let bucket = "runtime-valid-bucket";
        let (dirs, store, disks) = fixture(bucket).await;
        std::fs::create_dir_all(dirs[0].path().join(".rustfs").join("events")).expect("create the image's events directory");

        let mut pass = RecoveryPass::default();
        pass.scans.push_back(DiskScan {
            source: LocalSource {
                pool: 0,
                set: 0,
                disk: disks[0].clone(),
                available: true,
            },
            buckets: None,
        });
        let cancel = CancellationToken::new();
        pass.discover_page(&store, Instant::now() + Duration::from_secs(30), &cancel)
            .await;

        let names: Vec<&str> = pass
            .scans
            .front()
            .and_then(|scan| scan.buckets.as_ref())
            .expect("discovery lists the drive's volumes")
            .iter()
            .map(|scan| scan.bucket.as_str())
            .collect();
        assert!(names.contains(&bucket), "a real bucket must stay discoverable: {names:?}");
        assert!(!names.contains(&".rustfs"), "the image's .rustfs directory cannot be a bucket: {names:?}");
        assert!(
            !names.iter().any(|name| name.starts_with(".rustfs.sys")),
            "the metadata bucket must stay hidden: {names:?}"
        );
    }

    #[tokio::test]
    async fn deleted_bucket_hint_is_dropped_without_requeuing() {
        let bucket = "runtime-deleted-bucket-hint";
        let (_dirs, store, _disks) = fixture(bucket).await;
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");

        store
            .delete_object(bucket, "object", ObjectOptions::default())
            .await
            .expect("delete object before bucket deletion");
        store
            .delete_bucket(bucket, &crate::storage_api_contracts::bucket::DeleteBucketOptions::default())
            .await
            .expect("delete bucket cleanly");

        let hints = store.ctx.delete_recovery_hints();
        let retired_key = DeleteRecoveryKey {
            pool: 0,
            set: 0,
            bucket: bucket.to_owned(),
            object: "object".to_owned(),
            incarnation: Some(incarnation),
        };
        let nil_incarnation_key = DeleteRecoveryKey {
            pool: 0,
            set: 0,
            bucket: bucket.to_owned(),
            object: "other-object".to_owned(),
            incarnation: None,
        };
        assert!(hints.register_discovered(retired_key));
        assert!(hints.register_discovered(nil_incarnation_key));
        assert_eq!(hints.pending_len(), 2);

        let cancel = CancellationToken::new();
        let failures = recover_hints(&store, &cancel).await;
        assert_eq!(failures.failed, 0, "deleted bucket hints must not count as failed");
        assert_eq!(failures.pending, 0, "deleted bucket hints must not stay pending");
        assert_eq!(failures.blocked, 0, "deleted bucket hints must not block");
        assert_eq!(hints.pending_len(), 0, "deleted bucket hints must be dropped instead of requeued forever");
    }

    #[tokio::test]
    async fn poll_returning_sets_wakes_missing_quorum_waiters_on_drive_return() {
        use crate::disk::health_state::RuntimeDriveHealthState;

        let (_dirs, store, disks) = fixture("runtime-poll-return").await;
        let disk = &disks[0];
        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);

        let mut previous_set_online = HashMap::new();
        poll_returning_sets_for_quorum_waiters(&store, &mut previous_set_online).await;
        assert_eq!(
            previous_set_online
                .get(&(0, 0))
                .and_then(|slots| slots.first())
                .map(|s| s.online),
            Some(false)
        );

        let hints = store.ctx.delete_recovery_hints();
        assert!(hints.register_discovered(key("waiting-remote-return")));
        let attempt = hints.take(1).pop().expect("initial attempt");
        hints.requeue(attempt, Some(FailureReason::MissingQuorum));
        assert!(hints.take(1).is_empty(), "offline drive must not wake retry");

        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Online);
        poll_returning_sets_for_quorum_waiters(&store, &mut previous_set_online).await;
        assert_eq!(
            hints.take(1).first().map(|attempt| attempt.key.object.as_str()),
            Some("waiting-remote-return"),
            "returning drive must immediately wake MissingQuorum waiters without waiting for 30s local inventory refresh"
        );

        // Sub-tick Offline -> Online blip between two polls while key is in MissingQuorum
        // backoff must still wake via `online_recovery_epoch`!
        assert!(hints.register_discovered(key("waiting-subtick-blip")));
        let attempt = hints.take(1).pop().expect("subtick attempt");
        hints.requeue(attempt, Some(FailureReason::MissingQuorum));
        assert!(hints.take(1).is_empty(), "subtick attempt starts in backoff");
        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Online);
        poll_returning_sets_for_quorum_waiters(&store, &mut previous_set_online).await;
        assert_eq!(
            hints.take(1).first().map(|attempt| attempt.key.object.as_str()),
            Some("waiting-subtick-blip"),
            "sub-tick Offline -> Online blip must wake MissingQuorum waiters via recovery epoch"
        );

        // In-flight attempt admitted while drive is offline, drive returns BEFORE requeue,
        // then post-completion `poll_returning_sets_for_quorum_waiters` wakes it immediately.
        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        poll_returning_sets_for_quorum_waiters(&store, &mut previous_set_online).await;
        assert!(hints.register_discovered(key("waiting-inflight-return")));
        let inflight = hints.take(1).pop().expect("inflight attempt");
        disk.force_runtime_state_for_test(RuntimeDriveHealthState::Online);
        hints.requeue(inflight, Some(FailureReason::MissingQuorum));
        poll_returning_sets_for_quorum_waiters(&store, &mut previous_set_online).await;
        assert_eq!(
            hints.take(1).first().map(|attempt| attempt.key.object.as_str()),
            Some("waiting-inflight-return"),
            "in-flight MissingQuorum finishing right after drive return must wake immediately"
        );
    }

    #[tokio::test]
    async fn delete_recovery_drops_stale_hint_with_unretired_incarnation_for_deleted_bucket() {
        let (_dirs, store, _disks) = fixture("runtime-deleted-incarnation-hint").await;
        let hints = store.ctx.delete_recovery_hints();
        // Register a normal hint carrying `Some(incarnation)` for a bucket that does not
        // exist on disk and has NO retirement record (e.g., force-deleted or pre-retirement).
        let stale_key = DeleteRecoveryKey {
            pool: 0,
            set: 0,
            bucket: "gone-unretired-bucket".to_owned(),
            object: "stale-object".to_owned(),
            incarnation: Some(Uuid::new_v4()),
        };
        assert!(hints.register_discovered(stale_key));
        let failures = recover_hints(&store, &CancellationToken::new()).await;
        assert_eq!(failures.failed, 0, "deleted unretired bucket hint must not count as failed");
        assert_eq!(failures.pending, 0, "deleted unretired bucket hint must not stay pending");
        assert_eq!(failures.blocked, 0, "deleted unretired bucket hint must not block");
        assert_eq!(
            hints.pending_len(),
            0,
            "deleted unretired bucket hint carrying Some(incarnation) must be dropped instead of requeued forever"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn delete_recovery_failed_reason_starts_with_shorter_backoff() {
        let hints = DeleteRecoveryHints::with_capacity(2);
        assert!(hints.register_discovered(key("retry-failed")));
        for max_seconds in [2_u64, 4, 8] {
            let attempt = hints.take(1).pop().expect("retry due by upper bound");
            hints.requeue(attempt, Some(FailureReason::Failed));
            let lower_bound = Duration::from_secs(max_seconds / 2);
            let before_due = lower_bound - Duration::from_nanos(1);
            tokio::time::advance(before_due).await;
            assert!(hints.take(1).is_empty(), "Failed must wait at least {lower_bound:?}");
            tokio::time::advance(Duration::from_secs(max_seconds) - before_due).await;
        }
        assert_eq!(hints.take(1).pop().expect("failed retry is eligible").key.object, "retry-failed");
    }

    #[tokio::test]
    #[serial_test::serial(scanner_dirty_usage_mutation_observer)]
    async fn delete_recovery_settlement_notifies_dirty_usage_observer() {
        struct RestoreObserver(Option<crate::runtime::sources::ScannerDirtyUsageMutationObserver>);
        impl Drop for RestoreObserver {
            fn drop(&mut self) {
                crate::runtime::sources::set_scanner_dirty_usage_mutation_observer(self.0.take());
            }
        }

        let bucket = "runtime-dirty-usage-notify";
        let (_dirs, store, disks) = fixture(bucket).await;
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_clone = Arc::clone(&observed);
        let _restore = RestoreObserver(crate::runtime::sources::set_scanner_dirty_usage_mutation_observer(Some(Arc::new(
            move |observed_bucket, observed_object, source| {
                observed_clone
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push((observed_bucket.to_owned(), observed_object.to_owned(), source));
            },
        ))));

        let mut pass = hint_only_pass(&store);
        register(&store, bucket).await;
        let transaction = prepare(&store, &disks, bucket).await;
        publish_one(&disks[0], bucket, transaction).await;
        pass.run(&store, &CancellationToken::new()).await;

        let events = observed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(
            events.iter().any(|(b, o, source)| {
                b == bucket
                    && o == "object"
                    && *source == crate::runtime::sources::ScannerDirtyUsageMutationSource::TierExpiration
            }),
            "settled delete recovery must mark the affected bucket/object dirty for scanner usage convergence: {events:?}"
        );
    }

    #[test]
    fn clean_sweep_completion_requires_a_scanned_source_and_no_deferred_work() {
        assert_eq!(
            clean_sweep_completion(0, 0),
            None,
            "a sweep that scanned no source must not report completion"
        );
        assert_eq!(
            clean_sweep_completion(1, 2),
            None,
            "a sweep with deferred sources must not report completion"
        );
        assert_eq!(clean_sweep_completion(0, 2), Some(2), "a clean sweep reports the scans it completed");
    }

    #[tokio::test]
    async fn delete_recovery_legacy_ambiguous_backs_off_without_delaying_other_keys_and_preserves_evidence() {
        use crate::disk::DeleteRecoveryState;
        let bucket = "runtime-legacy-ambiguous-9669";
        let (dirs, store, disks) = fixture(bucket).await;
        let original_time = disks[0]
            .read_version("", bucket, "object", "", &crate::disk::ReadOptions::default())
            .await
            .expect("read original source")
            .mod_time
            .expect("original source modification time");
        let tx_a = prepare(&store, &disks, bucket).await;
        for disk in &disks {
            publish_one(disk, bucket, tx_a).await;
            let committed = disk
                .inspect_delete_transaction(bucket, "object", tx_a)
                .await
                .expect("committed tx_a");
            let finished = disk
                .settle_delete_transaction(bucket, "object", tx_a, committed.fingerprint, DeleteRecoveryAction::FinishCommit)
                .await
                .expect("finish tx_a");
            assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
        }
        // The backup must be newer than the deleted version. Drain the PUT
        // before reading disk 0, which may finish after write quorum.
        let mut newer = PutObjReader::from_vec(vec![9u8; 4096]);
        store
            .put_object(
                bucket,
                "newer-backup-src",
                &mut newer,
                &ObjectOptions {
                    mod_time: Some(original_time + Duration::from_secs(1)),
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("put newer backup source");
        let backup_bytes = std::fs::read(dirs[0].path().join(bucket).join("newer-backup-src").join(STORAGE_FORMAT_FILE))
            .expect("read newer xl.meta");
        let tx_b = Uuid::new_v4();
        let tx_b_dir = dirs[0].path().join(bucket).join("object").join(tx_b.to_string());
        std::fs::create_dir_all(&tx_b_dir).expect("create tx_b dir");
        let tx_b_backup = tx_b_dir.join(crate::disk::STORAGE_FORMAT_FILE_BACKUP);
        std::fs::write(&tx_b_backup, &backup_bytes).expect("write tx_b xl.meta.bkp");

        register(&store, bucket).await;
        let hints = store.ctx.delete_recovery_hints();
        assert_eq!(hints.pending_len(), 1);
        let cancel = CancellationToken::new();
        let failures = recover_hints(&store, &cancel).await;
        assert_eq!(failures.blocked, 1, "ambiguous legacy residue must report blocked");
        assert_eq!(failures.failed, 0);
        assert_eq!(failures.pending, 0);
        let healthy = DeleteRecoveryKey {
            object: "absent-key".to_owned(),
            bucket: bucket.to_owned(),
            incarnation: Some(store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity")),
            ..key("absent-key")
        };
        assert!(hints.register_discovered(healthy.clone()));
        let second_pass = recover_hints(&store, &cancel).await;
        assert_eq!(
            second_pass.blocked, 0,
            "DeleteRecoveryLegacyAmbiguous must back off cleanly instead of re-inspecting immediately"
        );
        assert_eq!(second_pass.failed, 0);
        assert!(!hints.is_pending(&healthy), "independent keys must still settle promptly");
        assert_eq!(
            hints.pending_len(),
            1,
            "the blocked key remains eligible for a later retry once the operator resolves the evidence"
        );
        assert_eq!(std::fs::read(&tx_b_backup).expect("ambiguous backup must remain preserved"), backup_bytes);
        for disk in &disks {
            assert_eq!(
                disk.inspect_delete_transaction(bucket, "object", tx_a)
                    .await
                    .expect("tx_a preserved")
                    .state,
                DeleteRecoveryState::CommitFinished
            );
        }
    }
}
