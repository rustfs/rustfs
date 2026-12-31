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

use super::{ECStore, Error, ObjectOptions, ecstore_config};
use rustfs_data_usage::DURABLE_DIRTY_USAGE_REPLAY_PREFIX;
use rustfs_scanner::{
    ScannerDirtyUsageBucket, ScannerDurableDirtyUsageReplayEntry, ScannerDurableDirtyUsageReplayRecord,
    ScannerDurableDirtyUsageReplayScope, SegmentInvalidationProducerIdentity,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::Notify;
use tracing::{debug, info, warn};

const LOG_COMPONENT_STORAGE: &str = "storage";
const LOG_SUBSYSTEM_SCANNER: &str = "scanner";
const EVENT_SCANNER_DIRTY_USAGE_JOURNAL: &str = "scanner_dirty_usage_journal";
const DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES: usize = 64 * 1024;
const DURABLE_DIRTY_USAGE_REPLAY_MAX_ENTRIES: usize = 1024;
const DURABLE_DIRTY_USAGE_REPLAY_MAX_TOP_LEVEL_ENTRIES: usize = 128;
const DURABLE_DIRTY_USAGE_JOURNAL_FLUSH_INTERVAL: Duration = Duration::from_secs(1);
const DURABLE_DIRTY_USAGE_JOURNAL_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const DURABLE_DIRTY_USAGE_JOURNAL_RETRY_MAX_INTERVAL: Duration = Duration::from_secs(5 * 60);
pub(crate) const DURABLE_DIRTY_USAGE_JOURNAL_SHUTDOWN_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

fn durable_dirty_usage_journal_retry_interval(failed_attempts: u32) -> Duration {
    let exponent = failed_attempts.saturating_sub(1).min(31);
    let multiplier = 1u32.checked_shl(exponent).unwrap_or(u32::MAX);
    DURABLE_DIRTY_USAGE_JOURNAL_RETRY_INTERVAL
        .saturating_mul(multiplier)
        .min(DURABLE_DIRTY_USAGE_JOURNAL_RETRY_MAX_INTERVAL)
}

#[derive(Clone)]
pub(crate) struct DurableDirtyUsageJournal {
    shared: Option<Arc<SharedJournal>>,
}

struct SharedJournal {
    pending: Mutex<PendingJournal>,
    changed: Arc<Notify>,
    flush_lock: tokio::sync::Mutex<()>,
    #[cfg(test)]
    failed_attempts: std::sync::atomic::AtomicU64,
}

static SHUTDOWN_JOURNAL: Mutex<Option<Weak<SharedJournal>>> = Mutex::new(None);

#[derive(Default)]
struct PendingJournal {
    state: JournalState,
    revision: u64,
    persisted_revision: u64,
    /// True when the startup read of this node's persisted dirty journal failed
    /// transiently. While true, the background worker retries reading & replaying
    /// the persisted journal and must NOT overwrite the on-disk record with
    /// `replay: null`.
    replay_pending: bool,
}

impl PendingJournal {
    fn changed(&mut self) {
        self.revision = self.revision.saturating_add(1);
    }

    fn confirm_flush(&mut self, revision: u64) {
        // A save cannot acknowledge mutations received after its snapshot.
        if revision == self.revision && revision != u64::MAX {
            self.persisted_revision = revision;
        }
    }
}

impl DurableDirtyUsageJournal {
    pub(crate) fn record_committed_mutation(&self, bucket: &str, object: &str, producer: SegmentInvalidationProducerIdentity) {
        let Some(shared) = &self.shared else { return };
        let generation = rustfs_scanner::scanner_dirty_usage_bucket_generation(bucket).unwrap_or(0);
        {
            // Release the scanner dirty-map lock first; no journal guard spans I/O.
            let mut pending = shared.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            pending
                .state
                .record_mutation(bucket.to_string(), object, generation, producer);
            pending.changed();
        }
        shared.changed.notify_one();
    }

    pub(crate) fn clear_confirmed_buckets(&self, cleared: Vec<ScannerDirtyUsageBucket>) {
        let Some(shared) = &self.shared else { return };
        let changed = {
            let mut pending = shared.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut changed = pending.state.clear_buckets(&cleared);
            // Observer callbacks run after scanner locks are released. Recheck under
            // the journal lock so an intervening unknown mutation cannot lose its marker.
            if !pending.replay_pending
                && pending.state.buckets.is_empty()
                && !rustfs_scanner::scanner_dirty_usage_state().pending
                && pending.state.invalidated
            {
                pending.state.invalidated = false;
                changed = true;
            }
            if changed {
                pending.changed();
            }
            changed
        };
        if changed {
            shared.changed.notify_one();
        }
    }
}

impl Drop for DurableDirtyUsageJournal {
    fn drop(&mut self) {
        if let Some(shared) = &self.shared {
            // An idle worker owns only a Weak reference and exits after its owner drops.
            shared.changed.notify_one();
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnedReplayRecord {
    owner: String,
    replay: Option<ScannerDurableDirtyUsageReplayRecord>,
}

fn durable_dirty_usage_owner(node_name: &str) -> Option<String> {
    (!node_name.is_empty()).then(|| {
        let mut hash = Sha256::new();
        hash.update(b"rustfs/scanner/dirty-journal/owner/v1\0");
        hash.update(node_name.as_bytes());
        hex_simd::encode_to_string(hash.finalize(), hex_simd::AsciiCase::Lower)
    })
}

fn durable_dirty_usage_replay_object(owner: &str) -> String {
    format!("{DURABLE_DIRTY_USAGE_REPLAY_PREFIX}/{owner}.json")
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct JournalState {
    buckets: BTreeMap<String, JournalBucketState>,
    scope_bytes: usize,
    invalidated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct JournalBucketState {
    generation: u64,
    scope: JournalScope,
    producers: BTreeSet<SegmentInvalidationProducerIdentity>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum JournalScope {
    WholeBucket,
    TopLevelEntries(BTreeSet<String>),
}

impl JournalState {
    fn record_mutation(&mut self, bucket: String, object: &str, generation: u64, producer: SegmentInvalidationProducerIdentity) {
        if bucket.is_empty() || generation == 0 || generation == u64::MAX || !durable_dirty_usage_producer_is_supported(producer)
        {
            self.buckets.clear();
            self.scope_bytes = 0;
            self.invalidated = true;
            return;
        }

        let state = self.buckets.entry(bucket).or_insert_with(|| JournalBucketState {
            generation,
            scope: JournalScope::TopLevelEntries(BTreeSet::new()),
            producers: BTreeSet::new(),
        });
        self.scope_bytes = self.scope_bytes.saturating_sub(journal_scope_bytes(&state.scope));
        state.generation = state.generation.max(generation);
        merge_journal_scope(&mut state.scope, durable_dirty_usage_journal_scope(object));
        state.producers.insert(producer);
        let bytes = journal_scope_bytes(&state.scope);
        if self.scope_bytes.saturating_add(bytes) > DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES {
            state.scope = JournalScope::WholeBucket;
        } else {
            self.scope_bytes += bytes;
        }
        if self.buckets.len() > DURABLE_DIRTY_USAGE_REPLAY_MAX_ENTRIES {
            self.buckets.clear();
            self.scope_bytes = 0;
            self.invalidated = true;
        }
    }

    fn merge_replayed(&mut self, replayed: JournalState) {
        if replayed.invalidated {
            self.buckets.clear();
            self.scope_bytes = 0;
            self.invalidated = true;
            return;
        }
        if self.invalidated {
            return;
        }
        for (bucket, replayed_bucket) in replayed.buckets {
            let state = self.buckets.entry(bucket).or_insert_with(|| JournalBucketState {
                generation: replayed_bucket.generation,
                scope: JournalScope::TopLevelEntries(BTreeSet::new()),
                producers: BTreeSet::new(),
            });
            self.scope_bytes = self.scope_bytes.saturating_sub(journal_scope_bytes(&state.scope));
            state.generation = state.generation.max(replayed_bucket.generation);
            merge_journal_scope(&mut state.scope, replayed_bucket.scope);
            state.producers.extend(replayed_bucket.producers);
            let bytes = journal_scope_bytes(&state.scope);
            if self.scope_bytes.saturating_add(bytes) > DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES {
                state.scope = JournalScope::WholeBucket;
            } else {
                self.scope_bytes += bytes;
            }
        }
        if self.buckets.len() > DURABLE_DIRTY_USAGE_REPLAY_MAX_ENTRIES {
            self.buckets.clear();
            self.scope_bytes = 0;
            self.invalidated = true;
        }
    }

    fn clear_buckets(&mut self, cleared: &[ScannerDirtyUsageBucket]) -> bool {
        let mut changed = false;
        for entry in cleared {
            if self
                .buckets
                .get(&entry.bucket)
                .is_some_and(|state| state.generation <= entry.generation)
                && let Some(removed) = self.buckets.remove(&entry.bucket)
            {
                self.scope_bytes = self.scope_bytes.saturating_sub(journal_scope_bytes(&removed.scope));
                changed = true;
            }
        }
        changed
    }

    fn replay_entries(&self) -> Option<Vec<ScannerDurableDirtyUsageReplayEntry>> {
        if self.invalidated || self.buckets.is_empty() || self.buckets.len() > DURABLE_DIRTY_USAGE_REPLAY_MAX_ENTRIES {
            return None;
        }
        let mut entries = Vec::with_capacity(self.buckets.len());
        for (bucket, state) in &self.buckets {
            if state.producers.is_empty() {
                return None;
            }
            let scope = match &state.scope {
                JournalScope::WholeBucket => ScannerDurableDirtyUsageReplayScope::WholeBucket,
                JournalScope::TopLevelEntries(entries) => {
                    if entries.is_empty() || entries.len() > DURABLE_DIRTY_USAGE_REPLAY_MAX_TOP_LEVEL_ENTRIES {
                        return None;
                    }
                    ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                        entries: entries.clone(),
                    }
                }
            };
            entries.push(ScannerDurableDirtyUsageReplayEntry {
                bucket: bucket.clone(),
                generation: state.generation,
                scope,
                producers: state.producers.clone(),
            });
        }
        Some(entries)
    }

    fn from_replay_record(record: &ScannerDurableDirtyUsageReplayRecord) -> Option<Self> {
        if record.entries.is_empty() || record.entries.len() > DURABLE_DIRTY_USAGE_REPLAY_MAX_ENTRIES {
            return None;
        }
        let mut state = JournalState::default();
        for entry in &record.entries {
            if entry.bucket.is_empty()
                || entry.bucket.contains(['/', '\\', '\0'])
                || entry.bucket == "."
                || entry.bucket == ".."
                || entry.generation == 0
                || entry.generation == u64::MAX
                || entry.producers.is_empty()
                || entry
                    .producers
                    .iter()
                    .any(|producer| !durable_dirty_usage_producer_is_supported(*producer))
            {
                return None;
            }
            let scope = match &entry.scope {
                ScannerDurableDirtyUsageReplayScope::WholeBucket => JournalScope::WholeBucket,
                ScannerDurableDirtyUsageReplayScope::TopLevelEntries { entries } => {
                    if entries.is_empty() || entries.len() > DURABLE_DIRTY_USAGE_REPLAY_MAX_TOP_LEVEL_ENTRIES {
                        return None;
                    }
                    if entries
                        .iter()
                        .any(|entry| durable_dirty_usage_top_level_entry(entry).as_deref() != Some(entry.as_str()))
                    {
                        return None;
                    }
                    JournalScope::TopLevelEntries(entries.clone())
                }
            };
            state.scope_bytes += journal_scope_bytes(&scope);
            if state
                .buckets
                .insert(
                    entry.bucket.clone(),
                    JournalBucketState {
                        generation: entry.generation,
                        scope,
                        producers: entry.producers.clone(),
                    },
                )
                .is_some()
            {
                return None;
            }
        }
        Some(state)
    }
}

pub(crate) async fn start_durable_dirty_usage_journal(store: Arc<ECStore>) -> DurableDirtyUsageJournal {
    // ECStore initializes this stable endpoint authority before AppContext exists.
    let node_name = rustfs_common::get_global_local_node_name().await;
    let Some(owner) = durable_dirty_usage_owner(&node_name) else {
        warn!(
            event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
            component = LOG_COMPONENT_STORAGE,
            subsystem = LOG_SUBSYSTEM_SCANNER,
            state = "owner_unavailable",
            "Scanner dirty journal owner is unavailable"
        );
        return DurableDirtyUsageJournal { shared: None };
    };
    let (state, replay_pending) = match try_replay_durable_dirty_usage_journal(store.clone(), &owner, false).await {
        StartupReplayOutcome::Ready(state) => (state, false),
        StartupReplayOutcome::TransientReadError => (JournalState::default(), true),
    };
    let changed = Arc::new(Notify::new());
    let shared = Arc::new(SharedJournal {
        pending: Mutex::new(PendingJournal {
            state,
            replay_pending,
            ..Default::default()
        }),
        changed: changed.clone(),
        flush_lock: tokio::sync::Mutex::new(()),
        #[cfg(test)]
        failed_attempts: std::sync::atomic::AtomicU64::new(0),
    });
    if replay_pending {
        changed.notify_one();
    }
    if let Ok(mut slot) = SHUTDOWN_JOURNAL.lock() {
        *slot = Some(Arc::downgrade(&shared));
    }
    let dynamic_store = store.dynamic_handle();
    drop(store);
    tokio::spawn(run_durable_dirty_usage_journal(
        move || dynamic_store.current(),
        owner,
        Arc::downgrade(&shared),
        changed,
    ));
    DurableDirtyUsageJournal { shared: Some(shared) }
}

enum StartupReplayOutcome {
    Ready(JournalState),
    TransientReadError,
}

#[cfg(test)]
async fn replay_durable_dirty_usage_journal(store: Arc<ECStore>, owner: &str) -> JournalState {
    match try_replay_durable_dirty_usage_journal(store, owner, false).await {
        StartupReplayOutcome::Ready(state) => state,
        StartupReplayOutcome::TransientReadError => JournalState {
            invalidated: true,
            ..Default::default()
        },
    }
}

async fn try_replay_durable_dirty_usage_journal(store: Arc<ECStore>, owner: &str, deferred: bool) -> StartupReplayOutcome {
    let path = durable_dirty_usage_replay_object(owner);
    let bytes = match super::read_config(store.clone(), &path).await {
        Ok(bytes) if !bytes.is_empty() => bytes,
        Ok(_) | Err(Error::ConfigNotFound) => return StartupReplayOutcome::Ready(JournalState::default()),
        Err(err) => {
            store.invalidate_scanner_usage_watches();
            warn!(
                event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_SCANNER,
                state = "read_failed_deferred",
                error = ?err,
                "Scanner dirty journal could not be read; deferring replay retry without overwriting on-disk journal"
            );
            return StartupReplayOutcome::TransientReadError;
        }
    };
    let Some((mut state, replay)) = decode_owned_replay_record(owner, &bytes) else {
        warn!(
            event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
            component = LOG_COMPONENT_STORAGE,
            subsystem = LOG_SUBSYSTEM_SCANNER,
            state = "replay_unverified",
            "Scanner dirty journal requires a full scan"
        );
        return StartupReplayOutcome::Ready(JournalState {
            invalidated: true,
            ..Default::default()
        });
    };
    // Journal generations never become same-session watch revisions. Revoke
    // tokens on both sides so a concurrent install cannot bridge the replay.
    store.invalidate_scanner_usage_watches();
    let replayed = replay.replay_with_generations(deferred);
    store.invalidate_scanner_usage_watches();
    match replayed {
        Ok(outcome) => {
            for (bucket, effective_gen) in outcome.bucket_generations {
                if let Some(entry) = state.buckets.get_mut(&bucket) {
                    entry.generation = entry.generation.max(effective_gen);
                }
            }
            debug!(
                event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_SCANNER,
                state = "replayed",
                generation = outcome.state.generation,
                pending = outcome.state.pending,
                "Scanner dirty journal replayed"
            );
            StartupReplayOutcome::Ready(state)
        }
        Err(err) => {
            warn!(
                event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_SCANNER,
                state = "replay_rejected",
                error = ?err,
                "Scanner dirty journal was rejected"
            );
            StartupReplayOutcome::Ready(JournalState {
                invalidated: true,
                ..Default::default()
            })
        }
    }
}

fn decode_owned_replay_record(owner: &str, bytes: &[u8]) -> Option<(JournalState, ScannerDurableDirtyUsageReplayRecord)> {
    if bytes.len() > DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES {
        return None;
    }
    let record: OwnedReplayRecord = serde_json::from_slice(bytes).ok()?;
    if record.owner != owner {
        return None;
    }
    let replay = record.replay?;
    let state = JournalState::from_replay_record(&replay)?;
    Some((state, replay))
}

fn encode_owned_replay_record(owner: &str, state: &JournalState) -> Result<Vec<u8>, serde_json::Error> {
    let mut entries = state.replay_entries();
    let mut prefix = Vec::with_capacity(owner.len() + 32);
    prefix.extend_from_slice(b"{\"owner\":");
    serde_json::to_writer(&mut prefix, owner)?;
    prefix.extend_from_slice(b",\"replay\":");
    for compact in [false, true] {
        if let Some(entries) = &mut entries {
            if compact {
                for entry in entries.iter_mut() {
                    entry.scope = ScannerDurableDirtyUsageReplayScope::WholeBucket;
                }
            }
            if let Ok(replay) = rustfs_scanner::encode_durable_dirty_usage_producer_replay_record(entries.clone()) {
                // This producer already validated and serialized the complete frame.
                let mut bytes = prefix.clone();
                bytes.reserve(replay.len() + 1);
                bytes.extend_from_slice(&replay);
                bytes.push(b'}');
                if bytes.len() <= DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES {
                    return Ok(bytes);
                }
            }
        }
    }
    // Never label a truncated record as complete producer coverage.
    prefix.extend_from_slice(b"null}");
    Ok(prefix)
}

async fn run_durable_dirty_usage_journal<F>(store_provider: F, owner: String, shared: Weak<SharedJournal>, changed: Arc<Notify>)
where
    F: Fn() -> Arc<ECStore> + Send + 'static,
{
    let mut next_flush = tokio::time::Instant::now() + DURABLE_DIRTY_USAGE_JOURNAL_FLUSH_INTERVAL;
    let mut failed_flushes = 0_u32;
    loop {
        changed.notified().await;
        if shared.strong_count() == 0 {
            break;
        }
        tokio::time::sleep_until(next_flush).await;
        let Some(current) = shared.upgrade() else { break };
        let replay_pending = {
            let pending = current.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            pending.replay_pending
        };
        if replay_pending {
            drop(current);
            match try_replay_durable_dirty_usage_journal(store_provider(), &owner, true).await {
                StartupReplayOutcome::Ready(replayed_state) => {
                    let Some(current) = shared.upgrade() else { break };
                    let should_flush = {
                        let mut pending = current.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                        pending.state.merge_replayed(replayed_state);
                        pending.replay_pending = false;
                        let dirty = !pending.state.buckets.is_empty()
                            || pending.state.invalidated
                            || pending.revision != pending.persisted_revision;
                        if dirty {
                            pending.changed();
                        }
                        dirty
                    };
                    info!(
                        event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
                        component = LOG_COMPONENT_STORAGE,
                        subsystem = LOG_SUBSYSTEM_SCANNER,
                        state = "replay_recovered",
                        "Scanner dirty journal startup replay recovered after transient read error"
                    );
                    next_flush = tokio::time::Instant::now() + DURABLE_DIRTY_USAGE_JOURNAL_FLUSH_INTERVAL;
                    if should_flush {
                        changed.notify_one();
                    }
                }
                StartupReplayOutcome::TransientReadError => {
                    let Some(current) = shared.upgrade() else { break };
                    #[cfg(test)]
                    current.failed_attempts.fetch_add(1, std::sync::atomic::Ordering::Release);
                    drop(current);
                    next_flush = tokio::time::Instant::now() + DURABLE_DIRTY_USAGE_JOURNAL_RETRY_INTERVAL;
                    changed.notify_one();
                }
            }
            continue;
        }
        let flush_guard = current.flush_lock.lock().await;
        let snapshot = {
            let pending = current.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            (pending.revision != pending.persisted_revision).then(|| (pending.state.clone(), pending.revision))
        };
        let Some((snapshot, revision)) = snapshot else {
            drop(flush_guard);
            continue;
        };
        let saved = flush_durable_dirty_usage_journal(store_provider(), &owner, &snapshot).await;
        let next_interval = if saved {
            failed_flushes = 0;
            DURABLE_DIRTY_USAGE_JOURNAL_FLUSH_INTERVAL
        } else {
            failed_flushes = failed_flushes.saturating_add(1);
            durable_dirty_usage_journal_retry_interval(failed_flushes)
        };
        next_flush = tokio::time::Instant::now() + next_interval;
        #[cfg(test)]
        if !saved {
            current.failed_attempts.fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        let mut pending = current.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if saved {
            pending.confirm_flush(revision);
        }
        if pending.revision != pending.persisted_revision {
            changed.notify_one();
        }
        drop(pending);
        drop(flush_guard);
        drop(current);
    }
}

async fn flush_pending_durable_dirty_usage_journal(
    shared: &SharedJournal,
    store: Arc<ECStore>,
    owner: &str,
    timeout: Duration,
) -> bool {
    flush_pending_durable_dirty_usage_journal_with(shared, timeout, move |state| {
        let store = store.clone();
        let owner = owner.to_string();
        async move { flush_durable_dirty_usage_journal(store, &owner, &state).await }
    })
    .await
}

async fn flush_pending_durable_dirty_usage_journal_with<F, Fut>(shared: &SharedJournal, timeout: Duration, mut flush: F) -> bool
where
    F: FnMut(JournalState) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let result = tokio::time::timeout(timeout, async {
        let _flush_guard = shared.flush_lock.lock().await;
        loop {
            let snapshot = {
                let pending = shared.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                if pending.replay_pending || pending.revision == u64::MAX {
                    return false;
                }
                (pending.revision != pending.persisted_revision).then(|| (pending.state.clone(), pending.revision))
            };
            let Some((snapshot, revision)) = snapshot else {
                return true;
            };
            if !flush(snapshot).await {
                return false;
            }
            let mut pending = shared.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            pending.confirm_flush(revision);
            let flushed = pending.revision == pending.persisted_revision;
            drop(pending);
            shared.changed.notify_one();
            if flushed {
                return true;
            }
        }
    })
    .await;
    match result {
        Ok(saved) => saved,
        Err(_) => {
            warn!(
                event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_SCANNER,
                state = "shutdown_flush_timeout",
                timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                "Scanner dirty journal shutdown flush timed out"
            );
            false
        }
    }
}

pub(crate) async fn flush_durable_dirty_usage_journal_on_shutdown(store: Arc<ECStore>) -> bool {
    let shared = SHUTDOWN_JOURNAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
        .and_then(Weak::upgrade);
    let Some(shared) = shared else {
        return true;
    };
    let node_name = rustfs_common::get_global_local_node_name().await;
    let Some(owner) = durable_dirty_usage_owner(&node_name) else {
        warn!(
            event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
            component = LOG_COMPONENT_STORAGE,
            subsystem = LOG_SUBSYSTEM_SCANNER,
            state = "shutdown_owner_unavailable",
            "Scanner dirty journal owner is unavailable during shutdown"
        );
        return false;
    };
    let flushed =
        flush_pending_durable_dirty_usage_journal(&shared, store, &owner, DURABLE_DIRTY_USAGE_JOURNAL_SHUTDOWN_FLUSH_TIMEOUT)
            .await;
    if !flushed {
        warn!(
            event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
            component = LOG_COMPONENT_STORAGE,
            subsystem = LOG_SUBSYSTEM_SCANNER,
            state = "shutdown_flush_failed",
            "Scanner dirty journal could not be flushed during shutdown"
        );
    }
    flushed
}

async fn flush_durable_dirty_usage_journal(store: Arc<ECStore>, owner: &str, state: &JournalState) -> bool {
    let path = durable_dirty_usage_replay_object(owner);
    let result = if state.buckets.is_empty() && !state.invalidated {
        ecstore_config::com::delete_config(store, &path).await
    } else {
        let bytes = match encode_owned_replay_record(owner, state) {
            Ok(bytes) => bytes,
            Err(err) => {
                warn!(
                    event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
                    component = LOG_COMPONENT_STORAGE,
                    subsystem = LOG_SUBSYSTEM_SCANNER,
                    state = "encode_failed",
                    error = ?err,
                    "Scanner dirty journal could not be encoded"
                );
                return false;
            }
        };
        ecstore_config::com::save_config_with_opts_quiet(
            store,
            &path,
            bytes,
            &ObjectOptions {
                max_parity: true,
                ..Default::default()
            },
        )
        .await
    };
    match result {
        Ok(()) | Err(Error::ConfigNotFound) => true,
        Err(err) => {
            warn!(
                event = EVENT_SCANNER_DIRTY_USAGE_JOURNAL,
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_SCANNER,
                state = "write_failed",
                error = ?err,
                "Scanner dirty journal persistence failed"
            );
            false
        }
    }
}

fn journal_scope_bytes(scope: &JournalScope) -> usize {
    match scope {
        JournalScope::WholeBucket => 0,
        JournalScope::TopLevelEntries(entries) => entries.iter().map(String::len).sum(),
    }
}

fn durable_dirty_usage_journal_scope(object: &str) -> JournalScope {
    match durable_dirty_usage_top_level_entry(object) {
        Some(entry) => JournalScope::TopLevelEntries(BTreeSet::from([entry])),
        None => JournalScope::WholeBucket,
    }
}

fn merge_journal_scope(current: &mut JournalScope, incoming: JournalScope) {
    let overflowed = match (&mut *current, incoming) {
        (JournalScope::WholeBucket, _) | (_, JournalScope::WholeBucket) => {
            *current = JournalScope::WholeBucket;
            false
        }
        (JournalScope::TopLevelEntries(entries), JournalScope::TopLevelEntries(incoming)) => {
            entries.extend(incoming);
            entries.len() > DURABLE_DIRTY_USAGE_REPLAY_MAX_TOP_LEVEL_ENTRIES
        }
    };
    if overflowed {
        *current = JournalScope::WholeBucket;
    }
}

fn durable_dirty_usage_producer_is_supported(producer: SegmentInvalidationProducerIdentity) -> bool {
    matches!(
        producer,
        SegmentInvalidationProducerIdentity::PutObject
            | SegmentInvalidationProducerIdentity::DeleteObject
            | SegmentInvalidationProducerIdentity::DeleteMarker
            | SegmentInvalidationProducerIdentity::CompleteMultipartUpload
            | SegmentInvalidationProducerIdentity::AbortMultipartUpload
            | SegmentInvalidationProducerIdentity::ObjectMetadata
            | SegmentInvalidationProducerIdentity::BucketMetadata
            | SegmentInvalidationProducerIdentity::Replication
            | SegmentInvalidationProducerIdentity::TierTransition
            | SegmentInvalidationProducerIdentity::TierExpiration
            | SegmentInvalidationProducerIdentity::DirectoryObject
    )
}

fn durable_dirty_usage_top_level_entry(object: &str) -> Option<String> {
    let (top_level_entry, _) = object.split_once('/').unwrap_or((object, ""));
    (!top_level_entry.is_empty()
        && top_level_entry != "."
        && top_level_entry != ".."
        && !object.starts_with('/')
        && !top_level_entry.contains(['\\', '\0']))
    .then(|| top_level_entry.to_string())
}

#[cfg(test)]
mod tests {
    use super::{
        DURABLE_DIRTY_USAGE_JOURNAL_RETRY_MAX_INTERVAL, DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES,
        DURABLE_DIRTY_USAGE_REPLAY_MAX_TOP_LEVEL_ENTRIES, DurableDirtyUsageJournal, JournalState, OwnedReplayRecord,
        PendingJournal, SharedJournal, decode_owned_replay_record, durable_dirty_usage_journal_retry_interval,
        durable_dirty_usage_owner, durable_dirty_usage_replay_object, encode_owned_replay_record,
        flush_durable_dirty_usage_journal, flush_pending_durable_dirty_usage_journal,
        flush_pending_durable_dirty_usage_journal_with, replay_durable_dirty_usage_journal, run_durable_dirty_usage_journal,
    };
    use rustfs_scanner::{
        ScannerDirtyUsageBucket, ScannerDurableDirtyUsageReplayEntry, ScannerDurableDirtyUsageReplayRecord,
        ScannerDurableDirtyUsageReplayScope, SegmentInvalidationProducerIdentity,
    };
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::Notify;

    async fn journal_test_env() -> &'static rustfs_test_utils::TestECStoreEnv {
        // Bucket metadata owns a process-global Weak store reference. Keep its
        // fixture alive across serialized journal cases in the same test process.
        static ENV: tokio::sync::OnceCell<rustfs_test_utils::TestECStoreEnv> = tokio::sync::OnceCell::const_new();
        ENV.get_or_init(|| rustfs_test_utils::TestECStoreEnv::builder().build()).await
    }

    fn legacy_owned_encoding(owner: &str, state: &JournalState) -> Vec<u8> {
        let mut entries = state.replay_entries();
        for compact in [false, true] {
            if let Some(entries) = &mut entries {
                if compact {
                    for entry in entries.iter_mut() {
                        entry.scope = ScannerDurableDirtyUsageReplayScope::WholeBucket;
                    }
                }
                if let Ok(replay) = rustfs_scanner::encode_durable_dirty_usage_producer_replay_record(entries.clone())
                    && let Ok(replay) = serde_json::from_slice(&replay)
                {
                    let bytes = serde_json::to_vec(&OwnedReplayRecord {
                        owner: owner.to_string(),
                        replay: Some(replay),
                    })
                    .expect("legacy typed wrapper");
                    if bytes.len() <= DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES {
                        return bytes;
                    }
                }
            }
        }
        serde_json::to_vec(&OwnedReplayRecord {
            owner: owner.to_string(),
            replay: None,
        })
        .expect("legacy unknown marker")
    }

    #[test]
    fn owned_encoding_reuses_the_producer_frame_without_changing_wire_bytes() {
        let mut scoped = JournalState::default();
        for producer in SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION {
            scoped.record_mutation("bucket-a".to_string(), "quote\"雪/object", 17, producer);
        }
        scoped.record_mutation("bucket-b".to_string(), "object", 9, SegmentInvalidationProducerIdentity::PutObject);
        let unknown = JournalState {
            invalidated: true,
            ..Default::default()
        };
        for owner in ["owner", "quote\"slash\\newline\n", "所有者", "\0"] {
            for state in [&scoped, &unknown, &JournalState::default()] {
                let expected = legacy_owned_encoding(owner, state);
                let actual = encode_owned_replay_record(owner, state).expect("complete owned encoding");
                assert_eq!(actual, expected, "legacy bytes for owner {owner:?}");
            }
        }
    }

    #[test]
    fn owned_unknown_marker_keeps_the_pinned_legacy_wire_fixture() {
        let bytes = encode_owned_replay_record("owner", &JournalState::default()).expect("unknown marker");
        assert_eq!(bytes, br#"{"owner":"owner","replay":null}"#);
        assert!(decode_owned_replay_record("owner", &bytes).is_none());
    }

    #[test]
    fn owned_replay_keeps_the_outer_json_recursion_boundary() {
        // Ignored scope fields still consume the complete owned frame's depth
        // budget. Parsing replay from a fresh JSON root must not bypass it.
        for (depth, accepted) in [(122, true), (123, false)] {
            let bytes = format!(
                r#"{{"owner":"owner","replay":{{"schema":1,"cache_key_format":1,"writer_epoch":"epoch","entries":[{{"bucket":"bucket","generation":7,"scope":{{"type":"whole_bucket","ignored":{}0{}}},"producers":["put_object"]}}]}}}}"#,
                "[".repeat(depth),
                "]".repeat(depth),
            );
            assert!(bytes.len() < DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES);
            let decoded = decode_owned_replay_record("owner", bytes.as_bytes());
            assert_eq!(decoded.is_some(), accepted, "owned frame depth {depth}");
            if let Some((state, _)) = decoded {
                assert_eq!(state.buckets.len(), 1);
                assert_eq!(state.buckets["bucket"].generation, 7);
                assert_eq!(state.buckets["bucket"].scope, super::JournalScope::WholeBucket);
            }
        }
    }

    #[test]
    fn journal_owner_is_stable_and_never_defaults_to_a_shared_identity() {
        assert!(durable_dirty_usage_owner("").is_none());
        let first = durable_dirty_usage_owner("node-a:9000").expect("configured owner");
        assert_eq!(Some(first.clone()), durable_dirty_usage_owner("node-a:9000"));
        assert_ne!(Some(first), durable_dirty_usage_owner("node-b:9000"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn owned_journals_keep_peer_records_after_interleaved_writes_and_clear() {
        let env = journal_test_env().await;
        let owner_a = durable_dirty_usage_owner("node-a:9000").expect("owner a");
        let owner_b = durable_dirty_usage_owner("node-b:9000").expect("owner b");
        let mut state_a = JournalState::default();
        let mut state_b = JournalState::default();
        state_a.record_mutation("bucket-a".to_string(), "a/object", 7, SegmentInvalidationProducerIdentity::PutObject);
        state_b.record_mutation("bucket-b".to_string(), "b/object", 3, SegmentInvalidationProducerIdentity::PutObject);

        let legacy_path = "scanner/durable-dirty-producer-replay.json";
        let legacy =
            rustfs_scanner::encode_durable_dirty_usage_producer_replay_record(state_a.replay_entries().expect("legacy entries"))
                .expect("legacy bytes");
        super::ecstore_config::com::save_config(env.ecstore.clone(), legacy_path, legacy.clone())
            .await
            .expect("legacy save");
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner_a, &state_a).await);
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner_b, &state_b).await);
        let path_b = durable_dirty_usage_replay_object(&owner_b);
        let bytes_b = super::super::read_config(env.ecstore.clone(), &path_b)
            .await
            .expect("read owner b");
        assert!(decode_owned_replay_record(&owner_a, &bytes_b).is_none());
        assert!(decode_owned_replay_record(&owner_a, &legacy).is_none());

        state_a.clear_buckets(&[ScannerDirtyUsageBucket {
            bucket: "bucket-a".to_string(),
            generation: 7,
        }]);
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner_a, &state_a).await);
        assert_eq!(
            super::super::read_config(env.ecstore.clone(), &path_b)
                .await
                .expect("peer survives"),
            bytes_b
        );
        assert_eq!(
            super::super::read_config(env.ecstore.clone(), legacy_path)
                .await
                .expect("legacy retained"),
            legacy
        );
        let replayed = replay_durable_dirty_usage_journal(env.ecstore.clone(), &owner_b).await;
        assert_eq!(replayed, state_b);
        assert!(matches!(
            super::super::read_config(env.ecstore.clone(), &durable_dirty_usage_replay_object(&owner_a)).await,
            Err(super::Error::ConfigNotFound)
        ));
        let dirty = rustfs_scanner::scanner_dirty_usage_state();
        rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), dirty.generation)
            .expect("clear test replay");
    }

    #[test]
    fn owned_journal_budget_compacts_scopes_or_records_unverified_coverage() {
        let owner = durable_dirty_usage_owner("node-a:9000").expect("owner");
        let mut state = JournalState::default();
        for bucket in 0..3 {
            for entry in 0..128 {
                state.record_mutation(
                    format!("bucket-{bucket}"),
                    &format!("{entry:03}{}/object", "\"".repeat(197)),
                    7,
                    SegmentInvalidationProducerIdentity::PutObject,
                );
            }
        }
        assert!(state.scope_bytes <= DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES);
        let bytes = encode_owned_replay_record(&owner, &state).expect("bounded record");
        assert_eq!(bytes, legacy_owned_encoding(&owner, &state), "legacy compacted bytes");
        assert!(bytes.len() <= DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES);
        let (decoded, _) = decode_owned_replay_record(&owner, &bytes).expect("compacted replay");
        assert_eq!(decoded.buckets.len(), 3);
        assert!(
            decoded
                .replay_entries()
                .expect("entries")
                .iter()
                .all(|entry| entry.scope == ScannerDurableDirtyUsageReplayScope::WholeBucket)
        );
        state = JournalState::default();
        for bucket in 0..1024 {
            for producer in SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION {
                state.record_mutation(format!("bucket-{bucket:04}-{}", "x".repeat(48)), "object", 9, producer);
            }
        }
        assert!(!state.invalidated);
        assert_eq!(state.buckets.len(), 1024);
        let bytes = encode_owned_replay_record(&owner, &state).expect("unverified marker");
        assert_eq!(bytes, legacy_owned_encoding(&owner, &state), "legacy unknown marker bytes");
        assert!(bytes.len() <= DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES);
        let record: OwnedReplayRecord = serde_json::from_slice(&bytes).expect("marker");
        assert!(record.replay.is_none());
        assert!(decode_owned_replay_record(&owner, &bytes).is_none());
    }

    #[test]
    fn journal_retry_backoff_scales_and_caps() {
        let expected = [5, 10, 20, 40, 80, 160, 300, 300];
        for (attempt, seconds) in expected.into_iter().enumerate() {
            assert_eq!(
                durable_dirty_usage_journal_retry_interval(u32::try_from(attempt + 1).expect("attempt fits")),
                Duration::from_secs(seconds),
                "attempt {}",
                attempt + 1
            );
        }
        assert_eq!(
            durable_dirty_usage_journal_retry_interval(u32::MAX),
            DURABLE_DIRTY_USAGE_JOURNAL_RETRY_MAX_INTERVAL
        );
    }

    #[test]
    fn clearing_absent_buckets_does_not_bump_the_journal_revision() {
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(PendingJournal::default()),
            changed: Arc::new(Notify::new()),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let handle = DurableDirtyUsageJournal {
            shared: Some(shared.clone()),
        };
        handle.clear_confirmed_buckets(vec![ScannerDirtyUsageBucket {
            bucket: "absent".to_string(),
            generation: 1,
        }]);
        assert_eq!(shared.pending.lock().expect("pending").revision, 0);

        {
            let mut pending = shared.pending.lock().expect("pending");
            pending
                .state
                .record_mutation("present".to_string(), "object", 7, SegmentInvalidationProducerIdentity::PutObject);
            pending.changed();
        }
        let revision = shared.pending.lock().expect("pending").revision;
        handle.clear_confirmed_buckets(vec![ScannerDirtyUsageBucket {
            bucket: "present".to_string(),
            generation: 6,
        }]);
        assert_eq!(
            shared.pending.lock().expect("pending").revision,
            revision,
            "a stale clear that removed nothing must not wake a flush"
        );
        handle.clear_confirmed_buckets(vec![ScannerDirtyUsageBucket {
            bucket: "present".to_string(),
            generation: 7,
        }]);
        assert_eq!(shared.pending.lock().expect("pending").revision, revision + 1);
    }

    #[test]
    fn an_older_flush_cannot_confirm_a_new_mutation_or_exhausted_revision() {
        let mut pending = PendingJournal::default();
        pending.changed();
        let saving = pending.revision;
        pending.changed();
        pending.confirm_flush(saving);
        assert_ne!(pending.revision, pending.persisted_revision);
        pending.confirm_flush(pending.revision);
        assert_eq!(pending.revision, pending.persisted_revision);
        pending.revision = u64::MAX;
        pending.changed();
        pending.confirm_flush(u64::MAX);
        assert_ne!(pending.revision, pending.persisted_revision);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn clear_callback_keeps_unknown_coverage_until_all_pending_work_is_confirmed() {
        let env = journal_test_env().await;
        let owner = durable_dirty_usage_owner("clear:9000").expect("owner");
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(PendingJournal::default()),
            changed: Arc::new(Notify::new()),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let handle = DurableDirtyUsageJournal {
            shared: Some(shared.clone()),
        };
        rustfs_scanner::record_dirty_usage_bucket("unidentified");
        handle.record_committed_mutation("unidentified", "", SegmentInvalidationProducerIdentity::Unknown);
        rustfs_scanner::record_dirty_usage_object_from_producer(
            "identified",
            "prefix/object",
            SegmentInvalidationProducerIdentity::PutObject,
        );
        handle.record_committed_mutation("identified", "prefix/object", SegmentInvalidationProducerIdentity::PutObject);
        let old = rustfs_scanner::scanner_dirty_usage_bucket_generation("identified").expect("old generation");
        let snapshot = shared.pending.lock().expect("state").state.clone();
        assert!(snapshot.invalidated);
        assert!(snapshot.scope_bytes > 0);
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner, &snapshot).await);

        rustfs_scanner::clear_dirty_usage_bucket("identified");
        handle.clear_confirmed_buckets(vec![ScannerDirtyUsageBucket {
            bucket: "identified".to_string(),
            generation: old,
        }]);
        {
            let pending = shared.pending.lock().expect("partial clear");
            assert!(pending.state.invalidated, "the unknown bucket still has pending work");
            assert_eq!(pending.state.scope_bytes, 0);
        }
        rustfs_scanner::record_dirty_usage_object_from_producer(
            "identified",
            "new/object",
            SegmentInvalidationProducerIdentity::PutObject,
        );
        handle.record_committed_mutation("identified", "new/object", SegmentInvalidationProducerIdentity::PutObject);
        handle.clear_confirmed_buckets(vec![ScannerDirtyUsageBucket {
            bucket: "identified".to_string(),
            generation: old,
        }]);
        let latest = rustfs_scanner::scanner_dirty_usage_bucket_generation("identified").expect("latest generation");
        assert!(latest > old);
        {
            let pending = shared.pending.lock().expect("stale clear");
            assert!(pending.state.invalidated);
            assert_eq!(pending.state.buckets["identified"].generation, latest);
            assert!(pending.state.scope_bytes > 0);
        }
        let dirty = rustfs_scanner::scanner_dirty_usage_state();
        rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), dirty.generation)
            .expect("verified full clear");
        handle.clear_confirmed_buckets(vec![ScannerDirtyUsageBucket {
            bucket: "identified".to_string(),
            generation: latest,
        }]);
        let cleared = shared.pending.lock().expect("full clear").state.clone();
        assert!(!cleared.invalidated);
        assert!(cleared.buckets.is_empty());
        assert_eq!(cleared.scope_bytes, 0);
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner, &cleared).await);
        assert!(matches!(
            super::super::read_config(env.ecstore.clone(), &durable_dirty_usage_replay_object(&owner)).await,
            Err(super::Error::ConfigNotFound)
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn shutdown_flush_persists_pending_journal_without_worker_wake() {
        let env = journal_test_env().await;
        let owner = durable_dirty_usage_owner("shutdown:9000").expect("owner");
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(PendingJournal::default()),
            changed: Arc::new(Notify::new()),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let revision = {
            let mut pending = shared.pending.lock().expect("pending");
            pending.state.record_mutation(
                "shutdown-bucket".to_string(),
                "prefix/object",
                7,
                SegmentInvalidationProducerIdentity::PutObject,
            );
            pending.changed();
            pending.revision
        };
        assert!(flush_pending_durable_dirty_usage_journal(&shared, env.ecstore.clone(), &owner, Duration::from_secs(5)).await);
        assert_eq!(shared.pending.lock().expect("flushed state").persisted_revision, revision);
        let bytes = super::super::read_config(env.ecstore.clone(), &durable_dirty_usage_replay_object(&owner))
            .await
            .expect("shutdown journal bytes");
        let (saved, _) = decode_owned_replay_record(&owner, &bytes).expect("shutdown replay record");
        assert_eq!(saved.buckets["shutdown-bucket"].generation, 7);
        assert!(
            flush_pending_durable_dirty_usage_journal(&shared, env.ecstore.clone(), &owner, Duration::from_secs(5)).await,
            "a fully persisted journal is a successful shutdown flush without rewriting"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn shutdown_flush_waits_for_in_flight_journal_flush() {
        let env = journal_test_env().await;
        let owner = durable_dirty_usage_owner("shutdown-lock:9000").expect("owner");
        let mut pending = PendingJournal::default();
        pending.state.record_mutation(
            "shutdown-lock".to_string(),
            "prefix/object",
            7,
            SegmentInvalidationProducerIdentity::PutObject,
        );
        pending.changed();
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(pending),
            changed: Arc::new(Notify::new()),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let in_flight = shared.flush_lock.lock().await;
        assert!(
            !flush_pending_durable_dirty_usage_journal(&shared, env.ecstore.clone(), &owner, Duration::from_millis(50)).await,
            "shutdown flush must wait behind an in-flight flush and report failure on timeout"
        );
        drop(in_flight);
        assert!(
            flush_pending_durable_dirty_usage_journal(&shared, env.ecstore.clone(), &owner, Duration::from_secs(5)).await,
            "shutdown flush must persist once the in-flight flush releases the lock"
        );
    }

    #[tokio::test]
    async fn shutdown_flush_retries_mutation_recorded_during_flush_io() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut pending = PendingJournal::default();
        pending
            .state
            .record_mutation("first".to_string(), "prefix/object", 7, SegmentInvalidationProducerIdentity::PutObject);
        pending.changed();
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(pending),
            changed: Arc::new(Notify::new()),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let shared_for_flush = shared.clone();
        let calls_for_flush = calls.clone();
        let flushed = flush_pending_durable_dirty_usage_journal_with(&shared, Duration::from_secs(5), move |state| {
            let shared = shared_for_flush.clone();
            let calls = calls_for_flush.clone();
            async move {
                let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                assert_eq!(state.buckets.len(), call, "each flush must snapshot the latest mutations");
                if call == 1 {
                    let mut pending = shared.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    pending.state.record_mutation(
                        "second".to_string(),
                        "prefix/object",
                        9,
                        SegmentInvalidationProducerIdentity::PutObject,
                    );
                    pending.changed();
                }
                true
            }
        })
        .await;
        assert!(flushed, "shutdown flush must persist mutations recorded while I/O was in flight");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let pending = shared.pending.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(pending.revision, 2);
        assert_eq!(pending.persisted_revision, 2);
    }

    #[tokio::test]
    async fn shutdown_flush_preserves_unread_journal() {
        let shared = SharedJournal {
            pending: Mutex::new(PendingJournal {
                replay_pending: true,
                revision: 1,
                ..Default::default()
            }),
            changed: Arc::new(Notify::new()),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        };
        let saved = flush_pending_durable_dirty_usage_journal_with(&shared, Duration::from_secs(1), |_| async {
            panic!("must not overwrite the unread journal");
        })
        .await;
        assert!(!saved);
        assert_eq!(shared.pending.lock().expect("journal").persisted_revision, 0);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn shutdown_flush_rejects_exhausted_journal_revision() {
        let env = journal_test_env().await;
        let owner = durable_dirty_usage_owner("shutdown-saturated:9000").expect("owner");
        let mut pending = PendingJournal::default();
        pending.state.record_mutation(
            "saturated".to_string(),
            "prefix/object",
            7,
            SegmentInvalidationProducerIdentity::PutObject,
        );
        pending.revision = u64::MAX;
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(pending),
            changed: Arc::new(Notify::new()),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        assert!(
            !flush_pending_durable_dirty_usage_journal(&shared, env.ecstore.clone(), &owner, Duration::from_secs(5)).await,
            "an exhausted revision must fail shutdown flush rather than clear unclean markers"
        );
        assert_eq!(shared.pending.lock().expect("pending").persisted_revision, 0);
        assert!(matches!(
            super::super::read_config(env.ecstore.clone(), &durable_dirty_usage_replay_object(&owner)).await,
            Err(super::Error::ConfigNotFound)
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn journal_worker_retries_failed_storage_without_a_new_mutation() {
        let env = journal_test_env().await;
        let owner = durable_dirty_usage_owner("retry:9000").expect("owner");
        let mut blocked = Vec::new();
        for disk in &env.disk_paths {
            let path = disk.join(".rustfs.sys/scanner/durable-dirty-producer-replay");
            std::fs::create_dir_all(path.parent().expect("parent")).expect("scanner directory");
            let backup = path.with_extension("retry-backup");
            let existed = path.exists();
            if existed {
                std::fs::rename(&path, &backup).expect("retain other journal records during fault injection");
            }
            std::fs::write(&path, b"not a directory").expect("block journal writes");
            blocked.push((path, backup, existed));
        }
        let mut pending = PendingJournal::default();
        pending
            .state
            .record_mutation("retry".to_string(), "prefix/object", 7, SegmentInvalidationProducerIdentity::PutObject);
        pending.changed();
        let changed = Arc::new(Notify::new());
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(pending),
            changed: changed.clone(),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let handle = DurableDirtyUsageJournal {
            shared: Some(shared.clone()),
        };
        let dynamic_handle = env.ecstore.dynamic_handle();
        let worker = tokio::spawn(run_durable_dirty_usage_journal(
            move || dynamic_handle.current(),
            owner.clone(),
            Arc::downgrade(&shared),
            changed.clone(),
        ));
        changed.notify_one();
        tokio::time::timeout(Duration::from_secs(20), async {
            while shared.failed_attempts.load(std::sync::atomic::Ordering::Acquire) == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("real storage failure must be observed");
        assert_eq!(shared.pending.lock().expect("failed state").persisted_revision, 0);
        for (path, backup, existed) in blocked {
            std::fs::remove_file(&path).expect("restore journal writes");
            if existed {
                std::fs::rename(backup, path).expect("restore other journal records");
            }
        }
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let confirmed = {
                    let pending = shared.pending.lock().expect("retry state");
                    pending.persisted_revision == pending.revision
                };
                if confirmed {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("retry must persist the original mutation without another notification");
        let bytes = super::super::read_config(env.ecstore.clone(), &durable_dirty_usage_replay_object(&owner))
            .await
            .expect("retry bytes");
        let (saved, _) = decode_owned_replay_record(&owner, &bytes).expect("retry replay");
        assert_eq!(saved.buckets["retry"].generation, 7);
        drop(shared);
        drop(handle);
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("worker stops")
            .expect("worker task");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn journal_worker_coalesces_mutations_and_releases_its_store() {
        let env = journal_test_env().await;
        let owner = durable_dirty_usage_owner("worker:9000").expect("owner");
        let changed = Arc::new(Notify::new());
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(PendingJournal::default()),
            changed: changed.clone(),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let handle = DurableDirtyUsageJournal {
            shared: Some(shared.clone()),
        };
        let dynamic_handle = env.ecstore.dynamic_handle();
        let worker = tokio::spawn(run_durable_dirty_usage_journal(
            move || dynamic_handle.current(),
            owner.clone(),
            Arc::downgrade(&shared),
            changed,
        ));
        for entry in 0..1000 {
            let object = format!("prefix/object-{entry}");
            rustfs_scanner::record_dirty_usage_object_from_producer(
                "coalesced",
                &object,
                SegmentInvalidationProducerIdentity::PutObject,
            );
            handle.record_committed_mutation("coalesced", &object, SegmentInvalidationProducerIdentity::PutObject);
        }
        let expected = rustfs_scanner::scanner_dirty_usage_bucket_generation("coalesced").expect("generation");
        let path = durable_dirty_usage_replay_object(&owner);
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(bytes) = super::super::read_config(env.ecstore.clone(), &path).await
                    && let Some((state, _)) = decode_owned_replay_record(&owner, &bytes)
                    && state
                        .buckets
                        .get("coalesced")
                        .is_some_and(|bucket| bucket.generation == expected)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("latest coalesced mutation should persist");
        drop(shared);
        drop(handle);
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("worker should stop")
            .expect("worker task");
        let dirty = rustfs_scanner::scanner_dirty_usage_state();
        rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), dirty.generation)
            .expect("clear worker test");
    }

    #[test]
    fn journal_state_merges_scopes_and_clears_only_confirmed_generations() {
        let mut state = JournalState::default();
        state.record_mutation("photos".to_string(), "2026/object-a", 7, SegmentInvalidationProducerIdentity::Replication);
        state.record_mutation(
            "photos".to_string(),
            "archive/object-b",
            9,
            SegmentInvalidationProducerIdentity::TierExpiration,
        );

        let entries = state.replay_entries().expect("journal should encode a bounded bucket");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].generation, 9);
        assert_eq!(
            entries[0].producers,
            BTreeSet::from([
                SegmentInvalidationProducerIdentity::Replication,
                SegmentInvalidationProducerIdentity::TierExpiration
            ])
        );
        assert_eq!(
            entries[0].scope,
            ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                entries: BTreeSet::from(["2026".to_string(), "archive".to_string()])
            }
        );

        state.clear_buckets(&[ScannerDirtyUsageBucket {
            bucket: "photos".to_string(),
            generation: 7,
        }]);
        assert!(state.buckets.contains_key("photos"));
        state.clear_buckets(&[ScannerDirtyUsageBucket {
            bucket: "photos".to_string(),
            generation: 9,
        }]);
        assert!(state.buckets.is_empty());
    }

    #[test]
    fn journal_state_expands_to_whole_bucket_for_ambiguous_or_overflowing_scopes() {
        let mut ambiguous = JournalState::default();
        ambiguous.record_mutation("photos".to_string(), "../bad", 7, SegmentInvalidationProducerIdentity::Replication);
        assert_eq!(
            ambiguous.replay_entries().expect("ambiguous object should still encode")[0].scope,
            ScannerDurableDirtyUsageReplayScope::WholeBucket
        );

        let mut overflow = JournalState::default();
        for index in 0..=DURABLE_DIRTY_USAGE_REPLAY_MAX_TOP_LEVEL_ENTRIES {
            overflow.record_mutation(
                "photos".to_string(),
                &format!("prefix-{index}/object"),
                u64::try_from(index + 1).expect("test index fits in u64"),
                SegmentInvalidationProducerIdentity::Replication,
            );
        }
        assert_eq!(
            overflow.replay_entries().expect("overflow should encode as whole bucket")[0].scope,
            ScannerDurableDirtyUsageReplayScope::WholeBucket
        );
    }

    #[test]
    fn journal_state_hydrates_replayed_records_before_later_flushes() {
        let record = ScannerDurableDirtyUsageReplayRecord {
            schema: 1,
            cache_key_format: 1,
            writer_epoch: "writer".to_string(),
            entries: vec![ScannerDurableDirtyUsageReplayEntry {
                bucket: "photos".to_string(),
                generation: 7,
                scope: ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                    entries: BTreeSet::from(["2026".to_string()]),
                },
                producers: BTreeSet::from([SegmentInvalidationProducerIdentity::Replication]),
            }],
        };
        let mut state = JournalState::from_replay_record(&record).expect("valid replay record should hydrate");
        state.record_mutation(
            "videos".to_string(),
            "clips/object",
            8,
            SegmentInvalidationProducerIdentity::TierExpiration,
        );

        let entries = state.replay_entries().expect("hydrated state should remain encodable");
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().any(|entry| entry.bucket == "photos" && entry.generation == 7));
        assert!(entries.iter().any(|entry| entry.bucket == "videos" && entry.generation == 8));
    }

    #[test]
    fn journal_state_hydration_preserves_replayed_bucket_scope_and_producers() {
        let record = ScannerDurableDirtyUsageReplayRecord {
            schema: 1,
            cache_key_format: 1,
            writer_epoch: "writer".to_string(),
            entries: vec![ScannerDurableDirtyUsageReplayEntry {
                bucket: "photos".to_string(),
                generation: 7,
                scope: ScannerDurableDirtyUsageReplayScope::WholeBucket,
                producers: BTreeSet::from([SegmentInvalidationProducerIdentity::Replication]),
            }],
        };
        let mut state = JournalState::from_replay_record(&record).expect("valid replay record should hydrate");
        state.record_mutation(
            "photos".to_string(),
            "2026/object",
            8,
            SegmentInvalidationProducerIdentity::TierExpiration,
        );

        let entries = state.replay_entries().expect("hydrated state should remain encodable");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].bucket, "photos");
        assert_eq!(entries[0].generation, 8);
        assert_eq!(entries[0].scope, ScannerDurableDirtyUsageReplayScope::WholeBucket);
        assert_eq!(
            entries[0].producers,
            BTreeSet::from([
                SegmentInvalidationProducerIdentity::Replication,
                SegmentInvalidationProducerIdentity::TierExpiration
            ])
        );
    }

    #[test]
    fn journal_state_drops_invalid_generation_or_non_production_identity_fail_closed() {
        let mut state = JournalState::default();
        state.record_mutation("photos".to_string(), "2026/object", 7, SegmentInvalidationProducerIdentity::Replication);
        state.record_mutation(
            "videos".to_string(),
            "clip/object",
            u64::MAX,
            SegmentInvalidationProducerIdentity::Replication,
        );
        assert!(state.buckets.is_empty());

        state.record_mutation("photos".to_string(), "2026/object", 7, SegmentInvalidationProducerIdentity::Unknown);
        assert!(state.buckets.is_empty());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn maintenance_change_flushes_and_replays_cleanly_without_invalidating_journal() {
        struct MutationObserverGuard(Option<rustfs_scanner::ScannerDirtyUsageMutationObserver>);

        impl Drop for MutationObserverGuard {
            fn drop(&mut self) {
                rustfs_scanner::set_scanner_dirty_usage_mutation_observer(self.0.take());
            }
        }

        let env = journal_test_env().await;
        let owner = durable_dirty_usage_owner("maintenance-change:9000").expect("owner");
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(PendingJournal::default()),
            changed: Arc::new(Notify::new()),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let handle = DurableDirtyUsageJournal {
            shared: Some(shared.clone()),
        };
        let observer_handle = handle.clone();
        let observer_guard = MutationObserverGuard(rustfs_scanner::set_scanner_dirty_usage_mutation_observer(Some(Arc::new(
            move |bucket, object, producer| {
                observer_handle.record_committed_mutation(bucket, object, producer);
            },
        ))));

        rustfs_scanner::record_scanner_maintenance_change("bkt");
        drop(observer_guard);

        let snapshot = shared.pending.lock().expect("state").state.clone();
        assert!(!snapshot.invalidated, "maintenance change must not invalidate dirty journal");
        let entry = snapshot.buckets.get("bkt").expect("bucket must be tracked in journal");
        assert_eq!(entry.scope, super::JournalScope::WholeBucket);
        assert!(entry.producers.contains(&SegmentInvalidationProducerIdentity::BucketMetadata));
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner, &snapshot).await);

        let path = durable_dirty_usage_replay_object(&owner);
        let bytes = super::super::read_config(env.ecstore.clone(), &path)
            .await
            .expect("flushed maintenance change journal");
        let (decoded, _) = decode_owned_replay_record(&owner, &bytes).expect("flushed journal must decode cleanly");
        assert!(!decoded.invalidated);
        assert!(decoded.buckets.contains_key("bkt"));

        let dirty = rustfs_scanner::scanner_dirty_usage_state();
        rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), dirty.generation)
            .expect("clear dirty state before replay");

        let replayed = replay_durable_dirty_usage_journal(env.ecstore.clone(), &owner).await;
        assert!(
            !replayed.invalidated,
            "maintenance change journal must replay cleanly instead of replay_unverified"
        );
        assert_eq!(replayed, snapshot);
        assert!(replayed.buckets.contains_key("bkt"));
        assert!(rustfs_scanner::scanner_dirty_usage_bucket_generation("bkt").is_some());

        let dirty = rustfs_scanner::scanner_dirty_usage_state();
        rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), dirty.generation)
            .expect("clear replayed dirty state");
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner, &JournalState::default()).await);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn startup_transient_read_error_preserves_disk_journal_retries_and_merges_live_mutations() {
        let env = journal_test_env().await;
        let owner = durable_dirty_usage_owner("startup-read-retry:9000").expect("owner");

        // Persist a valid dirty journal prior to simulated node restart, including
        // a shared bucket that will also receive live mutations while replay is deferred.
        let mut persisted = JournalState::default();
        persisted.record_mutation(
            "persisted-bucket".to_string(),
            "persisted-prefix/obj",
            11,
            SegmentInvalidationProducerIdentity::PutObject,
        );
        persisted.record_mutation(
            "shared-bucket".to_string(),
            "persisted-shared/obj",
            2,
            SegmentInvalidationProducerIdentity::DeleteObject,
        );
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner, &persisted).await);

        // Clear in-memory scanner dirty state to simulate a fresh process boot.
        // Under isolated nextest execution `dirty.generation` starts at 0.
        let dirty = rustfs_scanner::scanner_dirty_usage_state();
        if dirty.generation > 0 {
            rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), dirty.generation)
                .expect("clear in-memory dirty state");
        }
        assert!(rustfs_scanner::scanner_dirty_usage_bucket_generation("persisted-bucket").is_none());
        assert!(rustfs_scanner::scanner_dirty_usage_bucket_generation("shared-bucket").is_none());

        // Block journal directory traversal across startup to induce a transient read error.
        let mut blocked = Vec::new();
        for disk in &env.disk_paths {
            let path = disk.join(".rustfs.sys/scanner/durable-dirty-producer-replay");
            let backup = path.with_extension("startup-retry-backup");
            assert!(path.exists(), "journal directory must exist before fault injection");
            std::fs::rename(&path, &backup).expect("hold journal directory");
            std::fs::write(&path, b"not a directory").expect("inject transient read failure");
            blocked.push((path, backup));
        }

        // Initial startup replay must classify the storage error as TransientReadError (not permanent invalidation).
        assert!(matches!(
            super::try_replay_durable_dirty_usage_journal(env.ecstore.clone(), &owner, false).await,
            super::StartupReplayOutcome::TransientReadError
        ));

        let changed = Arc::new(Notify::new());
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(PendingJournal {
                state: JournalState::default(),
                revision: 0,
                persisted_revision: 0,
                replay_pending: true,
            }),
            changed: changed.clone(),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let handle = DurableDirtyUsageJournal {
            shared: Some(shared.clone()),
        };
        let dynamic_handle = env.ecstore.dynamic_handle();
        let worker = tokio::spawn(run_durable_dirty_usage_journal(
            move || dynamic_handle.current(),
            owner.clone(),
            Arc::downgrade(&shared),
            changed.clone(),
        ));
        changed.notify_one();

        // Record live mutations (including multiple mutations on `shared-bucket` so its
        // live generation exceeds persisted generation 2) while startup replay is blocked.
        for idx in 0..4 {
            rustfs_scanner::record_dirty_usage_object_from_producer(
                "shared-bucket",
                &format!("live-shared-{idx}/obj"),
                SegmentInvalidationProducerIdentity::PutObject,
            );
            handle.record_committed_mutation(
                "shared-bucket",
                &format!("live-shared-{idx}/obj"),
                SegmentInvalidationProducerIdentity::PutObject,
            );
        }
        rustfs_scanner::record_dirty_usage_object_from_producer(
            "live-bucket",
            "live-prefix/obj",
            SegmentInvalidationProducerIdentity::PutObject,
        );
        handle.record_committed_mutation("live-bucket", "live-prefix/obj", SegmentInvalidationProducerIdentity::PutObject);
        let live_shared_gen_before_replay =
            rustfs_scanner::scanner_dirty_usage_bucket_generation("shared-bucket").expect("live shared-bucket generation");
        assert!(
            live_shared_gen_before_replay > 2,
            "live generation ({live_shared_gen_before_replay}) must exceed persisted generation 2 before deferred replay"
        );

        tokio::time::timeout(Duration::from_secs(20), async {
            while shared.failed_attempts.load(std::sync::atomic::Ordering::Acquire) == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("worker must observe at least one transient replay retry failure");
        assert!(
            shared.pending.lock().expect("pending lock").replay_pending,
            "replay_pending must stay true while disk is unreadable"
        );

        // Restore journal directory without restarting the worker.
        for (path, backup) in blocked {
            std::fs::remove_file(&path).expect("remove blocker");
            std::fs::rename(backup, path).expect("restore journal directory");
        }

        // Worker must replay persisted buckets, clear replay_pending, merge live mutations monotonically, and flush cleanly.
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let done = {
                    let pending = shared.pending.lock().expect("pending lock");
                    !pending.replay_pending && pending.persisted_revision == pending.revision && pending.revision > 0
                };
                if done {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("worker must recover startup replay and flush merged journal");

        assert!(
            rustfs_scanner::scanner_dirty_usage_bucket_generation("persisted-bucket").is_some(),
            "persisted dirty bucket must be replayed into scanner once storage recovers"
        );
        let shared_gen_after_replay =
            rustfs_scanner::scanner_dirty_usage_bucket_generation("shared-bucket").expect("merged shared-bucket generation");
        assert!(
            shared_gen_after_replay >= live_shared_gen_before_replay,
            "deferred replay must never regress live generation ({shared_gen_after_replay} < {live_shared_gen_before_replay})"
        );

        let bytes = super::super::read_config(env.ecstore.clone(), &durable_dirty_usage_replay_object(&owner))
            .await
            .expect("read recovered journal");
        let (decoded, _) = decode_owned_replay_record(&owner, &bytes)
            .expect("recovered journal must be a valid replay record, not replay: null");
        assert!(!decoded.invalidated);
        assert!(decoded.buckets.contains_key("persisted-bucket"));
        assert!(decoded.buckets.contains_key("live-bucket"));
        let shared_decoded = decoded.buckets.get("shared-bucket").expect("merged shared-bucket in journal");
        assert!(shared_decoded.generation >= live_shared_gen_before_replay);
        match &shared_decoded.scope {
            super::JournalScope::TopLevelEntries(entries) => {
                assert!(entries.contains("persisted-shared"), "persisted scope must be preserved");
                assert!(entries.contains("live-shared-0"), "live scope must be preserved");
            }
            super::JournalScope::WholeBucket => {}
        }
        assert!(
            shared_decoded
                .producers
                .contains(&SegmentInvalidationProducerIdentity::DeleteObject)
        );
        assert!(
            shared_decoded
                .producers
                .contains(&SegmentInvalidationProducerIdentity::PutObject)
        );

        drop(shared);
        drop(handle);
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("worker stops")
            .expect("worker task");
        let dirty = rustfs_scanner::scanner_dirty_usage_state();
        if dirty.generation > 0 {
            rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), dirty.generation)
                .expect("cleanup dirty state");
        }
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner, &JournalState::default()).await);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn durable_dirty_journal_deferred_replay_after_live_buckets_cleared_survives_inflight_generation_ack() {
        let env = journal_test_env().await;
        let owner = durable_dirty_usage_owner("node-deferred-empty-ack:9000").expect("owner");
        let dirty = rustfs_scanner::scanner_dirty_usage_state();
        if dirty.generation > 0 {
            rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), dirty.generation)
                .expect("reset initial dirty state");
        }

        // Persist a pre-crash dirty bucket at generation 1 on disk.
        let mut persisted_state = JournalState::default();
        persisted_state.record_mutation(
            "persisted-pre-crash".to_string(),
            "old/obj",
            1,
            SegmentInvalidationProducerIdentity::PutObject,
        );
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner, &persisted_state).await);

        // Simulate startup read failure (`replay_pending = true`), then live mutations on
        // `other-bucket` that are scanned and acknowledged (leaving `dirty_buckets` empty
        // while `DIRTY_USAGE_BUCKET_GENERATION` has advanced to `cutoff_gen > 1`).
        rustfs_scanner::record_dirty_usage_object_from_producer(
            "other-bucket",
            "live/obj-1",
            SegmentInvalidationProducerIdentity::PutObject,
        );
        rustfs_scanner::record_dirty_usage_object_from_producer(
            "other-bucket",
            "live/obj-2",
            SegmentInvalidationProducerIdentity::DeleteObject,
        );
        let cutoff_gen = rustfs_scanner::scanner_dirty_usage_state().generation;
        assert!(cutoff_gen >= 2);
        rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), cutoff_gen)
            .expect("clear live other-bucket before deferred replay");
        assert!(!rustfs_scanner::scanner_dirty_usage_state().pending);

        let changed = Arc::new(Notify::new());
        let shared = Arc::new(SharedJournal {
            pending: Mutex::new(PendingJournal {
                state: JournalState::default(),
                replay_pending: true,
                ..Default::default()
            }),
            changed: changed.clone(),
            flush_lock: tokio::sync::Mutex::new(()),
            failed_attempts: std::sync::atomic::AtomicU64::new(0),
        });
        let store = env.ecstore.clone();
        let owner_for_worker = owner.clone();
        let weak_shared = Arc::downgrade(&shared);
        let worker_changed = changed.clone();
        let worker = tokio::spawn(async move {
            run_durable_dirty_usage_journal(move || store.clone(), owner_for_worker, weak_shared, worker_changed).await;
        });
        changed.notify_one();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let replayed = !shared.pending.lock().expect("pending lock").replay_pending;
                if replayed {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("deferred replay recovers");

        let replayed_gen = rustfs_scanner::scanner_dirty_usage_bucket_generation("persisted-pre-crash")
            .expect("persisted-pre-crash must be restored into dirty_buckets");
        assert!(
            replayed_gen > cutoff_gen,
            "deferred replay when dirty_buckets is empty must still advance generation past cutoff ({replayed_gen} <= {cutoff_gen})"
        );

        // Neither an in-flight scanner cycle ACK at `cutoff_gen` nor a delayed clear callback
        // from the prior `other-bucket` scan may drop `persisted-pre-crash`!
        let _ = rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), cutoff_gen);
        assert_eq!(
            rustfs_scanner::scanner_dirty_usage_bucket_generation("persisted-pre-crash"),
            Some(replayed_gen),
            "in-flight generation ACK at prior cutoff must not erase unscanned deferred-replay bucket"
        );
        {
            let mut pending = shared.pending.lock().expect("pending lock");
            pending.state.clear_buckets(&[ScannerDirtyUsageBucket {
                bucket: "persisted-pre-crash".to_string(),
                generation: cutoff_gen,
            }]);
            assert!(
                pending.state.buckets.contains_key("persisted-pre-crash"),
                "PendingJournal must track bumped effective generation so delayed clear<=cutoff_gen never drops it"
            );
        }

        drop(shared);
        tokio::time::timeout(Duration::from_secs(5), worker)
            .await
            .expect("worker stops")
            .expect("worker joins");
        let final_dirty = rustfs_scanner::scanner_dirty_usage_state();
        if final_dirty.generation > 0 {
            let _ = rustfs_scanner::acknowledge_dirty_usage_generation(
                rustfs_scanner::scanner_activity_epoch(),
                final_dirty.generation,
            );
        }
        assert!(flush_durable_dirty_usage_journal(env.ecstore.clone(), &owner, &JournalState::default()).await);
    }
}
