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
/// The priority heal queue and its per-key dedup index.
use super::*;

/// Per-key bookkeeping for the queued-request dedup index: how many queued
/// requests hold the key, and the id of the first request that opened it —
/// the O(1) stand-in for the former heap scan when a merge receipt needs to
/// name a queued representative.
#[derive(Debug)]
pub(super) struct DedupKeyEntry {
    pub(super) refcount: usize,
    pub(super) representative_request_id: String,
}

// A canonical ID normally has one queued request. Track extra holders so
// removing a forced duplicate cannot hide the request that is still queued.
#[derive(Debug)]
struct QueuedTaskSources {
    source: HealRequestSource,
    duplicates: Vec<HealRequestSource>,
}

impl QueuedTaskSources {
    fn remove(&mut self, source: HealRequestSource) -> bool {
        if self.source == source {
            let Some(replacement) = self.duplicates.pop() else {
                return true;
            };
            self.source = replacement;
        } else if let Some(index) = self.duplicates.iter().position(|candidate| *candidate == source) {
            self.duplicates.swap_remove(index);
        }
        false
    }
}

/// Priority queue wrapper for heal requests
/// Uses BinaryHeap for priority-based ordering while maintaining FIFO for same-priority items
#[derive(Debug)]
pub(super) struct PriorityHealQueue {
    /// Heap of (priority, sequence, request) tuples
    pub(super) heap: BinaryHeap<PriorityQueueItem>,
    /// Sequence counter for FIFO ordering within same priority
    pub(super) sequence: u64,
    /// Deduplication index for queued requests
    pub(super) dedup_keys: HashMap<String, DedupKeyEntry>,
    task_sources: HashMap<String, QueuedTaskSources>,
    pub(super) best_effort_queued: usize,
    pub(super) best_effort_queued_by_source: [usize; 3],
    /// Number of MRF/Normal tasks dispatched since a best-effort task ran.
    /// This is kept with the queue so event-driven scheduler wakeups cannot
    /// reset the fairness budget between cycles.
    pub(super) mrf_normal_dispatches_since_best_effort: usize,
    pub(super) last_best_effort_source: Option<HealRequestSource>,
}

const MRF_NORMAL_DISPATCH_QUANTUM: usize = 4;

fn best_effort_source_index(source: HealRequestSource) -> Option<usize> {
    match source {
        HealRequestSource::Scanner => Some(0),
        HealRequestSource::ReadRepair => Some(1),
        HealRequestSource::AutoHeal => Some(2),
        _ => None,
    }
}

fn best_effort_source_order(last: Option<HealRequestSource>) -> [usize; 3] {
    match last {
        Some(HealRequestSource::Scanner) => [1, 2, 0],
        Some(HealRequestSource::ReadRepair) => [2, 0, 1],
        Some(HealRequestSource::AutoHeal) => [0, 1, 2],
        _ => [0, 1, 2],
    }
}

/// Wrapper for heap items to implement proper ordering
#[derive(Debug)]
pub(super) struct PriorityQueueItem {
    pub(super) priority: HealPriority,
    pub(super) sequence: u64,
    pub(super) dedup_key: String,
    pub(super) request: HealRequest,
    /// Execution or durable recovery fixed these targets; grace waits can have zero retries.
    pub(super) replacement_targets_frozen: bool,
}

impl Eq for PriorityQueueItem {}

impl PartialEq for PriorityQueueItem {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority && self.sequence == other.sequence
    }
}

impl Ord for PriorityQueueItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // First compare by priority (higher priority first)
        match self.priority.cmp(&other.priority) {
            std::cmp::Ordering::Equal => {
                // If priorities are equal, use sequence for FIFO (lower sequence first)
                other.sequence.cmp(&self.sequence)
            }
            ordering => ordering,
        }
    }
}

impl PartialOrd for PriorityQueueItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum QueuePushOutcome {
    Accepted,
    Merged,
}

#[derive(Debug, Clone)]
pub(super) struct CompletedHealStatus {
    pub(super) task_id: String,
    pub(super) heal_type: HealType,
    pub(super) source: HealRequestSource,
    /// Options used to execute the task, retained for token-scoped status.
    pub(super) options: HealOptions,
    pub(super) status: HealTaskStatus,
    pub(super) progress: Option<HealProgress>,
    pub(super) outcome: Option<Arc<HealTaskOutcome>>,
    pub(super) retained_bytes: std::sync::OnceLock<usize>,
    pub(super) result_items_truncated: bool,
    pub(super) completed_at: SystemTime,
    /// Sequence-stamped retained window, archived with the completion so
    /// incremental consumers keep their cursor across the transition (HS-06).
    /// The un-stamped legacy view is derived from it on demand.
    pub(super) seqed_items: Vec<(u64, HealResultItem)>,
    pub(super) next_seq: u64,
    pub(super) min_seq: u64,
}

impl CompletedHealStatus {
    pub(super) fn retained_at(&self, now: SystemTime) -> bool {
        now.duration_since(self.completed_at).unwrap_or_default() <= KEEP_HEAL_TASK_STATUS_DURATION
    }

    // Account for owned capacities, including nested drive arrays. Aliases
    // conservatively charge the shared allocation again, keeping both token
    // count and retained payload bounded without a second ownership index.
    pub(super) fn retained_bytes(&self) -> usize {
        *self.retained_bytes.get_or_init(|| self.measure_retained_bytes())
    }

    fn measure_retained_bytes(&self) -> usize {
        let mut bytes = size_of::<Self>();
        let mut add = |amount: usize| bytes = bytes.saturating_add(amount);
        add(self.task_id.capacity());
        add(self.outcome.as_ref().map_or(0, |outcome| outcome.retained_bytes()));
        match &self.heal_type {
            HealType::Cluster => {}
            HealType::Bucket { bucket } => add(bucket.capacity()),
            HealType::Object {
                bucket,
                object,
                version_id,
            }
            | HealType::ECDecode {
                bucket,
                object,
                version_id,
            } => {
                add(bucket.capacity());
                add(object.capacity());
                add(version_id.as_ref().map_or(0, String::capacity));
            }
            HealType::DeleteMarkerPurge {
                bucket,
                object,
                version_id,
                purge,
            } => {
                add(bucket.capacity());
                add(object.capacity());
                add(version_id.capacity());
                add(purge.marker.len());
            }
            HealType::Prefix { bucket, prefix } => {
                add(bucket.capacity());
                add(prefix.capacity());
            }
            HealType::Metadata { bucket, object } => {
                add(bucket.capacity());
                add(object.capacity());
            }
            HealType::ErasureSet { buckets, set_disk_id } => {
                add(buckets.capacity().saturating_mul(size_of::<String>()));
                for bucket in buckets {
                    add(bucket.capacity());
                }
                add(set_disk_id.capacity());
            }
        }
        if let HealTaskStatus::Failed { error } | HealTaskStatus::Retrying { error, .. } = &self.status {
            add(error.capacity());
        }
        add(self
            .progress
            .as_ref()
            .and_then(|progress| progress.current_object.as_ref())
            .map_or(0, String::capacity));
        add(self.seqed_items.capacity().saturating_mul(size_of::<(u64, HealResultItem)>()));
        for (_, item) in &self.seqed_items {
            add(Self::result_item_heap_bytes(item));
        }
        bytes
    }

    fn result_item_heap_bytes(item: &HealResultItem) -> usize {
        let mut bytes = 0usize;
        let mut add = |amount: usize| bytes = bytes.saturating_add(amount);
        for value in [
            &item.heal_item_type,
            &item.bucket,
            &item.object,
            &item.version_id,
            &item.detail,
        ] {
            add(value.capacity());
        }
        for infos in [&item.before, &item.after] {
            add(infos
                .drives
                .capacity()
                .saturating_mul(size_of::<rustfs_madmin::heal_commands::HealDriveInfo>()));
            for drive in &infos.drives {
                add(drive.uuid.capacity());
                add(drive.endpoint.capacity());
                add(drive.state.capacity());
            }
        }
        bytes
    }

    pub(super) fn bound_result_window(&mut self) {
        let mut bytes = 0usize;
        let retained = self
            .seqed_items
            .iter()
            .rev()
            .take_while(|(_, item)| {
                bytes = bytes
                    .saturating_add(size_of::<(u64, HealResultItem)>())
                    .saturating_add(Self::result_item_heap_bytes(item));
                bytes <= MAX_COMPLETED_HEAL_RESULT_BYTES
            })
            .count();
        let truncated = retained < self.seqed_items.len();
        if truncated {
            self.seqed_items.drain(..self.seqed_items.len() - retained);
            self.seqed_items.shrink_to_fit();
            self.min_seq = self.seqed_items.first().map_or(self.next_seq, |(seq, _)| *seq);
            self.result_items_truncated = true;
            self.retained_bytes.take();
        }
    }

    pub(super) async fn snapshot(task: &HealTask, status: HealTaskStatus) -> Self {
        let (seqed_items, (next_seq, min_seq)) = {
            // Freeze the window and its cursors together while a cancelled
            // worker may still append its last result.
            let items = task.result_items.read().await;
            (items.iter().cloned().collect(), task.result_seq_cursors())
        };
        let mut outcome = task.get_outcome().await;
        if status == HealTaskStatus::Cancelled {
            outcome.finish(Some(crate::heal::outcome::HealAbortReason::Cancelled));
        }
        let mut snapshot = Self {
            task_id: task.id.clone(),
            heal_type: task.heal_type.clone(),
            source: task.source,
            options: task.options.clone(),
            status,
            progress: Some(task.get_progress().await),
            outcome: Some(Arc::new(outcome)),
            retained_bytes: std::sync::OnceLock::new(),
            result_items_truncated: task.result_items_truncated(),
            completed_at: task.runtime().now_system(),
            seqed_items,
            next_seq,
            min_seq,
        };
        snapshot.bound_result_window();
        snapshot
    }
}

#[derive(Debug, Clone)]
pub(super) struct HealTaskAlias {
    pub(super) task_id: String,
}

#[derive(Debug, Clone)]
pub(super) struct RetryingHeal {
    pub(super) request: HealRequest,
    pub(super) error: String,
    pub(super) cancel_token: CancellationToken,
}

impl PriorityHealQueue {
    pub(super) fn new() -> Self {
        Self {
            heap: BinaryHeap::new(),
            sequence: 0,
            dedup_keys: HashMap::new(),
            task_sources: HashMap::new(),
            best_effort_queued: 0,
            best_effort_queued_by_source: [0; 3],
            mrf_normal_dispatches_since_best_effort: 0,
            last_best_effort_source: None,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.heap.len()
    }

    #[cfg(test)]
    pub(super) fn pop_next(&mut self) -> Option<HealRequest> {
        self.heap.pop().map(|item| {
            self.remove_from_indexes(&item);
            item.request
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    pub(super) fn push(&mut self, request: HealRequest) -> QueuePushOutcome {
        self.push_with_replacement_scope(request, false)
    }

    pub(super) fn push_with_replacement_scope(&mut self, request: HealRequest, frozen: bool) -> QueuePushOutcome {
        let key = Self::make_dedup_key(&request);

        // Check for duplicates unless the caller explicitly forces admission.
        if self.dedup_keys.contains_key(&key) && !request.force_start {
            return QueuePushOutcome::Merged;
        }
        // Track dedup keys for both normal and forced requests so queued forced work
        // also reserves the dedup key for later non-forced duplicates. The first
        // request that opens the key becomes the named representative for merge
        // receipts (taken before `request` moves into the heap).
        self.dedup_keys
            .entry(key.clone())
            .or_insert_with(|| DedupKeyEntry {
                refcount: 0,
                representative_request_id: request.id.clone(),
            })
            .refcount += 1;
        self.sequence += 1;
        let source = request.source;
        self.task_sources
            .entry(request.id.clone())
            .and_modify(|entry| entry.duplicates.push(source))
            .or_insert_with(|| QueuedTaskSources {
                source,
                duplicates: Vec::new(),
            });
        self.heap.push(PriorityQueueItem {
            priority: request.priority,
            sequence: self.sequence,
            dedup_key: key,
            request,
            replacement_targets_frozen: frozen,
        });
        if is_best_effort_source(source) {
            self.best_effort_queued += 1;
            if let Some(index) = best_effort_source_index(source) {
                self.best_effort_queued_by_source[index] += 1;
            }
        }
        QueuePushOutcome::Accepted
    }

    pub(super) fn can_displace_lower_priority_where<F>(&self, priority: HealPriority, can_displace: F) -> bool
    where
        F: Fn(&HealRequest) -> bool,
    {
        self.heap
            .iter()
            .any(|item| item.priority < priority && can_displace(&item.request))
    }

    #[cfg(test)]
    pub(super) fn can_displace_lower_priority(&self, priority: HealPriority) -> bool {
        self.can_displace_lower_priority_where(priority, |_| true)
    }

    pub(super) fn push_displacing_lower_priority_where<F>(&mut self, request: HealRequest, can_displace: F) -> Option<HealRequest>
    where
        F: Fn(&HealRequest) -> bool,
    {
        let mut retained = BinaryHeap::new();
        let mut displaced: Option<PriorityQueueItem> = None;

        while let Some(item) = self.heap.pop() {
            if item.priority < request.priority && can_displace(&item.request) {
                let should_displace = displaced
                    .as_ref()
                    .map(|current| {
                        item.priority < current.priority
                            || (item.priority == current.priority && item.sequence > current.sequence)
                    })
                    .unwrap_or(true);
                if should_displace {
                    if let Some(current) = displaced.replace(item) {
                        retained.push(current);
                    }
                } else {
                    retained.push(item);
                }
            } else {
                retained.push(item);
            }
        }

        self.heap = retained;

        let displaced = displaced.map(|item| {
            self.remove_from_indexes(&item);
            self.refresh_dedup_representative(&item.dedup_key);
            item.request
        });

        if displaced.is_some() {
            // The enqueue side effect must run in ALL builds. Do NOT fold `self.push(request)`
            // into `debug_assert_eq!` — in release builds (`debug_assertions` off) the whole
            // macro, including its argument expression, is compiled out, which would silently
            // drop the new high-priority request after having already evicted a queued item.
            let outcome = self.push(request);
            debug_assert_eq!(outcome, QueuePushOutcome::Accepted);
        }

        displaced
    }

    #[cfg(test)]
    pub(super) fn push_displacing_lower_priority(&mut self, request: HealRequest) -> Option<HealRequest> {
        self.push_displacing_lower_priority_where(request, |_| true)
    }

    /// Get statistics about queue contents by priority
    pub(super) fn get_priority_stats(&self) -> HashMap<HealPriority, usize> {
        let mut stats = HashMap::new();
        for item in &self.heap {
            *stats.entry(item.priority).or_insert(0) += 1;
        }
        stats
    }

    pub(super) fn operation_counts(&self) -> (HealPriorityCounts, HealSourceCounts) {
        let mut priority = HealPriorityCounts::default();
        let mut source = HealSourceCounts::default();
        for item in &self.heap {
            priority.increment(item.request.priority);
            source.increment(item.request.source);
        }
        (priority, source)
    }

    #[cfg(test)]
    pub(super) fn pop(&mut self) -> Option<HealRequest> {
        self.heap.pop().map(|item| {
            self.remove_from_indexes(&item);
            item.request
        })
    }

    pub(super) fn pop_runnable_with_skips<F, G>(&mut self, can_run: F, skip_label: G) -> (Option<HealRequest>, Vec<String>)
    where
        F: Fn(&HealRequest) -> bool,
        G: Fn(&HealRequest) -> Option<String>,
    {
        let mut deferred = Vec::new();
        let mut selected = None;
        let mut skipped = Vec::new();

        while let Some(item) = self.heap.pop() {
            if can_run(&item.request) {
                selected = Some(item);
                break;
            }
            if let Some(label) = skip_label(&item.request) {
                skipped.push(label);
            }
            deferred.push(item);
        }

        self.restore_deferred_items(deferred);

        (
            selected.map(|item| {
                self.remove_from_indexes(&item);
                item.request
            }),
            skipped,
        )
    }

    pub(super) fn pop_runnable_with_fairness<F, G>(&mut self, can_run: F, skip_label: G) -> (Option<HealRequest>, Vec<String>)
    where
        F: Fn(&HealRequest) -> bool,
        G: Fn(&HealRequest) -> Option<String>,
    {
        if self.mrf_normal_dispatches_since_best_effort < MRF_NORMAL_DISPATCH_QUANTUM {
            let (chosen, skipped) = self.pop_runnable_with_skips(can_run, skip_label);
            if let Some(request) = chosen.as_ref() {
                self.record_dispatch(request);
            }
            return (chosen, skipped);
        }

        if self.best_effort_queued == 0 {
            self.mrf_normal_dispatches_since_best_effort = 0;
            let (chosen, skipped) = self.pop_runnable_with_skips(can_run, skip_label);
            if let Some(request) = chosen.as_ref() {
                self.record_dispatch(request);
            }
            return (chosen, skipped);
        }

        let mut items = std::mem::take(&mut self.heap).into_vec();
        let mut skipped = Vec::new();
        let mut first_runnable: Option<usize> = None;
        let mut best_effort_candidates: [Option<usize>; 3] = [None; 3];
        for (index, item) in items.iter().enumerate() {
            if !can_run(&item.request) {
                if let Some(label) = skip_label(&item.request) {
                    skipped.push(label);
                }
                continue;
            }
            if first_runnable.is_none_or(|current| item.cmp(&items[current]).is_gt()) {
                first_runnable = Some(index);
            }
            let Some(source_index) = best_effort_source_index(item.request.source) else {
                continue;
            };
            if best_effort_candidates[source_index].is_none_or(|current| {
                item.priority > items[current].priority
                    || (item.priority == items[current].priority && item.sequence < items[current].sequence)
            }) {
                best_effort_candidates[source_index] = Some(index);
            }
        }

        let chosen_index = first_runnable.filter(|index| {
            let item = &items[*index];
            matches!(item.priority, HealPriority::Normal | HealPriority::High)
                && matches!(item.request.source, HealRequestSource::Mrf | HealRequestSource::Internal)
        });
        let best_effort_priority = best_effort_candidates
            .into_iter()
            .flatten()
            .map(|index| items[index].priority)
            .max();
        let chosen_index = chosen_index
            .and_then(|_| {
                let priority = best_effort_priority?;
                best_effort_source_order(self.last_best_effort_source)
                    .into_iter()
                    .find_map(|source| best_effort_candidates[source].filter(|index| items[*index].priority == priority))
            })
            .or(first_runnable);
        let chosen = chosen_index.map(|index| items.swap_remove(index));
        self.heap = BinaryHeap::from(items);

        let chosen = chosen.map(|item| {
            self.remove_from_indexes(&item);
            self.record_dispatch(&item.request);
            item.request
        });
        (chosen, skipped)
    }

    fn record_dispatch(&mut self, request: &HealRequest) {
        if is_best_effort_source(request.source) {
            self.mrf_normal_dispatches_since_best_effort = 0;
            self.last_best_effort_source = Some(request.source);
        } else if matches!(request.source, HealRequestSource::Mrf | HealRequestSource::Internal)
            && matches!(request.priority, HealPriority::Normal | HealPriority::High)
        {
            self.mrf_normal_dispatches_since_best_effort = self.mrf_normal_dispatches_since_best_effort.saturating_add(1);
        }
    }

    fn remove_from_indexes(&mut self, item: &PriorityQueueItem) {
        let request = &item.request;
        Self::decrement_or_remove_dedup_key(&mut self.dedup_keys, &item.dedup_key);
        self.remove_best_effort_count(request.source);
        if self
            .task_sources
            .get_mut(&request.id)
            .is_some_and(|entry| entry.remove(request.source))
        {
            self.task_sources.remove(&request.id);
        }
    }

    pub(super) fn task_source(&self, task_id: &str) -> Option<HealRequestSource> {
        self.task_sources.get(task_id).map(|entry| entry.source)
    }

    fn remove_best_effort_count(&mut self, source: HealRequestSource) {
        if is_best_effort_source(source) {
            self.best_effort_queued = self.best_effort_queued.saturating_sub(1);
            if let Some(index) = best_effort_source_index(source) {
                self.best_effort_queued_by_source[index] = self.best_effort_queued_by_source[index].saturating_sub(1);
            }
        }
    }

    pub(super) fn best_effort_source_count(&self, source: HealRequestSource) -> usize {
        best_effort_source_index(source).map_or(0, |index| self.best_effort_queued_by_source[index])
    }

    fn restore_deferred_items(&mut self, deferred: Vec<PriorityQueueItem>) {
        if deferred.is_empty() {
            return;
        }

        if deferred.len() > self.heap.len() / 2 {
            let mut items = std::mem::take(&mut self.heap).into_vec();
            items.reserve(deferred.len());
            items.extend(deferred);
            self.heap = BinaryHeap::from(items);
        } else {
            for item in deferred {
                self.heap.push(item);
            }
        }
    }

    /// Create a deduplication key from a heal request
    pub(super) fn make_dedup_key(request: &HealRequest) -> String {
        Self::make_dedup_key_for_owner(
            &request.heal_type,
            &request.options,
            request.source,
            request.expected_mrf_bucket_incarnation_id,
        )
    }

    /// Bound MRF work can only merge with work for the same bucket lifetime.
    /// Length-prefix user-controlled components so a key cannot forge another
    /// version, scope, or incarnation through delimiter characters.
    pub(super) fn make_dedup_key_for_owner(
        heal_type: &HealType,
        options: &HealOptions,
        source: HealRequestSource,
        incarnation: Option<Uuid>,
    ) -> String {
        if source == HealRequestSource::Mrf
            && let Some(incarnation) = incarnation
        {
            use std::fmt::Write as _;

            let (pool, set) = heal_scope_indices(heal_type, options);
            let mut key = format!("mrf-bound-v1:{incarnation}:{pool:?}:{set:?}:");
            let mut part = |value: &str| {
                // Formatting into a String is infallible.
                let _ = write!(key, "{}:{value}", value.len());
            };
            match heal_type {
                HealType::Object {
                    bucket,
                    object,
                    version_id,
                } => {
                    part("object");
                    part(bucket);
                    part(object);
                    match version_id {
                        None => part("none"),
                        Some(version_id) => {
                            part("some");
                            part(version_id);
                        }
                    }
                }
                HealType::Metadata { bucket, object } => {
                    part("metadata");
                    part(bucket);
                    part(object);
                }
                HealType::ECDecode {
                    bucket,
                    object,
                    version_id,
                } => {
                    part("ecdecode");
                    part(bucket);
                    part(object);
                    match version_id {
                        None => part("none"),
                        Some(version_id) => {
                            part("some");
                            part(version_id);
                        }
                    }
                }
                HealType::DeleteMarkerPurge {
                    bucket,
                    object,
                    version_id,
                    purge,
                } => {
                    part("delete-marker-purge");
                    part(bucket);
                    part(object);
                    part(version_id);
                    part(&purge.bucket_incarnation_id.to_string());
                    part(&purge.marker_incarnation_id.to_string());
                    part(&base64_simd::URL_SAFE_NO_PAD.encode_to_string(purge.marker_identity));
                }
                HealType::Bucket { bucket } => {
                    part("bucket");
                    part(bucket);
                }
                HealType::Prefix { bucket, prefix } => {
                    part("prefix");
                    part(bucket);
                    part(prefix);
                }
                // Cluster and erasure-set work are not bucket-bound; preserve
                // their existing keys, including contains_erasure_set lookups.
                HealType::Cluster | HealType::ErasureSet { .. } => {
                    return Self::make_dedup_key_for_scope(heal_type, options);
                }
            }
            return key;
        }
        Self::make_dedup_key_for_scope(heal_type, options)
    }

    pub(super) fn make_dedup_key_for_scope(heal_type: &HealType, options: &HealOptions) -> String {
        let base = Self::make_dedup_key_for_type(heal_type);
        // Erasure-set keys already encode pool/set and are also queried by
        // automatic replacement admission through contains_erasure_set.
        if matches!(heal_type, HealType::ErasureSet { .. }) {
            return base;
        }
        match heal_scope_indices(heal_type, options) {
            (None, None) => base,
            // A distinct leading tag cannot alias an unscoped S3 key that
            // happens to contain the scope suffix as literal object bytes.
            (pool, set) => format!("scope:{pool:?}:{set:?}:{base}"),
        }
    }

    pub(super) fn make_dedup_key_for_type(heal_type: &HealType) -> String {
        match heal_type {
            HealType::Cluster => "cluster".to_string(),
            HealType::Object {
                bucket,
                object,
                version_id,
            } => {
                format!("object:{}:{}:{}", bucket, object, version_id.as_deref().unwrap_or(""))
            }
            HealType::Bucket { bucket } => {
                format!("bucket:{bucket}")
            }
            HealType::Prefix { bucket, prefix } => {
                format!("prefix:{bucket}/{prefix}")
            }
            HealType::ErasureSet { set_disk_id, .. } => {
                format!("erasure_set:{set_disk_id}")
            }
            HealType::Metadata { bucket, object } => {
                format!("metadata:{bucket}:{object}")
            }
            HealType::ECDecode {
                bucket,
                object,
                version_id,
            } => {
                format!("ecdecode:{}:{}:{}", bucket, object, version_id.as_deref().unwrap_or(""))
            }
            HealType::DeleteMarkerPurge {
                bucket,
                object,
                version_id,
                purge,
            } => format!(
                "delete-marker-purge:{bucket}:{object}:{version_id}:{}:{}:{}",
                purge.bucket_incarnation_id,
                purge.marker_incarnation_id,
                base64_simd::URL_SAFE_NO_PAD.encode_to_string(purge.marker_identity)
            ),
        }
    }

    pub(super) fn decrement_or_remove_dedup_key(dedup_keys: &mut HashMap<String, DedupKeyEntry>, key: &str) {
        if let Some(entry) = dedup_keys.get_mut(key) {
            if entry.refcount <= 1 {
                dedup_keys.remove(key);
            } else {
                entry.refcount -= 1;
            }
        }
    }
    /// Check if an erasure set heal request for a specific set_disk_id exists
    pub(super) fn contains_erasure_set(&self, set_disk_id: &str) -> bool {
        let key = format!("erasure_set:{set_disk_id}");
        self.dedup_keys.contains_key(&key)
    }

    /// Iterate queued requests (used by the admin overlap check).
    pub(super) fn requests(&self) -> impl Iterator<Item = &HealRequest> {
        self.heap.iter().map(|item| &item.request)
    }

    pub(super) fn merge_replacement_targets(
        &mut self,
        owner_id: &str,
        request: &HealRequest,
        allow_expand: bool,
        incoming_frozen: bool,
    ) -> bool {
        let Some(item) = self.heap.iter().find(|item| item.request.id == owner_id) else {
            return false;
        };
        let owner = &item.request;
        let same_id = request.id == owner.id;
        let eligible = replacement_request_compatible(request, &owner.heal_type, &owner.options, owner.source)
            && (!incoming_frozen || same_id);
        let covered = eligible
            && request
                .heal_endpoints
                .iter()
                .all(|endpoint| owner.heal_endpoints.contains(endpoint));
        let mark_frozen = incoming_frozen && same_id && !item.replacement_targets_frozen;
        let can_expand = eligible
            && allow_expand
            && !item.replacement_targets_frozen
            && !incoming_frozen
            && owner.retry_attempts == 0
            && request.retry_attempts == 0
            && !owner.heal_endpoints.is_empty();
        if !mark_frozen && (covered || !can_expand) {
            return covered;
        }

        // Neither targets nor their frozen flag affect heap ordering.
        let mut items = std::mem::take(&mut self.heap).into_vec();
        if let Some(item) = items.iter_mut().find(|item| item.request.id == owner_id) {
            item.replacement_targets_frozen |= mark_frozen;
            if !covered && can_expand {
                item.request.heal_endpoints.extend(request.heal_endpoints.iter().cloned());
                item.request.heal_endpoints.sort_unstable();
                item.request.heal_endpoints.dedup();
            }
        }
        self.heap = BinaryHeap::from(items);
        covered || can_expand
    }

    #[cfg(test)]
    pub(super) fn contains_request_id(&self, request_id: &str) -> bool {
        self.task_sources.contains_key(request_id)
    }

    pub(super) fn request_matching_id_and_path(
        &self,
        request_id: &str,
        matches_path: impl Fn(&HealType) -> bool,
    ) -> Option<&HealRequest> {
        self.heap
            .iter()
            .map(|item| &item.request)
            .find(|request| request.id == request_id && matches_path(&request.heal_type))
    }

    pub(super) fn queued_request_id_for_dedup_key(&self, key: &str) -> Option<&str> {
        self.dedup_keys.get(key).map(|entry| entry.representative_request_id.as_str())
    }

    /// Re-elect the representative for `key` from the queue entries holding
    /// it. Needed after a holder leaves the queue *without* becoming active
    /// (canceled by id, or displaced): the former opener may be the request
    /// that just left, and a merge receipt must never name an id that
    /// resolves nowhere. The scheduler pop path does not need this — the
    /// popped request surfaces in `active_heals` under the same id and the
    /// duplicate pre-check consults active heals before the queue. No-op for
    /// released keys; the survivor scan only runs when a key still has
    /// holders, which under forced duplicates is the rare admin path.
    pub(super) fn refresh_dedup_representative(&mut self, key: &str) {
        if !self.dedup_keys.contains_key(key) {
            return;
        }
        if let Some(id) = self
            .heap
            .iter()
            .find(|item| item.dedup_key == key)
            .map(|item| item.request.id.clone())
            && let Some(entry) = self.dedup_keys.get_mut(key)
        {
            entry.representative_request_id = id;
        }
    }

    pub(super) fn contains_matching<F>(&self, mut matches: F) -> bool
    where
        F: FnMut(&HealRequest) -> bool,
    {
        self.heap.iter().any(|item| matches(&item.request))
    }

    pub(super) fn remove_request_id(&mut self, request_id: &str) -> Option<HealRequest> {
        let mut retained = BinaryHeap::new();
        let mut removed = None;
        let mut affected_key = None;

        while let Some(item) = self.heap.pop() {
            if removed.is_none() && item.request.id == request_id {
                let key = item.dedup_key.clone();
                self.remove_from_indexes(&item);
                affected_key = Some(key);
                removed = Some(item.request);
            } else {
                retained.push(item);
            }
        }

        self.heap = retained;
        if let Some(key) = affected_key.as_deref() {
            self.refresh_dedup_representative(key);
        }
        removed
    }

    pub(super) fn remove_matching<F>(&mut self, mut should_remove: F) -> Vec<HealRequest>
    where
        F: FnMut(&HealRequest) -> bool,
    {
        let mut retained = BinaryHeap::new();
        let mut removed = Vec::new();
        let mut affected_keys = Vec::new();

        while let Some(item) = self.heap.pop() {
            if should_remove(&item.request) {
                self.remove_from_indexes(&item);
                affected_keys.push(item.dedup_key);
                removed.push(item.request);
            } else {
                retained.push(item);
            }
        }

        self.heap = retained;
        for key in &affected_keys {
            self.refresh_dedup_representative(key);
        }
        removed
    }
}

impl RetryingHeal {
    pub(super) fn status(&self) -> HealTaskStatus {
        HealTaskStatus::Retrying {
            error: self.error.clone(),
            retry_attempt: self.request.retry_attempts,
        }
    }
}
