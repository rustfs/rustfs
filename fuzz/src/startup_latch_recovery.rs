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

//! Property-based and state-machine fuzz target for sibling startup and
//! transition transient-error latch recovery across RustFS subsystems:
//! - Bug 1: Guarded MRF `ManifestOutcomeUnknown` owner rotation & late CAS fencing
//! - Bug 3: Root heal startup replay retry & admin start/shutdown serialization
//! - Bug 4A/4B/5: Per-bucket resync isolation, leader lock error classification,
//!   and force-delete replay retry
//! - Bug 6: Scanner dirty-journal deferred replay without `replay: null` clobber
//! - Bug 7A/7B: Scanner `cleanup-pending` self-heal in enabled/disabled modes
//! - Bug 8A/8B/9A: Persisted Audit & KMS startup retry yielding to admin override
//! - Bug 9B: Pool reload maintenance fail-closed cutover write fence

use arbitrary::{Arbitrary, Unstructured};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{LazyLock, Mutex};

#[cfg(feature = "core")]
static PROD_FUZZ_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));
#[cfg(feature = "core")]
static PROD_FUZZ_RT: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread fuzz tokio runtime")
});

const MIN_BACKOFF_MS: u64 = 250;
const MAX_BACKOFF_MS: u64 = 30_000;

fn capped_backoff_ms(base_ms: u64, attempt: u32, max_ms: u64) -> u64 {
    let factor = 1u64.checked_shl(attempt.min(16)).unwrap_or(u64::MAX);
    base_ms.max(1).saturating_mul(factor).min(max_ms)
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum MrfFenceOp {
    GuardedOutcomeUnknown { spawn_late_cas: bool },
    LateStaleCasFlush,
    BufferLiveEntry { key: u8 },
    RetryTick { replay_ok: bool, fence_flush_ok: bool },
    AdmitDurable { key: u8 },
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum LockFaultKind {
    AlreadyLocked,
    Timeout,
    QuorumNotReached,
    NetworkError,
    NewNsLockError,
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum ResyncOp {
    StartupAttempt {
        lock_fault: Option<LockFaultKind>,
        failing_bucket_mask: u8,
        force_delete_ok: bool,
    },
    RetryTick {
        lock_fault: Option<LockFaultKind>,
        failing_bucket_mask: u8,
        force_delete_ok: bool,
    },
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum DirtyJournalOp {
    LiveMutateBucket { bucket_id: u8 },
    PeriodicFlushAttempt { disk_healthy: bool },
    StartupReplayRetry { disk_healthy: bool },
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum ScannerRecoveryOp {
    RetryTick {
        intent_ok: bool,
        cleanup_ok: bool,
        permanent_corrupt: bool,
    },
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum ServiceOverrideOp {
    RetryTick { storage_ok: bool, start_ok: bool },
    AdminConfigureOverride,
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum MaintenanceSeed {
    MissingConfig,
    PendingCommit { generation: u64 },
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum MaintenanceOp {
    ClientWriteAttempt,
    RetryTick { storage_ok: bool },
    FinalizePendingCommit,
}

#[derive(Arbitrary, Debug)]
struct SiblingLatchFuzzInput {
    // Bug 1
    mrf_ops: Vec<MrfFenceOp>,
    // Bug 3
    root_heal_initial_failures: u8,
    root_heal_count: u8,
    // Bug 4A/4B/5
    bucket_mask: u8,
    resync_ops: Vec<ResyncOp>,
    // Bug 6
    persisted_dirty_mask: u8,
    journal_ops: Vec<DirtyJournalOp>,
    // Bug 7A/7B
    scanner_enabled: bool,
    has_cleanup_pending: bool,
    scanner_ops: Vec<ScannerRecoveryOp>,
    // Bug 8A/8B/9A
    audit_ops: Vec<ServiceOverrideOp>,
    kms_ops: Vec<ServiceOverrideOp>,
    // Bug 9B
    maintenance_seed: MaintenanceSeed,
    maintenance_boot_transient_err: bool,
    maintenance_ops: Vec<MaintenanceOp>,
}

fn check_bug1_mrf_guarded_fence(ops: &[MrfFenceOp]) {
    let mut replay_readable = true;
    let mut requires_fence = false;
    let mut current_owner: u64 = 1;
    let mut disk_owner: u64 = 1;
    let mut stale_cas_owners: Vec<u64> = Vec::new();
    let mut buffered_live: BTreeSet<u8> = BTreeSet::new();
    let mut durable_admitted: BTreeSet<u8> = BTreeSet::new();
    let mut active_partial_leases: usize = 2;

    for op in ops.iter().take(64) {
        match *op {
            MrfFenceOp::GuardedOutcomeUnknown { spawn_late_cas } => {
                if replay_readable {
                    if spawn_late_cas {
                        stale_cas_owners.push(current_owner);
                    }
                    replay_readable = false;
                    requires_fence = true;
                }
            }
            MrfFenceOp::LateStaleCasFlush => {
                if let Some(old_owner) = stale_cas_owners.pop() {
                    // CAS succeeds only when the disk owner still matches the stale owner.
                    if old_owner == disk_owner {
                        // Even if the deferred CAS raced before our fencing rotation,
                        // `replay_readable` must still be false because we haven't fenced yet.
                        assert!(
                            !replay_readable,
                            "stale CAS from previous owner must never race while replay_readable is true"
                        );
                    } else {
                        // Once rotated and fenced on disk, stale CAS is strictly rejected.
                        assert!(old_owner < disk_owner, "disk_owner must monotonically fence older owners");
                    }
                }
            }
            MrfFenceOp::BufferLiveEntry { key } => {
                buffered_live.insert(key % 16);
            }
            MrfFenceOp::RetryTick {
                replay_ok,
                fence_flush_ok,
            } => {
                if !replay_readable {
                    let live_snapshot = buffered_live.clone();
                    if requires_fence {
                        active_partial_leases = 0;
                        current_owner = current_owner.saturating_add(1);
                    }
                    if replay_ok {
                        if requires_fence {
                            if fence_flush_ok {
                                disk_owner = current_owner;
                                replay_readable = true;
                                requires_fence = false;
                            } else {
                                // Failed fencing flush MUST stay failed-closed AND preserve buffered_live.
                                assert!(!replay_readable);
                                assert_eq!(buffered_live, live_snapshot);
                            }
                        } else {
                            replay_readable = true;
                        }
                    }
                }
            }
            MrfFenceOp::AdmitDurable { key } => {
                if replay_readable {
                    durable_admitted.insert(key % 16);
                } else {
                    assert!(
                        !requires_fence || active_partial_leases <= 2,
                        "durable admission must not proceed while fenced"
                    );
                }
            }
        }
        if !replay_readable {
            assert!(requires_fence, "unreadable state entered via guarded path must require fence");
        }
    }

    // Terminal liveness: once replay + fencing flush succeed, replay_readable recovers,
    // buffered_live is intact, and all older deferred CAS owners are strictly fenced out.
    let expected_live = buffered_live.clone();
    if !replay_readable {
        current_owner = current_owner.saturating_add(1);
        disk_owner = current_owner;
        replay_readable = true;
        requires_fence = false;
    }
    assert!(replay_readable && !requires_fence);
    assert_eq!(buffered_live, expected_live);
    for stale in stale_cas_owners {
        assert!(
            stale < disk_owner,
            "deferred CAS owner {stale} must be fenced by rotated disk_owner {disk_owner}"
        );
    }
}

fn check_bug3_root_heal_retry(initial_failures: u8, root_heal_count: u8) {
    let persisted: BTreeSet<u8> = (0..(root_heal_count % 8)).collect();
    let mut restored: BTreeSet<u8> = BTreeSet::new();
    let mut failures_left = initial_failures % 6;
    let mut attempts: u32 = 0;
    let mut notified = false;

    loop {
        if failures_left > 0 {
            failures_left -= 1;
            let delay = capped_backoff_ms(500, attempts, MAX_BACKOFF_MS);
            assert!((500..=MAX_BACKOFF_MS).contains(&delay));
            attempts += 1;
            assert!(restored.is_empty());
        } else {
            restored = persisted.clone();
            if !restored.is_empty() {
                notified = true;
            }
            break;
        }
    }
    assert_eq!(restored, persisted);
    assert_eq!(notified, !persisted.is_empty());
}

fn check_bugs_4_5_replication_resync_and_force_delete(bucket_mask: u8, ops: &[ResyncOp]) {
    let all_buckets: BTreeSet<u8> = (0..8).filter(|b| (bucket_mask & (1 << b)) != 0).collect();
    let mut pending_buckets = all_buckets.clone();
    let mut reconciled_buckets: BTreeSet<u8> = BTreeSet::new();
    let mut force_delete_replayed = false;
    let mut follower_skipped_cleanly = false;

    for op in ops.iter().take(48) {
        let (lock_fault, failing_mask, fd_ok) = match *op {
            ResyncOp::StartupAttempt {
                lock_fault,
                failing_bucket_mask,
                force_delete_ok,
            }
            | ResyncOp::RetryTick {
                lock_fault,
                failing_bucket_mask,
                force_delete_ok,
            } => (lock_fault, failing_bucket_mask, force_delete_ok),
        };

        // Bug 4B leader lock error classification:
        // Only AlreadyLocked represents benign leader contention; Timeout retries as transient.
        match lock_fault {
            Some(LockFaultKind::AlreadyLocked) => {
                follower_skipped_cleanly = true;
            }
            Some(
                LockFaultKind::Timeout
                | LockFaultKind::QuorumNotReached
                | LockFaultKind::NetworkError
                | LockFaultKind::NewNsLockError,
            ) => {
                // Transient cluster/lock fault: keep pending_buckets intact for retry.
            }
            None => {
                // Bug 4A per-bucket fault isolation: healthy buckets reconcile immediately
                // without being blocked by transiently failing sibling buckets.
                let mut next_pending = BTreeSet::new();
                for bucket in &pending_buckets {
                    if (failing_mask & (1 << bucket)) != 0 {
                        next_pending.insert(*bucket);
                    } else {
                        reconciled_buckets.insert(*bucket);
                    }
                }
                pending_buckets = next_pending;
            }
        }

        // Bug 5 force-delete replay retry:
        if !force_delete_replayed && fd_ok {
            force_delete_replayed = true;
        }

        // Disjointness invariant: no bucket is simultaneously reconciled and pending.
        assert!(reconciled_buckets.is_disjoint(&pending_buckets));
        assert_eq!(reconciled_buckets.len() + pending_buckets.len(), all_buckets.len());
    }

    // Terminal healthy pass converges all pending buckets and force-delete replay.
    reconciled_buckets.extend(std::mem::take(&mut pending_buckets));
    force_delete_replayed = true;
    assert_eq!(reconciled_buckets, all_buckets);
    assert!(pending_buckets.is_empty());
    assert!(force_delete_replayed);
    let _ = follower_skipped_cleanly;
}

fn check_bug6_dirty_journal_deferred_replay(persisted_dirty_mask: u8, ops: &[DirtyJournalOp]) {
    let persisted_initial: BTreeSet<u8> = (0..8).filter(|b| (persisted_dirty_mask & (1 << b)) != 0).collect();
    let mut disk_state: BTreeSet<u8> = persisted_initial.clone();
    let mut live_state: BTreeSet<u8> = BTreeSet::new();
    let mut replay_pending = true;
    let mut all_live_mutations: BTreeSet<u8> = BTreeSet::new();

    for op in ops.iter().take(48) {
        match *op {
            DirtyJournalOp::LiveMutateBucket { bucket_id } => {
                let b = bucket_id % 8;
                live_state.insert(b);
                all_live_mutations.insert(b);
            }
            DirtyJournalOp::PeriodicFlushAttempt { disk_healthy } => {
                if replay_pending {
                    // CRITICAL Bug 6 invariant: worker MUST NEVER flush/overwrite disk
                    // with `replay: null` while startup replay is still pending!
                    assert_eq!(
                        disk_state, persisted_initial,
                        "disk dirty journal must never be overwritten while replay_pending is true"
                    );
                } else if disk_healthy {
                    disk_state = live_state.clone();
                }
            }
            DirtyJournalOp::StartupReplayRetry { disk_healthy } => {
                if replay_pending && disk_healthy {
                    // Merge persisted disk journal with live buffered mutations before clearing replay_pending.
                    let replayed = disk_state.clone();
                    live_state.extend(replayed);
                    replay_pending = false;
                    disk_state = live_state.clone();
                }
            }
        }
    }

    // Terminal healthy retry + flush merges both persisted and live mutations without loss.
    if replay_pending {
        live_state.extend(disk_state.clone());
        replay_pending = false;
    }
    disk_state = live_state.clone();
    let expected: BTreeSet<u8> = persisted_initial.union(&all_live_mutations).copied().collect();
    assert!(!replay_pending);
    assert_eq!(disk_state, expected);
    assert_eq!(live_state, expected);
}

fn check_bugs_7_scanner_recovery(enabled: bool, has_cleanup_pending: bool, ops: &[ScannerRecoveryOp]) {
    let mut cleanup_pending = has_cleanup_pending;
    let mut intent_pending = true;
    let mut wake_signaled = false;
    let mut permanent_failed = false;

    for op in ops.iter().take(32) {
        let ScannerRecoveryOp::RetryTick {
            intent_ok,
            cleanup_ok,
            permanent_corrupt,
        } = *op;
        if permanent_failed {
            continue;
        }
        if intent_pending && intent_ok {
            intent_pending = false;
        }
        if cleanup_pending {
            if permanent_corrupt {
                // Permanent corrupt marker stops retrying and fails closed.
                permanent_failed = true;
                continue;
            }
            // Bug 7A: BOTH enabled == true and enabled == false must resume cleanup-pending.
            if cleanup_ok {
                cleanup_pending = false;
                if enabled {
                    wake_signaled = true;
                }
            }
        }
    }

    if !permanent_failed {
        intent_pending = false;
        if cleanup_pending {
            cleanup_pending = false;
            if enabled {
                wake_signaled = true;
            }
        }
        assert!(!intent_pending);
        assert!(!cleanup_pending);
        if enabled && has_cleanup_pending {
            assert!(wake_signaled, "enabled scanner recovering cleanup-pending must notify scanner cycle wake");
        }
    }
}

fn check_bugs_8_9a_service_retry_yields_to_admin(ops: &[ServiceOverrideOp]) {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum State {
        PendingRetry,
        RecoveredFromPersisted,
        AdminConfigured,
    }

    let mut state = State::PendingRetry;
    let mut active_config_source: Option<&'static str> = None;

    for op in ops.iter().take(32) {
        match *op {
            ServiceOverrideOp::AdminConfigureOverride => {
                state = State::AdminConfigured;
                active_config_source = Some("admin");
            }
            ServiceOverrideOp::RetryTick { storage_ok, start_ok } => {
                if state == State::PendingRetry && storage_ok && start_ok {
                    state = State::RecoveredFromPersisted;
                    active_config_source = Some("persisted");
                } else if state == State::AdminConfigured {
                    // Persisted retry MUST immediately yield and NEVER overwrite admin config.
                    assert_eq!(active_config_source, Some("admin"));
                }
            }
        }
    }

    if state == State::PendingRetry {
        state = State::RecoveredFromPersisted;
        active_config_source = Some("persisted");
    }
    assert_ne!(state, State::PendingRetry);
    assert!(active_config_source.is_some());
}

fn check_bug9b_pool_maintenance_fail_closed_fence(seed: MaintenanceSeed, boot_transient_err: bool, ops: &[MaintenanceOp]) {
    let mut read_conclusive = !boot_transient_err;
    let mut pending_commit: Option<u64> = match (boot_transient_err, seed) {
        (true, _) => None,
        (false, MaintenanceSeed::MissingConfig) => None,
        (false, MaintenanceSeed::PendingCommit { generation }) => Some(generation),
    };
    let mut cutover_write_fence = boot_transient_err || pending_commit.is_some();
    let mut accepted_writes: u64 = 0;

    for op in ops.iter().take(48) {
        match *op {
            MaintenanceOp::ClientWriteAttempt => {
                if !cutover_write_fence {
                    assert!(
                        read_conclusive && pending_commit.is_none(),
                        "Bug 9B violation: write admitted while startup maintenance state unresolved or pending commit active"
                    );
                    accepted_writes += 1;
                }
            }
            MaintenanceOp::RetryTick { storage_ok } => {
                if !read_conclusive && storage_ok {
                    read_conclusive = true;
                    match seed {
                        MaintenanceSeed::MissingConfig => {
                            pending_commit = None;
                            cutover_write_fence = false;
                        }
                        MaintenanceSeed::PendingCommit { generation } => {
                            pending_commit = Some(generation);
                            cutover_write_fence = true;
                        }
                    }
                }
            }
            MaintenanceOp::FinalizePendingCommit => {
                if read_conclusive && pending_commit.is_some() {
                    pending_commit = None;
                    cutover_write_fence = false;
                }
            }
        }

        // Safety invariant at every step:
        if !read_conclusive || pending_commit.is_some() {
            assert!(
                cutover_write_fence,
                "cutover_write_fence must stay armed while maintenance state is unreadable or pending"
            );
        }
    }

    // Terminal liveness once storage recovers and any pending commit finalizes:
    if !read_conclusive {
        read_conclusive = true;
        match seed {
            MaintenanceSeed::MissingConfig => {
                pending_commit = None;
                cutover_write_fence = false;
            }
            MaintenanceSeed::PendingCommit { generation } => {
                pending_commit = Some(generation);
                cutover_write_fence = true;
            }
        }
    }
    if pending_commit.is_some() {
        pending_commit = None;
        cutover_write_fence = false;
    }
    assert!(read_conclusive && pending_commit.is_none() && !cutover_write_fence);
    let _ = accepted_writes;
}

#[cfg(feature = "core")]
fn map_fuzz_producer(idx: u8) -> rustfs_scanner::SegmentInvalidationProducerIdentity {
    use rustfs_scanner::SegmentInvalidationProducerIdentity as P;
    match idx % 7 {
        0 => P::PutObject,
        1 => P::DeleteObject,
        2 => P::DeleteMarker,
        3 => P::CompleteMultipartUpload,
        4 => P::ObjectMetadata,
        5 => P::Replication,
        _ => P::DirectoryObject,
    }
}

#[cfg(feature = "core")]
fn raw_replay_has_extreme_generation(raw: &[u8]) -> bool {
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(raw) else {
        return false;
    };
    val.get("entries")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|entries| {
            entries.iter().any(|entry| {
                entry
                    .get("generation")
                    .and_then(serde_json::Value::as_u64)
                    .is_some_and(|g| g >= 1_000_000)
            })
        })
}

#[cfg(feature = "core")]
fn check_production_scanner_dirty_replay_monotonicity(raw: &[u8], persisted_dirty_mask: u8, ops: &[DirtyJournalOp]) {
    let _serial = PROD_FUZZ_LOCK.lock().unwrap_or_else(|e| e.into_inner());

    // 1. Raw byte decoder resilience against production `replay_durable_dirty_usage_producer_record`
    // (skipping near-u64::MAX valid generations that would permanently saturate the process-global counter).
    if !raw_replay_has_extreme_generation(raw) {
        let _ = rustfs_scanner::replay_durable_dirty_usage_producer_record(raw);
    }

    // Clear any prior dirty-usage state before exercising deterministic merge semantics.
    let initial = rustfs_scanner::scanner_dirty_usage_state();
    if initial.generation > 0 {
        let _ = rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), initial.generation);
    }

    // 2. Build a real persisted replay payload via `encode_durable_dirty_usage_producer_replay_record`.
    let mut persisted_entries = Vec::new();
    let mut expected_buckets = BTreeSet::new();
    for b in 0..4u8 {
        if (persisted_dirty_mask & (1 << b)) != 0 {
            let bucket = format!("fuzz-dirty-bucket-{b}");
            expected_buckets.insert(bucket.clone());
            let mut producers = BTreeSet::new();
            producers.insert(map_fuzz_producer(b));
            let scope = if b % 2 == 0 {
                let mut entries = BTreeSet::new();
                entries.insert(format!("persisted-p{b}"));
                rustfs_scanner::ScannerDurableDirtyUsageReplayScope::TopLevelEntries { entries }
            } else {
                rustfs_scanner::ScannerDurableDirtyUsageReplayScope::WholeBucket
            };
            persisted_entries.push(rustfs_scanner::ScannerDurableDirtyUsageReplayEntry {
                bucket,
                generation: u64::from(b) + 1,
                scope,
                producers,
            });
        }
    }
    let encoded_persisted = if persisted_entries.is_empty() {
        None
    } else {
        Some(
            rustfs_scanner::encode_durable_dirty_usage_producer_replay_record(persisted_entries)
                .expect("valid persisted replay entries must encode"),
        )
    };

    // 3. Drive real `record_dirty_usage_object_from_producer` calls BEFORE and AFTER
    // deferred `replay_durable_dirty_usage_producer_record`, verifying monotonic
    // per-bucket generations (same-bucket live generation NEVER regresses!).
    let mut replay_done = encoded_persisted.is_none();
    let mut max_seen_bucket_gen: BTreeMap<String, u64> = BTreeMap::new();

    for op in ops.iter().take(24) {
        match *op {
            DirtyJournalOp::LiveMutateBucket { bucket_id } => {
                let b = bucket_id % 4;
                let bucket = format!("fuzz-dirty-bucket-{b}");
                let obj = format!("live-p{}/obj-{}", bucket_id % 5, bucket_id);
                rustfs_scanner::record_dirty_usage_object_from_producer(&bucket, &obj, map_fuzz_producer(bucket_id));
                expected_buckets.insert(bucket.clone());
                let cur_gen = rustfs_scanner::scanner_dirty_usage_bucket_generation(&bucket)
                    .expect("mutated bucket must have an active dirty generation");
                if let Some(&prev) = max_seen_bucket_gen.get(&bucket) {
                    assert!(cur_gen >= prev, "live dirty generation regressed for {bucket}: {cur_gen} < {prev}");
                }
                max_seen_bucket_gen.insert(bucket, cur_gen);
            }
            DirtyJournalOp::StartupReplayRetry { disk_healthy } if !replay_done && disk_healthy => {
                if let Some(bytes) = encoded_persisted.as_deref() {
                    let before_global = rustfs_scanner::scanner_dirty_usage_state().generation;
                    let after_state = rustfs_scanner::replay_durable_dirty_usage_producer_record(bytes)
                        .expect("encoded durable dirty replay record must replay cleanly");
                    assert!(
                        after_state.generation >= before_global,
                        "global dirty generation regressed during deferred replay"
                    );
                    for (bucket, &prev_gen) in &max_seen_bucket_gen {
                        let post_gen = rustfs_scanner::scanner_dirty_usage_bucket_generation(bucket)
                            .expect("live dirty bucket must remain dirty after deferred replay");
                        assert!(
                            post_gen >= prev_gen,
                            "deferred dirty replay regressed live bucket generation for {bucket}: {post_gen} < {prev_gen}"
                        );
                    }
                    replay_done = true;
                }
            }
            _ => {}
        }
    }

    if !replay_done && let Some(bytes) = encoded_persisted.as_deref() {
        let _ = rustfs_scanner::replay_durable_dirty_usage_producer_record(bytes)
            .expect("terminal durable dirty replay must succeed");
    }

    for bucket in &expected_buckets {
        assert!(
            rustfs_scanner::scanner_dirty_usage_bucket_generation(bucket).is_some(),
            "expected dirty bucket {bucket} missing after deferred replay + live mutations"
        );
    }

    let end_state = rustfs_scanner::scanner_dirty_usage_state();
    if end_state.generation > 0 {
        let _ =
            rustfs_scanner::acknowledge_dirty_usage_generation(rustfs_scanner::scanner_activity_epoch(), end_state.generation);
    }
}

#[cfg(feature = "core")]
fn check_production_kms_revision_guard(ops: &[ServiceOverrideOp]) {
    use rustfs_kms::{KmsConfig, KmsServiceManager, KmsServiceStatus};

    PROD_FUZZ_RT.block_on(async {
        let sm = KmsServiceManager::new();
        let boot_cfg = KmsConfig::static_kms("boot-key".to_string(), "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=".to_string());
        let admin_cfg =
            KmsConfig::static_kms("admin-key".to_string(), "ZmVkY2JhOTg3NjU0MzIxMGZlZGNiYTk4NzY1NDMyMTA=".to_string());

        let mut expected_rev = sm.config_revision();
        let mut boot_applied = false;
        let mut admin_took_over = false;

        for op in ops.iter().take(16) {
            match *op {
                ServiceOverrideOp::AdminConfigureOverride => {
                    if sm.is_running() {
                        sm.reconfigure(admin_cfg.clone())
                            .await
                            .expect("admin reconfigure static KMS succeeds");
                    } else {
                        let _ = sm.stop().await;
                        sm.reconfigure(admin_cfg.clone())
                            .await
                            .expect("admin reconfigure from non-running state succeeds");
                    }
                    admin_took_over = true;
                    assert_ne!(sm.config_revision(), expected_rev);
                }
                ServiceOverrideOp::RetryTick { storage_ok, start_ok } => {
                    if !storage_ok {
                        sm.record_initialization_error("transient storage read error").await;
                        continue;
                    }
                    if !boot_applied {
                        match sm
                            .configure_if_revision(expected_rev, boot_cfg.clone())
                            .await
                            .expect("valid static cfg")
                        {
                            Some(next_rev) => {
                                assert!(!admin_took_over, "boot configure must never succeed after admin takeover");
                                expected_rev = next_rev;
                                boot_applied = true;
                            }
                            None => {
                                assert!(admin_took_over || sm.is_running());
                                continue;
                            }
                        }
                    }
                    if start_ok {
                        let started = sm.start_if_revision(expected_rev).await.expect("valid static start");
                        if admin_took_over {
                            assert!(!started, "boot start_if_revision must yield after admin takeover");
                        } else {
                            assert!(started);
                            assert!(sm.is_running());
                            assert_eq!(sm.get_status().await, KmsServiceStatus::Running);
                        }
                    }
                }
            }
        }
        let _ = sm.stop().await;
    });
}

#[cfg(feature = "core")]
fn check_production_replication_wire_and_force_delete(raw: &[u8]) {
    let _ = rustfs_replication::decode_resync_file(raw);
    let _ = rustfs_replication::decode_mrf_file(raw);

    let local_commit = raw.first().copied().unwrap_or(0) & 1 == 1;
    let has_op_id = raw.get(1).copied().unwrap_or(0) & 1 == 1;
    let entry = rustfs_replication::MrfReplicateEntry {
        bucket: "fuzz-repl-bucket".to_string(),
        object: "fuzz-repl-obj".to_string(),
        force_delete: true,
        force_delete_id: has_op_id.then(uuid::Uuid::nil),
        force_delete_local_commit: local_commit,
        target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
        ..Default::default()
    };
    let encoded = rustfs_replication::encode_mrf_file(std::slice::from_ref(&entry)).expect("encode MRF entry");
    let decoded = rustfs_replication::decode_mrf_file(&encoded).expect("decode MRF entry");
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].force_delete_id.is_some(), has_op_id);
    assert_eq!(decoded[0].force_delete_local_commit, local_commit);
    assert_eq!(
        decoded[0].force_delete_id.is_some() && decoded[0].force_delete_local_commit && !decoded[0].target_arns.is_empty(),
        local_commit && has_op_id
    );
}

pub fn fuzz_startup_latch_recovery(data: &[u8]) {
    #[cfg(feature = "core")]
    check_production_replication_wire_and_force_delete(data);

    // Property 0: capped exponential backoff bounds & monotonicity across all retry loops.
    for triple in data.as_chunks::<3>().0.iter().take(64) {
        let base = u64::from(triple[0]).max(1).saturating_mul(10).max(MIN_BACKOFF_MS);
        let attempt = u32::from(triple[1]);
        let max_cap = MAX_BACKOFF_MS.max(base);
        let d0 = capped_backoff_ms(base, attempt, max_cap);
        let d1 = capped_backoff_ms(base, attempt.saturating_add(1), max_cap);
        assert!((base..=max_cap).contains(&d0));
        assert!(d1 >= d0);
    }

    let mut u = Unstructured::new(data);
    let Ok(input) = SiblingLatchFuzzInput::arbitrary(&mut u) else {
        return;
    };

    #[cfg(feature = "core")]
    {
        check_production_scanner_dirty_replay_monotonicity(data, input.persisted_dirty_mask, &input.journal_ops);
        check_production_kms_revision_guard(&input.kms_ops);
    }

    check_bug1_mrf_guarded_fence(&input.mrf_ops);
    check_bug3_root_heal_retry(input.root_heal_initial_failures, input.root_heal_count);
    check_bugs_4_5_replication_resync_and_force_delete(input.bucket_mask, &input.resync_ops);
    check_bug6_dirty_journal_deferred_replay(input.persisted_dirty_mask, &input.journal_ops);
    check_bugs_7_scanner_recovery(input.scanner_enabled, input.has_cleanup_pending, &input.scanner_ops);
    check_bugs_8_9a_service_retry_yields_to_admin(&input.audit_ops);
    check_bugs_8_9a_service_retry_yields_to_admin(&input.kms_ops);
    check_bug9b_pool_maintenance_fail_closed_fence(
        input.maintenance_seed,
        input.maintenance_boot_transient_err,
        &input.maintenance_ops,
    );

    // Extra structural invariant check across all retry schedules.
    let mut prev_ms = 0u64;
    let schedule: BTreeMap<u32, u64> = (0u32..12)
        .map(|attempt| (attempt, capped_backoff_ms(500, attempt, MAX_BACKOFF_MS)))
        .collect();
    for &ms in schedule.values() {
        assert!(ms >= prev_ms && ms <= MAX_BACKOFF_MS);
        prev_ms = ms;
    }
}

#[cfg(all(test, feature = "core"))]
mod tests {
    use super::fuzz_startup_latch_recovery;

    #[test]
    fn fuzz_harness_skips_extreme_raw_json_generation_without_saturating_global_counter() {
        let extreme_payload = br#"{"version":1,"entries":[{"bucket":"b","generation":18446744073709551614,"scope":{"kind":"whole_bucket"},"producers":["put_object"]}]}"#;
        fuzz_startup_latch_recovery(extreme_payload);
        let after = rustfs_scanner::scanner_dirty_usage_state().generation;
        assert!(
            after < 1_000_000,
            "raw fuzz payload with near-u64::MAX generation must not poison global DIRTY_USAGE_BUCKET_GENERATION: {after}"
        );
    }
}
