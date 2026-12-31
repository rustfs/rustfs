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

//! Set-wide delete decisions and replay. Decisions remain until every
//! participant and related transaction for the exact key converges.

use crate::disk::error::{DiskError, Result, RpcStatusError};
use crate::disk::{
    DELETE_RECOVERY_PROTOCOL_VERSION, DeleteRecoveryAction, DeleteRecoveryInspection, DeleteRecoveryJournal, DeleteRecoveryState,
    DeleteRecoveryVersionIdentity, DeleteTransactionId, DiskAPI, DiskStore, ReadOptions, is_unprotected_null_object,
    marker_identity, matches_purged_source, purged_marker_generation,
};
use crate::error::StorageError;
use crate::set_disk::SetDisks;
use crate::storage_api_contracts::namespace::NamespaceLocking as _;
use futures::FutureExt as _;
use futures::future::join_all;
use futures::stream::{FuturesUnordered, StreamExt};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::sync::Arc;
use uuid::Uuid;

mod operator;
pub(crate) mod scoped;
mod successor;

const DISCOVERY_PAGE_SIZE: u32 = 128;
const RAW_DISCOVERY_CONCURRENCY: usize = 4;
const MAX_DISCOVERED_TRANSACTIONS: usize = 1_000_000;
const MAX_BOUNDED_TRANSACTIONS: usize = 256;
/// Inline cleanup attempts after a certified decision. Later attempts start
/// from a fresh inspection; the recovery hint retains any remaining work.
const PUBLISHED_CLEANUP_ATTEMPTS: usize = 3;
const EVENT_DELETE_RECOVERY_CLEANUP_DEFERRED: &str = "delete_recovery_cleanup_deferred";

#[cfg(test)]
pub(crate) mod test_hooks {
    use futures::future::BoxFuture;
    use std::sync::{Arc, Mutex};

    type Hook = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;
    type TransactionLockHook = Arc<dyn Fn(&rustfs_lock::NamespaceLockGuard) + Send + Sync>;

    static BEFORE_GC_FINALIZE: Mutex<Vec<(String, String, Hook)>> = Mutex::new(Vec::new());
    static CLEANUP_ATTEMPTS: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());
    static AFTER_TRANSACTION_LOCK: Mutex<Vec<(String, String, TransactionLockHook)>> = Mutex::new(Vec::new());

    pub(crate) fn after_transaction_lock_acquired(bucket: &str, object: &str, hook: TransactionLockHook) {
        AFTER_TRANSACTION_LOCK
            .lock()
            .expect("transaction lock hooks")
            .push((bucket.to_owned(), object.to_owned(), hook));
    }

    pub(in crate::set_disk) fn run_after_transaction_lock_acquired(
        bucket: &str,
        object: &str,
        guard: &rustfs_lock::NamespaceLockGuard,
    ) {
        let hook = {
            let mut hooks = AFTER_TRANSACTION_LOCK.lock().expect("transaction lock hooks");
            hooks
                .iter()
                .position(|(hook_bucket, hook_object, _)| hook_bucket == bucket && hook_object == object)
                .map(|index| hooks.remove(index).2)
        };
        if let Some(hook) = hook {
            hook(guard);
        }
    }

    pub(super) fn record_cleanup_attempt(bucket: &str, object: &str) {
        CLEANUP_ATTEMPTS
            .lock()
            .expect("cleanup attempts")
            .push((bucket.to_owned(), object.to_owned()));
    }

    /// Inline cleanup attempts made by `publish_delete_commit` for this key.
    pub(crate) fn cleanup_attempts(bucket: &str, object: &str) -> usize {
        CLEANUP_ATTEMPTS
            .lock()
            .expect("cleanup attempts")
            .iter()
            .filter(|(attempt_bucket, attempt_object)| attempt_bucket == bucket && attempt_object == object)
            .count()
    }

    /// Runs `hook` once, after the key-wide GC inspection and before its
    /// finalization, the next time `bucket/object` reaches that point. Hooks
    /// for the same key run in registration order.
    pub(crate) fn before_gc_finalize(bucket: &str, object: &str, hook: Hook) {
        BEFORE_GC_FINALIZE
            .lock()
            .expect("GC finalize hooks")
            .push((bucket.to_owned(), object.to_owned(), hook));
    }

    pub(super) fn has_before_gc_finalize(bucket: &str, object: &str) -> bool {
        BEFORE_GC_FINALIZE
            .lock()
            .expect("GC finalize hooks")
            .iter()
            .any(|(hook_bucket, hook_object, _)| hook_bucket == bucket && hook_object == object)
    }

    pub(super) async fn run_before_gc_finalize(bucket: &str, object: &str) {
        let hook = {
            let mut hooks = BEFORE_GC_FINALIZE.lock().expect("GC finalize hooks");
            hooks
                .iter()
                .position(|(hook_bucket, hook_object, _)| hook_bucket == bucket && hook_object == object)
                .map(|index| hooks.remove(index).2)
        };
        if let Some(hook) = hook {
            hook().await;
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct DeleteRecoverySummary {
    pub discovered: usize,
    pub committed: usize,
    /// Committed transactions accepted for a foreground delete while a
    /// participant was offline. Their receipts remain for later cleanup and
    /// must not trigger recursive deferred replay in the batch path.
    pub committed_while_offline: usize,
    pub rolled_back: usize,
    pub blocked: usize,
    /// Groups blocked by a `LegacyAmbiguous` residue. Unlike other blocks this
    /// is deterministic: the residue cannot be classified by retrying.
    pub legacy_ambiguous: usize,
    /// The subset of `legacy_ambiguous` groups that are only backups of an
    /// overwritten generation whose successor is not yet on every drive. Heal
    /// can converge the successor and then discard them.
    pub superseded_write_backups: usize,
    /// Superseded write backups discarded because every drive holds the same
    /// live generation.
    pub discarded_write_backups: usize,
    /// First committed transaction with a confirmed live generation conflict.
    pub conflicting_transaction: Option<Uuid>,
    pub pending: usize,
    pub failed: usize,
    pub reclaimed: usize,
    /// Observed removals for this exact key, not aggregated across prefixes.
    pub removed_versions: HashSet<Uuid>,
    /// Complete discovery on a strict majority found no transaction for this key.
    /// Reusable only under the same key locks before a mutation. This never
    /// authorizes settlement while a configured participant is unavailable.
    pub no_transactions_at_quorum: bool,
}

#[derive(Clone)]
pub(crate) struct DeleteRecoveryContext<'a> {
    pub incarnation: Option<Uuid>,
    pub work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
    pub dry_run: bool,
    pub scan_cancel: Option<&'a tokio_util::sync::CancellationToken>,
    pub explicit_delete: bool,
    /// A foreground delete may accept a transaction whose commit receipt already
    /// has write quorum even while another participant is offline; the offline
    /// drive is completed by later recovery. Background recovery keeps it pending.
    pub accept_offline_committed_delete: bool,
    /// A heal can report a blocked group. Foreground deletes retain the settlement error.
    pub classify_generation_conflicts: bool,
    /// Only the locked heal path may repair a live marker-creation source.
    pub repair_marker_source: bool,
    /// Only the locked heal path may discard the backup of an overwritten
    /// generation; every other caller keeps treating it as ambiguous residue.
    pub discard_superseded_write_backups: bool,
    pub namespace_owner: Option<Arc<dyn Send + Sync>>,
    /// Caller lock/scope guards retained for on-disk recovery without eagerly
    /// advancing `namespace_commit_generation` when discovery finds no pending
    /// delete transactions.
    pub deferred_lock_owner: Option<Arc<dyn Send + Sync>>,
    pub transaction_guard: Option<Arc<rustfs_lock::NamespaceLockGuard>>,
    pub recovery_ticket: Option<crate::store::delete_recovery_runtime::DeleteRecoveryTicket>,
    pub published_hint: Option<(Uuid, &'a [Result<DeleteRecoveryInspection>])>,
    pub skip_fast_path: bool,
    pub initial_fast_receipt_quorum: bool,
    pub can_commit: &'a (dyn Fn() -> bool + Sync),
}

impl<'a> DeleteRecoveryContext<'a> {
    pub(crate) fn new(incarnation: Option<Uuid>, can_commit: &'a (dyn Fn() -> bool + Sync)) -> Self {
        Self {
            incarnation,
            work_budget: None,
            dry_run: false,
            scan_cancel: None,
            explicit_delete: false,
            accept_offline_committed_delete: false,
            classify_generation_conflicts: false,
            repair_marker_source: false,
            discard_superseded_write_backups: false,
            namespace_owner: None,
            deferred_lock_owner: None,
            transaction_guard: None,
            recovery_ticket: None,
            published_hint: None,
            skip_fast_path: false,
            initial_fast_receipt_quorum: false,
            can_commit,
        }
    }
}

impl DeleteRecoverySummary {
    pub(crate) fn add(&mut self, other: Self) {
        self.discovered += other.discovered;
        self.committed += other.committed;
        self.committed_while_offline += other.committed_while_offline;
        self.rolled_back += other.rolled_back;
        self.blocked += other.blocked;
        self.legacy_ambiguous += other.legacy_ambiguous;
        self.superseded_write_backups += other.superseded_write_backups;
        self.discarded_write_backups += other.discarded_write_backups;
        self.conflicting_transaction = self.conflicting_transaction.or(other.conflicting_transaction);
        self.pending += other.pending;
        self.failed += other.failed;
        self.reclaimed += other.reclaimed;
    }

    pub(crate) fn generation_conflict_error(&self, bucket: &str, object: &str) -> Option<StorageError> {
        self.conflicting_transaction
            .map(|transaction| StorageError::DeleteRecoveryGenerationConflict {
                bucket: bucket.to_owned(),
                object: rustfs_utils::path::decode_dir_object(object),
                transaction,
            })
    }

    /// The error an exact-key heal must return when recovery left it unresolved.
    pub(crate) fn unresolved_heal_error(&self, bucket: &str, object: &str) -> Option<StorageError> {
        if self.pending == 0
            && let Some(error) = self.generation_conflict_error(bucket, object)
        {
            Some(error)
        } else if self.legacy_ambiguous > 0 {
            Some(StorageError::DeleteRecoveryLegacyAmbiguous)
        } else if self.pending > 0 || self.blocked > 0 {
            Some(StorageError::SlowDown)
        } else {
            None
        }
    }

    /// Every unresolved group is the backup of an overwritten generation, so
    /// healing the live generation onto the remaining drives can resolve it.
    pub(crate) fn blocked_only_by_superseded_write_backups(&self) -> bool {
        self.superseded_write_backups > 0
            && self.superseded_write_backups == self.legacy_ambiguous
            && self.legacy_ambiguous == self.blocked
            && self.pending == 0
    }
}

/// Every drive holding this residue reports it as the backup of an overwritten
/// generation, and no drive holds delete evidence for the transaction.
fn superseded_write_backup_group(copies: &[DeleteRecoveryInspection]) -> bool {
    copies.iter().all(|copy| match copy.state {
        DeleteRecoveryState::Absent => true,
        DeleteRecoveryState::LegacyAmbiguous => copy.journal.is_none() && copy.commit_data_safe,
        _ => false,
    })
}

/// Each drive judged its backup against its own live metadata. Only identical
/// live metadata on every drive of the set proves that the successor, rather
/// than the backed-up generation, is the committed one.
fn unanimous_live_versions(copies: &[DeleteRecoveryInspection]) -> Option<&[DeleteRecoveryVersionIdentity]> {
    let (first, rest) = copies.split_first()?;
    (first.current_digest.is_some()
        && rest
            .iter()
            .all(|copy| copy.current_digest.is_some() && copy.current_versions == first.current_versions))
    .then_some(first.current_versions.as_slice())
}

async fn verify_unprotected_successor(
    disks: &[Option<DiskStore>],
    versions: &[DeleteRecoveryVersionIdentity],
    bucket: &str,
    object: &str,
    verified: &mut Option<DeleteRecoveryVersionIdentity>,
) -> Result<bool> {
    let Some(expected) = versions
        .iter()
        .find(|version| version.version_id.is_none_or(|id| id.is_nil()))
    else {
        return Ok(false);
    };
    if verified.as_ref() == Some(expected) {
        return Ok(true);
    }
    let present = || {
        disks
            .iter()
            .enumerate()
            .filter_map(|(index, disk)| disk.as_ref().map(|disk| (index, disk)))
    };
    let Some((_index, disk)) = present().find(|(_, disk)| disk.is_local()).or_else(|| present().next()) else {
        return Ok(false);
    };
    // Older peers can report a superseded backup without checking the successor's
    // protection. The agreed identity lets one member verify it under the fence.
    let mut selector = Uuid::encode_buffer();
    let null_version = Uuid::nil().hyphenated().encode_lower(&mut selector);
    #[cfg(test)]
    crate::set_disk::core::io_primitives::disk_call_counters::record(
        object,
        crate::set_disk::core::io_primitives::disk_call_counters::KIND_READ_VERSION,
        _index,
    );
    let info = match disk
        .read_version("", bucket, object, null_version, &ReadOptions::default())
        .await
    {
        Ok(info) => info,
        Err(error) if unavailable(&error) || matches!(error, DiskError::FileNotFound | DiskError::FileVersionNotFound) => {
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    if is_unprotected_null_object(&info) && DeleteRecoveryVersionIdentity::from_file_info(info)? == *expected {
        *verified = Some(expected.clone());
        return Ok(true);
    }
    Ok(false)
}

/// Prove on disk that a journal-less `LegacyAmbiguous` group consists solely of
/// pure write rollback backups (`xl.meta.bkp` with no delete markers or receipts)
/// of unprotected null generations already superseded by (or matching) a
/// quorum-committed absence-delete `authority` on the same key. Fails closed on
/// any real legacy delete residue, versioned/locked/tiered backup, or newer
/// generation.
async fn verify_write_backup_superseded_by_committed_delete(
    disks: &[Option<DiskStore>],
    copies: &[DeleteRecoveryInspection],
    authorities: &[DecisionEvidence],
    bucket: &str,
    object: &str,
) -> Result<bool> {
    let deleted_null_originals: Vec<&DeleteRecoveryVersionIdentity> = authorities
        .iter()
        .filter(|authority| authority.target_absent && authority.deleted_versions.contains(&Uuid::nil()))
        .flat_map(|authority| authority.original_null_versions.iter())
        .collect();
    if deleted_null_originals.is_empty() {
        return Ok(false);
    }
    if copies.len() != disks.len()
        || !copies.iter().all(|copy| {
            copy.current_digest.is_none()
                && match copy.state {
                    DeleteRecoveryState::Absent => true,
                    DeleteRecoveryState::LegacyAmbiguous => copy.journal.is_none() && copy.explicit_delete_safe,
                    _ => false,
                }
        })
    {
        return Ok(false);
    }
    // Only discard pure write-rollback backups stranded on a non-majority subset of drives
    // (e.g., a drive partitioned during an overwrite prior to a quorum-committed absence delete).
    // A quorum-wide uncertified backup remains explicit recovery work.
    let legacy_count = copies
        .iter()
        .filter(|copy| copy.state == DeleteRecoveryState::LegacyAmbiguous)
        .count();
    if legacy_count == 0 || legacy_count > disks.len() / 2 {
        return Ok(false);
    }
    for (index, copy) in copies.iter().enumerate() {
        if copy.state != DeleteRecoveryState::LegacyAmbiguous {
            continue;
        }
        let Some(disk) = disks.get(index).and_then(Option::as_ref) else {
            return Ok(false);
        };
        let tx_dir = format!("{object}/{}", copy.id.transaction);
        let entries = match disk.list_dir("", bucket, &tx_dir, -1).await {
            Ok(entries) => entries,
            Err(error)
                if unavailable(&error)
                    || matches!(error, DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound) =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        let mut has_backup = false;
        for entry in &entries {
            if entry.ends_with('/') {
                return Ok(false);
            }
            if entry == crate::disk::STORAGE_FORMAT_FILE_BACKUP {
                has_backup = true;
            } else if !crate::disk::local::delete_recovery_part_file(entry) {
                return Ok(false);
            }
        }
        if !has_backup {
            return Ok(false);
        }
        let backup_path = format!("{tx_dir}/{}", crate::disk::STORAGE_FORMAT_FILE_BACKUP);
        let raw = match disk.read_all(bucket, &backup_path).await {
            Ok(raw) => raw,
            Err(error)
                if unavailable(&error)
                    || matches!(error, DiskError::FileNotFound | DiskError::PathNotFound | DiskError::VolumeNotFound) =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        let Ok(backup_meta) = rustfs_filemeta::FileMeta::load(&raw) else {
            return Ok(false);
        };
        if backup_meta.versions.is_empty() {
            return Ok(false);
        }
        for version in &backup_meta.versions {
            if version.header.version_type != rustfs_filemeta::VersionType::Object {
                return Ok(false);
            }
            let Ok(mut info) = version.into_fileinfo(bucket, object, true) else {
                return Ok(false);
            };
            if !is_unprotected_null_object(&info) {
                return Ok(false);
            }
            let Some(backup_mod_time) = info.mod_time else {
                return Ok(false);
            };
            rustfs_utils::http::metadata_compat::remove_str(
                &mut info.metadata,
                rustfs_utils::http::metadata_compat::SUFFIX_HEALING,
            );
            let Ok(backup_identity) = DeleteRecoveryVersionIdentity::from_file_info(info) else {
                return Ok(false);
            };
            let covered = deleted_null_originals.iter().any(|orig| {
                orig.mod_time.is_some_and(|deleted_time| backup_mod_time < deleted_time) || *orig == &backup_identity
            });
            if !covered {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(in crate::set_disk) fn unsupported_recovery(error: &DiskError) -> bool {
    matches!(error, DiskError::UnsupportedDisk)
        || matches!(error, DiskError::Io(source) if source.get_ref()
            .and_then(|source| source.downcast_ref::<RpcStatusError>())
            .is_some_and(|status| status.status().code() == tonic::Code::Unimplemented))
}

struct DecisionEvidence {
    transaction: Uuid,
    deleted_versions: HashSet<Uuid>,
    original_null_versions: HashSet<DeleteRecoveryVersionIdentity>,
    predecessors: HashSet<Uuid>,
    target_absent: bool,
}

impl From<&DeleteRecoveryJournal> for DecisionEvidence {
    fn from(journal: &DeleteRecoveryJournal) -> Self {
        let deleted_versions: HashSet<_> = journal.deleted_versions.iter().copied().collect();
        // Only the null version can be reused for a different generation.
        // Adjacent transactions deleting unique version IDs need no identity index.
        let original_null_versions = if deleted_versions.contains(&Uuid::nil()) {
            journal
                .original_versions
                .iter()
                .filter(|source| source.version_id.is_none_or(|id| id.is_nil()))
                .cloned()
                .collect()
        } else {
            HashSet::new()
        };
        Self {
            transaction: journal.transaction,
            deleted_versions,
            original_null_versions,
            predecessors: journal.predecessors.iter().copied().collect(),
            target_absent: journal.target_digest.is_none(),
        }
    }
}

fn receipt(state: DeleteRecoveryState) -> bool {
    matches!(state, DeleteRecoveryState::QuorumCommitted | DeleteRecoveryState::CommitFinished)
}

fn journal_is_witness(journal: &DeleteRecoveryJournal) -> bool {
    journal.original_digest.is_none() && journal.target_digest.is_none() && journal.requests.is_empty()
}

fn receipt_journals(copies: &[DeleteRecoveryInspection]) -> Vec<&DeleteRecoveryJournal> {
    copies
        .iter()
        .filter(|state| receipt(state.state))
        .filter_map(|state| state.journal.as_ref())
        .collect()
}

// A witness can attest to a decision but cannot supply a missing shard.
// Prefer a physical null object over its paired marker regardless of slot order.
fn receipt_rank(journal: &DeleteRecoveryJournal) -> (bool, bool, bool) {
    (
        !journal.requests.is_empty(),
        journal.original_digest.is_some(),
        journal
            .original_versions
            .iter()
            .any(|v| !v.deleted && v.version_id.unwrap_or_default().is_nil()),
    )
}

fn select_adoption_authority<'a>(
    receipts: &[&'a DeleteRecoveryJournal],
    copy: &DeleteRecoveryInspection,
    fallback: &'a DeleteRecoveryJournal,
) -> &'a DeleteRecoveryJournal {
    if copy.state == DeleteRecoveryState::NewPrepared {
        if let Some(local) = copy.journal.as_ref()
            && let Some(matched) = receipts
                .iter()
                .copied()
                .find(|journal| local.matches_prepared_authority(journal))
        {
            return matched;
        }
        return fallback;
    }
    if copy.state == DeleteRecoveryState::Absent && copy.current_digest.is_some() {
        if let Some(local) = receipts.iter().copied().find(|journal| {
            journal.original_digest.is_some()
                && journal.original_versions == copy.current_versions
                && journal.matches_adoption_source(&copy.current_versions)
        }) {
            return local;
        }
        if let Some(exact) = receipts.iter().copied().find(|journal| {
            journal.matches_adoption_source(&copy.current_versions)
                && !journal.uses_superseded_null_adoption(&copy.current_versions)
        }) {
            return exact;
        }
        let null_mod_time = |journal: &DeleteRecoveryJournal| {
            journal
                .original_versions
                .iter()
                .find(|version| version.version_id.is_none_or(|id| id.is_nil()))
                .and_then(|version| version.mod_time)
        };
        if let Some(superseded) = receipts
            .iter()
            .copied()
            .filter(|journal| journal.matches_adoption_source(&copy.current_versions))
            .max_by_key(|journal| null_mod_time(journal))
        {
            return superseded;
        }
    }
    fallback
}

// Keep unresolved decisions and their transitive dependents behind the same
// fence. Older journals may share a source without an explicit causal edge.
#[derive(Default)]
struct DeferredDeletes {
    transactions: HashSet<Uuid>,
    versions: HashSet<Uuid>,
    null_sources: HashSet<DeleteRecoveryVersionIdentity>,
}

impl DeferredDeletes {
    fn versions(j: &DeleteRecoveryJournal) -> impl Iterator<Item = Uuid> + '_ {
        j.original_versions
            .iter()
            .map(|v| v.version_id.unwrap_or_default())
            .chain(j.requests.iter().map(|r| r.version_id.unwrap_or_default()))
            .chain(j.deleted_versions.iter().copied())
            .filter(|id| !id.is_nil())
    }

    // A null version ID is reused across overwrites. Only matching source
    // generations or explicit predecessor edges establish an overlap.
    fn null_sources(j: &DeleteRecoveryJournal) -> impl Iterator<Item = &DeleteRecoveryVersionIdentity> {
        j.original_versions
            .iter()
            .filter(|v| v.version_id.is_none_or(|id| id.is_nil()))
    }

    fn overlaps(&self, copies: &[DeleteRecoveryInspection]) -> bool {
        !self.transactions.is_empty()
            && copies.iter().filter_map(|c| c.journal.as_ref()).any(|j| {
                j.predecessors.iter().any(|id| self.transactions.contains(id))
                    || Self::versions(j).any(|v| self.versions.contains(&v))
                    || Self::null_sources(j).any(|v| self.null_sources.contains(v))
            })
    }

    fn defer(&mut self, transaction: Uuid, copies: &[DeleteRecoveryInspection]) {
        self.transactions.insert(transaction);
        for journal in copies.iter().filter_map(|c| c.journal.as_ref()) {
            self.versions.extend(Self::versions(journal));
            self.null_sources.extend(Self::null_sources(journal).cloned());
            if let Some(marker) = journal.bucket_incarnation.and_then(|id| marker_identity(journal, id))
                && marker.version_id.is_none_or(|id| id.is_nil())
            {
                self.null_sources.insert(marker);
            }
        }
    }
}

fn can_finish_before_rollback(copies: &[DeleteRecoveryInspection], fence: &DeferredDeletes, prepared: &HashSet<usize>) -> bool {
    let decided = copies.iter().any(|c| receipt(c.state));
    copies.iter().enumerate().all(|(index, c)| {
        if c.state == DeleteRecoveryState::Absent {
            // Normal settlement validates adoption, including the exact null
            // generation. On a prepared disk only allow a no-op removal of
            // UUIDs already absent from both the live and rollback histories.
            return !decided
                || !prepared.contains(&index)
                || receipt_journals(copies).iter().any(|j| {
                    !j.requests.is_empty()
                        && j.requests.iter().all(|r| {
                            !r.deleted
                                && !r.mark_deleted
                                && !r.tier_free_version()
                                && r.version_id.is_some_and(|id| {
                                    !id.is_nil()
                                        && !fence.versions.contains(&id)
                                        && !c.current_versions.iter().any(|v| v.version_id == Some(id))
                                })
                        })
                });
        }
        let Some(j) = &c.journal else { return false };
        if j.predecessors.iter().any(|id| fence.transactions.contains(id)) {
            return false;
        }
        if !decided {
            // An unapplied preparation can discard its own rollback files
            // without replacing any live generation.
            return c.state == DeleteRecoveryState::NewPrepared
                && c.rollback_data_complete
                && c.current_digest == j.original_digest;
        }
        (receipt(c.state) || c.state == DeleteRecoveryState::NewPrepared)
            && c.commit_data_safe
            && (c.state == DeleteRecoveryState::CommitFinished
                || c.current_digest != j.original_digest
                || !prepared.contains(&index))
            && j.deleted_versions.iter().all(|id| {
                if id.is_nil() {
                    !DeferredDeletes::null_sources(j).any(|v| fence.null_sources.contains(v))
                } else {
                    !fence.versions.contains(id)
                }
            })
    })
}

fn has_versioned_conflict(
    copies: &[DeleteRecoveryInspection],
    incarnation: Option<Uuid>,
    applied: Option<&DeleteRecoveryVersionIdentity>,
) -> bool {
    let Some(incarnation) = incarnation.filter(|id| !id.is_nil()) else {
        return false;
    };
    let receipts = copies
        .iter()
        .filter(|copy| receipt(copy.state) && copy.journal.as_ref().is_some_and(|j| !j.requests.is_empty()));
    if !receipts.clone().any(|peer| {
        peer.journal.as_ref().is_some_and(|journal| {
            journal.original_digest.is_some()
                || matches!(journal.requests.as_slice(),[r] if r.deleted && r.mark_deleted && r.mod_time.is_some())
        })
    }) {
        return false;
    }
    copies
        .iter()
        .filter(|copy| {
            copy.state == DeleteRecoveryState::Absent
                && copy.current_digest.is_some()
                && !copy.current_versions.is_empty()
                && !applied.is_some_and(|m| copy.current_versions.contains(m))
        })
        .any(|copy| {
            let live = &copy.current_versions;
            receipts.clone().all(|peer| {
                let Some(journal) = &peer.journal else { return false };
                let [request] = journal.requests.as_slice() else { return false };
                journal.bucket_incarnation == Some(incarnation)
                    && !journal.transaction.is_nil()
                    && (!journal.original_versions.is_empty() || (request.deleted && request.mark_deleted))
                    && (request.version_id.is_some_and(|id| !id.is_nil()) || (request.deleted && request.mark_deleted))
                    && !request.tier_free_version()
                    // The all-drive proof has already failed. A matching
                    // source head cannot authorize overwriting a marker
                    // hidden deeper in this history, even with the same ID.
                    && (!journal.matches_adoption_source(live)
                        || (request.deleted && request.mark_deleted && request.version_id.is_some_and(|id|!id.is_nil()) && live.iter().any(|v| v.version_id == request.version_id)))
            })
        })
}

fn has_conflicting_null_generation(
    copies: &[DeleteRecoveryInspection],
    receipts: &[&DeleteRecoveryJournal],
    authority: &DeleteRecoveryJournal,
) -> bool {
    let null_generation = |version: &&DeleteRecoveryVersionIdentity| version.version_id.is_none_or(|id| id.is_nil());
    let deletes_null = std::iter::once(authority)
        .chain(receipts.iter().copied())
        .any(|journal| journal.deleted_versions.contains(&Uuid::nil()));
    // Replacing one null marker with another does not record the slot in deleted_versions.
    let writes_null_marker = receipts.iter().any(|journal| {
        journal
            .requests
            .iter()
            .any(|request| request.deleted && request.mark_deleted && request.version_id.is_none_or(|id| id.is_nil()))
    });
    let witness_only = !receipts.is_empty() && receipts.iter().all(|journal| journal.requests.is_empty());
    if !deletes_null && !writes_null_marker && !witness_only {
        return false;
    }
    let source = authority.original_versions.iter().find(null_generation);
    copies.iter().any(|copy| {
        if copy.state != DeleteRecoveryState::Absent || copy.current_digest.is_none() {
            return false;
        }
        let Some(live) = copy.current_versions.iter().find(null_generation) else {
            return false;
        };
        let conflicts =
            witness_only || (deletes_null && source.is_none_or(|source| live != source)) || (writes_null_marker && live.deleted);
        conflicts
            && if receipts.is_empty() {
                !authority.matches_adoption_source(&copy.current_versions)
            } else {
                !receipts
                    .iter()
                    .any(|journal| journal.matches_adoption_source(&copy.current_versions))
            }
    })
}

fn validate(inspection: &DeleteRecoveryInspection, object: &str, transaction: Uuid) -> Result<()> {
    if inspection.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
        || inspection.id.object != object
        || inspection.id.transaction != transaction
    {
        return Err(DiskError::FileCorrupt);
    }
    Ok(())
}

fn explicit_legacy_copy_safe(copy: &DeleteRecoveryInspection) -> bool {
    copy.current_digest.is_none()
        && match copy.state {
            DeleteRecoveryState::Absent => true,
            DeleteRecoveryState::LegacyAmbiguous => copy.explicit_delete_safe,
            DeleteRecoveryState::QuorumCommitted | DeleteRecoveryState::CommitFinished => {
                copy.journal.as_ref().is_some_and(|journal| journal.target_digest.is_none())
            }
            DeleteRecoveryState::NewPrepared => false,
        }
}

async fn inspect(
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    transaction: Uuid,
    budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
) -> Vec<Result<DeleteRecoveryInspection>> {
    join_all(disks.iter().map(|disk| async move {
        let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
        let state = if let Some(budget) = budget {
            let admitted = budget.admit(crate::disk::DELETE_RECOVERY_MAX_INSPECTION_ENTRIES)?;
            let reply = disk
                .inspect_delete_transaction_bounded(bucket, object, transaction, admitted)
                .await?;
            if reply.visited > admitted {
                return Err(DiskError::FileCorrupt);
            }
            budget.charge(reply.visited);
            reply.inspection
        } else {
            disk.inspect_delete_transaction(bucket, object, transaction).await?
        };
        validate(&state, object, transaction)?;
        Ok(state)
    }))
    .await
}

fn checked_empty_probes(
    objects: &[(&str, bool)],
    limit: u32,
    rows: Vec<(String, u32, bool)>,
    budget: &crate::object_api::DeleteRecoveryWorkBudget,
) -> Result<Vec<bool>> {
    if rows.len() != objects.len()
        || rows
            .iter()
            .zip(objects)
            .any(|((name, visited, _), (key, _))| name != key || *visited > limit)
    {
        return Err(DiskError::FileCorrupt);
    }
    Ok(rows
        .into_iter()
        .zip(objects)
        .map(|((_, visited, empty), (_, repeated))| {
            budget.charge(visited);
            empty && (!repeated || visited == 0)
        })
        .collect())
}

async fn probe_empty_on_drive(
    disk: &DiskStore,
    bucket: &str,
    objects: &[(&str, bool)],
    work_budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
) -> Result<Vec<bool>> {
    if objects.len() > 1
        && let Some(budget) = work_budget
        && let crate::disk::Disk::Remote(remote) = disk.as_ref()
        && crate::cluster::rpc::remote_disk::absence_batch_enabled()
    {
        // All keys in this wave are admitted together. Charge every returned
        // observation separately, including the minimum cost for an empty key.
        let limit = budget.admit(crate::disk::DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES)?;
        let requests = objects.iter().map(|(key, _)| ((*key).to_owned(), limit)).collect();
        if let Some(rows) = remote.probe_empty_delete_batch(bucket, requests).await? {
            return checked_empty_probes(objects, limit, rows, budget);
        }
    }
    // A legacy peer may not know the batched operation. Never downgrade a
    // bounded request to the cursor-based discovery protocol.
    let probes = objects.iter().copied().map(|(object, repeated)| async move {
        let page = match work_budget {
            Some(budget) => discover_bounded_with_visited(disk, bucket, object, budget).await,
            None if repeated => Err(DiskError::DeleteRecoveryWorkLimit),
            None => discover(disk, bucket, Some(object)).await.map(|ids| (ids, 0)),
        };
        matches!(page, Ok((ids, visited)) if ids.is_empty() && (!repeated || visited == 0))
    });
    Ok(join_all(probes).await)
}

async fn discover_bounded_with_visited(
    disk: &DiskStore,
    bucket: &str,
    object: &str,
    budget: &crate::object_api::DeleteRecoveryWorkBudget,
) -> Result<(Vec<DeleteTransactionId>, u32)> {
    let admitted = budget.admit(crate::disk::DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES)?;
    let page = disk.discover_delete_transactions_bounded(bucket, object, admitted).await?;
    checked_bounded_discovery(page, object, admitted, budget)
}

fn checked_bounded_discovery(
    page: crate::disk::BoundedDeleteRecoveryDiscovery,
    object: &str,
    admitted: u32,
    budget: &crate::object_api::DeleteRecoveryWorkBudget,
) -> Result<(Vec<DeleteTransactionId>, u32)> {
    if page.visited > admitted
        || page.transactions.len() > MAX_BOUNDED_TRANSACTIONS
        || page
            .transactions
            .iter()
            .any(|id| id.object != object || id.transaction.is_nil())
        || (!page.complete && !page.transactions.is_empty())
    {
        return Err(DiskError::FileCorrupt);
    }
    budget.charge(page.visited);
    if !page.complete {
        return Err(DiskError::DeleteRecoveryWorkLimit);
    }
    Ok((page.transactions, page.visited))
}

async fn discover_bounded(
    disk: &DiskStore,
    bucket: &str,
    object: &str,
    budget: &crate::object_api::DeleteRecoveryWorkBudget,
) -> Result<Vec<DeleteTransactionId>> {
    discover_bounded_with_visited(disk, bucket, object, budget)
        .await
        .map(|(transactions, _)| transactions)
}

async fn discover(disk: &DiskStore, bucket: &str, object: Option<&str>) -> Result<Vec<DeleteTransactionId>> {
    discover_scoped(disk, bucket, object, "").await
}

pub(crate) async fn discover_scoped(
    disk: &DiskStore,
    bucket: &str,
    object: Option<&str>,
    prefix: &str,
) -> Result<Vec<DeleteTransactionId>> {
    let mut cursor = None;
    let mut ids = BTreeSet::new();
    let mut scoped = !prefix.is_empty();
    loop {
        let page = if scoped {
            let first_page = cursor.is_none();
            match disk
                .discover_delete_prefix_transactions(bucket, prefix, cursor, DISCOVERY_PAGE_SIZE)
                .await
            {
                Ok(page) => page,
                // A legacy peer must start a complete bucket scan. Never mix
                // a prefix continuation with an unscoped cursor.
                Err(DiskError::MethodNotAllowed) if first_page => {
                    scoped = false;
                    cursor = None;
                    continue;
                }
                Err(error) => return Err(error),
            }
        } else {
            disk.discover_delete_transactions(bucket, object, cursor, DISCOVERY_PAGE_SIZE)
                .await?
        };
        if page.transactions.len() > usize::try_from(DISCOVERY_PAGE_SIZE).map_err(|_| DiskError::FileCorrupt)? {
            return Err(DiskError::FileCorrupt);
        }
        for id in page.transactions {
            if id.transaction.is_nil()
                || object.is_some_and(|object| object != id.object)
                || (scoped && !crate::disk::delete_recovery_key_matches_prefix(&id.object, prefix))
            {
                return Err(DiskError::FileCorrupt);
            }
            ids.insert((id.object, id.transaction));
            if ids.len() > MAX_DISCOVERED_TRANSACTIONS {
                return Err(DiskError::other("delete recovery transaction limit exceeded"));
            }
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    Ok(ids
        .into_iter()
        .filter(|(object, _)| crate::disk::delete_recovery_key_matches_prefix(object, prefix))
        .map(|(object, transaction)| DeleteTransactionId { object, transaction })
        .collect())
}

fn discover_on_disks<'a>(
    disks: Vec<Option<DiskStore>>,
    bucket: &'a str,
    object: Option<&'a str>,
    prefix: &'a str,
) -> impl futures::Stream<Item = Result<Vec<DeleteTransactionId>>> + Unpin + use<'a> {
    let concurrency = if object.is_none() {
        RAW_DISCOVERY_CONCURRENCY
    } else {
        disks.len().max(1)
    };
    futures::stream::iter(
        disks
            .into_iter()
            .flatten()
            .map(move |disk| async move { discover_scoped(&disk, bucket, object, prefix).await }),
    )
    .buffer_unordered(concurrency)
}

#[derive(Clone, Copy)]
struct RecoveryWorkScope<'a> {
    namespace_owner: Option<&'a Arc<dyn Send + Sync>>,
    budget: Option<&'a crate::object_api::DeleteRecoveryWorkBudget>,
}

async fn settle_outcome(
    disk: &DiskStore,
    bucket: &str,
    state: &DeleteRecoveryInspection,
    action: DeleteRecoveryAction,
    can_commit: &(impl Fn() -> bool + Sync + ?Sized),
    scope: RecoveryWorkScope<'_>,
) -> Result<crate::disk::DeleteRecoverySettlementOutcome> {
    use crate::disk::DeleteRecoverySettlementOutcome;
    if !can_commit() {
        return Err(DiskError::other("delete recovery namespace fence was lost"));
    }
    let outcome = if let Some(budget) = scope.budget {
        let admitted = budget.admit(crate::disk::DELETE_RECOVERY_MAX_INSPECTION_ENTRIES)?;
        let may_publish = matches!(
            &action,
            DeleteRecoveryAction::PublishCommit
                | DeleteRecoveryAction::AdoptCommit { .. }
                | DeleteRecoveryAction::AdoptMarkerAfterPurge { .. }
                | DeleteRecoveryAction::AdoptHistoricalMarker { .. }
        );
        let reply = disk
            .settle_delete_transaction_bounded(
                bucket,
                crate::disk::BoundedDeleteRecoverySettlement {
                    object: state.id.object.clone(),
                    transaction: state.id.transaction,
                    expected_fingerprint: state.fingerprint,
                    action,
                    max_entries: admitted,
                },
                scope.namespace_owner.cloned(),
            )
            .await?;
        if reply.visited > admitted
            || (!may_publish && matches!(&reply.outcome, DeleteRecoverySettlementOutcome::ReceiptPublishedInspectionDeferred))
        {
            return Err(DiskError::FileCorrupt);
        }
        budget.charge(reply.visited);
        reply.outcome
    } else {
        DeleteRecoverySettlementOutcome::Inspected(Box::new(
            disk.settle_delete_transaction_with_namespace_owner(
                bucket,
                &state.id.object,
                state.id.transaction,
                state.fingerprint,
                action,
                scope.namespace_owner.cloned(),
            )
            .await?,
        ))
    };
    if let DeleteRecoverySettlementOutcome::Inspected(next) = &outcome {
        validate(next, &state.id.object, state.id.transaction)?;
    }
    Ok(outcome)
}

async fn settle(
    disk: &DiskStore,
    bucket: &str,
    state: &DeleteRecoveryInspection,
    action: DeleteRecoveryAction,
    can_commit: &(impl Fn() -> bool + Sync + ?Sized),
    scope: RecoveryWorkScope<'_>,
) -> Result<DeleteRecoveryInspection> {
    match settle_outcome(disk, bucket, state, action, can_commit, scope).await? {
        crate::disk::DeleteRecoverySettlementOutcome::Inspected(inspection) => Ok(*inspection),
        crate::disk::DeleteRecoverySettlementOutcome::ReceiptPublishedInspectionDeferred => {
            Err(DiskError::DeleteRecoveryWorkLimit)
        }
    }
}

fn has_receipt_quorum(outcomes: &[Result<crate::disk::DeleteRecoverySettlementOutcome>], quorum: usize) -> bool {
    outcomes.iter().filter(|outcome| published_receipt(outcome)).count() >= quorum
}

fn published_receipt(outcome: &Result<crate::disk::DeleteRecoverySettlementOutcome>) -> bool {
    match outcome {
        Ok(crate::disk::DeleteRecoverySettlementOutcome::Inspected(state)) => receipt(state.state),
        Ok(crate::disk::DeleteRecoverySettlementOutcome::ReceiptPublishedInspectionDeferred) => true,
        Err(_) => false,
    }
}

/// Each phase fans out across independent drives, and awaits all started work
/// before evaluating the next decision or cleanup barrier.
async fn settle_group(
    disks: &[Option<DiskStore>],
    bucket: &str,
    copies: &mut [DeleteRecoveryInspection],
    action: impl Fn(&DeleteRecoveryInspection) -> Option<DeleteRecoveryAction> + Sync,
    can_commit: &(impl Fn() -> bool + Sync + ?Sized),
    scope: RecoveryWorkScope<'_>,
    removed_versions: &mut HashSet<Uuid>,
) -> Result<bool> {
    let results = join_all(disks.iter().zip(copies.iter()).map(|(disk, copy)| {
        let action = action(copy);
        async move {
            match action {
                Some(action) => settle(disk.as_ref().ok_or(DiskError::DiskNotFound)?, bucket, copy, action, can_commit, scope)
                    .await
                    .map(Some),
                None => Ok(None),
            }
        }
    }))
    .await;
    let mut pending = false;
    for (copy, result) in copies.iter_mut().zip(results) {
        match result {
            Ok(Some(next)) => {
                if copy.current_digest != next.current_digest {
                    let retained: HashSet<_> = next
                        .current_versions
                        .iter()
                        .map(|v| v.version_id.unwrap_or_default())
                        .collect();
                    removed_versions.extend(
                        copy.current_versions
                            .iter()
                            .map(|v| v.version_id.unwrap_or_default())
                            .filter(|id| !retained.contains(id)),
                    );
                }
                *copy = next;
            }
            Ok(None) => {}
            Err(DiskError::DiskOngoingReq) => pending = true,
            Err(error) => return Err(error),
        }
    }
    Ok(pending)
}

/// A later decision may require settling its prepared predecessor before an
/// untouched participant can adopt that decision. Ordering provides no commit
/// authority; reject contradictory causal records before any settlement.
fn causal_transaction_order(states: &BTreeMap<Uuid, Vec<DeleteRecoveryInspection>>) -> Result<Vec<Uuid>> {
    let mut indegrees: BTreeMap<_, usize> = states.keys().map(|id| (*id, 0)).collect();
    let mut successors: BTreeMap<Uuid, BTreeSet<Uuid>> = BTreeMap::new();
    for (transaction, copies) in states {
        for predecessor in copies
            .iter()
            .filter_map(|copy| copy.journal.as_ref())
            .flat_map(|journal| &journal.predecessors)
        {
            if states.contains_key(predecessor) && successors.entry(*predecessor).or_default().insert(*transaction) {
                let degree = indegrees.get_mut(transaction).ok_or(DiskError::FileCorrupt)?;
                *degree = degree.checked_add(1).ok_or(DiskError::FileCorrupt)?;
            }
        }
    }
    let is_journal_less_legacy = |transaction: Uuid| {
        states.get(&transaction).is_some_and(|copies| {
            copies.iter().any(|copy| copy.state == DeleteRecoveryState::LegacyAmbiguous)
                && copies.iter().all(|copy| copy.journal.is_none())
        })
    };
    let mut ready: BTreeSet<_> = indegrees
        .iter()
        .filter_map(|(id, degree)| (*degree == 0).then_some((is_journal_less_legacy(*id), *id)))
        .collect();
    let mut order = Vec::with_capacity(states.len());
    while let Some((_, transaction)) = ready.pop_first() {
        order.push(transaction);
        if let Some(children) = successors.get(&transaction) {
            for child in children {
                let degree = indegrees.get_mut(child).ok_or(DiskError::FileCorrupt)?;
                *degree = degree.checked_sub(1).ok_or(DiskError::FileCorrupt)?;
                if *degree == 0 {
                    ready.insert((is_journal_less_legacy(*child), *child));
                }
            }
        }
    }
    if order.len() != states.len() {
        return Err(DiskError::FileCorrupt);
    }
    Ok(order)
}

/// Absence requires every drive to confirm it. A veto can end the read-only
/// checks while the slower drives are still pending.
async fn all_drives_confirm_absence(checks: impl IntoIterator<Item = impl Future<Output = Result<bool>>>) -> Result<bool> {
    let mut pending: FuturesUnordered<_> = checks.into_iter().collect();
    while let Some(confirmed) = pending.next().await {
        if !confirmed? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(in crate::set_disk) struct BatchDeleteCommitGroup {
    pub object: String,
    pub recovery_ticket: Option<crate::store::delete_recovery_runtime::DeleteRecoveryTicket>,
    pub transaction_guard: Option<Arc<rustfs_lock::NamespaceLockGuard>>,
}

/// Completion times are observed at the coordinator, including RPC and
/// scheduling. The last-drive gap is not time that can safely be skipped.
#[derive(Default)]
pub(super) struct DeleteDriveTiming {
    // Index is the original drive slot, including failed participants.
    pub(super) completed_us: Vec<u64>,
    pub(super) min_successes: Option<usize>,
    pub(super) elapsed: std::time::Duration,
    pub(super) last_disk: Option<usize>,
    pub(super) last_wait: std::time::Duration,
}

pub(super) async fn join_delete_drives<F: Future>(
    drives: impl IntoIterator<Item = F, IntoIter: ExactSizeIterator>,
    timing: Option<&mut DeleteDriveTiming>,
) -> Vec<F::Output> {
    let drives = drives.into_iter();
    let Some(timing) = timing.filter(|_| drives.len() > 0) else {
        return join_all(drives).await;
    };
    let mut completed = vec![std::time::Duration::ZERO; drives.len()];
    let start = std::time::Instant::now();
    // Preserve disk slots and drain even failed participants before the caller
    // evaluates the fence, quorum and rollback obligations.
    let results = join_all(drives.zip(&mut completed).map(|(drive, slot)| {
        drive.map(|result| {
            *slot = start.elapsed();
            result
        })
    }))
    .await;
    timing.elapsed = start.elapsed();
    if let Some((index, &last)) = completed.iter().enumerate().max_by_key(|(_, elapsed)| **elapsed) {
        timing.last_disk = Some(index);
        timing.last_wait = last
            - completed
                .iter()
                .enumerate()
                .filter_map(|(i, &time)| (i != index).then_some(time))
                .max()
                .unwrap_or_default();
        timing.completed_us = completed
            .into_iter()
            .map(|duration| u64::try_from(duration.as_micros()).unwrap_or(u64::MAX))
            .collect();
    }
    results
}

/// Wall time of the two sequential drive fan-outs, not a sum of per-drive latencies.
#[derive(Default)]
pub(in crate::set_disk) struct BatchDeleteCommitTiming {
    pub(super) publish: DeleteDriveTiming,
    pub(super) finalize: std::time::Duration,
    pub(super) publish_groups: usize,
    pub(super) publish_errors: Vec<(usize, u32)>,
    pub(super) finalize_groups: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::set_disk) enum BatchDeleteFastCommitState {
    Done,
    Fallback {
        fast_receipt_quorum: bool,
        tried_fast_path: bool,
    },
}

impl SetDisks {
    /// A retained gate is only an admission hint. Looking it up is read-only.
    pub(in crate::set_disk) fn local_miss_has_mutation_hint(
        disks: &[Option<DiskStore>],
        errors: &[Option<DiskError>],
        absence_cutoff_unanswered: u64,
        bucket: &str,
        object: &str,
    ) -> bool {
        disks.iter().zip(errors).enumerate().any(|(idx, (slot, error))| {
            let cut_off = (idx < u64::BITS as usize && (absence_cutoff_unanswered & (1u64 << idx)) != 0)
                || (idx >= u64::BITS as usize && absence_cutoff_unanswered != 0 && matches!(error, Some(DiskError::Timeout)));
            (matches!(error, Some(DiskError::FileNotFound)) || cut_off)
                && slot.as_ref().is_some_and(|disk| {
                    disk.is_local() && crate::disk::os::metadata_mutation_retained(&disk.path().join(bucket).join(object))
                })
        })
    }

    /// Read-only guard for one undecided, unversioned delete. Only validated
    /// on-disk evidence can change the reply. Leave multi-transaction histories
    /// to the existing fenced recovery path.
    #[inline(never)]
    pub(in crate::set_disk) fn local_miss_may_rollback<'a>(
        disks: &'a [Option<DiskStore>],
        bucket: &'a str,
        object: &'a str,
        incarnation: Option<Uuid>,
    ) -> futures::future::BoxFuture<'a, bool> {
        Box::pin(async move {
            let budget = crate::object_api::DeleteRecoveryWorkBudget::for_disks(disks.len());
            let mut transactions = BTreeSet::new();
            // No peer discovery unless a local drive reports an exact-key transaction.
            for local in [true, false] {
                let participants = disks.iter().flatten().filter(|disk| disk.is_local() == local);
                let pages = join_all(participants.map(|disk| discover_bounded(disk, bucket, object, &budget))).await;
                for page in pages.into_iter().flatten() {
                    transactions.extend(page.into_iter().map(|id| id.transaction));
                }
                if transactions.len() != 1 {
                    return false;
                }
            }
            let Some(transaction) = transactions.pop_first() else { return false };
            let copies = inspect(disks, bucket, object, transaction, Some(&budget)).await;
            let mut pending = false;
            for copy in copies.into_iter().flatten() {
                let Some(journal) = copy.journal else { continue };
                if journal.transaction != transaction
                    || journal.volume != bucket
                    || journal.object != object
                    || journal.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
                    || incarnation.is_some_and(|id| journal.bucket_incarnation != Some(id))
                {
                    continue;
                }
                // A published same-transaction decision on any participant wins,
                // including a finished receipt whose peers have yet to clean up.
                if receipt(copy.state) {
                    return false;
                }
                pending |= copy.state == DeleteRecoveryState::NewPrepared
                    && copy.current_digest.is_none()
                    && copy.rollback_data_complete
                    && journal.target_digest.is_none()
                    && journal.original_digest.is_some()
                    && journal.deleted_versions.as_slice() == [Uuid::nil()]
                    && matches!(journal.original_versions.as_slice(), [v] if !v.deleted && v.version_id.is_none_or(|id| id.is_nil()));
            }
            pending
        })
    }

    /// With the lifecycle fence held by the caller, check the exact set without
    /// repairing payloads or settling delete transactions.
    pub(crate) async fn probe_mrf_unversioned_absence(
        &self,
        bucket: &str,
        object: &str,
        capacity_store: Option<&crate::store::ECStore>,
    ) -> crate::error::Result<bool> {
        let first = {
            let disks = self.disks.read().await;
            disks
                .iter()
                .flatten()
                .find(|disk| disk.is_local())
                .or_else(|| disks.iter().flatten().next())
                .cloned()
        };
        let Some(first) = first else {
            return Ok(false);
        };
        let missing = async |disk: &DiskStore| match disk
            .read_version("", bucket, object, Self::MRF_NULL_VERSION, &crate::disk::ReadOptions::default())
            .await
        {
            Err(DiskError::FileNotFound | DiskError::FileVersionNotFound) => Ok(true),
            Ok(_) => Ok(false),
            Err(error) => Err(error),
        };
        if !missing(&first).await? {
            return Ok(false);
        }
        // Lock order matches delete recovery and multi-pool decommission:
        // lifecycle, fixed/target raw object, decommission capacity, transaction, then inventory validation.
        let (fixed_guard, object_guard, capacity_guard) = if let Some(store) = capacity_store {
            async {
                let (fixed_guard, target_guard) = store.acquire_external_read_namespace(bucket, object, self).await?;
                let capacity_guard = store
                    .acquire_external_decommission_capacity_fence(
                        &[self.pool_index],
                        crate::core::pools::DecommissionCapacityAdmission::Heal,
                    )
                    .await?;
                crate::error::Result::Ok((Some(fixed_guard), target_guard, Some(capacity_guard)))
            }
            .boxed()
            .await?
        } else {
            let namespace = self.new_ns_lock(bucket, object).await?;
            let object_guard = namespace.get_read_lock(crate::set_disk::get_lock_acquire_timeout()).await?;
            (None, Some(object_guard), None)
        };
        let transaction_guard = self.acquire_delete_transaction_lock(bucket, object).await?;
        let disks = self.get_disks_internal().await;
        if disks.len() != self.set_drive_count || disks.iter().any(Option::is_none) {
            return Ok(false);
        }
        // The initial unlocked read is a hint. Only the fenced reads can
        // confirm absence on every member.
        if !all_drives_confirm_absence(disks.iter().flatten().map(missing)).await? {
            return Ok(false);
        }

        // A recoverable transaction or legacy backup can restore the object.
        // Require complete, empty discovery on every disk. No inspection or
        // settlement is needed for this read-only path.
        let budget = crate::object_api::DeleteRecoveryWorkBudget::for_disks(disks.len());
        if !all_drives_confirm_absence(disks.iter().flatten().map(|disk| {
            let budget = &budget;
            async move { Ok(discover_bounded(disk, bucket, object, budget).await?.is_empty()) }
        }))
        .await?
        {
            return Ok(false);
        }
        // Do not hold the registry read guard across RPC or disk I/O. A
        // topology writer may have replaced a member while the probe ran.
        let current = self.disks.read().await;
        let namespace_alive = fixed_guard.as_ref().is_none_or(|guard| !guard.is_lock_lost())
            && object_guard.as_ref().is_none_or(|guard| !guard.is_lock_lost())
            && capacity_guard.as_ref().is_none_or(|guard| !guard.is_lock_lost());
        Ok(current.len() == disks.len()
            && current.iter().zip(&disks).all(|(current, probed)| {
                current
                    .as_ref()
                    .zip(probed.as_ref())
                    .is_some_and(|(current, probed)| Arc::ptr_eq(current, probed))
            })
            && namespace_alive
            && !transaction_guard.is_lock_lost())
    }

    /// Publication follows the ordinary metadata quorum. Once a publication is
    /// attempted, response loss must never trigger blind rollback.
    pub(in crate::set_disk) async fn publish_delete_commit(
        &self,
        bucket: &str,
        object: &str,
        transaction: Uuid,
        disks: &[Option<DiskStore>],
        write_quorum: usize,
        mut context: DeleteRecoveryContext<'_>,
    ) -> Result<()> {
        let skip_fast_path = context.skip_fast_path;
        let initial_fast_receipt_quorum = context.initial_fast_receipt_quorum;
        let transaction_guard = match context.transaction_guard.take() {
            Some(guard) => guard,
            None => self
                .acquire_delete_transaction_lock(bucket, object)
                .await
                .map_err(DiskError::other)?,
        };
        let outer_can_commit = context.can_commit;
        let can_commit = || outer_can_commit() && !transaction_guard.is_lock_lost();
        context.can_commit = &can_commit;
        context.transaction_guard = Some(Arc::clone(&transaction_guard));
        let owner = context
            .namespace_owner
            .take()
            .unwrap_or_else(|| self.ctx.begin_namespace_commit_for_bucket(bucket));
        let deferred_lock_owner = context.deferred_lock_owner.take();
        context.namespace_owner = Some(Arc::new((owner, deferred_lock_owner, Arc::clone(&transaction_guard))));
        let can_commit = context.can_commit;
        let can_try_fast_path = !skip_fast_path
            && disks.len() == self.set_drive_count
            && disks
                .iter()
                .all(|d| d.as_ref().is_some_and(|d| d.supports_prepared_delete_fast_path()))
            && !crate::disk::local::has_delete_version_test_failpoints()
            && {
                #[cfg(test)]
                {
                    !test_hooks::has_before_gc_finalize(bucket, object)
                }
                #[cfg(not(test))]
                {
                    true
                }
            };
        let mut fast_receipt_quorum = initial_fast_receipt_quorum;
        if can_try_fast_path && can_commit() {
            let mut fast_published = join_all(disks.iter().map(|disk| async {
                if !can_commit() {
                    return Err(DiskError::other("delete recovery namespace fence was lost"));
                }
                let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
                disk.try_publish_prepared_delete_local(
                    bucket,
                    object,
                    transaction,
                    context.namespace_owner.clone(),
                    context.work_budget.clone(),
                )
                .await
            }))
            .await;
            fast_receipt_quorum = fast_published.iter().filter(|result| matches!(result, Ok(Some(_)))).count() >= write_quorum;
            if fast_receipt_quorum
                && fast_published
                    .iter()
                    .any(|result| matches!(result, Err(DiskError::DeleteRecoveryWorkLimit)))
            {
                return Ok(());
            }
            let all_fast_published = fast_published.len() == self.set_drive_count
                && fast_published.iter().all(|res| matches!(res, Ok(Some((_, true, true, _)))));
            if all_fast_published && can_commit() {
                #[cfg(test)]
                test_hooks::record_cleanup_attempt(bucket, object);
                let finalized = join_all(disks.iter().zip(fast_published.iter_mut()).map(|(disk, pub_res)| {
                    let ns_owner = context.namespace_owner.clone();
                    let work_budget = context.work_budget.clone();
                    let published_input = match pub_res {
                        Ok(Some((journal, _, _, state))) => Some((&*journal, state.take())),
                        _ => None,
                    };
                    async move {
                        if !can_commit() {
                            return Ok(false);
                        }
                        let Some(disk) = disk.as_ref() else {
                            return Ok(false);
                        };
                        let Some((journal, state)) = published_input else {
                            return Ok(false);
                        };
                        disk.try_finish_and_finalize_prepared_delete_local(
                            bucket,
                            object,
                            transaction,
                            journal,
                            ns_owner,
                            work_budget,
                            state,
                        )
                        .await
                    }
                }))
                .await;
                if finalized
                    .iter()
                    .any(|result| matches!(result, Err(DiskError::DeleteRecoveryWorkLimit)))
                {
                    return Ok(());
                }
                if finalized.iter().all(|res| matches!(res, Ok(true))) {
                    if let Some(ticket) = context.recovery_ticket.as_ref() {
                        self.ctx.delete_recovery_hints().ack(ticket);
                    }
                    return Ok(());
                }
            }
            // Flush any unconsumed Stage 2 receipt entries into `PUBLISHED_DELETE_RECEIPTS`
            // (via `LocalPublishedDeleteState::drop`) before falling back to `inspect`.
            drop(fast_published);
        }
        let states = inspect(disks, bucket, object, transaction, context.work_budget.as_deref()).await;
        if states
            .iter()
            .any(|result| matches!(result, Err(DiskError::DeleteRecoveryWorkLimit)))
        {
            return if fast_receipt_quorum {
                Ok(())
            } else {
                Err(DiskError::DeleteRecoveryWorkLimit)
            };
        }
        let untouched_absence = |state: &Result<DeleteRecoveryInspection>| matches!(state, Ok(state) if state.state == DeleteRecoveryState::Absent && state.current_digest.is_none());
        if states.iter().filter(|state| untouched_absence(state)).count() >= write_quorum
            && states.iter().all(|state| {
                untouched_absence(state) || matches!(state, Err(error) if unavailable(error) && !unsupported_recovery(error))
            })
        {
            // An ordinary missing-key no-op requires no recovery decision.
            // Do not manufacture witness transactions while a drive is offline.
            if let Some(ticket) = context.recovery_ticket.as_ref() {
                self.ctx.delete_recovery_hints().ack(ticket);
            }
            return Ok(());
        }
        let published = join_all(disks.iter().zip(&states).map(|(disk, state)| async {
            let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
            let state = state.as_ref().map_err(Clone::clone)?;
            if state.state == DeleteRecoveryState::LegacyAmbiguous {
                return Err(DiskError::FileCorrupt);
            }
            settle_outcome(
                disk,
                bucket,
                state,
                DeleteRecoveryAction::PublishCommit,
                can_commit,
                RecoveryWorkScope {
                    namespace_owner: context.namespace_owner.as_ref(),
                    budget: context.work_budget.as_deref(),
                },
            )
            .await
        }))
        .await;
        if !has_receipt_quorum(&published, write_quorum) {
            if fast_receipt_quorum
                && published
                    .iter()
                    .any(|result| matches!(result, Err(DiskError::DeleteRecoveryWorkLimit)))
            {
                return Ok(());
            }
            return Err(
                if published
                    .iter()
                    .any(|result| matches!(result, Err(DiskError::DeleteRecoveryWorkLimit)))
                {
                    DiskError::DeleteRecoveryWorkLimit
                } else {
                    DiskError::ErasureWriteQuorum
                },
            );
        }
        if published.iter().any(|outcome| {
            matches!(
                outcome,
                Ok(crate::disk::DeleteRecoverySettlementOutcome::ReceiptPublishedInspectionDeferred)
            )
        }) {
            return Ok(());
        }
        let published = published
            .into_iter()
            .map(|outcome| match outcome {
                Ok(crate::disk::DeleteRecoverySettlementOutcome::Inspected(state)) => Ok(*state),
                Ok(crate::disk::DeleteRecoverySettlementOutcome::ReceiptPublishedInspectionDeferred) => {
                    Err(DiskError::DeleteRecoveryWorkLimit)
                }
                Err(error) => Err(error),
            })
            .collect::<Vec<_>>();
        // Physical cleanup is retryable after the certified decision. An
        // unavailable participant retains the decision for its eventual return.
        let ticket = context.recovery_ticket.clone();
        let mut attempt = 1;
        let cleanup = loop {
            #[cfg(test)]
            test_hooks::record_cleanup_attempt(bucket, object);
            let mut attempt_context = context.clone();
            attempt_context.published_hint = (attempt == 1).then_some((transaction, published.as_slice()));
            match self.recover_delete_key(bucket, object, attempt_context).await {
                // A stale settlement fingerprint only means the snapshot raced
                // another writer; each attempt re-inspects every participant.
                Err(DiskError::OutdatedXLMeta) if attempt < PUBLISHED_CLEANUP_ATTEMPTS && can_commit() => attempt += 1,
                result => break result,
            }
        };
        match cleanup {
            Ok(summary) => {
                if summary.pending == 0
                    && summary.blocked == 0
                    && summary.failed == 0
                    && let Some(ticket) = ticket.as_ref()
                {
                    self.ctx.delete_recovery_hints().ack(ticket);
                }
            }
            Err(error) => {
                // The decision is durable; the retained hint completes cleanup.
                tracing::warn!(
                    event = EVENT_DELETE_RECOVERY_CLEANUP_DEFERRED,
                    component = crate::set_disk::LOG_COMPONENT_ECSTORE,
                    subsystem = crate::set_disk::LOG_SUBSYSTEM_SET_DISK,
                    state = "deferred",
                    bucket,
                    object,
                    %transaction,
                    attempts = attempt,
                    error = %error,
                    "Delete decision published but inline cleanup was deferred"
                );
            }
        }
        Ok(())
    }

    /// Batched Stage 2 + Stage 3 publication fast path for bulk-delete windows.
    /// Sends at most one publish RPC and one finalize RPC per drive per chunk
    /// (carrying the shared `DeleteRecoveryWorkBudget`) and reports per-group
    /// completion vs fallback state.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::set_disk) fn try_publish_delete_commits_batch_fast_path<'a, F>(
        &'a self,
        bucket: &'a str,
        transaction: Uuid,
        disks: &'a [Option<DiskStore>],
        write_quorum: usize,
        groups: &'a [BatchDeleteCommitGroup],
        work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        can_commit: &'a F,
        mut timing: Option<&'a mut BatchDeleteCommitTiming>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<BatchDeleteFastCommitState>> + Send + 'a>>
    where
        F: Fn() -> bool + Sync + 'a,
    {
        Box::pin(async move {
            let mut outcomes = vec![
                BatchDeleteFastCommitState::Fallback {
                    fast_receipt_quorum: false,
                    tried_fast_path: false,
                };
                groups.len()
            ];
            let can_try_batch_fast_path = groups.len() >= 2
                && disks.len() == self.set_drive_count
                && disks
                    .iter()
                    .all(|disk| disk.as_ref().is_some_and(|disk| disk.supports_prepared_delete_fast_path()))
                && !crate::disk::local::has_delete_version_test_failpoints();
            if !can_try_batch_fast_path || !can_commit() {
                return outcomes;
            }

            let eligible: Vec<usize> = groups
                .iter()
                .enumerate()
                .filter_map(|(idx, group)| {
                    let guard_alive = group.transaction_guard.as_ref().is_some_and(|guard| !guard.is_lock_lost());
                    let hook_clear = {
                        #[cfg(test)]
                        {
                            !test_hooks::has_before_gc_finalize(bucket, &group.object)
                        }
                        #[cfg(not(test))]
                        {
                            true
                        }
                    };
                    (guard_alive && hook_clear).then_some(idx)
                })
                .collect();
            if eligible.len() < 2 {
                return outcomes;
            }

            let base_owner = namespace_owner.unwrap_or_else(|| self.ctx.begin_namespace_commit_for_bucket(bucket));
            let held_guards: Vec<_> = eligible
                .iter()
                .filter_map(|&idx| groups[idx].transaction_guard.clone())
                .collect();
            let batch_owner: Option<Arc<dyn Send + Sync>> = Some(Arc::new((base_owner, held_guards)));

            let publish_items: Vec<_> = eligible
                .iter()
                .map(|&idx| crate::disk::PreparedDeleteBatchItem {
                    object: groups[idx].object.clone(),
                    transaction,
                })
                .collect();

            let publications = (0..disks.len()).map(|drive_idx: usize| {
                let disk = &disks[drive_idx];
                let publish_items = &publish_items;
                let batch_owner = batch_owner.clone();
                let work_budget = work_budget.clone();
                async move {
                    if !can_commit() {
                        return Err(DiskError::other("delete recovery namespace fence was lost"));
                    }
                    let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
                    disk.try_publish_prepared_delete_batch(bucket, publish_items, batch_owner, work_budget)
                        .await
                }
            });
            let mut fast_published = join_delete_drives(publications, timing.as_deref_mut().map(|t| &mut t.publish)).await;
            if let Some(timing) = timing.as_deref_mut() {
                timing.publish_groups = eligible.len();
                timing.publish_errors = fast_published
                    .iter()
                    .enumerate()
                    .filter_map(|(slot, result)| result.as_ref().err().map(|err| (slot, err.to_u32())))
                    .collect();
            }

            let mut round2_candidates: Vec<(usize, usize)> = Vec::new();
            for (pos, &idx) in eligible.iter().enumerate() {
                let published_drives = fast_published
                    .iter()
                    .filter(|drive_res| matches!(drive_res, Ok(outcome) if matches!(outcome.results.get(pos), Some(Some(_)))))
                    .count();
                if let Some(t) = timing.as_deref_mut() {
                    t.publish.min_successes = Some(t.publish.min_successes.unwrap_or(published_drives).min(published_drives));
                }
                let has_receipt_quorum = published_drives >= write_quorum;
                outcomes[idx] = BatchDeleteFastCommitState::Fallback {
                    fast_receipt_quorum: has_receipt_quorum,
                    tried_fast_path: true,
                };
                let drive_hit_work_limit = fast_published.iter().any(|drive_res| match drive_res {
                    Err(DiskError::DeleteRecoveryWorkLimit) => true,
                    Ok(outcome) => outcome.work_limit_exceeded && outcome.results.get(pos).is_none_or(Option::is_none),
                    Err(_) => false,
                });
                if has_receipt_quorum && drive_hit_work_limit {
                    // Receipt is durable at write quorum; background recovery finishes cleanup.
                    outcomes[idx] = BatchDeleteFastCommitState::Done;
                    continue;
                }
                let all_fast_published = fast_published.len() == self.set_drive_count
                    && fast_published.iter().all(|drive_res| {
                        matches!(
                            drive_res,
                            Ok(outcome) if matches!(outcome.results.get(pos), Some(Some((_, true, true, _))))
                        )
                    });
                let guard_alive = groups[idx]
                    .transaction_guard
                    .as_ref()
                    .is_some_and(|guard| !guard.is_lock_lost());
                if all_fast_published && guard_alive && can_commit() {
                    round2_candidates.push((pos, idx));
                }
            }

            if !round2_candidates.is_empty() {
                #[cfg(test)]
                for &(_, idx) in &round2_candidates {
                    test_hooks::record_cleanup_attempt(bucket, &groups[idx].object);
                }
                let mut drive_round2_inputs = Vec::with_capacity(disks.len());
                for pub_res in &mut fast_published {
                    let mut finish_items = Vec::with_capacity(round2_candidates.len());
                    let mut states = Vec::with_capacity(round2_candidates.len());
                    if let Ok(outcome) = pub_res {
                        for &(pos, idx) in &round2_candidates {
                            if let Some((journal, _, _, state)) = outcome.results.get_mut(pos).and_then(Option::take) {
                                finish_items.push(crate::disk::FinishPreparedDeleteBatchItem {
                                    object: groups[idx].object.clone(),
                                    transaction,
                                    journal,
                                });
                                states.push(state);
                            }
                        }
                    }
                    drive_round2_inputs.push((finish_items, states));
                }
                let round2_len = round2_candidates.len();
                let finalize_start = timing.as_ref().map(|_| std::time::Instant::now());
                let finalized = join_all(drive_round2_inputs.into_iter().enumerate().map(
                    |(drive_idx, (finish_items, states)): (
                        usize,
                        (
                            Vec<crate::disk::FinishPreparedDeleteBatchItem>,
                            Vec<Option<crate::disk::LocalPublishedDeleteState>>,
                        ),
                    )| {
                        let disk = &disks[drive_idx];
                        let batch_owner = batch_owner.clone();
                        let work_budget = work_budget.clone();
                        async move {
                            if finish_items.len() != round2_len || !can_commit() {
                                drop(states);
                                return Ok(crate::disk::PreparedDeleteBatchFinalizeOutcome {
                                    results: vec![false; round2_len],
                                    work_limit_exceeded: false,
                                });
                            }
                            let Some(disk) = disk.as_ref() else {
                                drop(states);
                                return Ok(crate::disk::PreparedDeleteBatchFinalizeOutcome {
                                    results: vec![false; round2_len],
                                    work_limit_exceeded: false,
                                });
                            };
                            disk.try_finish_and_finalize_prepared_delete_batch(
                                bucket,
                                finish_items,
                                batch_owner,
                                work_budget,
                                states,
                            )
                            .await
                        }
                    },
                ))
                .await;
                if let (Some(timing), Some(start)) = (timing, finalize_start) {
                    timing.finalize = start.elapsed();
                    timing.finalize_groups = round2_len;
                }

                for (r2_pos, &(_, idx)) in round2_candidates.iter().enumerate() {
                    let all_finalized = finalized.len() == self.set_drive_count
                        && finalized
                            .iter()
                            .all(|drive_res| matches!(drive_res, Ok(outcome) if outcome.results.get(r2_pos) == Some(&true)));
                    if all_finalized {
                        if let Some(ticket) = groups[idx].recovery_ticket.as_ref() {
                            self.ctx.delete_recovery_hints().ack(ticket);
                        }
                        outcomes[idx] = BatchDeleteFastCommitState::Done;
                        continue;
                    }
                    let drive_hit_work_limit = finalized.iter().any(|drive_res| match drive_res {
                        Err(DiskError::DeleteRecoveryWorkLimit) => true,
                        Ok(outcome) => outcome.work_limit_exceeded && !outcome.results.get(r2_pos).copied().unwrap_or(false),
                        Err(_) => false,
                    });
                    if drive_hit_work_limit {
                        // Receipt is already published on every drive; defer cleanup to background recovery.
                        outcomes[idx] = BatchDeleteFastCommitState::Done;
                    }
                }
            }
            // Flush any unconsumed Stage 2 receipt entries into `PUBLISHED_DELETE_RECEIPTS`
            // before returning so per-key fallback can observe them immediately.
            drop(fast_published);
            outcomes
        })
    }

    pub(crate) async fn recover_delete_bucket(
        &self,
        bucket: &str,
        context: DeleteRecoveryContext<'_>,
    ) -> Result<DeleteRecoverySummary> {
        self.recover_delete_prefix(bucket, "", context).await
    }

    /// Read-only probe returning `true` iff at least one online disk in this set
    /// currently reports a pending delete-recovery transaction for `bucket` (or
    /// `bucket/object`). Never acquires namespace locks or mutates scanner counters.
    pub(crate) async fn has_pending_delete_recovery_transactions(&self, bucket: &str, object: Option<&str>) -> bool {
        let disks = self.disk_inventory().await;
        if disks.len() != self.set_drive_count || disks.iter().any(Option::is_none) {
            return false;
        }
        discover_on_disks(disks, bucket, object, "")
            .any(|result| std::future::ready(matches!(result, Ok(ids) if !ids.is_empty())))
            .await
    }

    pub(crate) async fn recover_delete_bucket_with_bucket_ns_lock(
        &self,
        bucket: &str,
        bucket_ns_guard: Option<&Arc<rustfs_lock::NamespaceLockGuard>>,
        context: DeleteRecoveryContext<'_>,
    ) -> Result<DeleteRecoverySummary> {
        self.recover_scoped_delete_transactions(bucket, "", bucket_ns_guard, context)
            .await
    }

    pub(crate) async fn recover_delete_object_with_bucket_ns_lock(
        &self,
        bucket: &str,
        object: &str,
        bucket_ns_guard: Option<&Arc<rustfs_lock::NamespaceLockGuard>>,
        mut context: DeleteRecoveryContext<'_>,
    ) -> Result<DeleteRecoverySummary> {
        // DeleteBucket acquires `ECStore::new_ns_lock(bucket, bucket)`, which delegates
        // strictly to `pools[0].disk_set[0]`'s lock domain. Reuse that guard ONLY on
        // `(pool_index == 0, set_index == 0)` when `object == bucket`; every other set
        // owns a distinct `set_lock_namespace` / locker set and must acquire its own
        // write lock cleanly without bypassing locking.
        if object == bucket
            && self.pool_index == 0
            && self.set_index == 0
            && let Some(guard) = bucket_ns_guard
        {
            if !context.dry_run {
                let prev = context.deferred_lock_owner.take();
                context.deferred_lock_owner = Some(Arc::new((prev, Arc::clone(guard))));
            }
            let can_commit = context.can_commit;
            let fence = || can_commit() && !guard.is_lock_lost();
            context.can_commit = &fence;
            return self.recover_delete_key(bucket, object, context).await;
        }
        self.recover_delete_object(bucket, object, context).await
    }

    pub(crate) async fn recover_delete_prefix(
        &self,
        bucket: &str,
        prefix: &str,
        context: DeleteRecoveryContext<'_>,
    ) -> Result<DeleteRecoverySummary> {
        self.recover_scoped_delete_transactions(bucket, prefix, None, context).await
    }

    async fn recover_scoped_delete_transactions(
        &self,
        bucket: &str,
        prefix: &str,
        bucket_ns_guard: Option<&Arc<rustfs_lock::NamespaceLockGuard>>,
        context: DeleteRecoveryContext<'_>,
    ) -> Result<DeleteRecoverySummary> {
        let disks = self.disk_inventory().await;
        if disks.len() != self.set_drive_count || disks.iter().any(Option::is_none) {
            return Ok(DeleteRecoverySummary {
                pending: 1,
                ..Default::default()
            });
        }
        let discover_keys = async {
            // Keep only active disk walks and the unique keys already found.
            let mut results = discover_on_disks(disks, bucket, None, prefix);
            let mut keys = BTreeSet::new();
            let mut summary = DeleteRecoverySummary::default();
            while let Some(result) = results.next().await {
                match result {
                    Ok(ids) => keys.extend(ids.into_iter().map(|id| id.object)),
                    Err(error) if unavailable(&error) => summary.pending += 1,
                    Err(DiskError::FileCorrupt) => summary.failed += 1,
                    Err(error) => return Err(error),
                }
            }
            Ok((keys, summary))
        };
        let (keys, mut summary) = match context.scan_cancel {
            Some(cancel) => tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(DiskError::DiskOngoingReq),
                result = discover_keys => result?,
            },
            None => discover_keys.await?,
        };
        // Every key requires complete participation. Avoid taking each key's
        // lock and repeating discovery while this sweep already lacks a peer.
        if summary.pending > 0 {
            return Ok(summary);
        }
        // Lock order: caller's bucket lifecycle fence, then one exact key.
        for object in keys {
            if context.scan_cancel.is_some_and(|cancel| cancel.is_cancelled()) {
                return Err(DiskError::DiskOngoingReq);
            }
            match self
                .recover_delete_object_with_bucket_ns_lock(bucket, &object, bucket_ns_guard, context.clone())
                .await
            {
                Ok(result) => summary.add(result),
                Err(DiskError::FileCorrupt) => summary.failed += 1,
                Err(error) => return Err(error),
            }
        }
        Ok(summary)
    }

    pub(crate) async fn recover_delete_object(
        &self,
        bucket: &str,
        object: &str,
        mut context: DeleteRecoveryContext<'_>,
    ) -> Result<DeleteRecoverySummary> {
        // Lock order: caller's bucket lifecycle fence, then one exact key.
        let guard = Arc::new(
            self.acquire_write_lock_diag("recover_delete", bucket, object)
                .await
                .map_err(DiskError::other)?,
        );
        if !context.dry_run {
            let prev = context.deferred_lock_owner.take();
            context.deferred_lock_owner = Some(Arc::new((prev, guard.clone())));
        }
        let can_commit = context.can_commit;
        let fence = || can_commit() && !guard.is_lock_lost();
        context.can_commit = &fence;
        self.recover_delete_key(bucket, object, context).await
    }

    /// A missing key may skip transaction locking only after every original
    /// drive reports a complete empty inventory under the caller's write fence.
    pub(in crate::set_disk) async fn probe_prelock_empty_transactions(
        disks: &[Option<DiskStore>],
        bucket: &str,
        objects: &[(&str, bool)],
        budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
    ) -> Vec<bool> {
        if disks.is_empty() || disks.iter().any(Option::is_none) || objects.is_empty() {
            return vec![false; objects.len()];
        }
        let pages = join_all(
            disks
                .iter()
                .flatten()
                .map(|disk| probe_empty_on_drive(disk, bucket, objects, budget)),
        )
        .await;
        (0..objects.len())
            .map(|index| {
                pages
                    .iter()
                    .all(|page| page.as_ref().is_ok_and(|rows| rows.get(index) == Some(&true)))
            })
            .collect()
    }

    pub(in crate::set_disk) async fn has_no_pending_delete_recovery_transactions(
        &self,
        bucket: &str,
        object: &str,
        work_budget: Option<&crate::object_api::DeleteRecoveryWorkBudget>,
    ) -> bool {
        let disks = self.disk_inventory().await;
        if disks.len() != self.set_drive_count || disks.iter().any(Option::is_none) {
            return false;
        }
        let pages = join_all(disks.iter().flatten().map(|disk| async {
            match work_budget {
                Some(budget) => discover_bounded(disk, bucket, object, budget).await,
                None => discover(disk, bucket, Some(object)).await,
            }
        }))
        .await;
        pages.into_iter().all(|page| matches!(page, Ok(ids) if ids.is_empty()))
    }

    /// Caller retains the exact key's write lock and its lifecycle owner.
    pub(in crate::set_disk) async fn recover_delete_key(
        &self,
        bucket: &str,
        object: &str,
        mut context: DeleteRecoveryContext<'_>,
    ) -> Result<DeleteRecoverySummary> {
        async move {
        let transaction_guard = match context.transaction_guard.take() {
            Some(guard) => guard,
            None => self
                .acquire_delete_transaction_lock(bucket, object)
                .await
                .map_err(DiskError::other)?,
        };
        let outer_can_commit = context.can_commit;
        let can_commit_guard = || outer_can_commit() && !transaction_guard.is_lock_lost();
        let can_commit: &(dyn Fn() -> bool + Sync) = &can_commit_guard;
        let DeleteRecoveryContext {
            incarnation,
            work_budget,
            dry_run,
            scan_cancel: _,
            explicit_delete,
            accept_offline_committed_delete,
            classify_generation_conflicts,
            repair_marker_source,
            discard_superseded_write_backups,
            namespace_owner,
            deferred_lock_owner,
            published_hint,
            can_commit: _,
            recovery_ticket: _,
            transaction_guard: _,
            skip_fast_path: _,
            initial_fast_receipt_quorum: _,
        } = context;
        let disks = self.disk_inventory().await;
        let complete_inventory = disks.len() == self.set_drive_count && disks.iter().all(Option::is_some);
        let pages = join_all(disks.iter().flatten().map(|disk| async {
            match work_budget.as_deref() {
                Some(budget) => discover_bounded(disk, bucket, object, budget).await,
                None => discover(disk, bucket, Some(object)).await,
            }
        }))
        .await;
        let mut transactions = BTreeSet::new();
        let mut inspected = 0;
        let mut offline = !complete_inventory;
        let mut unsupported = false;
        for page in pages {
            match page {
                Ok(ids) => {
                    inspected += 1;
                    transactions.extend(ids.into_iter().map(|id| id.transaction));
                }
                Err(error) if unavailable(&error) => {
                    offline = true;
                    unsupported |= unsupported_recovery(&error);
                }
                Err(error) => return Err(error),
            }
        }
        let no_transactions_at_quorum = transactions.is_empty() && !unsupported && inspected > self.set_drive_count / 2;
        if offline {
            let write_quorum = self.set_drive_count / 2 + 1;
            if accept_offline_committed_delete
                && !unsupported
                && inspected >= write_quorum
                && !transactions.is_empty()
            {
                let mut committed = 0usize;
                let mut all_committed = true;
                let mut rejected = false;
                for transaction in &transactions {
                    let inspections = inspect(&disks, bucket, object, *transaction, work_budget.as_deref()).await;
                    if inspections
                        .iter()
                        .any(|result| matches!(result, Err(DiskError::DeleteRecoveryWorkLimit)))
                    {
                        return Err(DiskError::DeleteRecoveryWorkLimit);
                    }
                    let mut receipts = 0usize;
                    let mut uncertain = false;
                    for state in inspections {
                        match state {
                            Ok(state) => {
                                if let Some(journal) = &state.journal
                                    && incarnation.is_some_and(|expected| {
                                        journal.bucket_incarnation != Some(expected) && !journal_is_witness(journal)
                                    })
                                {
                                    rejected = true;
                                    break;
                                }
                                if receipt(state.state) {
                                    if state.commit_data_safe {
                                        receipts += 1;
                                    } else {
                                        rejected = true;
                                        break;
                                    }
                                } else {
                                    uncertain = true;
                                }
                            }
                            Err(error) if unavailable(&error) => {}
                            Err(error) => return Err(error),
                        }
                    }
                    if rejected {
                        break;
                    }
                    if receipts >= write_quorum && !uncertain {
                        committed += 1;
                    } else {
                        all_committed = false;
                        break;
                    }
                }
                if rejected {
                    return Ok(DeleteRecoverySummary {
                        discovered: transactions.len(),
                        pending: 1,
                        blocked: 1,
                        ..Default::default()
                    });
                }
                if all_committed {
                    return Ok(DeleteRecoverySummary {
                        discovered: transactions.len(),
                        committed,
                        committed_while_offline: committed,
                        ..Default::default()
                    });
                }
            }
            return Ok(DeleteRecoverySummary {
                discovered: transactions.len(),
                pending: 1,
                no_transactions_at_quorum,
                ..Default::default()
            });
        }
        if transactions.is_empty() {
            return Ok(DeleteRecoverySummary {
                no_transactions_at_quorum,
                ..Default::default()
            });
        }
        let mut summary = DeleteRecoverySummary {
            discovered: transactions.len(),
            no_transactions_at_quorum,
            ..Default::default()
        };
        let mut all_states = BTreeMap::new();
        let mut registered_evidence_hint = false;
        for transaction in transactions {
            let mut complete = Vec::with_capacity(disks.len());
            let inspections = if let Some((published_tx, published_states)) = published_hint
                && !repair_marker_source
                && !dry_run
                && published_tx == transaction
                && published_states.len() == disks.len()
                && published_states.iter().all(Result::is_ok)
            {
                published_states.to_vec()
            } else {
                inspect(&disks, bucket, object, transaction, work_budget.as_deref()).await
            };
            if inspections
                .iter()
                .any(|result| matches!(result, Err(DiskError::DeleteRecoveryWorkLimit)))
            {
                return Err(DiskError::DeleteRecoveryWorkLimit);
            }
            for state in inspections {
                match state {
                    Ok(state) => {
                        if let Some(journal) = &state.journal {
                            if incarnation.is_some_and(|expected| {
                                journal.bucket_incarnation != Some(expected) && !journal_is_witness(journal)
                            }) {
                                summary.blocked += 1;
                                return Ok(summary);
                            }
                            // Candidate UUID directories are not evidence. Only a bound, inspected
                            // journal can create a foreground hint; empty/partial scans rely on the
                            // existing raw anti-entropy obligation instead of queuing arbitrary prefixes.
                            if work_budget.is_some()
                                && !registered_evidence_hint
                                && journal.protocol_version == DELETE_RECOVERY_PROTOCOL_VERSION
                                && journal.volume == bucket
                                && journal.object == object
                                && journal.transaction == transaction
                                && matches!(
                                    state.state,
                                    DeleteRecoveryState::NewPrepared
                                        | DeleteRecoveryState::QuorumCommitted
                                        | DeleteRecoveryState::CommitFinished
                                )
                            {
                                self.ctx.delete_recovery_hints().register(
                                    crate::store::delete_recovery_runtime::DeleteRecoveryKey {
                                        pool: self.pool_index,
                                        set: self.set_index,
                                        bucket: bucket.to_owned(),
                                        object: object.to_owned(),
                                        incarnation,
                                    },
                                );
                                registered_evidence_hint = true;
                            }
                        }
                        complete.push(state);
                    }
                    Err(error) if unavailable(&error) => {
                        summary.pending += 1;
                        return Ok(summary);
                    }
                    Err(error) => return Err(error),
                }
            }
            all_states.insert(transaction, complete);
        }
        // Validate causal authority before prerequisite repair can publish metadata.
        let mut transaction_order = causal_transaction_order(&all_states)?;
        // A drive that finalized creation before the purge cannot record
        // that dependency. Check all decisions before UUID ordering can let
        // either side change the only surviving evidence.
        let deleted: HashSet<_> = all_states
            .values()
            .flatten()
            .filter(|c| receipt(c.state))
            .filter_map(|c| c.journal.as_ref())
            .flat_map(|j| j.deleted_versions.iter().copied())
            .collect();
        let source_purges: Vec<_> = all_states.values().filter_map(|copies| {
            copies.iter().filter(|c| receipt(c.state)).filter_map(|c| c.journal.as_ref())
                .find(|j| j.deleted_versions.iter().any(|id| !id.is_nil()) && j.original_versions.iter().any(|v| v.deleted))
                .cloned()
        }).collect();
        let mut deferred = DeferredDeletes::default();
        let mut conflicts = Vec::new();
        let mut retired_null_deletes = HashSet::new();
        let null_markers = if deleted.contains(&Uuid::nil()) && let Some(incarnation) = incarnation.filter(|id| !id.is_nil()) {
            all_states.values().flatten().filter(|c| receipt(c.state))
                .filter_map(|c| c.journal.as_ref()).filter_map(|j| marker_identity(j, incarnation))
                .filter(|m| m.version_id.unwrap_or_default().is_nil()).collect::<HashSet<_>>()
        } else {
            HashSet::new()
        };
        let mut finalize_first = HashSet::new();
        let mut superseded = BTreeMap::new();
        for (&transaction, copies) in &all_states {
            let Some(incarnation) = incarnation.filter(|id| !id.is_nil()) else { continue };
            // Even a fully finished creation can become adoptable again
            // if GC stops after removing just one receipt.
            let Some(creation) = receipt_journals(copies).into_iter().find(|j| !j.requests.is_empty()) else { continue };
            let Some(marker) = marker_identity(creation, incarnation) else { continue };
            let id = marker.version_id.unwrap_or_default();
            if !deleted.contains(&id) {
                continue;
            }
            let mut candidates = all_states.values().flatten().filter(|c| receipt(c.state))
                .filter_map(|c| c.journal.as_ref())
                .filter(|other| other.transaction != transaction && other.bucket_incarnation == Some(incarnation)
                    && !copies.iter().filter_map(|c| c.journal.as_ref()).any(|j| j.predecessors.contains(&other.transaction))
                    && other.deleted_versions.contains(&id)
                    && (!id.is_nil() || related_null_purge(other, transaction, &marker))).peekable();
            if candidates.peek().is_none() {
                continue;
            }
            finalize_first.insert(transaction);
            if copies.iter().all(|c| c.state == DeleteRecoveryState::CommitFinished && c.commit_data_safe) {
                continue;
            }
            if let Some(purge) = candidates.find(|j| crate::disk::superseded_marker_generation(j, transaction, &marker).is_some()) && copies.iter().all(|c| {
                if c.state == DeleteRecoveryState::Absent {
                    return true;
                }
                let Some(j) = &c.journal else { return false };
                match c.state {
                    DeleteRecoveryState::NewPrepared => (c.commit_data_safe || c.current_digest.is_none())
                        && j.matches_prepared_authority(creation)
                        && marker_identity(j, incarnation).as_ref() == Some(&marker),
                    state if receipt(state) => c.commit_data_safe
                        && (empty_witness(j) || marker_identity(j, incarnation).as_ref() == Some(&marker)),
                    _ => false,
                }
            }) {
                superseded.insert(transaction, purge.clone());
                continue;
            }
            deferred.defer(transaction, copies);
            if classify_generation_conflicts && !dry_run {
                conflicts.push(transaction);
            } else {
                summary.blocked += 1;
            }
        }
        // Undo an undecided purge before evaluating the creation it
        // obscures. This exception requires an exact rollback proof.
        let mut rollback_conflicts = HashSet::new();
        let mut prepared_disks = HashSet::new();
        let mut rollback_fence = DeferredDeletes::default();
        let rollback = prepared_marker_rollback(&all_states, incarnation);
        let rollback_first = rollback.as_ref().map(|(purge, _, _)| *purge);
        let replan_after_rollback = rollback_first.is_some() && all_states.iter().any(|(&id, group)| {
            Some(id) != rollback_first && group.iter().any(|c| c.state == DeleteRecoveryState::NewPrepared)
                && !group.iter().any(|c| receipt(c.state))
        });
        if let Some(purge) = rollback_first {
            transaction_order.sort_by_key(|id| *id != purge);
        } else if classify_generation_conflicts && !dry_run && all_states.len() > 1
            && all_states.values().flatten().any(|c| c.state == DeleteRecoveryState::NewPrepared)
            && let Some(incarnation) = incarnation {
            // An unprovable restore must not retry forever or cause adoption
            // of the obscured marker. Reinspect the preparation before parking.
            let markers = all_states.values().flatten().filter(|c| receipt(c.state))
                .filter_map(|c| c.journal.as_ref()).filter_map(|j| marker_identity(j, incarnation).map(|m| (j.transaction, m))).collect::<HashSet<_>>();
            for (&transaction, copies) in &all_states {
                if !copies.iter().any(|c| receipt(c.state))
                    && copies.iter().filter(|c| c.state == DeleteRecoveryState::NewPrepared)
                        .filter_map(|c| c.journal.as_ref()).any(|j| markers.iter().any(|(id, m)| purged_marker_generation(j, *id, m).is_some()))
                {
                    rollback_fence.defer(transaction, copies);
                    deferred.transactions.insert(transaction);
                    for (index, copy) in copies.iter().enumerate().filter(|(_, c)| c.state == DeleteRecoveryState::NewPrepared) {
                        prepared_disks.insert(index);
                        if let Some(j) = &copy.journal {
                            for (id, marker) in &markers {
                                if purged_marker_generation(j, *id, marker).is_some() {
                                    rollback_fence.transactions.insert(*id);
                                    deferred.transactions.insert(*id);
                                }
                            }
                        }
                    }
                    // Only actual sibling progress justifies retrying this
                    // rollback. Classify unchanged evidence after settlement.
                    rollback_conflicts.insert(transaction);
                    conflicts.push(transaction);
                }
            }
        }
        // A fresh authorized removal may discard safe legacy residue beside
        // certified absence receipts. Every participant must have no live metadata;
        // the receipts remain behind the key-wide barrier until all groups settle.
        let explicit_legacy_removal = explicit_delete && all_states.values().flatten().all(explicit_legacy_copy_safe);
        // This is a fresh authorized delete of an absent unversioned key,
        // rather than evidence about the outcome of a historical transaction.
        let fresh_absence_decision = explicit_delete
            && all_states.values().flatten().all(|copy| {
                copy.current_digest.is_none()
                    && match copy.state {
                        DeleteRecoveryState::Absent => true,
                        DeleteRecoveryState::NewPrepared => copy.explicit_delete_safe,
                        DeleteRecoveryState::QuorumCommitted | DeleteRecoveryState::CommitFinished => {
                            copy.journal.as_ref().is_some_and(|journal| journal.target_digest.is_none())
                        }
                        DeleteRecoveryState::LegacyAmbiguous => false,
                    }
            });
        // Receipt cleanup alone does not mutate xl.meta. Returning peers and
        // undecided preparations still need fences before and after recovery.
        let metadata_may_change = all_states.values().any(|copies| {
            !copies.iter().all(|copy| copy.state == DeleteRecoveryState::Absent)
                && copies.iter().any(|copy| {
                    copy.state == DeleteRecoveryState::NewPrepared
                        || (copy.state == DeleteRecoveryState::Absent && copy.current_digest.is_some())
                        || copy
                            .journal
                            .as_ref()
                            .is_some_and(|journal| copy.current_digest != journal.target_digest)
                })
        });
        let namespace_owner: Option<Arc<dyn Send + Sync>> = if dry_run {
            None
        } else {
            let commit_owner = namespace_owner.unwrap_or_else(|| self.ctx.begin_namespace_commit_for_bucket(bucket));
            Some(Arc::new((commit_owner, deferred_lock_owner, Arc::clone(&transaction_guard))))
        };
        if !dry_run && metadata_may_change {
            self.invalidate_get_object_metadata_cache(bucket, object).await;
        }
        // Adoption and marker rollback each need a fresh inspection. Keep
        // the receipts until ordinary recovery settles the remaining groups.
        if complete_inventory && classify_generation_conflicts
            && let Some(plan) = incarnation.and_then(|id| successor::plan(&all_states, id, self.set_drive_count))
        {
            if !dry_run {
                let result = Box::pin(plan.advance(
                    &mut all_states, &disks, bucket, can_commit,
                    RecoveryWorkScope { namespace_owner: namespace_owner.as_ref(), budget: work_budget.as_deref() },
                    &mut summary,
                )).await;
                self.invalidate_get_object_metadata_cache(bucket, object).await;
                result?;
            }
            summary.pending += 1;
            return Ok(summary);
        }
        let authorities = all_states
            .values()
            .flatten()
            .filter(|state| receipt(state.state))
            .filter_map(|state| state.journal.as_ref())
            .map(DecisionEvidence::from)
            .collect::<Vec<_>>();
        let mut mutated = false;
        // Each transaction still needs its own inspection and fingerprint. Only
        // reuse the live successor check across file-only cleanup of that key.
        let mut verified_successor = None;
        for transaction in transaction_order {
            let copies = all_states.get_mut(&transaction).ok_or(DiskError::FileCorrupt)?;
            if deferred.transactions.contains(&transaction) {
                continue;
            }
            // An overlapping history is common even for independent
            // decisions. Allow receipt-only completion before retrying the
            // rollback, without writing a target over the prepared purge.
            if rollback_fence.overlaps(copies) && !copies.iter().any(|c| c.state == DeleteRecoveryState::LegacyAmbiguous)
                && !can_finish_before_rollback(copies, &rollback_fence, &prepared_disks) {
                // Propagate causal edges, not every untouched version
                // carried in the blocked creation's original history.
                rollback_fence.transactions.insert(transaction);
                deferred.transactions.insert(transaction);
                summary.blocked += 1;
                continue;
            }
            if deferred.overlaps(copies) {
                deferred.defer(transaction, copies);
                summary.blocked += 1;
                continue;
            }
            if mutated {
                // A sibling may have restored metadata or reclaimed shared
                // evidence. Refresh fingerprints before acting on this group.
                *copies = inspect(&disks, bucket, object, transaction, work_budget.as_deref())
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>>>()?;
            }
            if copies.iter().all(|state| state.state == DeleteRecoveryState::Absent) {
                continue;
            }
            if deleted.contains(&Uuid::nil()) && let Some(id) = incarnation.filter(|id| !id.is_nil())
                && finished_null_delete(copies, id, &null_markers, &deleted) {
                if !dry_run && copies.iter().any(|c| c.state == DeleteRecoveryState::QuorumCommitted) {
                    mutated = true;
                    if settle_group(&disks, bucket, copies,
                        |c| (c.state == DeleteRecoveryState::QuorumCommitted).then_some(DeleteRecoveryAction::FinishCommit),
                        can_commit, RecoveryWorkScope { namespace_owner: namespace_owner.as_ref(), budget: work_budget.as_deref() },
                        &mut summary.removed_versions).await? {
                        summary.pending += 1;
                        deferred.defer(transaction, copies);
                        continue;
                    }
                }
                retired_null_deletes.insert(transaction);
                summary.committed += 1;
                continue;
            }
            if let Some(purge) = superseded.get(&transaction) {
                if !dry_run && copies.iter().any(|c| c.state == DeleteRecoveryState::NewPrepared) {
                    // An empty prepared drive needs the same-transaction
                    // authority to publish its local decision without TARGET.
                    let authority = receipt_journals(copies).into_iter().find(|j| !j.requests.is_empty())
                        .ok_or(DiskError::FileCorrupt)?.clone();
                    mutated = true;
                    if settle_group(
                        &disks, bucket, copies,
                        |copy| (copy.state == DeleteRecoveryState::NewPrepared).then(|| {
                            if copy.commit_data_safe {
                                DeleteRecoveryAction::PublishCommit
                            } else {
                                DeleteRecoveryAction::AdoptCommit { authority: Box::new(authority.clone()) }
                            }
                        }),
                        can_commit,
                        RecoveryWorkScope { namespace_owner: namespace_owner.as_ref(), budget: work_budget.as_deref() },
                        &mut summary.removed_versions,
                    ).await? {
                        summary.pending += 1;
                        deferred.defer(transaction, copies);
                        continue;
                    }
                }
                if !dry_run && copies.iter().any(|c| c.state == DeleteRecoveryState::QuorumCommitted) {
                    mutated = true;
                    if settle_group(
                        &disks, bucket, copies,
                        |copy| (copy.state == DeleteRecoveryState::QuorumCommitted).then(|| {
                            if copy.journal.as_ref().is_some_and(empty_witness) {
                                DeleteRecoveryAction::FinishCommit
                            } else {
                                DeleteRecoveryAction::FinishSupersededMarker { purge: Box::new(purge.clone()) }
                            }
                        }),
                        can_commit,
                        RecoveryWorkScope { namespace_owner: namespace_owner.as_ref(), budget: work_budget.as_deref() },
                        &mut summary.removed_versions,
                    ).await? {
                        summary.pending += 1;
                        deferred.defer(transaction, copies);
                        continue;
                    }
                }
                summary.committed += 1;
                continue;
            }
            if copies.iter().any(|state| state.state == DeleteRecoveryState::LegacyAmbiguous) {
                let (can_repair, can_discard) = if !explicit_legacy_removal && superseded_write_backup_group(copies) {
                    if discard_superseded_write_backups && let Some(versions) = unanimous_live_versions(copies) {
                        (
                            false,
                            verify_unprotected_successor(&disks, versions, bucket, object, &mut verified_successor).await?,
                        )
                    } else {
                        (true, false)
                    }
                } else if !explicit_legacy_removal
                    && verify_write_backup_superseded_by_committed_delete(&disks, copies, &authorities, bucket, object).await?
                {
                    (false, true)
                } else {
                    (false, false)
                };
                if explicit_legacy_removal || can_discard {
                    let reclaimed = if explicit_legacy_removal {
                        &mut summary.reclaimed
                    } else {
                        &mut summary.discarded_write_backups
                    };
                    if dry_run {
                        *reclaimed += 1;
                        continue;
                    }
                    mutated = true;
                    if settle_group(
                        &disks,
                        bucket,
                        copies,
                        |copy| {
                            (copy.state == DeleteRecoveryState::LegacyAmbiguous).then_some(DeleteRecoveryAction::DiscardLegacy)
                        },
                        can_commit,
                        RecoveryWorkScope {
                            namespace_owner: namespace_owner.as_ref(),
                            budget: work_budget.as_deref(),
                        },
                        &mut summary.removed_versions,
                    )
                    .await?
                    {
                        summary.pending += 1;
                        deferred.defer(transaction, copies);
                    } else {
                        *reclaimed += 1;
                    }
                } else {
                    summary.blocked += 1;
                    summary.legacy_ambiguous += 1;
                    if can_repair {
                        summary.superseded_write_backups += 1;
                    }
                    deferred.defer(transaction, copies);
                }
                continue;
            }
            verified_successor = None;
            // Recover each prerequisite from the current inspection. A
            // previous repair or rollback invalidates sibling fingerprints.
            if !dry_run && (repair_marker_source || classify_generation_conflicts)
                && let Some(source) = marker_source_to_repair(copies, incarnation)
                && !source.version_id.is_some_and(|id| deleted.contains(&id))
            {
                if !repair_marker_source {
                    summary.pending += 1;
                    deferred.defer(transaction, copies);
                    continue;
                }
                mutated = true;
                self.heal_delete_recovery_source(bucket, object, &source, can_commit, namespace_owner.as_ref())
                    .boxed()
                    .await?;
                *copies = inspect(&disks, bucket, object, transaction, work_budget.as_deref())
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>>>()?;
                if !can_commit() || copies.iter().any(|copy| {
                    copy.journal.as_ref().is_some_and(|j| j.bucket_incarnation != incarnation)
                }) {
                    return Err(DiskError::OutdatedXLMeta);
                }
            }
            // If a committed purge removed the exact source, apply just
            // the marker to the surviving suffix. Keep the original journal
            // identity for retries and validate both decisions on the disk.
            if !dry_run && !source_purges.is_empty()
                && partial_marker_with_purges(copies, incarnation, self.set_drive_count, None, &source_purges).is_some()
                && let Some(authority) = receipt_journals(copies).into_iter().find(|j| !j.requests.is_empty()).cloned()
                && let Some(purge) = source_purges.iter().find(|p| copies.iter().any(|c| c.state == DeleteRecoveryState::Absent
                    && matches_purged_source(&authority, p, &c.current_versions))) {
                mutated = true;
                if settle_group(&disks, bucket, copies,
                    |c| (c.state == DeleteRecoveryState::Absent && matches_purged_source(&authority, purge, &c.current_versions))
                        .then(|| DeleteRecoveryAction::AdoptMarkerAfterPurge { authority: Box::new(authority.clone()), purge: Box::new(purge.clone()) }),
                    can_commit, RecoveryWorkScope { namespace_owner: namespace_owner.as_ref(), budget: work_budget.as_deref() },
                    &mut summary.removed_versions).await? {
                    summary.pending += 1;
                    deferred.defer(transaction, copies);
                    continue;
                }
            }
            let restored = rollback.as_ref().filter(|(_, creation, _)| *creation == transaction && summary.rolled_back > 0)
                .map(|(_, _, marker)| marker);
            // A rolled-back purge may have restored a PUT, not a marker.
            // Its bytes belong to normal object healing. Never adopt the
            // older marker on an untouched drive, even after a restart.
            let newer_put = newer_null_put(copies, incarnation);
            if restored.is_some_and(|v| !v.deleted) && newer_put.is_none() {
                deferred.defer(transaction, copies);
                if classify_generation_conflicts && !dry_run {
                    conflicts.push(transaction);
                } else {
                    summary.blocked += 1;
                }
                continue;
            }
            let marker = partial_marker_with_purges(copies, incarnation, self.set_drive_count, restored, &source_purges);
            let survivors = null_marker_purge(copies, incarnation).map(|j| {
                j.original_versions.iter().filter(|v| !j.deleted_versions.contains(&v.version_id.unwrap_or_default())).cloned().collect::<Vec<_>>()
            });
            let already_applied = |copy: &DeleteRecoveryInspection| copy.state == DeleteRecoveryState::Absent
                && (newer_put.is_some() || marker.as_ref().is_some_and(|expected| copy.current_versions.contains(expected))
                    || survivors.as_ref().is_some_and(|versions| copy.current_digest.is_none() || versions == &copy.current_versions));
            let receipts = receipt_journals(copies);
            let authority = receipts.iter().copied().max_by_key(|journal| receipt_rank(journal));
            let finished =
                |copy: &DeleteRecoveryInspection| already_applied(copy) || (copy.state == DeleteRecoveryState::CommitFinished && copy.commit_data_safe);
            if authority.is_some() && copies.iter().all(finished) {
                // Neither settlement phase writes. The sibling inspections
                // remain valid under the same key fence.
                summary.committed += 1;
                continue;
            }
            let prepared = copies.iter().find_map(|state| state.journal.as_ref());
            let can_finish = authority.is_some()
                || fresh_absence_decision
                || prepared
                    .filter(|journal| !journal.deleted_versions.is_empty())
                    .is_some_and(|journal| {
                        authorities.iter().any(|authority| {
                            journal.deleted_versions.iter().all(|version| {
                                authority.deleted_versions.contains(version)
                                    && (!version.is_nil()
                                        || journal
                                            .original_versions
                                            .iter()
                                            .filter(|source| source.version_id.is_none_or(|id| id.is_nil()))
                                            .all(|source| authority.original_null_versions.contains(source))
                                        || (authority.predecessors.contains(&journal.transaction)
                                            && journal.target_digest.is_none()
                                            && authority.target_absent
                                            && copies.iter().all(|copy| {
                                                copy.current_digest.is_none()
                                                    || copy.current_versions == journal.original_versions
                                            })))
                            })
                        })
                    });
            if can_finish {
                let certified_same_transaction = authority.is_some();
                let reference = authority.or(prepared).ok_or(DiskError::FileCorrupt)?;
                let classify = classify_generation_conflicts && !dry_run && certified_same_transaction;
                let foreign_survivors = survivors.is_some() && copies.iter().any(|copy| {
                    copy.state == DeleteRecoveryState::Absent && !already_applied(copy)
                        && copy.current_versions.iter().all(|v| v.version_id.is_some_and(|id| !id.is_nil()))
                        && !receipts.iter().any(|j| j.requests.len() > 1 && j.matches_adoption_source(&copy.current_versions))
                });
                if classify && newer_put.is_none() && (foreign_survivors || has_versioned_conflict(copies, incarnation, marker.as_ref())
                    || (marker.is_none() && has_conflicting_null_generation(copies, &receipts, reference)))
                {
                    conflicts.push(transaction);
                    deferred.defer(transaction, copies);
                    continue;
                }
                if dry_run {
                    if copies.iter().any(|copy| {
                        let copy_authority = select_adoption_authority(&receipts, copy, reference);
                        if certified_same_transaction
                            && copy.state == DeleteRecoveryState::NewPrepared
                            && copy.current_digest.is_none()
                            && !copy.commit_data_safe
                        {
                            copy.journal
                                .as_ref()
                                .is_none_or(|local| !local.matches_prepared_authority(copy_authority))
                        } else if copy.state == DeleteRecoveryState::Absent {
                            !already_applied(copy) && copy.current_digest.is_some() && !copy_authority.matches_adoption_source(&copy.current_versions)
                        } else {
                            !copy.commit_data_safe
                        }
                    }) {
                        summary.blocked += 1;
                    } else {
                        summary.committed += 1;
                    }
                    continue;
                }
                let needs_adoption = |copy: &DeleteRecoveryInspection| {
                    (copy.state == DeleteRecoveryState::Absent && !already_applied(copy))
                        || (certified_same_transaction
                            && copy.state == DeleteRecoveryState::NewPrepared
                            && copy.current_digest.is_none()
                            && !copy.commit_data_safe)
                };
                let any_adoption = copies.iter().any(needs_adoption);
                let adoption_receipts: Vec<DeleteRecoveryJournal> = if any_adoption {
                    receipts.iter().map(|journal| (*journal).clone()).collect()
                } else {
                    Vec::new()
                };
                let adoption_fallback = any_adoption.then(|| reference.clone());
                let adoption_receipt_refs: Vec<&DeleteRecoveryJournal> = adoption_receipts.iter().collect();
                mutated = true;
                let mut pending = settle_group(
                    &disks,
                    bucket,
                    copies,
                    |copy| {
                        if already_applied(copy) || (receipt(copy.state) && copy.commit_data_safe) {
                            return None;
                        }
                        Some(match adoption_fallback.as_ref().filter(|_| needs_adoption(copy)) {
                            Some(fallback) => {
                                let copy_authority = select_adoption_authority(&adoption_receipt_refs, copy, fallback);
                                DeleteRecoveryAction::AdoptCommit {
                                    authority: Box::new(copy_authority.clone()),
                                }
                            }
                            None => DeleteRecoveryAction::PublishCommit,
                        })
                    },
                    can_commit,
                    RecoveryWorkScope {
                        namespace_owner: namespace_owner.as_ref(),
                        budget: work_budget.as_deref(),
                    },
                    &mut summary.removed_versions,
                )
                .await?;
                if !pending {
                    pending = settle_group(
                        &disks,
                        bucket,
                        copies,
                        |copy| (!finished(copy)).then(|| {
                            if let Some(successor) = &newer_put
                                && copy.journal.as_ref().is_some_and(|j| !empty_witness(j) && copy.current_digest == j.original_digest)
                            {
                                DeleteRecoveryAction::FinishReplacedMarker { successor: successor.clone() }
                            } else {
                                DeleteRecoveryAction::FinishCommit
                            }
                        }),
                        can_commit,
                        RecoveryWorkScope {
                            namespace_owner: namespace_owner.as_ref(),
                            budget: work_budget.as_deref(),
                        },
                        &mut summary.removed_versions,
                    )
                    .await?;
                }
                if pending {
                    summary.pending += 1;
                    deferred.defer(transaction, copies);
                } else {
                    summary.committed += 1;
                }
            } else {
                // A sibling decision or foreign generation can supersede this
                // snapshot. Never guess by restoring the whole old backup.
                let conflicts_with_decision = rollback_first != Some(transaction)
                    && !authorities.is_empty()
                    && !prepared.is_some_and(|journal| {
                        copies
                            .iter()
                            .filter(|copy| copy.current_versions == journal.original_versions)
                            .count()
                            > self.set_drive_count / 2
                    })
                    && !authorities.iter().all(|authority| {
                        copies
                            .iter()
                            .filter_map(|copy| copy.journal.as_ref())
                            .any(|journal| journal.predecessors.contains(&authority.transaction))
                    });
                if conflicts_with_decision
                    || copies
                        .iter()
                        .any(|state| state.state != DeleteRecoveryState::Absent && !state.rollback_data_complete)
                {
                    summary.blocked += 1;
                    deferred.defer(transaction, copies);
                    continue;
                }
                let originals = copies
                    .iter()
                    .filter_map(|state| state.journal.as_ref())
                    .flat_map(|journal| journal.original_versions.iter())
                    .collect::<HashSet<_>>();
                if rollback_first != Some(transaction) && copies.iter().any(|state| {
                    state.state == DeleteRecoveryState::Absent
                        && state.current_versions.iter().any(|version| !originals.contains(version))
                        && !copies.iter().filter_map(|copy| copy.journal.as_ref()).any(|journal| journal.original_digest.is_some() && journal.matches_split_peer(&state.current_versions))
                }) {
                    summary.blocked += 1;
                    deferred.defer(transaction, copies);
                    continue;
                }
                if dry_run {
                    summary.rolled_back += 1;
                    continue;
                }
                mutated = true;
                if settle_group(
                    &disks,
                    bucket,
                    copies,
                    |copy| (copy.state == DeleteRecoveryState::NewPrepared).then_some(DeleteRecoveryAction::Rollback),
                    can_commit,
                    RecoveryWorkScope {
                        namespace_owner: namespace_owner.as_ref(),
                        budget: work_budget.as_deref(),
                    },
                    &mut summary.removed_versions,
                )
                .await?
                {
                    summary.pending += 1;
                    deferred.defer(transaction, copies);
                } else {
                    summary.rolled_back += 1;
                }
                if replan_after_rollback && rollback_first == Some(transaction) {
                    // A second preparation may now be the outermost change.
                    // Rebuild its proof before any marker can be adopted.
                    summary.pending = summary.pending.max(1);
                    deferred.transactions.insert(transaction);
                    break;
                }
            }
        }
        // A conflict prevents key-wide GC, but other transactions can still
        // settle. Confirm the conflicting evidence after those settlements.
        conflicts.sort_by_key(|id| rollback_conflicts.contains(id));
        for transaction in conflicts {
            if rollback_conflicts.contains(&transaction) && summary.legacy_ambiguous > 0 {
                continue;
            }
            // Rollback eligibility depends on the entire key, including
            // siblings whose settlement leaves this fingerprint unchanged.
            if mutated && rollback_conflicts.contains(&transaction) {
                summary.pending += 1;
                continue;
            }
            let previous = all_states.get(&transaction).ok_or(DiskError::FileCorrupt)?;
            let fresh = inspect(&disks, bucket, object, transaction, work_budget.as_deref())
                .await.into_iter().collect::<Result<Vec<_>>>()?;
            if !can_commit() {
                return Err(DiskError::OutdatedXLMeta);
            }
            if fresh != *previous {
                // Finishing a sibling can change directory fingerprints without
                // changing this decision. Never park on a stale generation.
                if !mutated || fresh.len() != previous.len() || fresh.iter().zip(previous).any(|(now, old)|
                    now.current_digest != old.current_digest
                        || now.current_versions != old.current_versions
                        || now.state != old.state
                        || now.commit_data_safe != old.commit_data_safe
                        || now.journal != old.journal
                ) {
                    summary.pending += 1;
                    continue;
                }
                let confirmed = inspect(&disks, bucket, object, transaction, work_budget.as_deref())
                    .await.into_iter().collect::<Result<Vec<_>>>()?;
                if !can_commit() || confirmed != fresh {
                    return Err(DiskError::OutdatedXLMeta);
                }
            }
            summary.blocked += 1;
            summary.conflicting_transaction.get_or_insert(transaction);
        }
        if deferred.transactions.is_empty() && !dry_run {
            // GC is a key-wide barrier: every predecessor must have settled
            // before the last surviving commit witness can disappear.
            let mut settled = Vec::with_capacity(all_states.len());
            if all_states.len() == 1 {
                let copies = all_states.into_values().next().ok_or(DiskError::FileCorrupt)?;
                if copies
                    .iter()
                    .any(|state| !matches!(state.state, DeleteRecoveryState::Absent | DeleteRecoveryState::CommitFinished))
                {
                    summary.pending += 1;
                    return Ok(summary);
                }
                settled.push(copies);
            } else {
                for transaction in all_states.keys() {
                    let fresh = inspect(&disks, bucket, object, *transaction, work_budget.as_deref()).await;
                    if fresh.iter().any(|state| !matches!(state, Ok(state) if matches!(state.state, DeleteRecoveryState::Absent | DeleteRecoveryState::CommitFinished))) {
                        summary.pending += 1;
                        return Ok(summary);
                    }
                    settled.push(fresh.into_iter().collect::<Result<Vec<_>>>()?);
                }
            }
            // A crash during GC must never leave an old creation behind
            // after removing the last proof of its purge.
            settled.sort_by_key(|copies| {
                let id = copies[0].id.transaction;
                (!retired_null_deletes.contains(&id), !finalize_first.contains(&id))
            });
            for (index, mut copies) in settled.into_iter().enumerate() {
                if index > 0 {
                    copies = inspect(&disks, bucket, object, copies[0].id.transaction, work_budget.as_deref())
                        .await
                        .into_iter()
                        .collect::<Result<Vec<_>>>()?;
                    if copies
                        .iter()
                        .any(|copy| !matches!(copy.state, DeleteRecoveryState::Absent | DeleteRecoveryState::CommitFinished))
                    {
                        summary.pending += 1;
                        return Ok(summary);
                    }
                }
                #[cfg(test)]
                test_hooks::run_before_gc_finalize(bucket, object).await;
                if settle_group(
                    &disks,
                    bucket,
                    &mut copies,
                    |copy| (copy.state == DeleteRecoveryState::CommitFinished).then_some(DeleteRecoveryAction::FinalizeCommit),
                    can_commit,
                    RecoveryWorkScope {
                        namespace_owner: namespace_owner.as_ref(),
                        budget: work_budget.as_deref(),
                    },
                    &mut summary.removed_versions,
                )
                .await?
                {
                    summary.pending += 1;
                    break;
                }
            }
        }

        if !dry_run && metadata_may_change {
            self.invalidate_get_object_metadata_cache(bucket, object).await;
        }
        Ok(summary)
        }
        .boxed()
        .await
    }
}

// A later PUT must be visible on a quorum. A lagging disk must never
// receive the old TARGET, even after the purge journal has been removed.
fn newer_null_put(copies: &[DeleteRecoveryInspection], incarnation: Option<Uuid>) -> Option<DeleteRecoveryVersionIdentity> {
    let incarnation = incarnation.filter(|id| !id.is_nil())?;
    let authority = copies
        .iter()
        .filter(|c| receipt(c.state))
        .filter_map(|c| c.journal.as_ref())
        .find(|j| !j.requests.is_empty())?;
    let marker = marker_identity(authority, incarnation)?;
    if !marker.version_id.unwrap_or_default().is_nil() {
        return None;
    }
    // Vote only on whether the marker is obsolete. Different later PUTs
    // are not votes for one object. Healing still has to select its bytes.
    let mut newer = 0;
    let mut witness = None;
    for c in copies {
        if c.state != DeleteRecoveryState::Absent {
            let j = c.journal.as_ref()?;
            let same_marker = marker_identity(j, incarnation).as_ref() == Some(&marker);
            match c.state {
                DeleteRecoveryState::NewPrepared
                    if same_marker
                        && j.matches_prepared_authority(authority)
                        && (c.commit_data_safe || c.current_digest.is_none()) => {}
                state if receipt(state) && c.commit_data_safe && (empty_witness(j) || same_marker) => {}
                _ => return None,
            }
        }
        let mut slots = c
            .current_versions
            .iter()
            .filter(|v| v.version_id.unwrap_or_default().is_nil());
        if let Some(v) = slots.next()
            && slots.next().is_none()
            && !v.deleted
            && matches!((v.mod_time, marker.mod_time), (Some(next), Some(old)) if next > old)
        {
            newer += 1;
            witness.get_or_insert(v);
        }
    }
    witness.filter(|_| newer > copies.len() / 2).cloned()
}

/// A finalized disk needs no adoption if it has exactly the certified
/// marker. Peers still at their original metadata must publish and finish
/// through the normal journal protocol. A finished purge is not a source.
fn partial_marker(
    copies: &[DeleteRecoveryInspection],
    incarnation: Option<Uuid>,
    expected_drives: usize,
    restored: Option<&DeleteRecoveryVersionIdentity>,
) -> Option<DeleteRecoveryVersionIdentity> {
    partial_marker_with_purges(copies, incarnation, expected_drives, restored, &[])
}

fn partial_marker_with_purges(
    copies: &[DeleteRecoveryInspection],
    incarnation: Option<Uuid>,
    expected_drives: usize,
    restored: Option<&DeleteRecoveryVersionIdentity>,
    purges: &[DeleteRecoveryJournal],
) -> Option<DeleteRecoveryVersionIdentity> {
    if restored.is_some_and(|v| !v.deleted) {
        return None;
    }
    let incarnation = incarnation.filter(|id| !id.is_nil())?;
    if copies.len() != expected_drives || !copies.iter().any(|copy| copy.state == DeleteRecoveryState::Absent) {
        return None;
    }
    let authority = copies
        .iter()
        .filter(|copy| receipt(copy.state))
        .filter_map(|copy| copy.journal.as_ref())
        .filter(|j| !j.requests.is_empty())
        .max_by_key(|j| j.target_digest.is_some())?;
    let created = marker_identity(authority, incarnation)?;
    let expected = restored.unwrap_or(&created);
    let marker_id = expected.version_id.unwrap_or_default();
    copies
        .iter()
        .all(|copy| {
            let mut markers = copy
                .current_versions
                .iter()
                .filter(|v| v.version_id.unwrap_or_default() == marker_id);
            let present = match markers.next() {
                Some(marker) if marker == expected && markers.next().is_none() && copy.current_digest.is_some() => true,
                Some(source)
                    if marker_id.is_nil()
                        && !source.deleted
                        && markers.next().is_none()
                        && authority.deleted_versions == [Uuid::nil()]
                        && authority.matches_adoption_source(&copy.current_versions) =>
                {
                    false
                }
                Some(_) => return false,
                None => false,
            };
            if copy.state == DeleteRecoveryState::Absent {
                return copy.journal.is_none();
            }
            let Some(local) = &copy.journal else { return false };
            if local.requests.is_empty() {
                return receipt(copy.state)
                    && copy.commit_data_safe
                    && local.original_digest.is_none()
                    && local.target_digest.is_none()
                    && local.data_dirs.is_empty()
                    && copy.current_digest.is_none();
            }
            if !copy.commit_data_safe
                || !local.matches_prepared_authority(authority)
                || marker_identity(local, incarnation).as_ref() != Some(&created)
            {
                return false;
            }
            match copy.state {
                DeleteRecoveryState::CommitFinished => {
                    if local.target_digest.is_none() {
                        local.original_digest.is_none() && (present || copy.current_digest.is_none())
                    } else {
                        present
                    }
                }
                DeleteRecoveryState::QuorumCommitted | DeleteRecoveryState::NewPrepared => {
                    if local.target_digest.is_none() {
                        return local.original_digest.is_none() && copy.current_digest.is_none();
                    }
                    if copy.current_digest == local.original_digest {
                        // AdoptMarkerAfterPurge retains the original receipt
                        // history, but its local backup is the surviving suffix.
                        !present
                            && (copy.current_versions == local.original_versions
                                || purges
                                    .iter()
                                    .any(|purge| matches_purged_source(local, purge, &copy.current_versions)))
                    } else {
                        present
                    }
                }
                _ => false,
            }
        })
        .then(|| expected.clone())
}

// A missing marker is only one part of a batch. The remaining UUIDs
// still have to be removed unless the entire survivor list matches.
fn null_marker_purge(copies: &[DeleteRecoveryInspection], incarnation: Option<Uuid>) -> Option<&DeleteRecoveryJournal> {
    let incarnation = incarnation.filter(|id| !id.is_nil())?;
    receipt_journals(copies)
        .into_iter()
        .find(|j| j.bucket_incarnation == Some(incarnation) && j.purges_null_marker())
}

fn empty_witness(j: &DeleteRecoveryJournal) -> bool {
    j.requests.is_empty() && j.original_digest.is_none() && j.target_digest.is_none() && j.data_dirs.is_empty()
}

// A finished delete cannot be adopted over a later null generation.
// Retire it only when each surviving history is accounted for, including
// a missing slot on a drive still preparing the next marker.
fn finished_null_delete(
    copies: &[DeleteRecoveryInspection],
    incarnation: Uuid,
    markers: &HashSet<DeleteRecoveryVersionIdentity>,
    deleted: &HashSet<Uuid>,
) -> bool {
    let Some(source) = copies
        .iter()
        .filter(|c| receipt(c.state))
        .filter_map(|c| c.journal.as_ref())
        .filter(|j| j.bucket_incarnation == Some(incarnation) && !j.requests.is_empty())
        .max_by_key(|j| receipt_rank(j))
    else {
        return false;
    };
    let [request] = source.requests.as_slice() else { return false };
    let Some(old) = source
        .original_versions
        .iter()
        .find(|v| v.version_id.unwrap_or_default().is_nil())
    else {
        return false;
    };
    if old.deleted && source.split_marker_dir().is_none() {
        return false;
    }
    if request.deleted
        || request.mark_deleted
        || request.tier_free_version()
        || !request.version_id.unwrap_or_default().is_nil()
        || source.deleted_versions != [Uuid::nil()]
    {
        return false;
    }
    // Split requests retain the marker time even after its own receipt is collected.
    let floor = if rustfs_utils::http::metadata_compat::contains_key_str(&request.metadata, crate::disk::SPLIT_DELETE_PROOF) {
        let Some(marker_time) = request.mod_time else { return false };
        old.mod_time.max(Some(marker_time))
    } else {
        old.mod_time
    };
    // Without a marker decision, require a unanimous newer object.
    // A foreign version on one returning member is not a successor proof.
    if markers.is_empty()
        && !unanimous_live_versions(copies).is_some_and(|versions| {
            versions.iter().any(|v| {
                !v.deleted
                    && !source.original_versions.contains(v)
                    && matches!((v.mod_time, floor), (Some(new), Some(previous)) if new > previous)
            })
        })
    {
        return false;
    }
    copies.iter().all(|c| {
        let mut slots = c
            .current_versions
            .iter()
            .filter(|v| v.version_id.unwrap_or_default().is_nil());
        let safe = match slots.next() {
            None => true,
            Some(v) => {
                slots.next().is_none()
                    && (markers.contains(v) || matches!((v.mod_time, floor), (Some(new), Some(previous)) if new > previous))
            }
        };
        let retained = |v: &&DeleteRecoveryVersionIdentity| v.version_id.is_some_and(|id| !id.is_nil() && !deleted.contains(&id));
        let survivors = source.original_versions.iter().filter(retained);
        let live = c.current_versions.iter().filter(retained);
        safe && live.rev().take(survivors.clone().count()).eq(survivors.rev())
            && (c.state == DeleteRecoveryState::Absent
                || (receipt(c.state)
                    && c.commit_data_safe
                    && c.journal.as_ref().is_some_and(|j| {
                        (empty_witness(j)
                            && j.bucket_incarnation.is_none_or(|id| id == incarnation)
                            && j.original_versions.is_empty()
                            && j.deleted_versions.is_empty()
                            && j.data_dirs.is_empty())
                            || (j.bucket_incarnation == Some(incarnation) && j.matches_prepared_authority(source))
                    })))
    })
}

// A null ID is reused. A prior object's deletion alone says nothing
// about this marker, even if a drive has already lost its predecessor edge.
fn related_null_purge(other: &DeleteRecoveryJournal, transaction: Uuid, marker: &DeleteRecoveryVersionIdentity) -> bool {
    other.original_versions.iter().any(|v| {
        v.deleted
            && v.version_id.unwrap_or_default().is_nil()
            && (v.mod_time == marker.mod_time || other.predecessors.contains(&transaction))
            || v.version_id.unwrap_or_default().is_nil()
                && matches!((v.mod_time, marker.mod_time), (Some(next), Some(previous)) if next > previous)
    })
}

// A prepared purge can obscure a committed creation even when finalization
// removed the predecessor edge. Match by generation, independently of UUID
// ordering. Finished siblings are harmless only if rollback cannot restore
// a version they deleted or discard a marker they created.
fn prepared_marker_rollback(
    states: &BTreeMap<Uuid, Vec<DeleteRecoveryInspection>>,
    incarnation: Option<Uuid>,
) -> Option<(Uuid, Uuid, DeleteRecoveryVersionIdentity)> {
    let incarnation = incarnation.filter(|id| !id.is_nil())?;
    let mut undecided = states.values().filter(|copies| {
        copies.iter().any(|c| c.state == DeleteRecoveryState::NewPrepared) && !copies.iter().any(|c| receipt(c.state))
    });
    let multiple = undecided.clone().nth(1).is_some();
    undecided.find_map(|purge| {
        states.iter().find_map(|(&creation_id, creation)| {
            let (transaction, removed) = rollback_pair(creation, purge, incarnation, states.len() > 2)?;
            let purged = purge.iter().find_map(|c| c.journal.as_ref())?;
            let original = &purged.original_versions;
            let siblings = states.iter().filter(|&(&id, _)| id != creation_id && id != transaction);
            // Prefer finishing independent receipts first. If that could publish
            // over a prepared drive, undo the purge first, still requiring that
            // the restored history respects every sibling decision.
            let restore_first = siblings.clone().any(|(_, group)| {
                group.iter().zip(purge).any(|(c, p)| {
                    p.state == DeleteRecoveryState::NewPrepared
                        && (c.state == DeleteRecoveryState::Absent
                            || (c.state == DeleteRecoveryState::QuorumCommitted
                                && c.journal.as_ref().is_some_and(|j| j.original_digest == c.current_digest)))
                })
            });
            // Only the purge's own targets are restored. A sibling's
            // source may still be live on a lagging disk. Check every
            // restored generation against the other decisions.
            if (multiple
                || restore_first
                || witnessed_marker_batch(purge, purged)
                || purge
                    .iter()
                    .filter_map(|c| c.journal.as_ref())
                    .any(|j| j.original_versions != *original))
                && purge
                    .iter()
                    .filter_map(|c| c.journal.as_ref())
                    .all(|j| j.original_versions.contains(removed))
                && siblings.clone().flat_map(|(_, group)| group).all(|c| {
                    c.state == DeleteRecoveryState::Absent
                        || c.journal.as_ref().is_some_and(|j| {
                            !j.predecessors.contains(&transaction)
                                && (c.state == DeleteRecoveryState::NewPrepared
                                    || (receipt(c.state)
                                        && c.commit_data_safe
                                        && !original.iter().any(|v| {
                                            let id = v.version_id.unwrap_or_default();
                                            purged.deleted_versions.contains(&id)
                                                && j.deleted_versions.contains(&id)
                                                && (!id.is_nil() || j.original_versions.contains(v))
                                        })))
                        })
                })
            {
                return Some((transaction, creation_id, removed.clone()));
            }
            if multiple {
                return None;
            }
            siblings
                .flat_map(|(_, group)| group)
                .all(|c| {
                    c.state == DeleteRecoveryState::Absent
                        || ((c.state == DeleteRecoveryState::CommitFinished || (restore_first && receipt(c.state)))
                            && c.commit_data_safe
                            && c.journal.as_ref().is_some_and(|j| {
                                !j.predecessors.contains(&transaction)
                                    && !original.iter().any(|v| {
                                        let id = v.version_id.unwrap_or_default();
                                        j.deleted_versions.contains(&id) && (!id.is_nil() || j.original_versions.contains(v))
                                    })
                                    && (!j.requests.iter().any(|r| r.mark_deleted)
                                        || marker_identity(j, incarnation).is_some_and(|m| original.contains(&m)))
                            }))
                })
                .then(|| (transaction, creation_id, removed.clone()))
        })
    })
}

// A disjoint, committed purge may already have removed the payload and
// older markers. Allow the sibling checks above to consider an undecided
// marker-only batch when an untouched drive still has the exact history.
// rollback_pair verifies the preparation, rollback bytes and generation.
fn witnessed_marker_batch(copies: &[DeleteRecoveryInspection], prepared: &DeleteRecoveryJournal) -> bool {
    let original = &prepared.original_versions;
    original.len() > 1
        && original.len() == prepared.deleted_versions.len()
        && original.iter().all(|v| {
            v.deleted
                && v.version_id
                    .is_some_and(|id| !id.is_nil() && prepared.deleted_versions.contains(&id))
        })
        && copies.iter().any(|c| c.state == DeleteRecoveryState::Absent)
        && copies.iter().all(|c| match c.state {
            DeleteRecoveryState::NewPrepared => c.journal.as_ref().is_some_and(|j| {
                j.original_versions == *original
                    && j.data_dirs.is_empty()
                    && j.target_digest.is_none()
                    && (c.current_digest.is_none() || c.current_digest == j.original_digest)
            }),
            DeleteRecoveryState::Absent => c.current_versions == *original,
            _ => false,
        })
}

fn rollback_pair<'a>(
    creation: &[DeleteRecoveryInspection],
    purge: &'a [DeleteRecoveryInspection],
    incarnation: Uuid,
    has_siblings: bool,
) -> Option<(Uuid, &'a DeleteRecoveryVersionIdentity)> {
    let authority = receipt_journals(creation).into_iter().find(|j| j.target_digest.is_some())?;
    let marker = marker_identity(authority, incarnation)?;
    let (prepared, removed) = purge
        .iter()
        .filter_map(|c| c.journal.as_ref())
        .find_map(|j| purged_marker_generation(j, authority.transaction, &marker).map(|m| (j, m)))?;
    let original = &prepared.original_versions;
    if prepared
        .requests
        .iter()
        .any(|r| r.mark_deleted || r.deleted || r.tier_free_version())
        || !creation.iter().all(|c| {
            c.state == DeleteRecoveryState::Absent
                || ((receipt(c.state) || c.state == DeleteRecoveryState::NewPrepared)
                    && (c.commit_data_safe || c.current_digest.is_none())
                    && c.journal.as_ref().is_some_and(|j| {
                        !j.predecessors.contains(&prepared.transaction)
                            && ((receipt(c.state) && empty_witness(j))
                                || (j.matches_prepared_authority(authority)
                                    && marker_identity(j, incarnation).as_ref() == Some(&marker)))
                    }))
        })
    {
        return None;
    }
    purge
        .iter()
        .all(|c| match c.state {
            DeleteRecoveryState::Absent => {
                (!removed.deleted
                    && purge.iter().filter(|p| p.state == DeleteRecoveryState::NewPrepared).count() > purge.len() / 2)
                    || c.current_versions.iter().all(|v| original.contains(v))
                    || c.current_versions.ends_with(original)
                    || (authority.deleted_versions == [Uuid::nil()] && authority.original_versions == c.current_versions)
            }
            DeleteRecoveryState::NewPrepared => {
                c.rollback_data_complete
                    && c.journal.as_ref().is_some_and(|j| {
                        j.bucket_incarnation == Some(incarnation)
                            && (j.original_versions == *original
                                || (has_siblings
                                    && j.original_versions.contains(removed)
                                    && (c.current_digest == j.original_digest
                                        || j.original_versions
                                            .iter()
                                            .filter(|v| !j.deleted_versions.contains(&v.version_id.unwrap_or_default()))
                                            .eq(&c.current_versions))))
                            && j.matches_prepared_authority(prepared)
                    })
            }
            _ => false,
        })
        .then_some((prepared.transaction, removed))
}

// A lagging member may have the complete older suffix of a marker creation's
// live source. Repair that source before applying the original strict matcher.
fn marker_source_to_repair(
    copies: &[DeleteRecoveryInspection],
    incarnation: Option<Uuid>,
) -> Option<crate::disk::DeleteRecoveryVersionIdentity> {
    let expected = incarnation.filter(|id| !id.is_nil())?;
    let authority = copies
        .iter()
        .filter(|copy| receipt(copy.state))
        .filter_map(|copy| copy.journal.as_ref())
        .find(|j| j.target_digest.is_some())?;
    let source = authority.original_versions.first()?;
    let request = authority.requests.first()?;
    if authority.bucket_incarnation != Some(expected)
        || authority.requests.len() != 1
        || !request.deleted
        || !request.mark_deleted
        || request.version_id.is_none_or(|id| id.is_nil())
        || authority
            .original_versions
            .iter()
            .any(|version| version.version_id == request.version_id)
        || !authority.deleted_versions.is_empty()
        || !authority.data_dirs.is_empty()
        || authority.target_digest.is_none()
        || source.version_id.is_none_or(|id| id.is_nil())
        || source.deleted
    {
        return None;
    }
    let marker = partial_marker(copies, incarnation, copies.len(), None)?;
    let mut missing_source = false;
    for copy in copies {
        match copy.state {
            DeleteRecoveryState::NewPrepared | DeleteRecoveryState::QuorumCommitted | DeleteRecoveryState::CommitFinished => {
                let journal = copy.journal.as_ref()?;
                if journal.requests.is_empty() && copy.current_digest.is_none() {
                    continue;
                }
                if journal.bucket_incarnation != Some(expected)
                    || journal.original_versions != authority.original_versions
                    || !journal.matches_prepared_authority(authority)
                    || (copy.current_digest != journal.target_digest
                        && copy.current_digest != journal.original_digest
                        && !copy.current_versions.contains(source))
                {
                    return None;
                }
            }
            DeleteRecoveryState::Absent => {
                copy.current_digest?;
                if copy.current_versions.contains(&marker) {
                    continue;
                }
                if copy.journal.is_some()
                    || copy.current_versions.is_empty()
                    || !authority.original_versions.ends_with(&copy.current_versions)
                {
                    return None;
                }
                missing_source |= copy.current_versions.first() != Some(source);
            }
            _ => return None,
        }
    }
    missing_source.then(|| source.clone())
}

/// Only a single null version may contribute to an explicit absence delete.
/// The shallow header selects the version on mutation, while the body owns
/// the object protection and layout. Both must agree.
pub(in crate::set_disk) fn historical_null_version(
    raw: &[u8],
    bucket: &str,
    object: &str,
    incarnation: Uuid,
) -> Option<rustfs_filemeta::FileInfo> {
    use rustfs_filemeta::{FileMeta, VersionType};
    let (meta, _) = FileMeta::load_with_borrowed_inline_data(raw).ok()?;
    let [version] = meta.versions.as_slice() else { return None };
    let info = version.into_fileinfo(bucket, object, true).ok()?;
    info.validate_for_metadata_read().ok()?;
    if version.header.version_id != Some(Uuid::nil())
        || version.header.free_version()
        || info.version_id.is_some_and(|id| !id.is_nil())
        || info.mod_time.is_none()
        || info.mod_time != version.header.mod_time
        || info.tier_free_version()
        || info.transition_version.is_some()
        || info.transition_version_id.is_some()
        || info.transition_version_state != Default::default()
        || !info.replication_status().is_empty()
        || !info.delete_marker_replication_status().is_empty()
        || !info.version_purge_status().is_empty()
    {
        return None;
    }
    let safe = match version.header.version_type {
        VersionType::Object => is_unprotected_null_object(&info) && matches!(info.parts.as_slice(), [part] if part.number == 1),
        VersionType::Delete => {
            info.is_canonical_delete_marker()
                && info.delete_marker_incarnation() == Some(incarnation)
                && !crate::disk::has_object_lock_metadata(&info)
                && info.transition_status.is_empty()
                && info.transition_tier.is_empty()
                && info.transitioned_objname.is_empty()
        }
        _ => false,
    };
    safe.then_some(info)
}

#[derive(Default)]
struct HistoricalReplica {
    current: Option<rustfs_filemeta::FileInfo>,
    backup: Option<(Uuid, rustfs_filemeta::FileInfo)>,
    data_dir: Option<Uuid>,
}

/// Bound the exceptional path to xl.meta and at most one canonical UUID
/// directory containing either part.1 or a bare rollback backup. In particular
/// no prepare, receipt, overwrite proof, or sibling transaction may be hidden
/// by discovery's normal filtering of live write backups.
async fn historical_replica(
    disk: &DiskStore,
    bucket: &str,
    object: &str,
    incarnation: Uuid,
    budget: &crate::object_api::DeleteRecoveryWorkBudget,
) -> Option<HistoricalReplica> {
    let transactions = discover_bounded(disk, bucket, object, budget).await.ok()?;
    let mut replica = HistoricalReplica::default();
    let (entries, current) = tokio::join!(disk.list_dir("", bucket, object, 3), disk.read_xl(bucket, object, false));
    let entries = match entries {
        Ok(entries) if entries.len() <= 2 => entries,
        Err(DiskError::FileNotFound) if transactions.is_empty() && matches!(current, Err(DiskError::FileNotFound)) => {
            return Some(replica);
        }
        _ => return None,
    };
    let listed = entries.iter().any(|entry| entry == crate::disk::STORAGE_FORMAT_FILE);
    replica.current = match current {
        Ok(raw) if listed => Some(historical_null_version(&raw.buf, bucket, object, incarnation)?),
        Err(DiskError::FileNotFound) if !listed => None,
        _ => return None,
    };
    for entry in entries {
        if entry == crate::disk::STORAGE_FORMAT_FILE {
            continue;
        }
        let dir = entry.strip_suffix('/')?;
        let id = Uuid::parse_str(dir).ok()?;
        if id.is_nil() || id.to_string() != dir || replica.data_dir.is_some() || replica.backup.is_some() {
            return None;
        }
        let path = format!("{object}/{dir}");
        let children = disk.list_dir("", bucket, &path, 2).await.ok()?;
        let [child] = children.as_slice() else { return None };
        match child.as_str() {
            "part.1" => replica.data_dir = Some(id),
            crate::disk::STORAGE_FORMAT_FILE_BACKUP => {
                let raw = disk.read_all(bucket, &format!("{path}/{child}")).await.ok()?;
                let backup = historical_null_version(&raw, bucket, object, incarnation)?;
                if backup.deleted || !backup.inline_data() {
                    return None;
                }
                replica.backup = Some((id, backup));
            }
            _ => return None,
        }
    }
    match transactions.as_slice() {
        [] => Some(replica),
        [tx] if replica.backup.as_ref()?.0 == tx.transaction => Some(replica),
        _ => None,
    }
}

impl SetDisks {
    /// Called only under the bucket lifecycle, bucket metadata, object write
    /// and delete transaction locks, in that order. Backup copies and markers
    /// never count as live votes. The normal delete transaction still has to
    /// acquire its own prepare and commit quorums.
    pub(super) async fn historical_delete_source(
        &self,
        bucket: &str,
        object: &str,
        opts: &crate::object_api::ObjectOptions,
        split: bool,
    ) -> Option<(rustfs_filemeta::FileInfo, Option<(String, time::OffsetDateTime)>)> {
        if crate::bucket::lockless_cache::is_lockless_cache_bucket(bucket)
            || opts.expiration.expire
            || opts
                .delete_replication_config_snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.replication_config().is_some())
            || opts.synthetic_version_id
            || opts.delete_marker
            || opts.replica_delete_marker_create
            || opts.delete_replication.is_some()
            || opts.lifecycle_expiry_policy.is_some()
            || opts.hourly_expiry_target.is_some()
            || opts.rename_source.is_some()
            || opts.swift_expiration_target.is_some()
            || opts.scanner_publication_commit_scope.is_some()
            || opts.conditional_delete_generations.is_some()
        {
            return None;
        }
        let guards = opts.borrowed_write_guards(bucket, object);
        if guards.is_empty() || guards.iter().any(|guard| guard.is_lock_lost() || guard.is_released()) {
            return None;
        }
        let incarnation = crate::bucket::metadata_sys::historical_delete_incarnation_in(&self.ctx, bucket, opts).await?;
        let budget = opts.delete_recovery_work_budget.as_deref()?;
        let disks = self.disk_inventory().await;
        if disks.len() != self.set_drive_count || disks.iter().any(Option::is_none) {
            return None;
        }
        let replicas = join_all(
            disks
                .iter()
                .flatten()
                .map(|disk| historical_replica(disk, bucket, object, incarnation, budget)),
        )
        .await;
        let mut source = None;
        let mut generation = None;
        let mut marker = None;
        let mut backup_id = None;
        let mut backup_count = 0;
        let mut live = 0;
        for (slot, replica) in replicas.into_iter().enumerate() {
            let HistoricalReplica {
                current,
                backup,
                data_dir,
            } = replica?;
            if let Some(id) = backup.as_ref().map(|(id, _)| *id) {
                if split || backup_id.replace(id).is_some_and(|prev| prev != id) {
                    return None;
                }
                backup_count += 1;
            }
            if let Some(info) = &current {
                if info.deleted {
                    if !split
                        || marker
                            .replace((DeleteRecoveryVersionIdentity::from_file_info(info.clone()).ok()?, data_dir?))
                            .is_some()
                    {
                        return None;
                    }
                    continue;
                }
                if info.inline_data() == split || split != data_dir.is_some() || (split && info.data_dir != data_dir) {
                    return None;
                }
                live += 1;
            } else if data_dir.is_some() {
                return None;
            }
            for info in current.into_iter().chain(backup.map(|(_, info)| info)) {
                if info.erasure.parity_blocks != self.default_parity_count
                    || info.erasure.distribution.len() != self.set_drive_count
                    || info.erasure.distribution.get(slot) != Some(&info.erasure.index)
                {
                    return None;
                }
                if source.is_none() && live > 0 {
                    source = Some(info.clone());
                }
                let identity = DeleteRecoveryVersionIdentity::from_file_info(info).ok()?;
                if generation.as_ref().is_some_and(|prev| *prev != identity) {
                    return None;
                }
                generation = Some(identity);
            }
        }
        let source = source?;
        if live <= self.set_drive_count / 2 || live >= source.erasure.data_blocks || backup_count > self.set_drive_count / 2 {
            return None;
        }
        let proof = if split {
            let (marker, dir) = marker?;
            if source.mod_time? >= marker.mod_time? || source.data_dir != Some(dir) {
                return None;
            }
            Some((crate::disk::split_delete_proof(&generation?, &marker), marker.mod_time?))
        } else {
            None
        };
        Some((source, proof))
    }
}

fn unavailable(error: &DiskError) -> bool {
    unsupported_recovery(error) || unavailable_participant(error)
}

pub(in crate::set_disk) fn unavailable_participant(error: &DiskError) -> bool {
    match error {
        DiskError::DiskNotFound
        | DiskError::FaultyDisk
        | DiskError::FaultyRemoteDisk
        | DiskError::DiskOngoingReq
        | DiskError::Timeout
        | DiskError::RemoteClientUnavailable(_) => true,
        DiskError::Io(source) => {
            if let Some(status) = crate::cluster::rpc::client::embedded_tonic_status(source) {
                return crate::cluster::rpc::client::is_network_like_status(status);
            }
            matches!(
                source.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::UnexpectedEof
            )
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    include!("delete_recovery/scoped_tests.rs");

    use super::*;
    use crate::bucket::metadata_sys::{
        self, init_bucket_metadata_sys,
        test_support::{isolated_store_over_temp_disks, isolated_store_over_temp_disks_with_count},
    };
    use crate::disk::purges_generation;

    #[test]
    fn bulk_delete_empty_probes_require_matching_complete_rows_and_charge_per_key() {
        let keys = [("first", false), ("duplicate", true), ("pending", false), ("miss", true)];
        let budget = crate::object_api::DeleteRecoveryWorkBudget::new(16);
        let rows = vec![
            ("first".into(), 3, true),
            ("duplicate".into(), 2, true),
            ("pending".into(), 1, false),
            ("miss".into(), 0, true),
        ];
        let mut reordered = rows.clone();
        reordered.swap(0, 1);
        for malformed in [reordered, rows[..3].to_vec(), vec![rows[0].clone(); 4]] {
            assert!(matches!(checked_empty_probes(&keys, 3, malformed, &budget), Err(DiskError::FileCorrupt)));
        }
        assert!(matches!(
            checked_empty_probes(&keys, 2, rows.clone(), &budget),
            Err(DiskError::FileCorrupt)
        ));
        assert_eq!(
            checked_empty_probes(&keys, 3, rows, &budget).expect("ordered replies"),
            [true, false, false, true]
        );
        assert_eq!(budget.remaining(), 9);
    }

    proptest::proptest! {
        #[test]
        fn bulk_delete_empty_probes_refuse_extra_rows_or_excess_work(count in 0usize..20, visited in 0u32..32) {
            let keys = [("key", false)];
            let budget = crate::object_api::DeleteRecoveryWorkBudget::new(64);
            let rows = vec![("key".to_owned(),visited,true); count];
            let result = checked_empty_probes(&keys, 16, rows, &budget);
            proptest::prop_assert_eq!(result.is_ok(), count == 1 && visited <= 16);
        }
    }

    #[test]
    fn recovery_availability_classifies_local_and_remote_disk_failures() {
        for error in [
            DiskError::DiskNotFound,
            DiskError::FaultyDisk,
            DiskError::FaultyRemoteDisk,
            DiskError::Timeout,
            DiskError::DiskOngoingReq,
        ] {
            assert!(unavailable(&error), "drive availability failure must defer recovery: {error:?}");
        }
        for error in [
            DiskError::FileCorrupt,
            DiskError::DiskAccessDenied,
            DiskError::FileAccessDenied,
            DiskError::InvalidPath,
            DiskError::DeleteRecoveryWorkLimit,
            DiskError::Io(std::io::Error::from_raw_os_error(libc::EIO)),
        ] {
            assert!(
                !unavailable(&error),
                "integrity, access and unclassified IO errors must propagate: {error:?}"
            );
        }
    }

    #[test]
    fn unresolved_heal_error_distinguishes_legacy_ambiguity_from_transient_blocks() {
        // rustfs/rustfs#8608: a legacy residue is deterministic and must not be
        // reported as request-rate pressure.
        let resolved = DeleteRecoverySummary::default();
        assert!(resolved.unresolved_heal_error("bucket", "object").is_none());
        let pending = DeleteRecoverySummary {
            pending: 1,
            ..Default::default()
        };
        assert!(matches!(pending.unresolved_heal_error("bucket", "object"), Some(StorageError::SlowDown)));
        let blocked = DeleteRecoverySummary {
            blocked: 1,
            ..Default::default()
        };
        assert!(matches!(blocked.unresolved_heal_error("bucket", "object"), Some(StorageError::SlowDown)));
        let ambiguous = DeleteRecoverySummary {
            blocked: 1,
            legacy_ambiguous: 1,
            pending: 1,
            ..Default::default()
        };
        assert!(matches!(
            ambiguous.unresolved_heal_error("bucket", "object"),
            Some(StorageError::DeleteRecoveryLegacyAmbiguous)
        ));
        let mut total = DeleteRecoverySummary::default();
        total.add(ambiguous);
        assert_eq!(total.legacy_ambiguous, 1);
    }
    use crate::disk::{DeleteOptions, ReadOptions, STORAGE_FORMAT_FILE};
    use crate::object_api::{ObjectOptions, PutObjReader};
    use crate::storage_api_contracts::bucket::{BucketOperations, DeleteBucketOptions, MakeBucketOptions};
    use crate::storage_api_contracts::object::{ObjectIO, ObjectOperations};
    use crate::store::ECStore;
    use rustfs_filemeta::FileInfo;
    use rustfs_heal_contracts::heal_channel::HealOpts;
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn mrf_absence_returns_on_a_veto_and_requires_every_confirmation() {
        use futures::future::{Either, pending, ready};
        use std::task::Poll;

        let checks = |verdict| [Either::Left(pending()), Either::Right(ready(verdict))];
        let vetoed = std::pin::pin!(all_drives_confirm_absence(checks(Ok(false))));
        assert!(matches!(futures::poll!(vetoed), Poll::Ready(Ok(false))));

        let still_pending = std::pin::pin!(all_drives_confirm_absence(checks(Ok(true))));
        assert!(matches!(futures::poll!(still_pending), Poll::Pending));

        let unavailable = std::pin::pin!(all_drives_confirm_absence(checks(Err(DiskError::DiskNotFound))));
        assert!(matches!(futures::poll!(unavailable), Poll::Ready(Err(DiskError::DiskNotFound))));
        assert!(
            all_drives_confirm_absence([ready(Ok(true)), ready(Ok(true))])
                .await
                .expect("all drives confirmed absence")
        );
    }

    async fn fixture(bucket: &str) -> (Vec<tempfile::TempDir>, Arc<ECStore>, Vec<DiskStore>) {
        fixture_with_drive_count(bucket, 4).await
    }

    async fn fixture_with_drive_count(
        bucket: &str,
        drive_count: usize,
    ) -> (Vec<tempfile::TempDir>, Arc<ECStore>, Vec<DiskStore>) {
        let (dirs, store) = isolated_store_over_temp_disks_with_count(drive_count).await;
        // Manual recovery assertions need sole ownership of the seeded journals.
        store.background_cancel_token().expect("fixture background token").cancel();
        tokio::task::yield_now().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create authoritative recovery bucket");
        let disks = store.pools[0].disk_set[0]
            .disk_inventory()
            .await
            .into_iter()
            .map(|disk| disk.expect("fixture drive is online"))
            .collect();
        (dirs, store, disks)
    }

    async fn put(store: &Arc<ECStore>, bucket: &str, body: &[u8], versioned: bool) -> Option<Uuid> {
        put_at(store, bucket, "object", body.to_vec(), versioned).await
    }

    // These fixtures inspect every member immediately, including the write tail.
    async fn put_at(store: &Arc<ECStore>, bucket: &str, object: &str, body: Vec<u8>, versioned: bool) -> Option<Uuid> {
        let mut reader = PutObjReader::from_vec(body);
        store
            .put_object(
                bucket,
                object,
                &mut reader,
                &ObjectOptions {
                    versioned,
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("put recovery source")
            .version_id
    }

    async fn applied(store: &Arc<ECStore>, disks: &[DiskStore], bucket: &str, version: Option<Uuid>, count: usize) -> Uuid {
        applied_at(store, disks, bucket, version, count, Uuid::new_v4()).await
    }

    async fn applied_at(
        store: &Arc<ECStore>,
        disks: &[DiskStore],
        bucket: &str,
        version: Option<Uuid>,
        count: usize,
        transaction: Uuid,
    ) -> Uuid {
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("source bucket identity");
        for disk in disks.iter().take(count) {
            disk.delete_version_recoverable(
                bucket,
                "object",
                FileInfo {
                    name: "object".to_string(),
                    version_id: version,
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
            .expect("apply prepared delete without publishing a set decision");
        }
        transaction
    }

    async fn publish(disk: &DiskStore, bucket: &str, transaction: Uuid) {
        let state = disk
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("inspect prepared source");
        disk.settle_delete_transaction(bucket, "object", transaction, state.fingerprint, DeleteRecoveryAction::PublishCommit)
            .await
            .expect("persist a decision after the simulated metadata quorum");
    }

    async fn body(store: &Arc<ECStore>, bucket: &str, version: Option<Uuid>) -> Vec<u8> {
        let opts = ObjectOptions {
            version_id: version.map(|version| version.to_string()),
            ..Default::default()
        };
        let mut reader = store
            .get_object_reader(bucket, "object", None, http::HeaderMap::new(), &opts)
            .await
            .expect("open recovered object");
        let mut body = Vec::new();
        reader
            .stream
            .read_to_end(&mut body)
            .await
            .expect("read exact recovered bytes");
        body
    }

    #[tokio::test]
    async fn delete_recovery_mixed_inspected_and_deferred_receipts_count_only_real_quorum() {
        let bucket = "recover-bounded-mixed-quorum";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![73; 4096], false).await;
        let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
        let mut outcomes = Vec::new();
        for (index, disk) in disks.iter().enumerate() {
            let state = disk
                .inspect_delete_transaction_bounded(bucket, "object", transaction, 65536)
                .await
                .expect("preparation inspection");
            let max_entries = match index {
                0 => 65536,
                1 | 2 => state.visited,
                _ => 1,
            };
            outcomes.push(
                disk.settle_delete_transaction_bounded(
                    bucket,
                    crate::disk::BoundedDeleteRecoverySettlement {
                        object: "object".to_owned(),
                        transaction,
                        expected_fingerprint: state.inspection.fingerprint,
                        action: DeleteRecoveryAction::PublishCommit,
                        max_entries,
                    },
                    None,
                )
                .await
                .map(|reply| reply.outcome),
            );
        }
        assert!(
            matches!(&outcomes[0], Ok(crate::disk::DeleteRecoverySettlementOutcome::Inspected(state)) if receipt(state.state))
        );
        assert!(matches!(
            &outcomes[1],
            Ok(crate::disk::DeleteRecoverySettlementOutcome::ReceiptPublishedInspectionDeferred)
        ));
        assert!(matches!(outcomes[3], Err(crate::disk::error::DiskError::DeleteRecoveryWorkLimit)));
        assert!(has_receipt_quorum(&outcomes, 3));
        assert!(!has_receipt_quorum(&outcomes, 4));
        outcomes[2] = Err(DiskError::FileAccessDenied);
        assert!(
            !has_receipt_quorum(&outcomes, 3),
            "a write failure cannot substitute for a durable receipt"
        );
    }

    #[tokio::test]
    async fn delete_recovery_single_and_batch_share_bounded_work_across_versions_and_retries() {
        use crate::object_api::DeleteRecoveryWorkBudget;
        use crate::storage_api_contracts::object::ObjectToDelete;
        let bucket = "recover-bounded-request";
        let (dirs, store, _) = fixture(bucket).await;
        let children: Vec<_> = (0..64).map(|_| Uuid::new_v4().to_string()).collect();
        for dir in &dirs {
            let prefix = dir.path().join(bucket).join("prefix");
            std::fs::create_dir_all(&prefix).expect("physical prefix");
            for child in &children {
                std::fs::create_dir_all(prefix.join(child).join(Uuid::new_v4().to_string())).expect("legitimate child");
            }
        }
        let error = store
            .delete_object(
                bucket,
                "prefix",
                ObjectOptions {
                    delete_recovery_work_budget: Some(Arc::new(DeleteRecoveryWorkBudget::new(8))),
                    ..Default::default()
                },
            )
            .await
            .expect_err("incomplete discovery is not absence");
        assert!(matches!(error, StorageError::DeleteRecoveryWorkLimit), "{error:?}");
        for incarnation in [
            None,
            Some(
                store
                    .bucket_incarnation_id_from_disk(bucket)
                    .await
                    .expect("bucket incarnation"),
            ),
        ] {
            assert!(
                !store
                    .ctx
                    .delete_recovery_hints()
                    .is_pending(&crate::store::delete_recovery_runtime::DeleteRecoveryKey {
                        pool: 0,
                        set: 0,
                        bucket: bucket.to_owned(),
                        object: "prefix".to_owned(),
                        incarnation,
                    }),
                "an unproven prefix must not move its scan into background recovery"
            );
        }
        for distinct_versions in [false, true] {
            let budget = Arc::new(DeleteRecoveryWorkBudget::new(128));
            let objects = (0..1000)
                .map(|index| ObjectToDelete {
                    // The store correctly coalesces duplicate key/version pairs.
                    object_name: if distinct_versions {
                        "prefix".to_owned()
                    } else {
                        format!("prefix/{}", children[index % children.len()])
                    },
                    version_id: distinct_versions.then(Uuid::new_v4),
                    ..Default::default()
                })
                .collect();
            let (_, errors) = store
                .delete_objects(
                    bucket,
                    objects,
                    ObjectOptions {
                        delete_recovery_work_budget: Some(Arc::clone(&budget)),
                        ..Default::default()
                    },
                )
                .await;
            assert!(
                errors
                    .iter()
                    .any(|error| matches!(error, Some(StorageError::DeleteRecoveryWorkLimit))),
                "distinct actions must share one allowance: {distinct_versions}"
            );
            assert_eq!(budget.remaining(), 0, "the shared credit must be exhausted");
            assert!(dirs.iter().all(|dir| {
                std::fs::read_dir(dir.path().join(bucket).join("prefix"))
                    .map(|entries| entries.count() == 64)
                    .unwrap_or(false)
            }));
        }
        let error = store
            .delete_object(bucket, "prefix", ObjectOptions::default())
            .await
            .expect_err("ordinary missing key");
        assert!(
            crate::error::is_err_object_not_found(&error),
            "small complete inventory retains no-op semantics: {error:?}"
        );
    }

    #[tokio::test]
    async fn delete_recovery_missing_key_naming_a_folder_of_uuid_named_keys_completes() {
        let bucket = "recover-uuid-named-folder";
        let (dirs, store, _) = fixture(bucket).await;
        // More UUID-named child keys per drive than the former 4096-entry probe
        // could cover once each child's `xl.meta` and data directory were charged
        // (three entries per child).
        const CHILDREN: usize = 1500;
        for dir in &dirs {
            let prefix = dir.path().join(bucket).join("uploads");
            for _ in 0..CHILDREN {
                let child = prefix.join(Uuid::new_v4().to_string());
                std::fs::create_dir_all(child.join(Uuid::new_v4().to_string())).expect("child key data dir");
                std::fs::write(child.join(crate::disk::STORAGE_FORMAT_FILE), b"meta").expect("child key metadata");
            }
        }
        // Keep the probe and its blocking worker on the same clock. This
        // tests the entry budget independently of the drive's time limit.
        crate::disk::os::use_current_runtime_for_fsync();
        tokio::time::pause();
        let error = store
            .delete_object(bucket, "uploads", ObjectOptions::default())
            .await
            .expect_err("the folder's own key does not exist");
        assert!(
            crate::error::is_err_object_not_found(&error),
            "a complete inventory keeps the missing-key no-op semantics: {error:?}"
        );
        assert!(dirs.iter().all(|dir| {
            std::fs::read_dir(dir.path().join(bucket).join("uploads"))
                .map(|entries| entries.count() == CHILDREN)
                .unwrap_or(false)
        }));
    }

    #[tokio::test]
    async fn delete_recovery_batch_budget_survives_pool_and_set_fanout() {
        use crate::layout::endpoint::Endpoint;
        use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};
        use crate::runtime::instance::InstanceContext;
        let mut dirs = Vec::new();
        let mut pools = Vec::new();
        for pool_index in 0..2 {
            let mut endpoints = Vec::new();
            for set_index in 0..2 {
                for disk_index in 0..4 {
                    let dir = tempfile::tempdir().expect("temporary disk");
                    let mut endpoint = Endpoint::try_from(dir.path().to_str().expect("disk path")).expect("endpoint");
                    endpoint.set_pool_index(pool_index);
                    endpoint.set_set_index(set_index);
                    endpoint.set_disk_index(disk_index);
                    endpoints.push(endpoint);
                    dirs.push(dir);
                }
            }
            pools.push(PoolEndpoints {
                legacy: false,
                set_count: 2,
                drives_per_set: 4,
                endpoints: Endpoints::from(endpoints),
                cmd_line: format!("bounded-recovery-{pool_index}"),
                platform: "test".to_owned(),
            });
        }
        let endpoints = EndpointServerPools(pools);
        let ctx = Arc::new(InstanceContext::new());
        crate::store::init_local_disks_with_instance_ctx(&ctx, endpoints.clone())
            .await
            .expect("local disks");
        let cancel = tokio_util::sync::CancellationToken::new();
        let store = ECStore::new_with_instance_ctx("127.0.0.1:0".parse().expect("address"), endpoints, cancel.clone(), ctx)
            .await
            .expect("two pools with two sets");
        cancel.cancel();
        init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        let bucket = "recover-bounded-fanout";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let candidates = (0..100).map(|index| format!("prefix-{index}")).collect::<Vec<_>>();
        let mut keys = BTreeSet::new();
        for pool in &store.pools {
            for set in &pool.disk_set {
                keys.insert(
                    candidates
                        .iter()
                        .find(|key| Arc::ptr_eq(&pool.get_disks_by_key(key), set))
                        .expect("fixture key for set")
                        .clone(),
                );
            }
        }
        let keys = keys.into_iter().collect::<Vec<_>>();
        for pool in &store.pools {
            for set in &pool.disk_set {
                assert!(
                    keys.iter().any(|key| Arc::ptr_eq(&pool.get_disks_by_key(key), set)),
                    "fixture must cover every set"
                );
            }
        }
        for dir in &dirs {
            for key in &keys {
                let prefix = dir.path().join(bucket).join(key);
                std::fs::create_dir_all(&prefix).expect("physical prefix");
                for _ in 0..8 {
                    std::fs::create_dir(prefix.join(Uuid::new_v4().to_string())).expect("child");
                }
            }
        }
        let budget = Arc::new(crate::object_api::DeleteRecoveryWorkBudget::new(32_768));
        let objects = (0..1000)
            .map(|index| crate::storage_api_contracts::object::ObjectToDelete {
                object_name: keys[index % keys.len()].clone(),
                version_id: Some(Uuid::new_v4()),
                ..Default::default()
            })
            .collect();
        let (_, errors) = store
            .delete_objects(
                bucket,
                objects,
                ObjectOptions {
                    delete_recovery_work_budget: Some(Arc::clone(&budget)),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            errors
                .iter()
                .any(|error| matches!(error, Some(StorageError::DeleteRecoveryWorkLimit))),
            "all pools and sets must share the finite allowance"
        );
        assert!(budget.remaining() < 32_768, "fanout must debit the original request allowance");
        assert!(dirs.iter().all(|dir| {
            std::fs::read_dir(dir.path().join(bucket).join(&keys[0]))
                .map(|entries| entries.count() == 8)
                .unwrap_or(false)
        }));
    }

    #[tokio::test]
    async fn delete_recovery_fast_commit_keeps_success_when_cleanup_budget_is_empty() {
        let bucket = "recover-bounded-fast-commit";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![74; 2 * 1024 * 1024], false).await;
        // Inline cleanup needs no directory enumeration and may legitimately
        // finish with zero scan credits. Require real part files here.
        for disk in &disks {
            let info = disk
                .read_version("", bucket, "object", "", &ReadOptions::default())
                .await
                .expect("read non-inline source");
            assert!(!info.inline_data(), "the fixture must require physical part cleanup");
            let data_dir = info.data_dir.expect("physical data directory");
            let part = std::path::PathBuf::from(disk.endpoint().to_string())
                .join(bucket)
                .join("object")
                .join(data_dir.to_string())
                .join("part.1");
            assert!(part.is_file(), "the cleanup scan must encounter a real part");
        }
        store
            .delete_object(
                bucket,
                "object",
                ObjectOptions {
                    delete_recovery_work_budget: Some(Arc::new(crate::object_api::DeleteRecoveryWorkBudget::new(0))),
                    ..Default::default()
                },
            )
            .await
            .expect("a cached prepared receipt commits independently of cleanup budget");
        assert!(
            store
                .ctx
                .delete_recovery_hints()
                .is_pending(&crate::store::delete_recovery_runtime::DeleteRecoveryKey {
                    pool: 0,
                    set: 0,
                    bucket: bucket.to_owned(),
                    object: "object".to_owned(),
                    incarnation: Some(
                        store
                            .bucket_incarnation_id_from_disk(bucket)
                            .await
                            .expect("bucket incarnation")
                    ),
                })
        );
        assert!(
            !disks[0]
                .discover_delete_transactions(bucket, Some("object"), None, 128)
                .await
                .expect("retained recovery proof")
                .transactions
                .is_empty()
        );
        store
            .recover_delete_transactions_at_incarnation(bucket, Some("object"), None, &HealOpts::default())
            .await
            .expect("background finishes committed cleanup");
    }

    #[tokio::test]
    async fn delete_recovery_unverified_uuid_candidate_does_not_enqueue_background_work() {
        let bucket = "recover-bounded-candidate";
        let (dirs, store, _) = fixture(bucket).await;
        let transaction = Uuid::new_v4();
        for directory in &dirs {
            let candidate = directory.path().join(bucket).join("candidate").join(transaction.to_string());
            std::fs::create_dir_all(&candidate).expect("candidate path");
            std::fs::write(candidate.join("delete-prepared"), b"not a bound journal").expect("unverified candidate");
        }
        assert!(
            store
                .delete_object(bucket, "candidate", ObjectOptions::default())
                .await
                .is_err()
        );
        for incarnation in [
            None,
            Some(
                store
                    .bucket_incarnation_id_from_disk(bucket)
                    .await
                    .expect("bucket incarnation"),
            ),
        ] {
            assert!(
                !store
                    .ctx
                    .delete_recovery_hints()
                    .is_pending(&crate::store::delete_recovery_runtime::DeleteRecoveryKey {
                        pool: 0,
                        set: 0,
                        bucket: bucket.to_owned(),
                        object: "candidate".to_owned(),
                        incarnation,
                    })
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_budget_refusal_preserves_evidence_for_background_replay() {
        let bucket = "recover-bounded-evidence";
        let (_dirs, store, disks) = fixture(bucket).await;
        let payload = vec![71; 4096];
        put(&store, bucket, &payload, false).await;
        let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
        let before = disks[0]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("before refusal");
        let error = store
            .delete_object(
                bucket,
                "object",
                ObjectOptions {
                    delete_recovery_work_budget: Some(Arc::new(crate::object_api::DeleteRecoveryWorkBudget::new(1))),
                    ..Default::default()
                },
            )
            .await
            .expect_err("no incomplete recovery admission");
        assert!(matches!(error, StorageError::DeleteRecoveryWorkLimit), "{error:?}");
        let after = disks[0]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("after refusal");
        assert_eq!(before.fingerprint, after.fingerprint);
        store
            .recover_delete_transactions_at_incarnation(bucket, Some("object"), None, &HealOpts::default())
            .await
            .expect("background-compatible recovery");
        assert_eq!(body(&store, bucket, None).await, payload);
    }

    #[tokio::test]
    async fn delete_recovery_committed_delete_defers_exhausted_cleanup_without_rollback() {
        let bucket = "recover-bounded-commit";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![72; 4096], false).await;
        let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
        let set = &store.pools[0].disk_set[0];
        let key = crate::store::delete_recovery_runtime::DeleteRecoveryKey {
            pool: 0,
            set: 0,
            bucket: bucket.to_owned(),
            object: "object".to_owned(),
            incarnation: None,
        };
        let ticket = set.ctx.delete_recovery_hints().register(key.clone());
        let budget = Arc::new(crate::object_api::DeleteRecoveryWorkBudget::default());
        let exhausted_after_commit = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // This hook disables local fast cleanup and runs only after receipt
        // publication and the shared recovery path's key-wide GC inspection.
        // Exhausting preparation instead would correctly reject the delete.
        test_hooks::before_gc_finalize(bucket, "object", {
            let budget = Arc::clone(&budget);
            let exhausted_after_commit = Arc::clone(&exhausted_after_commit);
            Arc::new(move || {
                let budget = Arc::clone(&budget);
                let exhausted_after_commit = Arc::clone(&exhausted_after_commit);
                Box::pin(async move {
                    assert!(budget.reserve(u32::MAX).expect("credits remain until committed cleanup") > 0);
                    exhausted_after_commit.store(true, std::sync::atomic::Ordering::Release);
                })
            })
        });
        set.publish_delete_commit(
            bucket,
            "object",
            transaction,
            &set.disk_inventory().await,
            set.set_drive_count / 2 + 1,
            DeleteRecoveryContext {
                work_budget: Some(Arc::clone(&budget)),
                recovery_ticket: ticket,
                ..DeleteRecoveryContext::new(None, &|| true)
            },
        )
        .await
        .expect("the durable decision still succeeds");
        assert!(exhausted_after_commit.load(std::sync::atomic::Ordering::Acquire));
        assert_eq!(budget.remaining(), 0);
        assert!(set.ctx.delete_recovery_hints().is_pending(&key));
        let state = disks[0]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("retained decision");
        assert!(receipt(state.state));
        store
            .recover_delete_transactions_at_incarnation(bucket, Some("object"), None, &HealOpts::default())
            .await
            .expect("eventual cleanup");
        assert!(
            disks[0]
                .discover_delete_transactions(bucket, Some("object"), None, 128)
                .await
                .expect("cleaned proofs")
                .transactions
                .is_empty()
        );
    }

    async fn check_get_before_rollback(bucket: &str, prepared: usize, offline: bool) {
        let (_dirs, store, disks) = fixture_with_drive_count(bucket, 6).await;
        let original = b"135";
        put(&store, bucket, original, false).await;
        // The coordinator disappeared before publishing a decision. The fixture
        // owns recovery, so background workers cannot race this observation.
        applied(&store, &disks, bucket, None, prepared).await;
        let set = &store.pools[0].disk_set[0];
        if offline {
            let mut slots = set.disks.write().await;
            for slot in slots.iter_mut().skip(prepared) {
                *slot = None;
            }
        }
        let head = store.get_object_info(bucket, "object", &ObjectOptions::default()).await;
        let first = match store
            .get_object_reader(bucket, "object", None, http::HeaderMap::new(), &ObjectOptions::default())
            .await
        {
            Ok(mut reader) => {
                let mut bytes = Vec::new();
                reader.stream.read_to_end(&mut bytes).await.expect("read before rollback");
                Ok(bytes)
            }
            Err(error) => Err(error),
        };
        if offline {
            let mut slots = set.disks.write().await;
            for (slot, disk) in slots.iter_mut().zip(&disks).skip(prepared) {
                *slot = Some(disk.clone());
            }
        }
        store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("settle the undecided deletion");
        assert_eq!(body(&store, bucket, None).await.as_slice(), original);
        match first {
            Ok(bytes) => assert_eq!(bytes.as_slice(), original),
            Err(crate::error::StorageError::ErasureReadQuorum | crate::error::StorageError::InsufficientReadQuorum(_, _)) => {}
            Err(error) => panic!("GET before rollback with {prepared} prepared disks returned {error:?}, then 135"),
        }
        match head {
            Ok(info) => assert_eq!(info.size, 3),
            Err(crate::error::StorageError::ErasureReadQuorum | crate::error::StorageError::InsufficientReadQuorum(_, _)) => {}
            Err(error) => panic!("HEAD before rollback with {prepared} prepared disks returned {error:?}, then 135"),
        }
    }

    #[tokio::test]
    async fn delete_recovery_get_before_rollback_with_every_replica_prepared() {
        check_get_before_rollback("recover-get-all-prepared", 6, false).await;
    }

    #[tokio::test]
    async fn delete_recovery_get_before_rollback_with_only_prepared_replicas_online() {
        check_get_before_rollback("recover-get-half-prepared", 3, true).await;
    }

    #[tokio::test]
    async fn delete_recovery_get_after_commit_preserves_definitive_miss() {
        let bucket = "recover-get-committed";
        let (_dirs, store, disks) = fixture_with_drive_count(bucket, 6).await;
        let assert_absent = || async {
            let head = store.get_object_info(bucket, "object", &ObjectOptions::default()).await;
            let get = store
                .get_object_reader(bucket, "object", None, http::HeaderMap::new(), &ObjectOptions::default())
                .await;
            assert!(matches!(head, Err(crate::error::StorageError::ObjectNotFound(_, _))));
            assert!(matches!(get, Err(crate::error::StorageError::ObjectNotFound(_, _))));
        };
        assert_absent().await;
        put(&store, bucket, b"135", false).await;
        let tx = applied(&store, &disks, bucket, None, 6).await;
        for disk in disks.iter().take(4) {
            publish(disk, bucket, tx).await;
        }
        assert_absent().await;
    }

    #[tokio::test]
    async fn delete_recovery_read_guard_keeps_clean_misses_and_certified_absence() {
        let bucket = "recover-ro-guard";
        let (_dirs, store, disks) = fixture_with_drive_count(bucket, 6).await;
        let opts = ObjectOptions::default();
        let assert_missing = || async {
            let head = store
                .get_object_info_for_head(bucket, "object", &opts)
                .await
                .expect_err("missing HEAD");
            assert!(crate::error::is_err_object_not_found(&head), "{head:?}");
            let get = store
                .get_object_reader(bucket, "object", None, http::HeaderMap::new(), &opts)
                .await
                .err()
                .expect("missing GET");
            assert!(crate::error::is_err_object_not_found(&get), "{get:?}");
        };
        assert_missing().await;
        put(&store, bucket, b"135", false).await;
        let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
        let head = store
            .get_object_info_for_head(bucket, "object", &opts)
            .await
            .expect_err("ambiguous HEAD");
        assert!(
            matches!(head, StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(_, _)),
            "HEAD exposed undecided absence: {head:?}"
        );
        let before_delete = store
            .get_object_info_for_delete(bucket, "object", &opts)
            .await
            .expect_err("no visible delete source");
        assert!(crate::error::is_err_object_not_found(&before_delete), "{before_delete:?}");
        let historical = ObjectOptions {
            version_id: Some(Uuid::new_v4().to_string()),
            versioned: true,
            ..Default::default()
        };
        let error = store
            .get_object_info_for_head(bucket, "object", &historical)
            .await
            .expect_err("unrelated explicit version");
        assert!(crate::error::is_err_version_not_found(&error), "{error:?}");
        for disk in &disks {
            let copy = disk
                .inspect_delete_transaction(bucket, "object", transaction)
                .await
                .expect("read-only guard preserved the preparation");
            assert_eq!(copy.state, DeleteRecoveryState::NewPrepared);
        }
        // All drives applied the preparation. One surviving receipt certifies
        // the decision while the remaining five drives are still prepared.
        publish(&disks[0], bucket, transaction).await;
        assert_missing().await;
    }

    #[tokio::test]
    async fn delete_recovery_mutation_hint_recognizes_absence_cutoff_local_slots() {
        let bucket = "recover-cutoff-hint";
        let (_dirs, _store, disks) = fixture_with_drive_count(bucket, 6).await;
        let disk_slots: Vec<Option<DiskStore>> = disks.iter().cloned().map(Some).collect();
        let all_timeout = vec![Some(DiskError::Timeout); 6];
        let cutoff_on_slot_5 = 1u64 << 5;

        assert!(
            !SetDisks::local_miss_has_mutation_hint(&disk_slots, &all_timeout, cutoff_on_slot_5, bucket, "object"),
            "no retained lock means no mutation hint"
        );
        let retained = crate::disk::os::lookup_metadata_mutation_lock(&disks[5].path().join(bucket).join("object"));
        assert!(
            !SetDisks::local_miss_has_mutation_hint(&disk_slots, &all_timeout, 0, bucket, "object"),
            "real timeout without absence cutoff must not trigger hint"
        );
        assert!(
            SetDisks::local_miss_has_mutation_hint(&disk_slots, &all_timeout, cutoff_on_slot_5, bucket, "object"),
            "absence-cutoff local slot retaining a mutation gate must trigger hint"
        );
        drop(retained);
    }

    #[tokio::test]
    async fn delete_recovery_set_rolls_back_undecided_inline_bytes() {
        let bucket = "recover-undecided";
        let (_dirs, store, disks) = fixture(bucket).await;
        let original = vec![21; 4096];
        put(&store, bucket, &original, false).await;
        applied(&store, &disks, bucket, None, disks.len()).await;
        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("recover undisputed prepared delete");
        assert!(
            report.detail.contains("rolled_back=1"),
            "actual rollback must be reported: {}",
            report.detail
        );
        assert_eq!(body(&store, bucket, None).await, original);
    }

    #[tokio::test]
    async fn delete_recovery_deferred_batch_discards_released_alias_fence_and_preserves_caller_fence() {
        use crate::bucket::metadata_sys::ObjectLockConfigState;
        use crate::object_api::{NamespaceLockFence, NamespaceLockSignalTestFence, ObjectLockConfigSnapshot};
        use crate::storage_api_contracts::object::ObjectToDelete;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicBool, Ordering};

        for lose_caller in [false, true] {
            let bucket = if lose_caller {
                "deferred-batch-lost-caller"
            } else {
                "deferred-batch-released-alias"
            };
            let (_dirs, store, disks) = fixture(bucket).await;
            put(&store, bucket, &[27; 4096], false).await;
            let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
            let before = join_all(
                disks
                    .iter()
                    .map(|disk| disk.inspect_delete_transaction(bucket, "object", transaction)),
            )
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .expect("capture pending recovery evidence");
            let mut set = (*store.pools[0].disk_set[0]).clone();
            set.lockers = vec![Arc::new(rustfs_lock::LocalClient::with_manager(Arc::new(
                rustfs_lock::GlobalLockManager::Enabled(Arc::new(rustfs_lock::FastObjectLockManager::new())),
            )))];
            set.ctx
                .update_erasure_type(crate::layout::endpoints::SetupType::DistErasure)
                .await;

            let (caller_fence, caller_lost) = NamespaceLockFence::loss_handle_for_test();
            let released_alias_lost = Arc::new(AtomicBool::new(false));
            let signal_fence = Arc::new(Mutex::new(None));
            let captured_signal_fence = Arc::clone(&signal_fence);
            let captured_alias_lost = Arc::clone(&released_alias_lost);
            test_hooks::after_transaction_lock_acquired(
                bucket,
                "object",
                Arc::new(move |guard| {
                    let signal = guard.lock_lost_signal().expect("distributed alias signal");
                    let fence = NamespaceLockSignalTestFence::install_with_loss_handle(&signal, Arc::clone(&captured_alias_lost));
                    // Retain the signal so a later allocation cannot reuse its
                    // registry identity after the original guard is dropped.
                    *captured_signal_fence.lock().expect("captured alias fence") = Some((fence, signal));
                }),
            );
            let replay_started = Arc::new(AtomicBool::new(false));
            let captured_replay_started = Arc::clone(&replay_started);
            let expired_alias = Arc::clone(&released_alias_lost);
            test_hooks::after_transaction_lock_acquired(
                bucket,
                "object",
                Arc::new(move |_| {
                    // Acquiring the same transaction key again proves the first
                    // lease was released. Only its copied fence becomes stale.
                    expired_alias.store(true, Ordering::Release);
                    caller_lost.store(lose_caller, Ordering::Release);
                    captured_replay_started.store(true, Ordering::Release);
                }),
            );

            let (deleted, errors) = set
                .delete_objects(
                    bucket,
                    vec![ObjectToDelete {
                        object_name: "object".into(),
                        ..Default::default()
                    }],
                    ObjectOptions {
                        namespace_lock_fence: Some(caller_fence),
                        object_lock_config_snapshot: Some(Arc::new(ObjectLockConfigSnapshot::new(
                            ObjectLockConfigState::ConfirmedAbsent,
                        ))),
                        ..Default::default()
                    },
                )
                .await;
            assert!(
                replay_started.load(Ordering::Acquire),
                "missing metadata must take the deferred replay path"
            );
            assert!(
                released_alias_lost.load(Ordering::Acquire),
                "the completed batch alias must be marked lost"
            );
            if lose_caller {
                assert!(errors[0].is_some(), "losing the original caller fence must reject deferred replay");
                for (disk, original) in disks.iter().zip(before) {
                    let after = disk
                        .inspect_delete_transaction(bucket, "object", transaction)
                        .await
                        .expect("retained proof");
                    assert_eq!(
                        after.fingerprint, original.fingerprint,
                        "lost caller authority must preserve every prepared journal"
                    );
                }
            } else {
                assert!(
                    errors.iter().all(Option::is_none),
                    "released alias loss must not reject fresh recovery: {errors:?}"
                );
                assert!(
                    !deleted[0].found,
                    "fresh unversioned recovery commits absence before the idempotent batch retry"
                );
                for disk in &disks {
                    assert!(
                        discover(disk, bucket, Some("object"))
                            .await
                            .expect("final recovery evidence")
                            .is_empty()
                    );
                    assert_eq!(
                        disk.read_version("", bucket, "object", "", &ReadOptions::default())
                            .await
                            .expect_err("replayed delete must remove the source"),
                        DiskError::FileNotFound
                    );
                }
            }
            drop(signal_fence);
        }
    }

    #[tokio::test]
    async fn delete_recovery_corrupt_bucket_does_not_prevent_other_bucket_rollback() {
        let bad_bucket = "recover-corrupt-bucket";
        let good_bucket = "recover-good-bucket";
        let (dirs, store, disks) = fixture(bad_bucket).await;
        store
            .make_bucket(good_bucket, &MakeBucketOptions::default())
            .await
            .expect("create healthy bucket");
        put(&store, bad_bucket, &[61; 4096], false).await;
        let bad_transaction = applied(&store, &disks, bad_bucket, None, disks.len()).await;
        let good_bytes = vec![62; 4096];
        put(&store, good_bucket, &good_bytes, false).await;
        applied(&store, &disks, good_bucket, None, disks.len()).await;
        for dir in &dirs {
            std::fs::write(
                dir.path()
                    .join(bad_bucket)
                    .join("object")
                    .join(bad_transaction.to_string())
                    .join("delete-prepared"),
                b"{broken",
            )
            .expect("inject malformed preparation journal");
        }

        let failed = store
            .recover_delete_transactions(bad_bucket, &HealOpts::default())
            .await
            .expect("bucket corruption is an explicit partial recovery result");
        assert_eq!(failed.delete_recovery.expect("recovery status").failed, 1);
        let error = store
            .recover_delete_transactions_at_incarnation(bad_bucket, Some("object"), None, &HealOpts::default())
            .await
            .expect_err("exact object recovery must retain typed corruption");
        assert!(matches!(error, crate::error::StorageError::FileCorrupt));
        let recovered = store
            .recover_delete_transactions(good_bucket, &HealOpts::default())
            .await
            .expect("another bucket must remain recoverable");
        assert!(recovered.detail.contains("rolled_back=1"));
        assert!(!recovered.delete_recovery.expect("healthy recovery status").has_unresolved());
        assert_eq!(body(&store, good_bucket, None).await, good_bytes);
    }

    #[tokio::test]
    async fn delete_recovery_corrupt_key_does_not_prevent_other_key_rollback() {
        let bucket = "recover-corrupt-key";
        let (dirs, store, disks) = fixture(bucket).await;
        let healthy_bytes = vec![63; 4096];
        put(&store, bucket, &healthy_bytes, false).await;
        applied(&store, &disks, bucket, None, disks.len()).await;
        let mut reader = PutObjReader::from_vec(vec![64; 4096]);
        store
            .put_object(
                bucket,
                "a-corrupt",
                &mut reader,
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("write corrupt-key fixture");
        let transaction = Uuid::new_v4();
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        for disk in &disks {
            disk.delete_version_recoverable(
                bucket,
                "a-corrupt",
                FileInfo {
                    name: "a-corrupt".to_owned(),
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
            .expect("prepare corrupt-key fixture");
        }
        let damaged = dirs[0]
            .path()
            .join(bucket)
            .join("a-corrupt")
            .join(transaction.to_string())
            .join(crate::disk::STORAGE_FORMAT_FILE_BACKUP);
        std::fs::write(&damaged, b"corrupt metadata").expect("damage one backup while retaining discoverable journal");

        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("per-key corruption must not abort the remaining prefix");

        assert_eq!(report.delete_recovery.expect("recovery status").failed, 1);
        assert!(report.detail.contains("rolled_back=1"));
        assert_eq!(std::fs::read(damaged).expect("corrupt proof is retained"), b"corrupt metadata");
        assert_eq!(body(&store, bucket, None).await, healthy_bytes);
    }

    #[tokio::test]
    async fn delete_recovery_offline_bucket_reports_pending_without_hiding_exact_object_error() {
        let bucket = "recover-offline-status";
        let (_dirs, store, _disks) = fixture(bucket).await;
        store.pools[0].disk_set[0].disks.write().await[3] = None;

        let result = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("offline recovery must expose a pending summary even with no discovered transactions");
        let status = result.delete_recovery.expect("offline status is retained");
        assert_eq!(status.pending, 1);
        assert_eq!(status.failed, 0);
        assert!(status.has_unresolved());
        let prefix = store
            .recover_delete_prefix_at_incarnation(bucket, "missing/", None, &HealOpts::default())
            .await
            .expect("offline prefix recovery must expose a pending summary")
            .expect("offline prefix result");
        let status = prefix.delete_recovery.expect("offline prefix status");
        assert_eq!(status.pending, 1);
        assert_eq!(status.failed, 0);
        assert!(status.has_unresolved());
        let error = store
            .recover_delete_transactions_at_incarnation(bucket, Some("object"), None, &HealOpts::default())
            .await
            .expect_err("exact-object workers require a typed retry error");
        assert!(matches!(error, crate::error::StorageError::ErasureReadQuorum));
    }

    fn snapshot(root: &std::path::Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
        let mut files = BTreeMap::new();
        let mut pending = vec![root.to_path_buf()];
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                } else {
                    files.insert(path.strip_prefix(root).unwrap().to_path_buf(), std::fs::read(path).unwrap());
                }
            }
        }
        files
    }

    #[tokio::test]
    async fn historical_delete_metadata_split_preserves_external_shards() {
        exercise_historical_split("historical-delete-metadata-split", SplitCase::Unstamped).await;
    }

    #[tokio::test]
    async fn historical_delete_metadata_split_commits_unqualified_delete() {
        exercise_historical_split("historical-delete-metadata-commit", SplitCase::Ordinary).await;
    }

    #[tokio::test]
    async fn historical_delete_metadata_split_recovers_interrupted_prepare_and_partial_commit() {
        exercise_historical_split("historical-delete-interrupted", SplitCase::Interrupted).await;
    }

    #[tokio::test]
    async fn historical_delete_metadata_missing_residual_directory_is_idempotent() {
        exercise_historical_split("historical-delete-missing-part", SplitCase::MissingPart).await;
    }

    #[tokio::test]
    async fn historical_delete_metadata_marker_first_replacement_retires_receipts() {
        exercise_historical_split("historical-delete-marker-first", SplitCase::Replacement).await;
    }

    #[derive(Clone, Copy, PartialEq)]
    enum SplitCase {
        Unstamped,
        Ordinary,
        Interrupted,
        MissingPart,
        Replacement,
    }

    async fn exercise_historical_split(bucket: &str, case: SplitCase) {
        let stamped = case != SplitCase::Unstamped;
        let object = "object";
        let (dirs, store, disks) = fixture_with_drive_count(bucket, 16).await;
        store.pools[0].disk_set[0].set_test_storage_class_config(
            crate::config::storageclass::lookup_config_for_pools_without_env(&rustfs_config::server_config::KVS::new(), &[16])
                .expect("EC 12+4 fixture configuration"),
        );
        put(&store, bucket, &vec![0x41; 4 * 1024 * 1024], false).await;
        let source = disks[0]
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("read the external object metadata");
        assert_eq!((source.erasure.data_blocks, source.erasure.parity_blocks), (12, 4));
        assert!(!source.inline_data());
        let data_dir = source.data_dir.expect("the external object has a data directory").to_string();
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");
        let mut marker = FileInfo {
            name: object.to_owned(),
            deleted: true,
            mark_deleted: true,
            mod_time: Some(source.mod_time.expect("object modification time") + time::Duration::seconds(1)),
            ..Default::default()
        };
        if stamped {
            marker.set_delete_marker_incarnation(incarnation);
        }
        let mut marker_meta = rustfs_filemeta::FileMeta::new();
        marker_meta
            .delete_version(&marker)
            .expect("create a canonical null delete marker");

        let roots: Vec<_> = dirs.iter().map(|dir| dir.path().join(bucket).join(object)).collect();
        std::fs::write(
            roots[11].join(STORAGE_FORMAT_FILE),
            marker_meta.marshal_msg().expect("encode the marker metadata"),
        )
        .expect("replace one metadata replica while retaining its external shard");
        for root in &roots[12..] {
            std::fs::remove_dir_all(root).expect("remove a replica of the historical object");
        }
        let before: Vec<_> = roots.iter().map(|root| root.is_dir().then(|| snapshot(root))).collect();
        assert!(before[..12].iter().all(|root| {
            root.as_ref()
                .is_some_and(|files| files.contains_key(&std::path::Path::new(&data_dir).join("part.1")))
        }));
        assert!(before[12..].iter().all(Option::is_none));
        assert!(
            disks[11]
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("read the divergent metadata replica")
                .is_canonical_delete_marker()
        );
        store.pools[0].disk_set[0]
            .invalidate_get_object_metadata_cache(bucket, object)
            .await;

        let head = store.get_object_info(bucket, object, &ObjectOptions::default()).await;
        assert!(matches!(head, Err(StorageError::MetadataGenerationSplit)), "{head:?}");

        let heal = store
            .heal_object_at_incarnation(
                bucket,
                object,
                "",
                incarnation,
                &HealOpts {
                    remove: true,
                    ..Default::default()
                },
            )
            .await
            .expect("locked heal reports the split as an object result");
        assert!(matches!(heal.error, Some(StorageError::MetadataGenerationSplit)), "{heal:?}");
        assert!(heal.absence.is_none());
        let after: Vec<_> = roots.iter().map(|root| root.is_dir().then(|| snapshot(root))).collect();
        assert_eq!(after, before, "heal must retain every shard and its metadata");
        if !matches!(case, SplitCase::Ordinary | SplitCase::Unstamped) {
            let mut marker_prepare = None;
            let set = &store.pools[0].disk_set[0];
            let identity = |index: usize| {
                let bytes = std::fs::read(roots[index].join(STORAGE_FORMAT_FILE)).expect("read split replica");
                let info = historical_null_version(&bytes, bucket, object, incarnation).expect("eligible null version");
                DeleteRecoveryVersionIdentity::from_file_info(info).expect("identify split replica")
            };
            let live = identity(0);
            let marker = identity(11);
            let mut request = FileInfo {
                data_dir: live.data_dir,
                mod_time: marker.mod_time,
                name: object.to_owned(),
                ..Default::default()
            };
            rustfs_utils::http::metadata_compat::insert_str(
                &mut request.metadata,
                crate::disk::SPLIT_DELETE_PROOF,
                crate::disk::split_delete_proof(&live, &marker),
            );
            let replacement = case == SplitCase::Replacement;
            let participants = if replacement { 12 } else { 9 };
            for (slots, committed) in [(0..3, false), (11..12, false), (0..participants, true)] {
                let transaction = Uuid::new_v4();
                for slot in slots.clone().filter(|slot| !replacement || *slot != 10) {
                    disks[slot]
                        .delete_version_recoverable(
                            bucket,
                            object,
                            request.clone(),
                            false,
                            DeleteOptions {
                                old_data_dir: Some(transaction),
                                delete_recovery_bucket_incarnation: Some(incarnation),
                                ..Default::default()
                            },
                        )
                        .await
                        .expect("prepare one participant");
                }
                if slots.start == 11 {
                    marker_prepare = Some(
                        disks[11]
                            .inspect_delete_transaction(bucket, object, transaction)
                            .await
                            .expect("marker preparation"),
                    );
                }
                if committed {
                    for slot in slots.filter(|slot| !replacement || *slot != 10) {
                        publish(&disks[slot], bucket, transaction).await;
                    }
                    let state = disks[0]
                        .inspect_delete_transaction(bucket, object, transaction)
                        .await
                        .expect("inspect committed source");
                    let journal = state.journal.as_ref().expect("persisted proof");
                    let mut foreign = marker.clone();
                    foreign.metadata_digest[0] ^= 1;
                    assert!(!journal.matches_adoption_source(&[foreign]));
                    assert!(journal.matches_adoption_source(std::slice::from_ref(&marker)));
                    let absent = disks[12]
                        .inspect_delete_transaction(bucket, object, transaction)
                        .await
                        .expect("missing slot");
                    let witness = disks[12]
                        .settle_delete_transaction(
                            bucket,
                            object,
                            transaction,
                            absent.fingerprint,
                            DeleteRecoveryAction::AdoptCommit {
                                authority: Box::new(journal.clone()),
                            },
                        )
                        .await
                        .expect("publish witness first");
                    let marker_copy = disks[11]
                        .inspect_delete_transaction(bucket, object, transaction)
                        .await
                        .expect("unprepared marker");
                    let first = witness.journal.as_ref().expect("witness receipt");
                    if replacement {
                        let marker_receipt = marker_copy.journal.as_ref().expect("prepared marker");
                        assert_eq!(marker_receipt.data_dirs, journal.data_dirs);
                        let returning = disks[10]
                            .inspect_delete_transaction(bucket, object, transaction)
                            .await
                            .expect("missed live drive");
                        assert_eq!(select_adoption_authority(&[marker_receipt, journal], &returning, marker_receipt), journal);
                        assert!(receipt_rank(journal) > receipt_rank(marker_receipt));
                        // Even with only the marker authority available, the
                        // adopted journal must describe this drive's live backup.
                        let adopted = disks[10]
                            .settle_delete_transaction(
                                bucket,
                                object,
                                transaction,
                                returning.fingerprint,
                                DeleteRecoveryAction::AdoptCommit {
                                    authority: Box::new(marker_receipt.clone()),
                                },
                            )
                            .await
                            .expect("adopt from marker");
                        let local = adopted.journal.expect("local receipt");
                        assert_eq!(local.original_versions, returning.current_versions);
                        assert_eq!(local.original_digest, returning.current_digest);
                        publish(&disks[13], bucket, transaction).await;
                    } else {
                        assert_eq!(select_adoption_authority(&[first, journal], &marker_copy, first), journal);
                    }
                    if case == SplitCase::MissingPart {
                        std::fs::remove_dir_all(roots[11].join(&data_dir)).expect("simulate prior shard cleanup");
                    }
                    if replacement {
                        let mut reader = PutObjReader::from_vec(b"new generation".to_vec());
                        store
                            .put_object(
                                bucket,
                                object,
                                &mut reader,
                                &ObjectOptions {
                                    mod_time: Some(marker.mod_time.expect("marker time") + time::Duration::seconds(2)),
                                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                                    ..Default::default()
                                },
                            )
                            .await
                            .expect("publish newer object before recovery");
                    }
                    set.disks.write().await.rotate_left(if replacement { 11 } else { 12 });

                    let mut marker_first = marker_prepare.take().expect("earlier marker-only prepare");
                    marker_first.journal.as_mut().expect("marker journal").transaction = transaction;
                    let mut copies = [marker_first, witness.clone(), state.clone()];
                    for (delta, expected) in [(0, false), (1, true)] {
                        let mut replacement = live.clone();
                        replacement.mod_time = Some(marker.mod_time.expect("marker time") + time::Duration::seconds(delta));
                        replacement.metadata_digest[0] ^= 1;
                        for copy in &mut copies {
                            copy.state = DeleteRecoveryState::CommitFinished;
                            copy.commit_data_safe = true;
                            copy.current_digest = Some(replacement.metadata_digest);
                            copy.current_versions = vec![replacement.clone()];
                        }
                        // GC can leave the marker alone, or just the marker
                        // and an adopted witness without the live backup.
                        for survivors in [&copies[..1], &copies[..2], &copies[..]] {
                            assert_eq!(
                                finished_null_delete(survivors, incarnation, &HashSet::new(), &HashSet::from([Uuid::nil()])),
                                expected
                            );
                        }
                    }
                }
                let summary = set
                    .recover_delete_object(
                        bucket,
                        object,
                        DeleteRecoveryContext {
                            classify_generation_conflicts: true,
                            ..DeleteRecoveryContext::new(Some(incarnation), &|| true)
                        },
                    )
                    .await
                    .expect("recover after simulated crash");
                assert_eq!(
                    (summary.pending, summary.blocked, summary.conflicting_transaction),
                    (0, 0, None),
                    "{summary:?}"
                );
                if committed {
                    set.disks.write().await.rotate_right(if replacement { 11 } else { 12 });
                    if replacement {
                        assert_eq!(body(&store, bucket, None).await, b"new generation");
                        store
                            .delete_object(bucket, object, ObjectOptions::default())
                            .await
                            .expect("delete surviving replacement");
                    } else {
                        assert_eq!(summary.committed, 1);
                        assert!(roots.iter().all(|root| !root.join(STORAGE_FORMAT_FILE).exists()));
                    }
                } else {
                    assert_eq!(summary.rolled_back, 1);
                    assert_eq!(
                        roots
                            .iter()
                            .map(|root| root.is_dir().then(|| snapshot(root)))
                            .collect::<Vec<_>>(),
                        before
                    );
                }
                for disk in &disks {
                    let page = disk
                        .discover_delete_transactions(bucket, Some(object), None, 128)
                        .await
                        .expect("check receipt GC");
                    assert!(page.transactions.is_empty(), "{:?}", page.transactions);
                }
            }
            store
                .delete_bucket(bucket, &DeleteBucketOptions::default())
                .await
                .expect("no stuck receipts");
        } else if stamped {
            for opts in [
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
                ObjectOptions {
                    version_suspended: true,
                    ..Default::default()
                },
                ObjectOptions {
                    http_preconditions: Some(Default::default()),
                    ..Default::default()
                },
            ] {
                let result = store.delete_object(bucket, object, opts).await;
                assert!(result.is_err(), "only an unqualified unversioned request can resolve the split");
            }
            assert_eq!(
                roots
                    .iter()
                    .map(|root| root.is_dir().then(|| snapshot(root)))
                    .collect::<Vec<_>>(),
                before
            );
            assert_historical_delete(&store, bucket, &roots, None).await;
            assert!(!roots[11].join(&data_dir).exists(), "the marker must release the admitted shard");
            store
                .delete_object(bucket, object, ObjectOptions::default())
                .await
                .expect("delete replacement");
            store
                .delete_bucket(bucket, &DeleteBucketOptions::default())
                .await
                .expect("no stranded shard after ordinary split delete");
        } else {
            let delete = store.delete_object(bucket, object, ObjectOptions::default()).await;
            assert!(matches!(delete, Err(StorageError::MetadataGenerationSplit)), "{delete:?}");
            assert_eq!(
                roots
                    .iter()
                    .map(|root| root.is_dir().then(|| snapshot(root)))
                    .collect::<Vec<_>>(),
                before
            );
        }
    }

    async fn assert_historical_delete(store: &Arc<ECStore>, bucket: &str, roots: &[std::path::PathBuf], backup: Option<&str>) {
        let result = store
            .delete_object(bucket, "object", ObjectOptions::default())
            .await
            .expect("commit the unprotected null generation");
        assert!(result.name.is_empty(), "a partial generation must not create an accounting delta");
        assert!(roots.iter().all(|root| !root.join(STORAGE_FORMAT_FILE).exists()));
        if let Some(backup) = backup {
            assert!(
                roots
                    .iter()
                    .all(|root| !root.join(backup).join(crate::disk::STORAGE_FORMAT_FILE_BACKUP).exists())
            );
        }
        let head = store.get_object_info(bucket, "object", &ObjectOptions::default()).await;
        assert!(matches!(head, Err(StorageError::ObjectNotFound(_, _))), "{head:?}");
        let retry = store.delete_object(bucket, "object", ObjectOptions::default()).await;
        assert!(matches!(retry, Ok(_) | Err(StorageError::ObjectNotFound(_, _))), "{retry:?}");
        put(store, bucket, b"replacement", false).await;
        assert_eq!(body(store, bucket, None).await, b"replacement");
    }

    #[tokio::test]
    async fn historical_delete_metadata_subquorum_preserves_protected_inline_backups() {
        exercise_historical_inline("historical-delete-inline-backup", true).await;
    }

    #[tokio::test]
    async fn historical_delete_metadata_subquorum_commits_matching_inline_backups() {
        exercise_historical_inline("historical-delete-inline-commit", false).await;
    }

    async fn exercise_historical_inline(bucket: &str, protected: bool) {
        let object = "object";
        let (dirs, store, disks) = fixture_with_drive_count(bucket, 16).await;
        store.pools[0].disk_set[0].set_test_storage_class_config(
            crate::config::storageclass::lookup_config_for_pools_without_env(&rustfs_config::server_config::KVS::new(), &[16])
                .expect("EC 12+4 fixture configuration"),
        );
        put(&store, bucket, b"historical inline object", false).await;
        let roots: Vec<_> = dirs.iter().map(|dir| dir.path().join(bucket).join(object)).collect();
        let backup_id = Uuid::new_v4().to_string();
        for (index, (root, disk)) in roots.iter().zip(&disks).enumerate().skip(8) {
            let mut source = disk
                .read_version(
                    "",
                    bucket,
                    object,
                    "",
                    &ReadOptions {
                        read_data: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("read current inline metadata before seeding its rollback backup");
            assert_eq!((source.erasure.data_blocks, source.erasure.parity_blocks), (12, 4));
            assert!(source.inline_data());
            assert!(source.data.is_some(), "backup must retain the inline payload");
            let raw = if protected && index == 15 {
                source.metadata.insert("x-amz-object-lock-legal-hold".into(), "ON".into());
                let mut backup = rustfs_filemeta::FileMeta::new();
                backup.add_version(source).expect("create protected rollback metadata");
                backup.marshal_msg().expect("encode protected rollback metadata")
            } else {
                std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("copy original metadata for this drive")
            };
            let backup_dir = root.join(&backup_id);
            std::fs::create_dir(&backup_dir).expect("create legacy backup directory");
            std::fs::write(backup_dir.join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), raw).expect("seed legacy rollback evidence");
            if index >= 10 {
                std::fs::remove_file(root.join(STORAGE_FORMAT_FILE)).expect("remove this replica's current metadata");
            }
        }
        let before: Vec<_> = roots.iter().map(|root| snapshot(root)).collect();
        store.pools[0].disk_set[0]
            .invalidate_get_object_metadata_cache(bucket, object)
            .await;

        let head = store.get_object_info(bucket, object, &ObjectOptions::default()).await;
        assert!(matches!(head, Err(StorageError::ObjectNotFound(_, _))), "{head:?}");
        if !protected {
            // A separate legacy receipt cannot be adopted as a pure write backup.
            let receipt = roots[15]
                .join(&backup_id)
                .join(crate::disk::local::DELETE_QUORUM_COMMITTED_FILE);
            std::fs::write(&receipt, b"").expect("seed a legacy commit witness");
            let delete = store.delete_object(bucket, object, ObjectOptions::default()).await;
            assert!(matches!(delete, Err(StorageError::InsufficientReadQuorum(_, _))), "{delete:?}");
            assert_eq!(std::fs::read(&receipt).expect("preserve witness"), b"");
            std::fs::remove_file(&receipt).expect("restore the pure backup fixture");
            assert_eq!(roots.iter().map(|root| snapshot(root)).collect::<Vec<_>>(), before);
            assert_historical_delete(&store, bucket, &roots, Some(&backup_id)).await;
            return;
        }
        let delete = store.delete_object(bucket, object, ObjectOptions::default()).await;
        assert!(matches!(delete, Err(StorageError::InsufficientReadQuorum(_, _))), "{delete:?}");
        let (_, bulk_errors) = store
            .delete_objects(
                bucket,
                vec![crate::storage_api_contracts::object::ObjectToDelete {
                    object_name: object.to_owned(),
                    ..Default::default()
                }],
                ObjectOptions::default(),
            )
            .await;
        assert!(
            matches!(bulk_errors.as_slice(), [Some(StorageError::InsufficientReadQuorum(_, _))]),
            "{bulk_errors:?}"
        );
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");
        let heal = store
            .heal_object_at_incarnation(
                bucket,
                object,
                "",
                incarnation,
                &HealOpts {
                    remove: true,
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(heal, Err(StorageError::DeleteRecoveryLegacyAmbiguous))
                || matches!(&heal, Ok(report) if matches!(report.error, Some(StorageError::DeleteRecoveryLegacyAmbiguous)) && report.absence.is_none()),
            "{heal:?}"
        );
        let after: Vec<_> = roots.iter().map(|root| snapshot(root)).collect();
        assert_eq!(
            after, before,
            "single DELETE, bulk DELETE and heal must retain protected rollback backups"
        );
    }

    #[tokio::test]
    async fn delete_recovery_marker_source_heal_preserves_foreign_history_and_damaged_data() {
        for shape in [
            "purged-source",
            "interrupted-source",
            "live-backup",
            "foreign",
            "partial-history",
            "damaged-data",
            "causal-cycle",
        ] {
            let bucket = "recover-marker-source-guards";
            let (dirs, store) = isolated_store_over_temp_disks().await;
            store.pools[0].stop_endpoint_monitor_for_test().await;
            store.background_cancel_token().expect("fixture background token").cancel();
            tokio::task::yield_now().await;
            init_bucket_metadata_sys(store.clone(), Vec::new()).await;
            store
                .make_bucket(
                    bucket,
                    &MakeBucketOptions {
                        versioning_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
            let set = &store.pools[0].disk_set[0];
            let disks: Vec<_> = set.disk_inventory().await.into_iter().map(Option::unwrap).collect();
            let original = vec![71; 1024 * 1024];
            let oldest = put(&store, bucket, &original, true).await.unwrap();
            let first = put(&store, bucket, &original, true).await.unwrap();
            set.disks.write().await[3] = None;
            let payload = vec![72; 1024 * 1024];
            let source = put(&store, bucket, &payload, true).await.unwrap();
            let marker = store
                .delete_object(
                    bucket,
                    "object",
                    ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("publish marker while one member lacks the source version");
            let marker_id = marker.version_id.expect("the delete marker has a version ID");
            for absent in [source, marker_id] {
                assert_eq!(
                    disks[3]
                        .read_version("", bucket, "object", &absent.to_string(), &ReadOptions::default())
                        .await
                        .expect_err("the disconnected member must lack the source and marker"),
                    DiskError::FileVersionNotFound,
                    "{shape}: unexpected result reading version {absent}"
                );
            }
            set.disks.write().await[3] = Some(disks[3].clone());
            if matches!(shape, "purged-source" | "interrupted-source") {
                let creation = discover(&disks[0], bucket, Some("object")).await.unwrap()[0].transaction;
                let purge = applied(&store, &disks, bucket, Some(source), 3).await;
                for disk in &disks[..3] {
                    publish(disk, bucket, purge).await;
                }
                if shape == "interrupted-source" {
                    let state = disks[0].inspect_delete_transaction(bucket, "object", creation).await.unwrap();
                    let authority = state.journal.clone().unwrap();
                    let finished = disks[0]
                        .settle_delete_transaction(
                            bucket,
                            "object",
                            creation,
                            state.fingerprint,
                            DeleteRecoveryAction::FinishCommit,
                        )
                        .await
                        .unwrap();
                    disks[0]
                        .settle_delete_transaction(
                            bucket,
                            "object",
                            creation,
                            finished.fingerprint,
                            DeleteRecoveryAction::FinalizeCommit,
                        )
                        .await
                        .unwrap();
                    let proof = disks[1]
                        .inspect_delete_transaction(bucket, "object", purge)
                        .await
                        .unwrap()
                        .journal
                        .unwrap();
                    let lag = disks[3].inspect_delete_transaction(bucket, "object", creation).await.unwrap();
                    let adopted = disks[3]
                        .settle_delete_transaction(
                            bucket,
                            "object",
                            creation,
                            lag.fingerprint,
                            DeleteRecoveryAction::AdoptMarkerAfterPurge {
                                authority: Box::new(authority),
                                purge: Box::new(proof),
                            },
                        )
                        .await
                        .unwrap();
                    assert_eq!(adopted.state, DeleteRecoveryState::QuorumCommitted);
                    assert_eq!(adopted.current_digest, adopted.journal.unwrap().original_digest);
                }
                let mut context = DeleteRecoveryContext::new(Some(incarnation), &|| true);
                context.classify_generation_conflicts = true;
                context.repair_marker_source = true;
                let report = set.recover_delete_object(bucket, "object", context).await.expect(shape);
                assert_eq!((report.committed, report.blocked, report.pending), (2, 0, 0));
                for disk in &disks {
                    let state = disk.inspect_delete_transaction(bucket, "object", purge).await.unwrap();
                    assert_eq!(state.current_versions[0].version_id, Some(marker_id));
                    assert!(state.current_versions.iter().all(|v| v.version_id != Some(source)));
                    assert!(discover(disk, bucket, Some("object")).await.unwrap().is_empty());
                }
                continue;
            }
            if shape == "live-backup" {
                // With prerequisite repair disabled the older suffix must be
                // retried, so that a later full heal can restore the source.
                let mut context = DeleteRecoveryContext::new(Some(incarnation), &|| true);
                context.classify_generation_conflicts = true;
                context.repair_marker_source = false;
                let report = set.recover_delete_object(bucket, "object", context).await.unwrap();
                assert_eq!(report.conflicting_transaction, None);
                assert_eq!(report.pending, 1);
            }
            let mut first_info = disks[3]
                .read_version("", bucket, "object", &first.to_string(), &ReadOptions::default())
                .await
                .unwrap();
            match shape {
                "live-backup" => {
                    let root = dirs[3].path().join(bucket).join("object");
                    let backup = root.join(first_info.data_dir.unwrap().to_string()).join("xl.meta.bkp");
                    tokio::fs::write(backup, tokio::fs::read(root.join("xl.meta")).await.unwrap())
                        .await
                        .unwrap();
                }
                "foreign" => {
                    first_info.version_id = Some(Uuid::new_v4());
                    first_info.mod_time = Some(time::OffsetDateTime::now_utc());
                    disks[3].write_metadata("", bucket, "object", first_info).await.unwrap();
                }
                "partial-history" => {
                    disks[3]
                        .delete_version(
                            bucket,
                            "object",
                            FileInfo {
                                name: "object".into(),
                                version_id: Some(oldest),
                                ..Default::default()
                            },
                            false,
                            DeleteOptions::default(),
                        )
                        .await
                        .expect("remove the oldest member of the returning disk's history");
                    assert_eq!(
                        disks[3]
                            .read_version("", bucket, "object", &oldest.to_string(), &ReadOptions::default())
                            .await
                            .expect_err("the returning disk's history must be incomplete before heal"),
                        DiskError::FileVersionNotFound
                    );
                }
                "damaged-data" => {
                    // Three metadata sources meet write quorum, but corrupting
                    // two shards leaves fewer than EC2+2's two required readers.
                    for (index, disk) in disks.iter().take(2).enumerate() {
                        let info = disk
                            .read_version("", bucket, "object", &source.to_string(), &ReadOptions::default())
                            .await
                            .unwrap();
                        let part = dirs[index]
                            .path()
                            .join(bucket)
                            .join("object")
                            .join(info.data_dir.unwrap().to_string())
                            .join("part.1");
                        let mut bytes = tokio::fs::read(&part).await.unwrap();
                        *bytes.last_mut().unwrap() ^= 1;
                        tokio::fs::write(part, bytes).await.unwrap();
                    }
                }
                "causal-cycle" => {
                    for dir in dirs.iter().take(3) {
                        let root = dir.path().join(bucket).join("object");
                        let mut found = 0;
                        for entry in std::fs::read_dir(root).unwrap() {
                            let entry = entry.unwrap();
                            let prepared = entry.path().join("delete-prepared");
                            if !prepared.is_file() {
                                continue;
                            }
                            let transaction = entry.file_name().to_str().unwrap().to_owned();
                            let mut journal: serde_json::Value =
                                serde_json::from_slice(&std::fs::read(&prepared).unwrap()).unwrap();
                            journal["predecessors"] = serde_json::json!([transaction]);
                            std::fs::write(prepared, serde_json::to_vec(&journal).unwrap()).unwrap();
                            let receipt = entry.path().join(crate::disk::local::DELETE_QUORUM_COMMITTED_FILE);
                            if receipt.is_file() {
                                let mut value: serde_json::Value =
                                    serde_json::from_slice(&std::fs::read(&receipt).unwrap()).unwrap();
                                value["journal"] = journal;
                                std::fs::write(receipt, serde_json::to_vec(&value).unwrap()).unwrap();
                            }
                            found += 1;
                        }
                        assert_eq!(found, 1, "one active marker journal must exercise prerequisite rejection");
                    }
                }
                _ => unreachable!(),
            }
            let before: Vec<_> = dirs
                .iter()
                .map(|dir| snapshot(&dir.path().join(bucket).join("object")))
                .collect();
            let result = store
                .heal_object_at_incarnation(
                    bucket,
                    "object",
                    &source.to_string(),
                    incarnation,
                    &HealOpts {
                        scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
                        ..Default::default()
                    },
                )
                .await;
            if shape == "live-backup" {
                assert!(result.unwrap().error.is_none(), "plain live backups cannot block source repair");
                assert_eq!(body(&store, bucket, Some(source)).await, payload);
                assert_eq!(body(&store, bucket, Some(first)).await, original);
            } else {
                if matches!(shape, "foreign" | "partial-history") {
                    assert!(
                        matches!(
                            result.as_ref().err().or_else(|| result.as_ref().ok()?.error.as_ref()),
                            Some(StorageError::DeleteRecoveryGenerationConflict { bucket: name, object, transaction })
                            if name == bucket && object == "object" && !transaction.is_nil()
                        ),
                        "{shape}: a stable adoption conflict must stop durable MRF retries, got {result:?}"
                    );
                }
                assert!(result.is_err() || result.unwrap().error.is_some(), "{shape} must fail safely");
                for (dir, expected) in dirs.iter().zip(before) {
                    assert_eq!(snapshot(&dir.path().join(bucket).join("object")), expected, "{shape}");
                }
                if shape == "foreign" {
                    // A later purge shares the unresolved source. Preserve its receipt.
                    let later = applied_at(&store, &disks, bucket, Some(oldest), disks.len(), Uuid::max()).await;
                    for disk in &disks {
                        publish(disk, bucket, later).await;
                    }
                    let mut context = DeleteRecoveryContext::new(Some(incarnation), &|| true);
                    context.classify_generation_conflicts = true;
                    let report = set.recover_delete_object(bucket, "object", context).await.unwrap();
                    assert_eq!(report.committed, 0);
                    assert_eq!(report.blocked, 2);
                    assert!(report.conflicting_transaction.is_some_and(|id| id != later));
                    for disk in &disks {
                        let after = disk.inspect_delete_transaction(bucket, "object", later).await.unwrap();
                        assert_eq!(after.state, DeleteRecoveryState::QuorumCommitted);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_preprobe_does_not_wait_for_unrelated_disk() {
        let bucket = "recover-preprobe-slow-peer";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, b"pending source", false).await;
        applied(&store, &disks, bucket, None, 1).await;

        let peer = disks.last().expect("fixture has a peer");
        let crate::disk::Disk::Local(slow_disk) = peer.as_ref() else {
            panic!("fixture must provide a local disk");
        };
        let _held = slow_disk
            .get_disk()
            .lock_delete_discovery_bucket(bucket)
            .await
            .expect("hold the unrelated disk's raw discovery lease");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), discover(peer, bucket, None))
                .await
                .is_err(),
            "the held lease must actually stall that disk's discovery"
        );

        let set = &store.pools[0].disk_set[0];
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                set.has_pending_delete_recovery_transactions(bucket, None),
            )
            .await
            .expect("positive evidence on the healthy disk must finish the read-only probe")
        );
    }

    #[tokio::test]
    async fn delete_recovery_admin_prefix_excludes_other_keys_and_restores_hidden_match() {
        let bucket = "recover-prefix-scope";
        let (dirs, store, disks) = fixture(bucket).await;
        let original = vec![27; 4096];
        put(&store, bucket, &original, false).await;
        let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
        let outside = store
            .recover_delete_prefix_at_incarnation(bucket, "other/", None, &HealOpts::default())
            .await
            .expect("inspect unrelated prefix");
        assert!(outside.is_none());
        for dir in &dirs {
            assert!(
                dir.path()
                    .join(bucket)
                    .join("object")
                    .join(transaction.to_string())
                    .join("xl.meta.bkp")
                    .exists()
            );
        }
        let matching = store
            .recover_delete_prefix_at_incarnation(bucket, "obj", None, &HealOpts::default())
            .await
            .expect("recover matching hidden key")
            .expect("report matching transaction");
        assert!(matching.detail.contains("rolled_back=1"));
        assert_eq!(body(&store, bucket, None).await, original);
    }

    #[tokio::test]
    async fn delete_recovery_admin_prefix_matches_logical_directory_objects() {
        let bucket = "recover-directory-prefix";
        let (dirs, store, disks) = fixture(bucket).await;
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        for (logical, outside) in [("dir/", "dir_"), ("a/b/", "a/b_")] {
            put_at(&store, bucket, logical, Vec::new(), false).await;
            let physical = rustfs_utils::path::encode_dir_object(logical);
            let transaction = Uuid::new_v4();
            disks[0]
                .delete_version_recoverable(
                    bucket,
                    &physical,
                    FileInfo {
                        name: physical.clone(),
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
                .expect("prepare directory delete without publishing a set decision");
            let proof = dirs[0]
                .path()
                .join(bucket)
                .join(&physical)
                .join(transaction.to_string())
                .join("xl.meta.bkp");
            assert!(proof.exists(), "directory delete must have recoverable evidence");
            assert!(
                store
                    .recover_delete_prefix_at_incarnation(bucket, outside, None, &HealOpts::default())
                    .await
                    .expect("unrelated prefix")
                    .is_none()
            );
            assert!(proof.exists(), "unrelated prefix must leave the transaction pending");
            let matching = store
                .recover_delete_prefix_at_incarnation(bucket, logical, None, &HealOpts::default())
                .await
                .expect("matching directory prefix")
                .expect("directory transaction report");
            assert!(matching.detail.contains("rolled_back=1"), "{}", matching.detail);
            assert!(!proof.exists(), "matching prefix must settle the transaction");
            assert!(
                store
                    .get_object_info(bucket, logical, &ObjectOptions::default())
                    .await
                    .is_ok()
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_set_commits_receipt_and_unblocks_bucket() {
        let bucket = "recover-committed";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![22; 1024 * 1024], false).await;
        let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
        publish(&disks[0], bucket, transaction).await;
        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("complete certified delete");
        assert!(
            report.detail.contains("committed=1"),
            "certified replay must be reported: {}",
            report.detail
        );
        assert!(
            store
                .get_object_info(bucket, "object", &ObjectOptions::default())
                .await
                .is_err()
        );
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("non-force bucket deletion must succeed after proof GC");
    }

    /// rustfs/rustfs#9671: an overwrite interrupted after publishing leaves the
    /// replaced generation's backup on the drives it reached. Heal converges
    /// the remaining drives past that residue once the successor is committed,
    /// and keeps failing closed while the backup may still be needed.
    #[tokio::test]
    async fn heal_converges_past_superseded_overwrite_backups() {
        for (stale, locked_quorum) in [(0, false), (1, false), (2, false), (0, true)] {
            let bucket = format!("heal-superseded-backup-{stale}-{locked_quorum}");
            let bucket = bucket.as_str();
            let (dirs, store, disks) = fixture(bucket).await;
            put(&store, bucket, &vec![71; 1024 * 1024], false).await;
            let previous: Vec<_> = dirs
                .iter()
                .map(|dir| snapshot(&dir.path().join(bucket).join("object")))
                .collect();
            let old_data_dir = rustfs_filemeta::FileMeta::load(&previous[0][std::path::Path::new(STORAGE_FORMAT_FILE)])
                .expect("decode replaced generation")
                .get_data_dirs()
                .expect("replaced data directory")
                .into_iter()
                .flatten()
                .next()
                .expect("external payload data directory")
                .to_string();
            let latest = vec![72; 1024 * 1024];
            put(&store, bucket, &latest, false).await;
            if locked_quorum {
                for disk in &disks[1..] {
                    let mut successor = disk
                        .read_version("", bucket, "object", "", &ReadOptions::default())
                        .await
                        .expect("read successor metadata");
                    successor.mod_time = successor.mod_time.map(|time| time + std::time::Duration::from_secs(1));
                    successor
                        .metadata
                        .insert("x-amz-object-lock-legal-hold".to_owned(), "ON".to_owned());
                    disk.write_metadata("", bucket, "object", successor)
                        .await
                        .expect("write locked successor metadata");
                }
            }
            // The last `stale` drives never saw the overwrite. The others kept
            // the replaced parts and their backup beside the new metadata.
            let reached = disks.len() - stale;
            for (index, dir) in dirs.iter().enumerate() {
                let root = dir.path().join(bucket).join("object");
                if index >= reached {
                    tokio::fs::remove_dir_all(&root)
                        .await
                        .expect("return the drive to the replaced generation");
                }
                for (relative, bytes) in &previous[index] {
                    if index < reached && !relative.starts_with(&old_data_dir) {
                        continue;
                    }
                    let path = root.join(relative);
                    tokio::fs::create_dir_all(path.parent().expect("replaced file parent"))
                        .await
                        .expect("replaced generation directory");
                    tokio::fs::write(path, bytes).await.expect("replaced generation bytes");
                }
                if index < reached && (!locked_quorum || index == 0) {
                    tokio::fs::write(
                        root.join(&old_data_dir).join("xl.meta.bkp"),
                        &previous[index][std::path::Path::new(STORAGE_FORMAT_FILE)],
                    )
                    .await
                    .expect("retained overwrite backup");
                }
            }
            let seeded: Vec<_> = dirs
                .iter()
                .map(|dir| snapshot(&dir.path().join(bucket).join("object")))
                .collect();
            let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
            let failure = match store
                .heal_object_at_incarnation(bucket, "object", "", incarnation, &HealOpts::default())
                .await
            {
                Ok(result) => result.error,
                Err(error) => Some(error),
            };
            if locked_quorum || reached < store.pools[0].disk_set[0].default_write_quorum() {
                assert!(
                    matches!(failure, Some(StorageError::DeleteRecoveryLegacyAmbiguous)),
                    "stale={stale}, locked_quorum={locked_quorum}: the backup must remain blocked: {failure:?}"
                );
                for (index, dir) in dirs.iter().enumerate() {
                    assert_eq!(
                        snapshot(&dir.path().join(bucket).join("object")),
                        seeded[index],
                        "stale={stale}: member {index} keeps both generations"
                    );
                }
                continue;
            }
            assert!(failure.is_none(), "stale={stale}: heal must converge: {failure:?}");
            for (index, dir) in dirs.iter().enumerate() {
                let files = snapshot(&dir.path().join(bucket).join("object"));
                assert!(
                    files.contains_key(std::path::Path::new(STORAGE_FORMAT_FILE)),
                    "stale={stale}: member {index} holds live metadata"
                );
                assert!(
                    files.keys().all(|path| !path.starts_with(&old_data_dir)),
                    "stale={stale}: member {index} retains replaced generation residue: {:?}",
                    files.keys().collect::<Vec<_>>()
                );
                assert_eq!(
                    files.keys().filter(|path| path.ends_with("part.1")).count(),
                    1,
                    "stale={stale}: member {index} holds exactly the live shard"
                );
            }
            assert_eq!(body(&store, bucket, None).await, latest, "stale={stale}");
        }
    }

    #[tokio::test]
    async fn unanimous_overwrite_backup_reports_cannot_authorize_a_protected_successor() {
        use crate::set_disk::core::io_primitives::disk_call_counters;

        let bucket = "heal-superseded-backup-old-peers";
        let object = "superseded-backup-proof-reuse";
        let (_dirs, store, disks) = fixture(bucket).await;
        put_at(&store, bucket, object, vec![73; 1024 * 1024], false).await;
        let disks: Vec<_> = disks.into_iter().map(Some).collect();
        let transaction = Uuid::new_v4();
        let observed = inspect(&disks, bucket, object, transaction, None)
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .expect("inspect ordinary successor");
        let versions = unanimous_live_versions(&observed).expect("all drives agree on the ordinary successor");
        let reads = disk_call_counters::observe(object);
        let mut verified = None;
        for _ in 0..2 {
            assert!(
                verify_unprotected_successor(&disks, versions, bucket, object, &mut verified)
                    .await
                    .expect("verify ordinary successor")
            );
        }
        assert_eq!(reads.total(disk_call_counters::KIND_READ_VERSION), 1);

        for disk in disks.iter().flatten() {
            let mut successor = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("read successor metadata");
            successor
                .metadata
                .insert("x-amz-object-lock-legal-hold".to_owned(), "ON".to_owned());
            disk.write_metadata("", bucket, object, successor)
                .await
                .expect("write protected successor metadata");
        }
        let mut copies = inspect(&disks, bucket, object, transaction, None)
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .expect("inspect unanimous metadata");
        // Model an older peer that approved supersession based on its backup alone.
        copies[0].state = DeleteRecoveryState::LegacyAmbiguous;
        copies[0].commit_data_safe = true;
        assert!(superseded_write_backup_group(&copies));
        let versions = unanimous_live_versions(&copies).expect("all members report the same protected successor");
        assert!(
            !verify_unprotected_successor(&disks, versions, bucket, object, &mut verified)
                .await
                .expect("verify physical successor"),
            "old peer reports must not authorize discarding a backup beside a protected successor"
        );
        assert_eq!(reads.total(disk_call_counters::KIND_READ_VERSION), 2);
    }

    #[tokio::test]
    async fn delete_recovery_committed_generation_finishes_beside_stale_write_backup() {
        let bucket = "recover-stale-write-backup";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![81; 1024 * 1024], false).await;
        let originals: Vec<_> = dirs
            .iter()
            .map(|dir| snapshot(&dir.path().join(bucket).join("object")))
            .collect();
        let metadata: Vec<_> = originals
            .iter()
            .map(|files| {
                files
                    .get(std::path::Path::new(STORAGE_FORMAT_FILE))
                    .expect("old generation metadata")
                    .clone()
            })
            .collect();
        let old_data_dir = rustfs_filemeta::FileMeta::load(&metadata[0])
            .expect("decode old generation")
            .get_data_dirs()
            .expect("old generation data directory")
            .into_iter()
            .flatten()
            .next()
            .expect("external payload data directory");
        put(&store, bucket, &vec![82; 1024 * 1024], false).await;
        for (index, dir) in dirs.iter().enumerate() {
            let root = dir.path().join(bucket).join("object");
            if index == disks.len() - 1 {
                tokio::fs::remove_dir_all(&root)
                    .await
                    .expect("replace returning member with its old generation");
            }
            for (relative, bytes) in &originals[index] {
                if index != disks.len() - 1 && !relative.starts_with(old_data_dir.to_string()) {
                    continue;
                }
                let path = root.join(relative);
                tokio::fs::create_dir_all(path.parent().expect("source file parent"))
                    .await
                    .expect("restore old generation directory");
                tokio::fs::write(path, bytes).await.expect("restore old generation bytes");
            }
            if index != disks.len() - 1 {
                tokio::fs::write(root.join(old_data_dir.to_string()).join("xl.meta.bkp"), &metadata[index])
                    .await
                    .expect("retain stale write backup beside older payload");
            }
        }
        let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
        for disk in &disks {
            publish(disk, bucket, transaction).await;
        }
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("recovery bucket identity");
        let before_preview: Vec<_> = dirs
            .iter()
            .map(|dir| snapshot(&dir.path().join(bucket).join("object")))
            .collect();
        let mut preview_context = DeleteRecoveryContext::new(Some(incarnation), &|| true);
        preview_context.explicit_delete = true;
        preview_context.dry_run = true;
        let preview = store.pools[0].disk_set[0]
            .recover_delete_object(bucket, "object", preview_context)
            .await
            .expect("preview fresh removal beside unfinished certified receipts");
        assert_eq!(preview.reclaimed, 1, "fresh intent covers eligible legacy residue beside QuorumCommitted");
        assert_eq!(preview.committed, 1);
        assert_eq!(preview.blocked, 0);
        assert_eq!(preview.pending, 0);
        for (index, dir) in dirs.iter().enumerate() {
            assert_eq!(
                snapshot(&dir.path().join(bucket).join("object")),
                before_preview[index],
                "dry-run member {index}"
            );
        }
        let report = store.pools[0].disk_set[0]
            .recover_delete_object(bucket, "object", DeleteRecoveryContext::new(Some(incarnation), &|| true))
            .await
            .expect("an unrelated backup cannot prevent the certified transaction from finishing");
        assert_eq!(report.committed, 1, "the shared transaction finishes on all members");
        assert_eq!(report.pending, 0, "no certified payload remains pending");
        assert_eq!(report.blocked, 1, "the uncertified older backup remains explicit recovery work");
        for (index, disk) in disks.iter().enumerate() {
            let state = disk
                .inspect_delete_transaction(bucket, "object", transaction)
                .await
                .expect("inspect completed certified transaction");
            assert_eq!(state.state, DeleteRecoveryState::CommitFinished, "member {index}");
            let root = dirs[index].path().join(bucket).join("object");
            assert!(
                !root.join(STORAGE_FORMAT_FILE).exists(),
                "deleted metadata remains absent on member {index}"
            );
            if index != disks.len() - 1 {
                assert_eq!(
                    tokio::fs::read(root.join(old_data_dir.to_string()).join("xl.meta.bkp"))
                        .await
                        .expect("uncertified write backup survives"),
                    metadata[index],
                    "member {index} preserves the ambiguous older generation"
                );
            } else {
                assert!(
                    !root.join(old_data_dir.to_string()).exists(),
                    "the certified older member reclaims its payload"
                );
            }
        }
        for (index, dir) in dirs.iter().enumerate().take(disks.len() - 1) {
            let source = rustfs_filemeta::FileMeta::load(&metadata[index]).expect("decode backup before protection");
            let mut protected = rustfs_filemeta::FileMeta::new();
            for version in &source.versions {
                let mut info = version.into_fileinfo(bucket, "object", true).expect("backup version");
                info.metadata.insert("x-amz-object-lock-legal-hold".into(), "ON".into());
                protected.add_version(info).expect("protect ambiguous backup");
            }
            tokio::fs::write(
                dir.path()
                    .join(bucket)
                    .join("object")
                    .join(old_data_dir.to_string())
                    .join("xl.meta.bkp"),
                protected.marshal_msg().expect("encode protected backup"),
            )
            .await
            .expect("persist protected ambiguous generation");
        }
        let protected: Vec<_> = dirs
            .iter()
            .map(|dir| snapshot(&dir.path().join(bucket).join("object")))
            .collect();
        assert!(
            store.delete_object(bucket, "object", ObjectOptions::default()).await.is_err(),
            "an existing delete decision cannot authorize removing protected legacy metadata"
        );
        for (index, dir) in dirs.iter().enumerate() {
            assert_eq!(
                snapshot(&dir.path().join(bucket).join("object")),
                protected[index],
                "protected member {index}"
            );
        }
        for (index, dir) in dirs.iter().enumerate().take(disks.len() - 1) {
            tokio::fs::write(
                dir.path()
                    .join(bucket)
                    .join("object")
                    .join(old_data_dir.to_string())
                    .join("xl.meta.bkp"),
                &metadata[index],
            )
            .await
            .expect("restore unprotected backup fixture");
        }
        store
            .delete_object(bucket, "object", ObjectOptions::default())
            .await
            .expect("a fresh authorized delete reclaims safe absent-key legacy residue");
        for disk in &disks {
            assert!(
                discover(disk, bucket, Some("object"))
                    .await
                    .expect("inspect final recovery residue")
                    .is_empty(),
                "the fresh delete finalizes every retained decision"
            );
        }
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("the fully reclaimed object no longer blocks bucket removal");
    }

    #[tokio::test]
    async fn delete_recovery_set_handles_prepared_subset() {
        let bucket = "recover-subset";
        let (_dirs, store, disks) = fixture(bucket).await;
        let original = vec![23; 4096];
        put(&store, bucket, &original, false).await;
        applied(&store, &disks, bucket, None, 1).await;
        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("untouched peers remain valid evidence");
        assert!(report.detail.contains("rolled_back=1"));
        assert_eq!(body(&store, bucket, None).await, original);
    }

    #[tokio::test]
    async fn delete_recovery_set_adopts_untouched_returning_peer() {
        let bucket = "recover-untouched";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![24; 1024 * 1024], false).await;
        let transaction = applied(&store, &disks, bucket, None, 3).await;
        for disk in disks.iter().take(3) {
            publish(disk, bucket, transaction).await;
        }
        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("matching untouched generation must converge");
        assert!(report.detail.contains("committed=1"));
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("returning old replica must not leave bucket residue");
    }

    #[tokio::test]
    async fn delete_recovery_parks_unproven_null_marker_replacement() {
        let bucket = "recover-unproven-null-marker";
        let (dirs, store, disks) = fixture(bucket).await;
        let set = &store.pools[0].disk_set[0];
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        let first = time::OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("first marker timestamp");
        let marker = |seconds| {
            let mut request = FileInfo {
                name: "object".to_owned(),
                mod_time: Some(first + time::Duration::seconds(seconds)),
                deleted: true,
                mark_deleted: true,
                ..FileInfo::default()
            };
            request.set_delete_marker_incarnation(incarnation);
            request
        };
        for disk in &disks {
            disk.delete_version(bucket, "object", marker(0), true, DeleteOptions::default())
                .await
                .expect("write the initial null marker");
        }
        let transaction = Uuid::new_v4();
        for (disk, dir) in disks.iter().zip(&dirs).take(3) {
            disk.delete_version_recoverable(
                bucket,
                "object",
                marker(1),
                false,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    delete_recovery_bucket_incarnation: Some(incarnation),
                    ..DeleteOptions::default()
                },
            )
            .await
            .expect("prepare the null marker replacement on quorum");
            let prepared = disk
                .inspect_delete_transaction(bucket, "object", transaction)
                .await
                .expect("inspect preparation");
            assert_eq!(prepared.state, DeleteRecoveryState::NewPrepared);
            let mut journal = prepared.journal.expect("marker replacement journal");
            assert!(journal.data_dirs.is_empty());
            assert!(journal.original_versions.first().is_some_and(|source| source.deleted));
            // Model the retained journal whose old and new DelObj share the same
            // null slot. Fixture encoding can record the nil UUID as removed.
            journal.deleted_versions.clear();
            let path = dir
                .path()
                .join(bucket)
                .join("object")
                .join(transaction.to_string())
                .join("delete-prepared");
            std::fs::write(path, serde_json::to_vec(&journal).expect("encode prepared Case B journal"))
                .expect("install the preparation without removed versions");
            publish(disk, bucket, transaction).await;
        }
        let committed = disks[0]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("inspect the committed marker replacement");
        assert_eq!(committed.state, DeleteRecoveryState::QuorumCommitted);
        let journal = committed.journal.expect("marker replacement journal");
        assert!(journal.deleted_versions.is_empty());
        // A plain repeated DELETE can update the existing marker in place.
        // Explicitly install a different generation on the returning drive.
        disks[3]
            .write_metadata("", bucket, "object", marker(2))
            .await
            .expect("replace the marker on the returning drive with an uncertified generation");
        let returning = disks[3]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("inspect the returning drive");
        assert_eq!(returning.state, DeleteRecoveryState::Absent);
        assert!(!journal.matches_adoption_source(&returning.current_versions));

        let before: Vec<_> = dirs.iter().map(|dir| snapshot(&dir.path().join(bucket))).collect();
        let mut context = DeleteRecoveryContext::new(Some(incarnation), &|| true);
        context.classify_generation_conflicts = true;
        let summary = set
            .recover_delete_object(bucket, "object", context)
            .await
            .expect("a stable null marker conflict is a typed blocked outcome");
        assert_eq!(summary.blocked, 1);
        assert_eq!(summary.conflicting_transaction, Some(transaction));
        assert!(matches!(
            summary.unresolved_heal_error(bucket, "object"),
            Some(StorageError::DeleteRecoveryGenerationConflict { transaction: id, .. }) if id == transaction
        ));
        for (dir, expected) in dirs.iter().zip(before) {
            assert_eq!(snapshot(&dir.path().join(bucket)), expected, "keep the marker and every receipt");
        }
    }

    #[tokio::test]
    async fn delete_recovery_repairs_only_suffixes_with_a_safe_source() {
        for shape in [
            "null",
            "marker",
            "multiple",
            "mixed-legacy",
            "prepared-source",
            "committed-source",
        ] {
            let bucket = "marker-suffix-no-source";
            let (dirs, store, disks) = fixture(bucket).await;
            let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
            let oldest = put(&store, bucket, &[3; 4096], true).await.unwrap();
            let path = dirs[3].path().join(bucket).join("object/xl.meta");
            let suffix = tokio::fs::read(&path).await.unwrap();
            if shape == "marker" {
                store
                    .delete_object(
                        bucket,
                        "object",
                        ObjectOptions {
                            versioned: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
            } else {
                put(&store, bucket, &vec![4; 1024 * 1024], shape != "null").await;
            }
            tokio::fs::write(&path, &suffix).await.unwrap();
            let transaction = Uuid::new_v4();
            let original = tokio::fs::read(dirs[0].path().join(bucket).join("object/xl.meta"))
                .await
                .unwrap();
            let request = FileInfo {
                name: "object".into(),
                version_id: Some(Uuid::new_v4()),
                mod_time: Some(time::OffsetDateTime::now_utc()),
                deleted: true,
                mark_deleted: true,
                ..Default::default()
            };
            for (i, disk) in disks[..3].iter().enumerate() {
                disk.delete_version_recoverable(
                    bucket,
                    "object",
                    request.clone(),
                    false,
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        delete_recovery_bucket_incarnation: Some(incarnation),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
                if i != 0 || shape != "prepared-source" {
                    publish(disk, bucket, transaction).await;
                }
                if i == 0 && shape.ends_with("-source") {
                    let tmp = dirs[0].path().join("restored");
                    tokio::fs::write(&tmp, &original).await.unwrap();
                    tokio::fs::rename(tmp, dirs[0].path().join(bucket).join("object/xl.meta"))
                        .await
                        .unwrap();
                }
            }
            let source = disks[0]
                .inspect_delete_transaction(bucket, "object", transaction)
                .await
                .unwrap()
                .journal
                .unwrap();
            let behind = disks[3]
                .inspect_delete_transaction(bucket, "object", transaction)
                .await
                .unwrap();
            assert!(
                source.original_versions.len() > behind.current_versions.len()
                    && source.original_versions.ends_with(&behind.current_versions),
                "{shape}"
            );
            if shape == "committed-source" {
                let mut copies = join_all(
                    disks
                        .iter()
                        .map(|disk| disk.inspect_delete_transaction(bucket, "object", transaction)),
                )
                .await
                .into_iter()
                .collect::<Result<Vec<_>>>()
                .unwrap();
                let mut witness = copies[1].clone();
                witness.state = DeleteRecoveryState::CommitFinished;
                witness.current_digest = None;
                witness.current_versions.clear();
                let journal = witness.journal.as_mut().unwrap();
                journal.original_digest = None;
                journal.target_digest = None;
                copies.insert(0, witness);
                assert_eq!(
                    marker_source_to_repair(&copies, Some(incarnation)).as_ref(),
                    source.original_versions.first()
                );
            }
            if shape == "mixed-legacy" {
                let disk = &disks[0];
                let state = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                let finished = disk
                    .settle_delete_transaction(
                        bucket,
                        "object",
                        transaction,
                        state.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .unwrap();
                disk.settle_delete_transaction(
                    bucket,
                    "object",
                    transaction,
                    finished.fingerprint,
                    DeleteRecoveryAction::FinalizeCommit,
                )
                .await
                .unwrap();
                let legacy = dirs[1].path().join(bucket).join("object").join(Uuid::new_v4().to_string());
                std::fs::create_dir_all(&legacy).unwrap();
                std::fs::write(legacy.join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), &suffix).unwrap();
                std::fs::write(legacy.join(crate::disk::local::DELETE_QUORUM_COMMITTED_FILE), b"").unwrap();
                let mut context = DeleteRecoveryContext::new(Some(incarnation), &|| true);
                context.classify_generation_conflicts = true;
                context.repair_marker_source = false;
                let report = store.pools[0].disk_set[0]
                    .recover_delete_object(bucket, "object", context)
                    .await
                    .unwrap();
                assert_eq!(report.pending, 1);
                assert_eq!(report.conflicting_transaction, None);
            }
            if shape == "multiple" {
                let later = applied_at(&store, &disks, bucket, Some(oldest), 3, Uuid::max()).await;
                for disk in &disks[..3] {
                    publish(disk, bucket, later).await;
                }
            }
            let mut context = DeleteRecoveryContext::new(Some(incarnation), &|| true);
            context.classify_generation_conflicts = true;
            context.repair_marker_source = true;
            let report = store.pools[0].disk_set[0]
                .recover_delete_object(bucket, "object", context)
                .await
                .unwrap();
            assert_eq!(report.pending, 0, "{shape}");
            if shape.ends_with("-source") || shape == "multiple" {
                assert_eq!(report.conflicting_transaction, None);
                assert_eq!(report.committed, if shape == "multiple" { 2 } else { 1 });
                for disk in &disks {
                    let state = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                    assert_eq!(state.current_versions[0].version_id, request.version_id);
                    if shape == "multiple" {
                        assert!(state.current_versions.iter().all(|v| v.version_id != Some(oldest)));
                    }
                }
                continue;
            }
            if shape == "mixed-legacy" {
                assert_eq!(report.conflicting_transaction, None);
                assert_eq!(report.committed, 1);
                assert_eq!(report.legacy_ambiguous, 1);
                let result = disks[3]
                    .inspect_delete_transaction(bucket, "object", transaction)
                    .await
                    .unwrap();
                assert_eq!(result.current_versions[0].version_id, request.version_id);
                continue;
            }
            assert_eq!(report.conflicting_transaction, Some(transaction), "{shape}");
            assert_eq!(tokio::fs::read(&path).await.unwrap(), suffix);
        }
    }

    async fn publish_versioned_marker(disks: &[DiskStore], bucket: &str, incarnation: Uuid, skip: Option<usize>) -> Uuid {
        let marker = Uuid::new_v4();
        let tx = Uuid::new_v4();
        let request = FileInfo {
            name: "object".into(),
            version_id: Some(marker),
            mod_time: Some(time::OffsetDateTime::now_utc()),
            deleted: true,
            mark_deleted: true,
            ..Default::default()
        };
        for (i, disk) in disks.iter().enumerate() {
            if Some(i) == skip {
                continue;
            }
            disk.delete_version_recoverable(
                bucket,
                "object",
                request.clone(),
                false,
                DeleteOptions {
                    old_data_dir: Some(tx),
                    delete_recovery_bucket_incarnation: Some(incarnation),
                    ..Default::default()
                },
            )
            .await
            .expect("prepare creation");
            publish(disk, bucket, tx).await;
        }
        marker
    }

    async fn stage_version_batch(disks: &[DiskStore], bucket: &str, incarnation: Uuid, ids: &[Uuid], commit: bool) -> Uuid {
        let tx = Uuid::new_v4();
        for disk in disks {
            let versions = ids
                .iter()
                .map(|id| FileInfo {
                    name: "object".into(),
                    version_id: Some(*id),
                    ..Default::default()
                })
                .collect();
            let results = disk
                .delete_versions_recoverable_with_namespace_owner(
                    bucket,
                    vec![crate::disk::FileInfoVersions {
                        name: "object".into(),
                        versions,
                        ..Default::default()
                    }],
                    DeleteOptions {
                        old_data_dir: Some(tx),
                        recoverable_delete: true,
                        delete_recovery_bucket_incarnation: Some(incarnation),
                        ..Default::default()
                    },
                    None,
                )
                .await;
            assert_eq!(results, vec![None]);
            if commit {
                publish(disk, bucket, tx).await;
            }
        }
        tx
    }

    #[tokio::test]
    async fn delete_recovery_rolls_back_witnessed_marker_batch_after_disjoint_purge() {
        let bucket = "witnessed-markers";
        let (_dirs, store, disks) = fixture_with_drive_count(bucket, 6).await;
        let data = put(&store, bucket, &[42; 4096], true).await.unwrap();
        let inc = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
        let mut pending = Vec::new();
        for _ in 0..16 {
            pending.push(publish_versioned_marker(&disks, bucket, inc, None).await);
        }
        // Some earlier creations missed the drive that will witness the rollback.
        let mut committed = vec![data];
        for i in 0..6 {
            committed.push(publish_versioned_marker(&disks, bucket, inc, (i < 4).then_some(0)).await);
        }
        stage_version_batch(&disks, bucket, inc, &committed, true).await;
        let prepared = stage_version_batch(&disks[1..], bucket, inc, &pending, false).await;
        let witness = disks[0]
            .inspect_delete_transaction(bucket, "object", prepared)
            .await
            .unwrap()
            .current_versions;
        assert_eq!(witness.len(), pending.len());
        assert!(
            witness
                .iter()
                .all(|v| v.deleted && v.version_id.is_some_and(|id| pending.contains(&id)))
        );
        let set = &store.pools[0].disk_set[0];
        for dry_run in [true, false, false] {
            let mut context = DeleteRecoveryContext::new(Some(inc), &|| true);
            context.classify_generation_conflicts = true;
            context.dry_run = dry_run;
            let report = set.recover_delete_object(bucket, "object", context).await.unwrap();
            assert_eq!((report.blocked, report.pending, report.conflicting_transaction), (0, 0, None));
            if dry_run {
                assert_eq!(report.rolled_back, 1);
            }
            for (index, disk) in disks.iter().enumerate() {
                let state = disk.inspect_delete_transaction(bucket, "object", prepared).await.unwrap();
                if dry_run && index != 0 {
                    assert!(state.current_versions.is_empty());
                    assert_eq!(state.state, DeleteRecoveryState::NewPrepared);
                } else {
                    assert_eq!(state.current_versions, witness);
                    assert_eq!(state.state, DeleteRecoveryState::Absent);
                }
            }
        }
        let report = set
            .recover_delete_object(bucket, "object", DeleteRecoveryContext::new(Some(inc), &|| true))
            .await
            .unwrap();
        assert_eq!(report.discovered, 0);
    }

    #[tokio::test]
    async fn delete_recovery_does_not_restore_payload_after_successor_purge() {
        let bucket = "successor-purge";
        let (_dirs, store, disks) = fixture_with_drive_count(bucket, 6).await;
        let data = put(&store, bucket, &[42; 4096], true).await.unwrap();
        let inc = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
        let mut pending = Vec::new();
        // Only three of six drives attest to the first marker. The later
        // payload purge has quorum, but cannot certify this marker's creation.
        pending.push(publish_versioned_marker(&disks[3..], bucket, inc, None).await);
        for i in 1..16 {
            pending.push(publish_versioned_marker(&disks, bucket, inc, (i == 1).then_some(0)).await);
        }
        let mut committed = vec![data];
        for i in 0..3 {
            committed.push(publish_versioned_marker(&disks, bucket, inc, (i == 0).then_some(1)).await);
        }
        let prepared = stage_version_batch(&disks, bucket, inc, &pending, false).await;
        committed.push(publish_versioned_marker(&disks[2..], bucket, inc, None).await);
        stage_version_batch(&disks[2..], bucket, inc, &committed, true).await;
        let mut context = DeleteRecoveryContext::new(Some(inc), &|| true);
        context.classify_generation_conflicts = true;
        let report = store.pools[0].disk_set[0]
            .recover_delete_object(bucket, "object", context)
            .await
            .unwrap();
        assert!(report.conflicting_transaction.is_some());
        assert_eq!(report.rolled_back, 0);
        for disk in &disks[2..] {
            let state = disk.inspect_delete_transaction(bucket, "object", prepared).await.unwrap();
            assert!(state.current_versions.is_empty());
            assert_eq!(state.state, DeleteRecoveryState::NewPrepared);
        }
    }

    #[tokio::test]
    async fn delete_recovery_finishes_partial_marker_gc_without_replaying_creation() {
        for case in [
            "sibling-batch",
            "sibling-put",
            "missed-null-batch",
            "missed-null-batch-applied",
            "split-put",
            "prepared-put",
            "put-then-replace",
            "two-purges",
            "lagging-original",
            "lagging-original-null",
            "lagging-prior",
            "lagging-null",
            "lagging-finished",
            "applied",
            "prepared",
            "original",
            "witness",
            "purged",
            "first",
            "last",
            "unlinked",
            "complete",
            "adopt",
            "empty",
            "sole-witness",
            "unfinished-witness",
            "null-purge",
            "missed-null",
            "foreign-purge",
            "prepared-empty",
            "rollback-prepared",
            "quorum-purge",
            "prepared-purge",
            "finished-update",
            "partial-update",
            "replace-null",
            "replace-lag",
            "replace-original",
            "rollback-replace",
            "rollback-update",
            "quorum-update",
            "null-update",
            "rollback-witness",
            "rollback-retry",
            "rollback-new-null",
            "rollback-put",
            "rollback-third",
            "rollback-shared",
            "rollback-missing-quorum",
            "rollback-missing-null",
            "rollback-missing-original",
            "rollback-missing-finished",
            "rollback-newer-put",
            "rollback-newer-suffix",
            "rollback-legacy",
            "rollback-newer-replace",
            "rollback-newer-receipt",
            "rollback-newer-original",
            "interrupted-replace",
            "purge-replacement",
            "rollback-replace-lag",
            "previous-null",
            "null-foreign",
            "null-object",
            "batch",
            "rollback-batch",
            "rollback-first-batch",
            "rollback-first",
            "rollback-last",
            "empty-source",
        ] {
            let shape = match case {
                "missed-null-batch" | "missed-null-batch-applied" => "missed-null",
                "sibling-batch" | "sibling-put" => "rollback-missing-quorum",
                "split-put" | "prepared-put" | "put-then-replace" => "rollback-newer-put",
                "lagging-prior" | "lagging-original" => "rollback-missing-quorum",
                "lagging-null" | "lagging-original-null" => "rollback-missing-null",
                "lagging-finished" => "rollback-missing-finished",
                "two-purges" => "rollback-first",
                _ => case,
            };
            let bucket = "partial-marker-gc";
            let (dirs, store, disks) = fixture(bucket).await;
            let extra = if shape.ends_with("batch") || case == "sibling-batch" || case.starts_with("missed-null-batch") {
                put(&store, bucket, &[35; 4096], true).await
            } else {
                None
            };
            let prior = if matches!(
                shape,
                "rollback-third"
                    | "rollback-shared"
                    | "previous-null"
                    | "rollback-missing-quorum"
                    | "rollback-missing-null"
                    | "rollback-missing-original"
                    | "rollback-missing-finished"
            ) {
                put(&store, bucket, &[33; 4096], !matches!(shape, "previous-null" | "rollback-missing-null")).await
            } else {
                None
            };
            let version = put(
                &store,
                bucket,
                &[42; 4096],
                !matches!(
                    shape,
                    "null-object"
                        | "replace-null"
                        | "replace-lag"
                        | "replace-original"
                        | "rollback-replace"
                        | "purge-replacement"
                        | "interrupted-replace"
                        | "rollback-replace-lag"
                        | "rollback-new-null"
                        | "rollback-newer-replace"
                ),
            )
            .await;
            if matches!(shape, "rollback-retry" | "rollback-new-null") {
                // Leave an independent decision on disk before creating the
                // marker. Only the second pass can roll back after it settles.
                // Use a separate inline PUT so the successor has its own
                // data directory and complete rollback bytes on each drive.
                let mut reader = PutObjReader::from_vec(vec![63; 4096]);
                store
                    .put_object(
                        bucket,
                        "successor",
                        &mut reader,
                        &ObjectOptions {
                            versioned: shape == "rollback-retry",
                            write_completion: crate::object_api::WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                let old = applied(&store, &disks, bucket, version, disks.len()).await;
                for (i, disk) in disks.iter().enumerate() {
                    publish(disk, bucket, old).await;
                    if shape == "rollback-new-null" {
                        let state = disk.inspect_delete_transaction(bucket, "object", old).await.unwrap();
                        let finished = disk
                            .settle_delete_transaction(
                                bucket,
                                "object",
                                old,
                                state.fingerprint,
                                DeleteRecoveryAction::FinishCommit,
                            )
                            .await
                            .unwrap();
                        if i == 1 {
                            disk.settle_delete_transaction(
                                bucket,
                                "object",
                                old,
                                finished.fingerprint,
                                DeleteRecoveryAction::FinalizeCommit,
                            )
                            .await
                            .unwrap();
                        }
                    }
                    let root = dirs[i].path().join(bucket);
                    // Finalizing the last receipt may prune the object directory.
                    tokio::fs::create_dir_all(root.join("object")).await.unwrap();
                    tokio::fs::copy(root.join("successor/xl.meta"), root.join("object/xl.meta"))
                        .await
                        .unwrap();
                    let state = disk.inspect_delete_transaction(bucket, "object", old).await.unwrap();
                    assert!(state.state == DeleteRecoveryState::Absent || state.commit_data_safe, "{shape}");
                }
            }
            if matches!(
                shape,
                "rollback-third"
                    | "rollback-shared"
                    | "previous-null"
                    | "rollback-missing-quorum"
                    | "rollback-missing-null"
                    | "rollback-missing-original"
                    | "rollback-missing-finished"
            ) {
                let count = if case.starts_with("lagging-original") {
                    2
                } else if shape.starts_with("rollback-missing") {
                    3
                } else {
                    disks.len()
                };
                let old = applied(&store, &disks, bucket, prior, count).await;
                for (i, disk) in disks.iter().take(count).enumerate() {
                    publish(disk, bucket, old).await;
                    if matches!(shape, "rollback-shared" | "rollback-missing-quorum" | "rollback-missing-null")
                        || (shape == "previous-null" && i == 2)
                        || (shape == "rollback-missing-original" && i != 0)
                    {
                        continue;
                    }
                    let state = disk.inspect_delete_transaction(bucket, "object", old).await.unwrap();
                    let finished = disk
                        .settle_delete_transaction(bucket, "object", old, state.fingerprint, DeleteRecoveryAction::FinishCommit)
                        .await
                        .unwrap();
                    if (shape == "previous-null" && i == 1) || (shape == "rollback-missing-original" && i == 0) {
                        disk.settle_delete_transaction(
                            bucket,
                            "object",
                            old,
                            finished.fingerprint,
                            DeleteRecoveryAction::FinalizeCommit,
                        )
                        .await
                        .unwrap();
                    }
                }
                if shape == "rollback-missing-original" || case.starts_with("lagging-original") {
                    // The next disk adopted the decision but did not yet
                    // publish its target. It can participate in later deletes.
                    let authority = disks[1]
                        .inspect_delete_transaction(bucket, "object", old)
                        .await
                        .unwrap()
                        .journal
                        .unwrap();
                    let lag = disks[count].inspect_delete_transaction(bucket, "object", old).await.unwrap();
                    let adopted = disks[count]
                        .settle_delete_transaction(
                            bucket,
                            "object",
                            old,
                            lag.fingerprint,
                            DeleteRecoveryAction::AdoptCommit {
                                authority: Box::new(authority),
                            },
                        )
                        .await
                        .unwrap();
                    assert_eq!(adopted.state, DeleteRecoveryState::QuorumCommitted);
                    assert_eq!(adopted.current_digest, adopted.journal.unwrap().original_digest);
                }
            }
            let incarnation = store
                .bucket_incarnation_id_from_disk(bucket)
                .await
                .expect("read the fixture bucket incarnation");
            let transaction = Uuid::new_v4();
            let marker_id = Uuid::new_v4();
            let request = FileInfo {
                name: "object".into(),
                version_id: (case != "sibling-put"
                    && !matches!(
                        shape,
                        "null-purge"
                            | "missed-null"
                            | "foreign-purge"
                            | "null-foreign"
                            | "null-object"
                            | "replace-null"
                            | "replace-lag"
                            | "replace-original"
                            | "rollback-replace"
                            | "purge-replacement"
                            | "interrupted-replace"
                            | "rollback-replace-lag"
                            | "null-update"
                            | "previous-null"
                            | "rollback-newer-put"
                            | "rollback-newer-suffix"
                            | "rollback-newer-replace"
                            | "rollback-newer-original"
                            | "rollback-newer-receipt"
                    ))
                .then_some(marker_id),
                mod_time: Some(time::OffsetDateTime::now_utc()),
                deleted: true,
                mark_deleted: true,
                ..Default::default()
            };
            let metadata_paths: Vec<_> = dirs.iter().map(|d| d.path().join(bucket).join("object/xl.meta")).collect();
            let original = tokio::fs::read(&metadata_paths[3]).await.unwrap();
            let corrupt = match shape {
                "first" => Some(0),
                "last" => Some(1),
                _ => None,
            };
            for (i, disk) in disks.iter().enumerate() {
                if matches!(shape, "empty-source" | "null-foreign" | "null-object") {
                    if i == 3 {
                        continue;
                    }
                    tokio::fs::remove_file(&metadata_paths[i]).await.unwrap();
                }
                if i == 3
                    && matches!(
                        shape,
                        "adopt"
                            | "empty"
                            | "missed-null"
                            | "foreign-purge"
                            | "replace-lag"
                            | "rollback-replace-lag"
                            | "rollback-newer-put"
                            | "rollback-newer-suffix"
                            | "rollback-newer-replace"
                            | "rollback-newer-original"
                            | "rollback-missing-original"
                            | "interrupted-replace"
                    )
                {
                    if shape == "empty" {
                        tokio::fs::remove_file(&metadata_paths[i]).await.unwrap();
                    }
                    continue;
                }
                if matches!(shape, "witness" | "sole-witness" | "unfinished-witness" | "rollback-witness") && i == 3 {
                    tokio::fs::remove_file(&metadata_paths[i]).await.unwrap();
                    let authority = disks[1]
                        .inspect_delete_transaction(bucket, "object", transaction)
                        .await
                        .unwrap()
                        .journal
                        .unwrap();
                    let state = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                    let adopted = disk
                        .settle_delete_transaction(
                            bucket,
                            "object",
                            transaction,
                            state.fingerprint,
                            DeleteRecoveryAction::AdoptCommit {
                                authority: Box::new(authority),
                            },
                        )
                        .await
                        .unwrap();
                    if shape == "unfinished-witness" {
                        continue;
                    }
                    disk.settle_delete_transaction(
                        bucket,
                        "object",
                        transaction,
                        adopted.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .unwrap();
                    continue;
                }
                let mut request = request.clone();
                if corrupt == Some(i) {
                    request.mod_time = Some(request.mod_time.unwrap() + time::Duration::seconds(1));
                }
                disk.delete_version_recoverable(
                    bucket,
                    "object",
                    request,
                    matches!(shape, "empty-source" | "null-foreign" | "null-object"),
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        delete_recovery_bucket_incarnation: Some(incarnation),
                        ..Default::default()
                    },
                )
                .await
                .expect("prepare marker creation");
            }
            for (i, disk) in disks.iter().enumerate() {
                if case == "prepared-put" && i == 2 {
                    continue;
                }
                if i != 3
                    || !matches!(
                        shape,
                        "prepared"
                            | "witness"
                            | "adopt"
                            | "empty"
                            | "sole-witness"
                            | "empty-source"
                            | "unfinished-witness"
                            | "missed-null"
                            | "foreign-purge"
                            | "null-foreign"
                            | "null-object"
                            | "prepared-purge"
                            | "prepared-empty"
                            | "rollback-prepared"
                            | "replace-lag"
                            | "rollback-replace-lag"
                            | "rollback-newer-put"
                            | "rollback-newer-suffix"
                            | "rollback-newer-replace"
                            | "rollback-newer-original"
                            | "rollback-missing-original"
                            | "interrupted-replace"
                            | "rollback-witness"
                    )
                {
                    publish(disk, bucket, transaction).await;
                }
            }
            let finalized = if matches!(shape, "prepared-purge" | "prepared-empty" | "rollback-prepared" | "finished-update") {
                0
            } else if matches!(shape, "unlinked" | "sole-witness" | "rollback-first" | "complete") {
                3
            } else if corrupt.is_some() || matches!(shape, "missed-null" | "foreign-purge") {
                2
            } else {
                1
            };
            for disk in &disks[..finalized] {
                let state = disk
                    .inspect_delete_transaction(bucket, "object", transaction)
                    .await
                    .expect("inspect the first marker before commit");
                let finished = disk
                    .settle_delete_transaction(
                        bucket,
                        "object",
                        transaction,
                        state.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .expect("finish the first marker commit");
                assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
                {
                    disk.settle_delete_transaction(
                        bucket,
                        "object",
                        transaction,
                        finished.fingerprint,
                        DeleteRecoveryAction::FinalizeCommit,
                    )
                    .await
                    .expect("remove the finished receipt on this disk");
                }
            }
            let set = &store.pools[0].disk_set[0];
            let recover = || {
                let mut context = DeleteRecoveryContext::new(Some(incarnation), &|| true);
                context.classify_generation_conflicts = true;
                set.recover_delete_object(bucket, "object", context)
            };
            if corrupt.is_some() || matches!(shape, "empty-source" | "null-foreign" | "null-object") {
                let report = recover().await.expect(shape);
                assert_eq!(report.conflicting_transaction, Some(transaction));
                assert_eq!(report.pending, 0);
                continue;
            }
            if matches!(
                shape,
                "purged"
                    | "unlinked"
                    | "rollback-first"
                    | "rollback-last"
                    | "complete"
                    | "null-purge"
                    | "missed-null"
                    | "foreign-purge"
                    | "quorum-purge"
                    | "prepared-purge"
                    | "prepared-empty"
                    | "rollback-prepared"
                    | "finished-update"
                    | "partial-update"
                    | "rollback-update"
                    | "rollback-replace"
                    | "purge-replacement"
                    | "interrupted-replace"
                    | "rollback-replace-lag"
                    | "quorum-update"
                    | "null-update"
                    | "rollback-witness"
                    | "rollback-retry"
                    | "rollback-new-null"
                    | "rollback-put"
                    | "rollback-third"
                    | "rollback-legacy"
                    | "rollback-shared"
                    | "rollback-missing-quorum"
                    | "rollback-missing-null"
                    | "rollback-missing-original"
                    | "rollback-missing-finished"
                    | "rollback-newer-put"
                    | "rollback-newer-suffix"
                    | "rollback-newer-replace"
                    | "rollback-newer-original"
                    | "rollback-newer-receipt"
                    | "batch"
                    | "rollback-batch"
                    | "rollback-first-batch"
            ) {
                let end = match shape {
                    "missed-null" | "foreign-purge" | "rollback-witness" => 3,
                    "quorum-purge"
                    | "quorum-update"
                    | "null-update"
                    | "prepared-purge"
                    | "prepared-empty"
                    | "rollback-prepared"
                    | "purge-replacement"
                    | "interrupted-replace"
                    | "rollback-replace-lag"
                    | "rollback-newer-put"
                    | "rollback-newer-suffix"
                    | "rollback-newer-replace"
                    | "rollback-newer-original"
                    | "rollback-newer-receipt" => finalized,
                    "rollback-missing-original" => 3,
                    _ => disks.len(),
                };
                for disk in &disks[finalized..end] {
                    let state = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                    disk.settle_delete_transaction(
                        bucket,
                        "object",
                        transaction,
                        state.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .unwrap();
                }
                if matches!(
                    shape,
                    "finished-update" | "partial-update" | "rollback-update" | "quorum-update" | "null-update"
                ) {
                    let mut updated = request.clone();
                    updated.mod_time = Some(updated.mod_time.unwrap() + time::Duration::seconds(1));
                    for disk in &disks {
                        disk.write_metadata("", bucket, "object", updated.clone()).await.unwrap();
                        let state = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                        if state.state == DeleteRecoveryState::Absent {
                            continue;
                        }
                        let expected = marker_identity(state.journal.as_ref().unwrap(), incarnation).unwrap();
                        assert!(!state.current_versions.contains(&expected));
                    }
                }
                if matches!(shape, "interrupted-replace" | "rollback-newer-original") {
                    let authority = disks[1]
                        .inspect_delete_transaction(bucket, "object", transaction)
                        .await
                        .unwrap()
                        .journal
                        .unwrap();
                    let lag = disks[3]
                        .inspect_delete_transaction(bucket, "object", transaction)
                        .await
                        .unwrap();
                    let adopted = disks[3]
                        .settle_delete_transaction(
                            bucket,
                            "object",
                            transaction,
                            lag.fingerprint,
                            DeleteRecoveryAction::AdoptCommit {
                                authority: Box::new(authority),
                            },
                        )
                        .await
                        .unwrap();
                    assert_eq!(adopted.state, DeleteRecoveryState::QuorumCommitted);
                    let journal = adopted.journal.unwrap();
                    assert_eq!(adopted.current_digest, journal.original_digest);
                    if shape == "interrupted-replace" {
                        assert!(!journal.data_dirs.is_empty());
                    }
                }
                if case == "sibling-put" || shape.starts_with("rollback-newer-") {
                    let mut reader = PutObjReader::from_vec(vec![63; 4096]);
                    store
                        .put_object(
                            bucket,
                            "successor",
                            &mut reader,
                            &ObjectOptions {
                                write_completion: crate::object_api::WriteCompletion::TailDrained,
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                    let count = if matches!(case, "put-then-replace" | "sibling-put") {
                        4
                    } else {
                        3
                    };
                    for (i, disk) in disks[..count].iter().enumerate() {
                        let mut info = disk
                            .read_version(
                                "",
                                bucket,
                                "successor",
                                "",
                                &ReadOptions {
                                    read_data: true,
                                    ..Default::default()
                                },
                            )
                            .await
                            .unwrap();
                        if case == "split-put" && i == 2 {
                            info.mod_time = Some(info.mod_time.unwrap() + time::Duration::seconds(1));
                        }
                        info.name = "object".into();
                        disk.write_metadata("", bucket, "object", info).await.unwrap();
                    }
                }
                if matches!(case, "split-put" | "prepared-put" | "put-then-replace") {
                    let before = tokio::fs::read(&metadata_paths[3]).await.unwrap();
                    if case == "put-then-replace" {
                        let next = Uuid::new_v4();
                        let mut replacement = request.clone();
                        replacement.mod_time = Some(time::OffsetDateTime::now_utc() + time::Duration::seconds(2));
                        for disk in &disks {
                            disk.delete_version_recoverable(
                                bucket,
                                "object",
                                replacement.clone(),
                                false,
                                DeleteOptions {
                                    old_data_dir: Some(next),
                                    delete_recovery_bucket_incarnation: Some(incarnation),
                                    ..Default::default()
                                },
                            )
                            .await
                            .unwrap();
                            publish(disk, bucket, next).await;
                        }
                    }
                    let report = recover().await.expect(case);
                    assert_eq!(
                        (report.pending, report.blocked, report.conflicting_transaction),
                        (0, 0, None),
                        "{case}: {report:?}"
                    );
                    assert_eq!(report.committed, if case == "put-then-replace" { 2 } else { 1 });
                    if case != "put-then-replace" {
                        assert_eq!(tokio::fs::read(&metadata_paths[3]).await.unwrap(), before);
                    }
                    assert_eq!(recover().await.unwrap().discovered, 0);
                    continue;
                }
                if case == "two-purges" {
                    for pair in disks.chunks(2) {
                        applied(&store, pair, bucket, request.version_id, pair.len()).await;
                    }
                    let first = recover().await.unwrap();
                    assert_eq!((first.rolled_back, first.pending, first.conflicting_transaction), (1, 1, None));
                    let second = recover().await.unwrap();
                    assert_eq!((second.rolled_back, second.committed, second.pending), (1, 1, 0));
                    assert_eq!(recover().await.unwrap().discovered, 0);
                    continue;
                }
                if case.starts_with("lagging-") {
                    applied(&store, &disks, bucket, request.version_id, disks.len()).await;
                    let report = recover().await.expect(case);
                    assert_eq!(
                        (report.rolled_back, report.committed, report.pending, report.blocked),
                        (1, 2, 0, 0),
                        "{case}: {report:?}"
                    );
                    for disk in &disks {
                        let live = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                        assert_eq!(live.current_versions.len(), 2, "{case}");
                        assert_eq!(live.current_versions[0].version_id, request.version_id);
                        assert_eq!(live.current_versions[1].version_id, version);
                    }
                    assert_eq!(recover().await.unwrap().discovered, 0);
                    continue;
                }
                let (participants, missing, id) = if case.starts_with("sibling-")
                    || matches!(
                        shape,
                        "prepared-empty"
                            | "rollback-prepared"
                            | "finished-update"
                            | "partial-update"
                            | "quorum-update"
                            | "null-update"
                    ) {
                    (&disks[..], disks.len(), Uuid::from_u128(1))
                } else if matches!(shape, "complete" | "prepared-purge") {
                    (&disks[..], disks.len(), Uuid::new_v4())
                } else if matches!(
                    shape,
                    "unlinked"
                        | "rollback-first"
                        | "missed-null"
                        | "foreign-purge"
                        | "rollback-put"
                        | "rollback-third"
                        | "rollback-legacy"
                        | "rollback-shared"
                        | "rollback-missing-quorum"
                        | "rollback-missing-null"
                        | "rollback-missing-original"
                        | "rollback-missing-finished"
                        | "rollback-newer-put"
                        | "rollback-newer-suffix"
                        | "rollback-newer-replace"
                        | "rollback-newer-original"
                        | "rollback-newer-receipt"
                        | "rollback-first-batch"
                        | "rollback-update"
                        | "rollback-replace"
                        | "purge-replacement"
                        | "interrupted-replace"
                        | "rollback-replace-lag"
                        | "rollback-witness"
                        | "rollback-retry"
                        | "rollback-new-null"
                ) {
                    (&disks[..3], 3, Uuid::from_u128(1))
                } else {
                    (&disks[1..], 0, Uuid::max())
                };
                let purge = if let Some(extra) = extra {
                    for disk in participants {
                        let versions = [request.version_id, Some(extra)]
                            .into_iter()
                            .map(|id| FileInfo {
                                name: "object".into(),
                                version_id: id,
                                ..Default::default()
                            })
                            .collect();
                        let results = disk
                            .delete_versions_recoverable_with_namespace_owner(
                                bucket,
                                vec![crate::disk::FileInfoVersions {
                                    name: "object".into(),
                                    versions,
                                    ..Default::default()
                                }],
                                DeleteOptions {
                                    old_data_dir: Some(id),
                                    recoverable_delete: true,
                                    delete_recovery_bucket_incarnation: Some(incarnation),
                                    ..Default::default()
                                },
                                None,
                            )
                            .await;
                        assert_eq!(results, vec![None]);
                    }
                    id
                } else {
                    applied_at(&store, participants, bucket, request.version_id, participants.len(), id).await
                };
                if case.starts_with("sibling-") {
                    let report = recover().await.expect(case);
                    assert_eq!(
                        (report.rolled_back, report.committed, report.pending, report.blocked),
                        (1, 2, 0, 0),
                        "{case}: {report:?}"
                    );
                    for disk in &disks {
                        let live = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                        assert_eq!(live.current_versions.len(), if extra.is_some() { 3 } else { 2 }, "{case}");
                        assert_eq!(live.current_versions[0].deleted, case == "sibling-batch");
                        assert!(live.current_versions.iter().any(|v| v.version_id == version));
                        assert!(!live.current_versions.iter().any(|v| v.version_id == prior));
                        if let Some(extra) = extra {
                            assert!(live.current_versions.iter().any(|v| v.version_id == Some(extra)));
                        }
                    }
                    assert_eq!(recover().await.unwrap().discovered, 0);
                    continue;
                }
                if case == "missed-null-batch-applied" {
                    disks[3]
                        .delete_version(
                            bucket,
                            "object",
                            FileInfo {
                                name: "object".into(),
                                version_id: extra,
                                ..Default::default()
                            },
                            false,
                            DeleteOptions::default(),
                        )
                        .await
                        .unwrap();
                }
                if shape == "rollback-witness" {
                    let mut creation = Vec::new();
                    let mut prepared = Vec::new();
                    for disk in &disks {
                        creation.push(disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap());
                        prepared.push(disk.inspect_delete_transaction(bucket, "object", purge).await.unwrap());
                    }
                    // A previously empty receipt can observe new live metadata.
                    let witness = creation[3].journal.as_mut().unwrap();
                    witness.requests.clear();
                    assert!(empty_witness(witness));
                    creation[3].current_digest = creation[0].current_digest;
                    creation[3].current_versions = creation[0].current_versions.clone();
                    assert!(creation[3].current_digest.is_some());
                    assert!(rollback_pair(&creation, &prepared, incarnation, false).is_some());
                }
                if shape == "rollback-legacy" {
                    let legacy = dirs[3].path().join(bucket).join("object").join(Uuid::new_v4().to_string());
                    std::fs::create_dir(&legacy).unwrap();
                    std::fs::write(legacy.join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), &original).unwrap();
                    std::fs::write(legacy.join(crate::disk::local::DELETE_QUORUM_COMMITTED_FILE), b"").unwrap();
                    let report = recover().await.expect(shape);
                    assert_eq!(report.conflicting_transaction, None);
                    assert_eq!((report.legacy_ambiguous, report.pending), (1, 0));
                    continue;
                }
                if shape == "rollback-newer-suffix" {
                    let mut older = disks[3]
                        .read_version("", bucket, "object", &version.unwrap().to_string(), &ReadOptions::default())
                        .await
                        .unwrap();
                    older.version_id = Some(Uuid::new_v4());
                    older.mod_time = Some(older.mod_time.unwrap() - time::Duration::seconds(1));
                    disks[3].write_metadata("", bucket, "object", older).await.unwrap();
                }
                if shape == "rollback-put" {
                    let mut newer = disks[3]
                        .read_version("", bucket, "object", &version.unwrap().to_string(), &ReadOptions::default())
                        .await
                        .unwrap();
                    assert!(!newer.deleted);
                    newer.version_id = Some(Uuid::new_v4());
                    newer.mod_time = Some(request.mod_time.unwrap() + time::Duration::seconds(1));
                    disks[3].write_metadata("", bucket, "object", newer).await.unwrap();
                    let before = tokio::fs::read(&metadata_paths[3]).await.unwrap();
                    let report = recover().await.expect(shape);
                    assert_eq!((report.rolled_back, report.committed, report.blocked, report.pending), (1, 1, 0, 0));
                    assert_eq!(tokio::fs::read(&metadata_paths[3]).await.unwrap(), before);
                    continue;
                }
                if shape.starts_with("rollback-newer-") {
                    let before = tokio::fs::read(&metadata_paths[3]).await.unwrap();
                    let report = recover().await.expect(shape);
                    assert_eq!(
                        (report.rolled_back, report.committed, report.pending, report.blocked),
                        (1, 1, 0, 0),
                        "{shape}: {report:?}"
                    );
                    for disk in &disks[..3] {
                        let state = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                        assert!(
                            state
                                .current_versions
                                .iter()
                                .any(|v| !v.deleted && v.version_id.unwrap_or_default().is_nil())
                        );
                    }
                    assert_eq!(tokio::fs::read(&metadata_paths[3]).await.unwrap(), before);
                    assert_eq!(recover().await.unwrap().discovered, 0);
                    continue;
                }
                if matches!(
                    shape,
                    "rollback-retry"
                        | "rollback-shared"
                        | "rollback-missing-quorum"
                        | "rollback-missing-null"
                        | "rollback-missing-original"
                        | "rollback-missing-finished"
                ) {
                    let first = recover().await.expect(shape);
                    assert_eq!(first.conflicting_transaction, None);
                    assert_eq!((first.committed, first.pending), (1, 1), "{shape}: {first:?}");
                }
                if shape.starts_with("rollback-") {
                    let report = recover().await.expect(shape);
                    assert_eq!(
                        (report.rolled_back, report.committed, report.blocked, report.pending),
                        (
                            1,
                            if matches!(
                                shape,
                                "rollback-third"
                                    | "rollback-retry"
                                    | "rollback-new-null"
                                    | "rollback-shared"
                                    | "rollback-missing-quorum"
                                    | "rollback-missing-null"
                                    | "rollback-missing-original"
                                    | "rollback-missing-finished"
                            ) {
                                2
                            } else {
                                1
                            },
                            0,
                            0
                        ),
                        "{shape}"
                    );
                    for disk in &disks {
                        let state = disk.inspect_delete_transaction(bucket, "object", purge).await.unwrap();
                        assert_eq!(state.state, DeleteRecoveryState::Absent);
                        if shape == "rollback-witness" && state.current_versions.is_empty() {
                            assert!(state.current_digest.is_none());
                            continue;
                        }
                        assert_eq!(state.current_versions[0].version_id, request.version_id);
                        assert!(state.current_versions[0].deleted);
                        if let Some(extra) = extra {
                            assert!(state.current_versions.iter().any(|v| v.version_id == Some(extra)));
                        }
                        assert!(discover(disk, bucket, Some("object")).await.unwrap().is_empty());
                    }
                    continue;
                }
                for disk in participants {
                    publish(disk, bucket, purge).await;
                }
                if shape == "finished-update" {
                    // Observe the boundary between GC groups with the purge
                    // ordered first by UUID and all creation receipts finished.
                    test_hooks::before_gc_finalize(bucket, "object", Arc::new(|| Box::pin(async {})));
                    let disk = disks[0].clone();
                    test_hooks::before_gc_finalize(
                        bucket,
                        "object",
                        Arc::new(move || {
                            let disk = disk.clone();
                            Box::pin(async move {
                                assert_eq!(
                                    disk.inspect_delete_transaction(bucket, "object", transaction)
                                        .await
                                        .unwrap()
                                        .state,
                                    DeleteRecoveryState::Absent
                                );
                                assert_eq!(
                                    disk.inspect_delete_transaction(bucket, "object", purge).await.unwrap().state,
                                    DeleteRecoveryState::CommitFinished
                                );
                            })
                        }),
                    );
                }
                if matches!(shape, "purge-replacement" | "interrupted-replace") {
                    let report = recover().await.expect(shape);
                    assert_eq!((report.committed, report.blocked, report.pending), (2, 0, 0));
                    for disk in &disks {
                        assert!(discover(disk, bucket, Some("object")).await.unwrap().is_empty());
                        let state = disk.inspect_delete_transaction(bucket, "object", purge).await.unwrap();
                        assert!(state.current_versions.is_empty());
                    }
                    continue;
                }
                if shape == "prepared-empty" {
                    for path in &metadata_paths {
                        tokio::fs::remove_file(path).await.unwrap();
                    }
                    let report = recover().await.expect(shape);
                    assert_eq!((report.committed, report.pending, report.blocked), (2, 0, 0));
                    for disk in &disks {
                        assert!(discover(disk, bucket, Some("object")).await.unwrap().is_empty());
                        assert!(
                            disk.inspect_delete_transaction(bucket, "object", transaction)
                                .await
                                .unwrap()
                                .current_digest
                                .is_none()
                        );
                    }
                    continue;
                }
                if shape == "foreign-purge" {
                    let mut info = disks[3]
                        .read_version("", bucket, "object", "", &ReadOptions::default())
                        .await
                        .unwrap();
                    info.version_id = Some(Uuid::new_v4());
                    disks[3].write_metadata("", bucket, "object", info).await.unwrap();
                    let before = tokio::fs::read(&metadata_paths[3]).await.unwrap();
                    let report = recover().await.expect(shape);
                    assert_eq!(report.conflicting_transaction, Some(purge));
                    assert_eq!(before, tokio::fs::read(&metadata_paths[3]).await.unwrap());
                    continue;
                }
                let before = join_all(metadata_paths.iter().map(tokio::fs::read))
                    .await
                    .into_iter()
                    .collect::<std::io::Result<Vec<_>>>()
                    .unwrap();
                if shape == "quorum-purge" {
                    let disk = &disks[1];
                    let state = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                    assert_eq!(state.state, DeleteRecoveryState::QuorumCommitted);
                    let mut wrong = disk
                        .inspect_delete_transaction(bucket, "object", purge)
                        .await
                        .unwrap()
                        .journal
                        .unwrap();
                    wrong
                        .original_versions
                        .iter_mut()
                        .find(|v| v.version_id == Some(marker_id))
                        .unwrap()
                        .metadata_digest[0] ^= 1;
                    let action = DeleteRecoveryAction::FinishSupersededMarker { purge: Box::new(wrong) };
                    let encoded = serde_json::to_vec(&action).unwrap();
                    let rejected = disk
                        .settle_delete_transaction(
                            bucket,
                            "object",
                            transaction,
                            state.fingerprint,
                            serde_json::from_slice(&encoded).unwrap(),
                        )
                        .await
                        .unwrap_err();
                    assert_eq!(rejected, DiskError::OutdatedXLMeta);
                    assert_eq!(disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap(), state);
                    assert_eq!(tokio::fs::read(&metadata_paths[1]).await.unwrap(), before[1]);
                }
                if shape == "missed-null" {
                    let proof = disks[0]
                        .inspect_delete_transaction(bucket, "object", purge)
                        .await
                        .unwrap()
                        .journal
                        .unwrap();
                    let mut unrelated = proof.original_versions.iter().find(|v| v.deleted).unwrap().clone();
                    assert!(purges_generation(&proof, &unrelated));
                    let creation = disks[2]
                        .inspect_delete_transaction(bucket, "object", transaction)
                        .await
                        .unwrap()
                        .journal
                        .unwrap();
                    let mut live = creation.original_versions.clone();
                    assert!(creation.matches_adoption_source(&live));
                    live.push(unrelated.clone());
                    assert!(!creation.matches_adoption_source(&live));
                    live.last_mut().unwrap().deleted = false;
                    assert!(!creation.matches_adoption_source(&live));
                    assert!(related_null_purge(&proof, transaction, &unrelated));
                    let mut old = proof.clone();
                    old.predecessors.clear();
                    for v in &mut old.original_versions {
                        v.deleted = false;
                    }
                    assert!(!related_null_purge(&old, transaction, &unrelated));
                    assert!(purged_marker_generation(&old, transaction, &unrelated).is_none());
                    for deleted in [false, true] {
                        let mut later = old.clone();
                        let slot = later
                            .original_versions
                            .iter_mut()
                            .find(|v| v.version_id.unwrap_or_default().is_nil())
                            .unwrap();
                        slot.deleted = deleted;
                        slot.mod_time = Some(unrelated.mod_time.unwrap() + time::Duration::seconds(1));
                        assert!(related_null_purge(&later, transaction, &unrelated));
                        assert!(purged_marker_generation(&later, transaction, &unrelated).is_some());
                    }
                    unrelated.metadata_digest[0] ^= 1;
                    assert!(!purges_generation(&proof, &unrelated));
                }
                if shape == "complete" {
                    let report = recover().await.expect(shape);
                    assert_eq!((report.committed, report.pending, report.blocked), (2, 0, 0));
                    assert_eq!(report.conflicting_transaction, None);
                    for (i, disk) in disks.iter().enumerate() {
                        assert!(discover(disk, bucket, Some("object")).await.unwrap().is_empty());
                        assert_eq!(tokio::fs::read(&metadata_paths[i]).await.unwrap(), before[i]);
                    }
                    assert_eq!(recover().await.expect(shape).discovered, 0);
                    continue;
                }
                let report = recover().await.expect(shape);
                assert_eq!((report.committed, report.blocked, report.pending), (2, 0, 0), "{shape}");
                assert_eq!(report.conflicting_transaction, None);
                for (i, disk) in disks.iter().enumerate() {
                    let state = disk.inspect_delete_transaction(bucket, "object", purge).await.unwrap();
                    assert!(state.current_versions.iter().all(|v| !v.deleted), "{shape}");
                    if let Some(extra) = extra {
                        assert!(state.current_versions.iter().all(|v| v.version_id != Some(extra)));
                    }
                    assert!(discover(disk, bucket, Some("object")).await.unwrap().is_empty());
                    if i != missing {
                        assert_eq!(tokio::fs::read(&metadata_paths[i]).await.unwrap(), before[i]);
                    }
                }
                assert_eq!(recover().await.expect(shape).discovered, 0);
                continue;
            }
            let applied = tokio::fs::read(&metadata_paths[0]).await.unwrap();
            if matches!(shape, "original" | "replace-original") {
                // xl.meta may share an inode with TARGET. Replace the live
                // directory entry without changing the certified target.
                let restored = dirs[3].path().join("restored");
                tokio::fs::write(&restored, original).await.unwrap();
                tokio::fs::rename(restored, &metadata_paths[3]).await.unwrap();
            }
            let report = recover().await.expect(shape);
            assert_eq!(
                (report.pending, report.blocked, report.committed),
                (0, 0, if shape == "previous-null" { 2 } else { 1 }),
                "{shape}"
            );
            assert_eq!(tokio::fs::read(&metadata_paths[0]).await.unwrap(), applied);
            for (i, disk) in disks.iter().enumerate() {
                assert!(discover(disk, bucket, Some("object")).await.unwrap().is_empty());
                let state = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
                if matches!(shape, "witness" | "empty" | "sole-witness" | "unfinished-witness") && i == 3 {
                    assert!(state.current_digest.is_none());
                } else {
                    assert_eq!(state.current_versions[0].version_id, request.version_id, "{shape}");
                    assert!(state.current_versions[0].deleted);
                }
            }
        }
    }

    async fn successor_marker(disks: &[DiskStore], bucket: &str, incarnation: Uuid, skip: Option<usize>) -> Uuid {
        let marker = Uuid::new_v4();
        let tx = Uuid::new_v4();
        let request = FileInfo {
            name: "object".into(),
            version_id: Some(marker),
            mod_time: Some(time::OffsetDateTime::now_utc()),
            deleted: true,
            mark_deleted: true,
            ..Default::default()
        };
        for (i, disk) in disks.iter().enumerate() {
            if Some(i) == skip {
                continue;
            }
            disk.delete_version_recoverable(
                bucket,
                "object",
                request.clone(),
                false,
                DeleteOptions {
                    old_data_dir: Some(tx),
                    delete_recovery_bucket_incarnation: Some(incarnation),
                    ..Default::default()
                },
            )
            .await
            .expect("prepare creation");
            publish(disk, bucket, tx).await;
        }
        marker
    }

    async fn successor_batch(disks: &[DiskStore], bucket: &str, incarnation: Uuid, ids: &[Uuid], commit: bool) -> Uuid {
        let tx = Uuid::new_v4();
        for disk in disks {
            let versions = ids
                .iter()
                .map(|id| FileInfo {
                    name: "object".into(),
                    version_id: Some(*id),
                    ..Default::default()
                })
                .collect();
            let results = disk
                .delete_versions_recoverable_with_namespace_owner(
                    bucket,
                    vec![crate::disk::FileInfoVersions {
                        name: "object".into(),
                        versions,
                        ..Default::default()
                    }],
                    DeleteOptions {
                        old_data_dir: Some(tx),
                        recoverable_delete: true,
                        delete_recovery_bucket_incarnation: Some(incarnation),
                        ..Default::default()
                    },
                    None,
                )
                .await;
            assert_eq!(results, vec![None]);
            if commit {
                publish(disk, bucket, tx).await;
            }
        }
        tx
    }

    #[tokio::test]
    async fn delete_recovery_successor_batch_preserves_only_undecided_markers() {
        let bucket = "purged-source";
        let (_dirs, store, disks) = fixture_with_drive_count(bucket, 6).await;
        let data = put(&store, bucket, &[42; 4096], true).await.unwrap();
        let inc = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
        let mut pending = Vec::new();
        for i in 0..16 {
            pending.push(successor_marker(&disks, bucket, inc, (i < 2).then_some(0)).await);
        }
        let mut committed = vec![data];
        for i in 0..47 {
            committed.push(successor_marker(&disks, bucket, inc, (i == 0).then_some(1)).await);
        }
        let prepared = successor_batch(&disks, bucket, inc, &pending, false).await;
        committed.push(successor_marker(&disks[2..], bucket, inc, None).await);
        let successor = successor_batch(&disks[2..], bucket, inc, &committed, true).await;
        let set = &store.pools[0].disk_set[0];
        let recover = |dry_run| {
            let mut context = DeleteRecoveryContext::new(Some(inc), &|| true);
            context.classify_generation_conflicts = true;
            context.dry_run = dry_run;
            set.recover_delete_object(bucket, "object", context)
        };
        let snapshot = || async {
            let mut groups = BTreeMap::new();
            for id in discover(&disks[2], bucket, Some("object")).await.unwrap() {
                let mut copies = Vec::new();
                for disk in &disks {
                    copies.push(
                        disk.inspect_delete_transaction(bucket, "object", id.transaction)
                            .await
                            .unwrap(),
                    );
                }
                groups.insert(id.transaction, copies);
            }
            groups
        };
        let mut groups = snapshot().await;
        assert!(successor::plan(&groups, inc, 6).is_some());
        assert!(successor::plan(&groups, Uuid::new_v4(), 6).is_none());
        // Reject foreign marker receipts before adopting the later purge.
        let mut foreign = groups.clone();
        let other = Uuid::new_v4();
        for j in foreign.values_mut().flatten().filter_map(|c| c.journal.as_mut()) {
            for request in &mut j.requests {
                if request.mark_deleted && request.version_id == Some(pending[0]) {
                    request.set_delete_marker_incarnation(other);
                }
            }
        }
        assert!(successor::plan(&foreign, inc, 6).is_none());
        // Losing just one decision vote or a causal edge must veto adoption.
        groups.get_mut(&successor).unwrap()[2].state = DeleteRecoveryState::NewPrepared;
        assert!(successor::plan(&groups, inc, 6).is_none());
        groups.get_mut(&successor).unwrap()[2].state = DeleteRecoveryState::QuorumCommitted;
        groups.get_mut(&successor).unwrap()[2]
            .journal
            .as_mut()
            .unwrap()
            .predecessors
            .clear();
        assert!(successor::plan(&groups, inc, 6).is_none());
        let before = groups[&prepared][0].fingerprint;
        assert_eq!(recover(true).await.unwrap().pending, 1);
        assert_eq!(
            disks[0]
                .inspect_delete_transaction(bucket, "object", prepared)
                .await
                .unwrap()
                .fingerprint,
            before
        );

        // First complete the successor. No payload may reappear, even during replay.
        assert_eq!(recover(false).await.unwrap().pending, 1);
        let groups = snapshot().await;
        assert!(
            groups[&successor]
                .iter()
                .all(|c| c.state == DeleteRecoveryState::CommitFinished && c.current_versions.is_empty())
        );
        let plan = successor::plan(&groups, inc, 6).unwrap();
        let fingerprint = groups[&prepared][0].fingerprint;
        let action = DeleteRecoveryAction::RollbackMarkersAfterPurge {
            successor,
            markers: plan.markers,
        };
        let encoded = rmp_serde::to_vec_named(&action).unwrap();
        let decoded: DeleteRecoveryAction = rustfs_protos::decode_delete_recovery_payload(&encoded).unwrap();
        assert_eq!(action, decoded);
        // Simulate a crash after syncing backup and target cleanup but before
        // unlinking PREPARED. Restore only that file after the failed unlink.
        #[cfg(not(windows))]
        {
            use crate::disk::os::prepared_publication_test_hooks as hooks;
            let rollback = disks[1]
                .get_object_path_for_io_if_local(bucket, "object")
                .unwrap()
                .unwrap()
                .join(prepared.to_string());
            let proof = rollback.join("delete-prepared");
            let saved = rollback.join("saved-preparation");
            let source = proof.clone();
            let destination = saved.clone();
            let _hook = hooks::install_at(hooks::Stage::Remove, &proof, move || {
                std::fs::rename(source, destination).unwrap();
            });
            let state = &groups[&prepared][1];
            assert!(state.journal.as_ref().unwrap().target_digest.is_some());
            disks[1]
                .settle_delete_transaction(bucket, "object", prepared, state.fingerprint, action.clone())
                .await
                .unwrap_err();
            assert!(!rollback.join("xl.meta.bkp").exists());
            assert!(!rollback.join("delete-target").exists());
            std::fs::rename(saved, &proof).unwrap();
            // The same number of markers with one unrelated ID is still corrupt.
            let bytes = std::fs::read(&proof).unwrap();
            let mut unrelated = state.journal.clone().unwrap();
            unrelated.requests[0].version_id = Some(Uuid::new_v4());
            std::fs::write(&proof, serde_json::to_vec(&unrelated).unwrap()).unwrap();
            assert_eq!(
                disks[1]
                    .inspect_delete_transaction(bucket, "object", prepared)
                    .await
                    .unwrap_err(),
                DiskError::FileCorrupt
            );
            std::fs::write(&proof, bytes).unwrap();
            let retry = disks[1]
                .inspect_delete_transaction(bucket, "object", prepared)
                .await
                .expect("inspect the interrupted marker rollback");
            assert_eq!(retry.state, DeleteRecoveryState::NewPrepared);
            assert_eq!(retry.current_versions.len(), pending.len());
        }
        // Only one disk finishes rollback before the coordinator restarts.
        let done = disks[0]
            .settle_delete_transaction(bucket, "object", prepared, fingerprint, decoded)
            .await
            .unwrap();
        assert_eq!(done.state, DeleteRecoveryState::Absent);
        assert_eq!(
            disks[0]
                .settle_delete_transaction(bucket, "object", prepared, fingerprint, action)
                .await
                .unwrap_err(),
            DiskError::OutdatedXLMeta
        );
        assert_eq!(recover(false).await.unwrap().rolled_back, 1);
        let settled = recover(false).await.unwrap();
        assert_eq!((settled.pending, settled.blocked), (0, 0));
        for disk in &disks {
            let state = disk.inspect_delete_transaction(bucket, "object", prepared).await.unwrap();
            assert_eq!(state.current_versions, done.current_versions);
            assert_eq!(state.current_versions.len(), pending.len());
            assert!(
                state
                    .current_versions
                    .iter()
                    .all(|v| v.deleted && v.version_id.is_some_and(|id| pending.contains(&id)))
            );
            assert_eq!(state.state, DeleteRecoveryState::Absent);
        }
        assert_eq!(
            set.recover_delete_object(bucket, "object", DeleteRecoveryContext::new(Some(inc), &|| true))
                .await
                .unwrap()
                .discovered,
            0
        );
    }

    #[tokio::test]
    async fn delete_recovery_finishes_marker_gc_after_all_drives_applied_it() {
        let bucket = "recover-applied-marker";
        let (dirs, store, disks) = fixture(bucket).await;
        let version = put(&store, bucket, &[42; 4096], true)
            .await
            .expect("write a version before creating the marker");
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("read the fixture bucket incarnation");
        let transaction = Uuid::new_v4();
        let marker_id = Uuid::new_v4();
        let request = FileInfo {
            name: "object".into(),
            version_id: Some(marker_id),
            mod_time: Some(time::OffsetDateTime::now_utc()),
            deleted: true,
            mark_deleted: true,
            ..Default::default()
        };
        let metadata_paths: Vec<_> = dirs.iter().map(|d| d.path().join(bucket).join("object/xl.meta")).collect();
        let old = tokio::fs::read(&metadata_paths[1])
            .await
            .expect("read the original xl.meta on the second disk");
        for disk in &disks {
            disk.delete_version_recoverable(
                bucket,
                "object",
                request.clone(),
                false,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    delete_recovery_bucket_incarnation: Some(incarnation),
                    ..Default::default()
                },
            )
            .await
            .expect("prepare marker creation");
        }
        for disk in &disks {
            publish(disk, bucket, transaction).await;
        }
        for (index, disk) in disks.iter().enumerate() {
            let state = disk
                .inspect_delete_transaction(bucket, "object", transaction)
                .await
                .expect("inspect the first marker before commit");
            let finished = disk
                .settle_delete_transaction(bucket, "object", transaction, state.fingerprint, DeleteRecoveryAction::FinishCommit)
                .await
                .expect("finish the first marker commit");
            assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
            if index > 0 {
                disk.settle_delete_transaction(
                    bucket,
                    "object",
                    transaction,
                    finished.fingerprint,
                    DeleteRecoveryAction::FinalizeCommit,
                )
                .await
                .expect("remove the finished receipt on this disk");
            }
        }
        let applied = join_all(metadata_paths.iter().map(tokio::fs::read))
            .await
            .into_iter()
            .collect::<std::io::Result<Vec<_>>>()
            .expect("read xl.meta after applying the first marker");
        let copy = disks[1]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("inspect the second drive after finalization");
        let mut conflicting = copy.clone();
        let marker = conflicting
            .current_versions
            .iter_mut()
            .find(|entry| entry.version_id == Some(marker_id))
            .expect("find the applied marker by version ID");
        marker.metadata_digest[0] ^= 1;
        let states = join_all(
            disks
                .iter()
                .map(|disk| disk.inspect_delete_transaction(bucket, "object", transaction)),
        )
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .expect("read all states before varying the evidence");
        assert!(partial_marker(&states, Some(incarnation), disks.len(), None).is_some());
        let mut duplicate_marker = states.clone();
        duplicate_marker[1].current_versions.extend(
            conflicting
                .current_versions
                .iter()
                .filter(|entry| entry.version_id == Some(marker_id))
                .cloned(),
        );
        assert!(partial_marker(&duplicate_marker, Some(incarnation), disks.len(), None).is_none());
        let mut different_marker = states.clone();
        different_marker[1] = conflicting;
        assert!(partial_marker(&different_marker, Some(incarnation), disks.len(), None).is_none());
        different_marker[1].current_versions.reverse();
        assert!(has_versioned_conflict(&different_marker, Some(incarnation), None));
        assert!(partial_marker(&states[..states.len() - 1], Some(incarnation), disks.len(), None).is_none());
        assert!(partial_marker(&states, Some(Uuid::new_v4()), disks.len(), None).is_none());

        // If one drive really is behind, it still needs ordinary adoption.
        tokio::fs::write(&metadata_paths[1], old)
            .await
            .expect("restore old xl.meta for the negative case");
        let stale = disks[1]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("inspect the disk missing the marker");
        // The last drive finalized creation and missed the subsequent purge.
        // The finished witnesses no longer contain the marker, so the fast path
        // cannot settle it and adoption would replay against a foreign head.
        let mut purged_witness = states[0].clone();
        purged_witness.current_versions = stale.current_versions.clone();
        purged_witness.current_digest = stale.current_digest;
        let mut partial_purge = vec![purged_witness; disks.len() - 1];
        partial_purge.push(states[1].clone());
        assert!(partial_marker(&partial_purge, Some(incarnation), disks.len(), None).is_none());
        assert!(has_versioned_conflict(&partial_purge, Some(incarnation), None));

        let mut unfinished = states.clone();
        unfinished[2] = unfinished[0].clone();
        unfinished[2].state = DeleteRecoveryState::QuorumCommitted;
        assert!(partial_marker(&unfinished, Some(incarnation), disks.len(), None).is_some());
        let mut unsafe_commit = unfinished.clone();
        unsafe_commit[2].commit_data_safe = false;
        assert!(partial_marker(&unsafe_commit, Some(incarnation), disks.len(), None).is_none());
        unsafe_commit[2].commit_data_safe = true;
        unsafe_commit[2].state = DeleteRecoveryState::NewPrepared;
        assert!(partial_marker(&unsafe_commit, Some(incarnation), disks.len(), None).is_some());
        // One unfinished peer does not override other finished purge witnesses.
        for state in [
            DeleteRecoveryState::NewPrepared,
            DeleteRecoveryState::QuorumCommitted,
            DeleteRecoveryState::CommitFinished,
        ] {
            let mut partial = partial_purge.clone();
            partial[0].state = state;
            if state == DeleteRecoveryState::CommitFinished {
                partial[0].journal.as_mut().unwrap().target_digest = None;
            } else {
                partial[0].current_digest = partial[0].journal.as_ref().unwrap().original_digest;
            }
            assert!(partial_marker(&partial, Some(incarnation), disks.len(), None).is_none());
            assert!(has_versioned_conflict(&partial, Some(incarnation), None));
        }
        let mut missing_marker = vec![stale; disks.len()];
        missing_marker[0] = states[0].clone();

        assert!(partial_marker(&missing_marker, Some(incarnation), disks.len(), None).is_some());
        assert!(!has_versioned_conflict(&missing_marker, Some(incarnation), None));
        // A changed digest leaves no safe repair path for these suffixes.
        for (deleted, id) in [(false, Some(Uuid::new_v4())), (true, Some(Uuid::new_v4())), (false, None)] {
            let mut suffix = missing_marker.clone();
            let journal = suffix[0].journal.as_mut().unwrap();
            let mut head = journal.original_versions[0].clone();
            head.version_id = id;
            head.deleted = deleted;
            journal.original_versions.insert(0, head);
            suffix[0].current_digest = Some([7; 32]);
            assert!(marker_source_to_repair(&suffix, Some(incarnation)).is_none());
            assert!(has_versioned_conflict(&suffix, Some(incarnation), None));
        }
        let mut divergent = missing_marker.clone();
        divergent[1].current_versions[0].metadata_digest[0] ^= 1;
        assert!(has_versioned_conflict(&divergent, Some(incarnation), None));
        assert!(!has_versioned_conflict(&divergent, None, None));
        assert!(!has_versioned_conflict(&divergent, Some(Uuid::new_v4()), None));
        assert!(!has_versioned_conflict(&divergent[1..], Some(incarnation), None));
        let mut witness = divergent[0].clone();
        let journal = witness.journal.as_mut().unwrap();
        journal.original_digest = None;
        journal.target_digest = None;
        let mut mixed = vec![witness, divergent[1].clone()];
        assert!(has_versioned_conflict(&mixed, Some(incarnation), None));
        mixed.push(divergent[0].clone());
        let mut empty_requests = mixed.clone();
        empty_requests[0].journal.as_mut().unwrap().requests.clear();
        assert!(has_versioned_conflict(&empty_requests, Some(incarnation), None));
        assert!(has_versioned_conflict(&mixed, Some(incarnation), None));
        mixed[0].journal.as_mut().unwrap().original_versions = mixed[1].current_versions.clone();
        assert!(!has_versioned_conflict(&mixed, Some(incarnation), None));
        let mut purge = divergent.clone();
        let journal = purge[0].journal.as_mut().unwrap();
        journal.requests[0] = FileInfo {
            version_id: Some(version),
            ..Default::default()
        };
        journal.deleted_versions = vec![version];
        assert!(has_versioned_conflict(&purge, Some(incarnation), None));
        purge[1] = missing_marker[1].clone();
        assert!(!has_versioned_conflict(&purge, Some(incarnation), None));
        tokio::fs::write(&metadata_paths[1], &applied[1])
            .await
            .expect("restore the applied marker on the second disk");

        // A later decision can retain the first witness as a predecessor on
        // its owning drive even after other participants removed that proof.
        let later = Uuid::new_v4();
        let later_request = FileInfo {
            version_id: Some(Uuid::new_v4()),
            mod_time: request.mod_time.map(|time| time + time::Duration::seconds(1)),
            ..request
        };
        for disk in &disks {
            disk.delete_version_recoverable(
                bucket,
                "object",
                later_request.clone(),
                false,
                DeleteOptions {
                    old_data_dir: Some(later),
                    delete_recovery_bucket_incarnation: Some(incarnation),
                    ..Default::default()
                },
            )
            .await
            .expect("prepare the later marker");
            publish(disk, bucket, later).await;
        }
        let predecessor = disks[0]
            .inspect_delete_transaction(bucket, "object", later)
            .await
            .expect("inspect the later marker on the witness disk");
        assert!(
            predecessor
                .journal
                .expect("read the later marker journal")
                .predecessors
                .contains(&transaction)
        );
        let applied = join_all(metadata_paths.iter().map(tokio::fs::read))
            .await
            .into_iter()
            .collect::<std::io::Result<Vec<_>>>()
            .expect("snapshot xl.meta before recovery");
        store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("a finished witness must be finalized without replaying the marker creation");
        for (disk, (path, expected)) in disks.iter().zip(metadata_paths.iter().zip(applied)) {
            assert!(
                discover(disk, bucket, Some("object"))
                    .await
                    .expect("list remaining receipts")
                    .is_empty()
            );
            assert_eq!(tokio::fs::read(path).await.expect("read xl.meta after recovery"), expected);
        }
        assert_eq!(body(&store, bucket, Some(version)).await, vec![42; 4096]);
    }

    #[tokio::test]
    async fn delete_recovery_set_replays_partial_gc_with_empty_transaction_directory() {
        let bucket = "recover-empty-gc";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &[24; 4096], false).await;
        let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
        for (index, disk) in disks.iter().enumerate() {
            publish(disk, bucket, transaction).await;
            let state = disk.inspect_delete_transaction(bucket, "object", transaction).await.unwrap();
            let finished = disk
                .settle_delete_transaction(bucket, "object", transaction, state.fingerprint, DeleteRecoveryAction::FinishCommit)
                .await
                .unwrap();
            if index > 0 {
                disk.settle_delete_transaction(
                    bucket,
                    "object",
                    transaction,
                    finished.fingerprint,
                    DeleteRecoveryAction::FinalizeCommit,
                )
                .await
                .unwrap();
            }
        }
        // A crash can persist proof removal before the final empty rmdir.
        let empty = dirs[3].path().join(bucket).join("object").join(transaction.to_string());
        tokio::fs::create_dir_all(&empty).await.unwrap();
        for _ in 0..2 {
            store
                .recover_delete_transactions(bucket, &HealOpts::default())
                .await
                .expect("the remaining receipt must settle every participant without a fresh delete");
            for disk in &disks {
                assert!(discover(disk, bucket, Some("object")).await.unwrap().is_empty());
                assert!(
                    disk.inspect_delete_transaction(bucket, "object", transaction)
                        .await
                        .unwrap()
                        .current_digest
                        .is_none()
                );
            }
        }
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("ordinary bucket removal must succeed after replay");
    }

    #[tokio::test]
    async fn delete_recovery_tracks_only_observed_removed_version() {
        let bucket = "recover-actual-removal";
        let (_dirs, store, disks) = fixture(bucket).await;
        let target = put(&store, bucket, &[41; 4096], true).await.unwrap();
        let retained = put(&store, bucket, &[42; 4096], true).await.unwrap();
        let transaction = applied(&store, &disks, bucket, Some(target), 3).await;
        publish(&disks[0], bucket, transaction).await;
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
        let set = &store.pools[0].disk_set[0];
        let report = set
            .recover_delete_object(bucket, "object", DeleteRecoveryContext::new(Some(incarnation), &|| true))
            .await
            .unwrap();
        assert_eq!(report.pending, 0);
        assert_eq!(report.blocked, 0);
        assert_eq!(report.removed_versions, HashSet::from([target]));
        assert_eq!(body(&store, bucket, Some(retained)).await, vec![42; 4096]);
        let replay = set
            .recover_delete_object(bucket, "object", DeleteRecoveryContext::new(Some(incarnation), &|| true))
            .await
            .unwrap();
        assert!(replay.removed_versions.is_empty(), "receipt replay cannot claim a second removal");
    }

    #[tokio::test]
    async fn delete_recovery_set_retains_decisions_until_offline_peer_returns() {
        let bucket = "recover-offline";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![25; 4096], false).await;
        let transaction = applied(&store, &disks, bucket, None, 4).await;
        let set = &store.pools[0].disk_set[0];
        set.disks.write().await[3] = None;
        let available = set.disk_inventory().await;
        set.publish_delete_commit(bucket, "object", transaction, &available, 3, DeleteRecoveryContext::new(None, &|| true))
            .await
            .expect("commit quorum remains available");
        for dir in dirs.iter().take(3) {
            assert!(
                dir.path()
                    .join(bucket)
                    .join("object")
                    .join(transaction.to_string())
                    .join(crate::disk::local::DELETE_QUORUM_COMMITTED_FILE)
                    .exists(),
                "decision must survive an unavailable participant"
            );
        }
        set.disks.write().await[3] = Some(disks[3].clone());
        store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("returning prepared peer must roll forward");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("proof collection follows complete convergence");
    }

    #[tokio::test]
    async fn delete_source_repair_committed_delete_reconciles_a_returning_offline_replica() {
        let bucket = "recover-offline-delete-source";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &[25; 4096], false).await;
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        let set = &store.pools[0].disk_set[0];
        let metadata = |idx: usize| dirs[idx].path().join(bucket).join("object").join(STORAGE_FORMAT_FILE);
        assert!(metadata(0).exists(), "the offline drive starts with live data");
        set.disks.write().await[0] = None;
        store
            .delete_object(bucket, "object", ObjectOptions::default())
            .await
            .expect("commit a permanent delete");
        assert!(metadata(0).exists(), "an offline replica cannot participate");
        assert!((1..4).all(|idx| !metadata(idx).exists()), "online replicas committed the delete");
        assert!(
            store
                .ctx
                .delete_recovery_hints()
                .is_pending(&crate::store::delete_recovery_runtime::DeleteRecoveryKey {
                    pool: 0,
                    set: 0,
                    bucket: bucket.to_owned(),
                    object: "object".to_owned(),
                    incarnation: Some(incarnation),
                }),
            "the delete journal must retain responsibility for the offline peer"
        );
        set.disks.write().await[0] = Some(disks[0].clone());
        store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("adopt committed delete");
        assert!((0..4).all(|idx| !metadata(idx).exists()), "no replica may resurrect the old generation");
        let error = store
            .get_object_info(bucket, "object", &ObjectOptions::default())
            .await
            .expect_err("object remains deleted");
        assert!(crate::error::is_err_object_not_found(&error), "expected confirmed absence: {error:?}");
    }

    #[tokio::test]
    async fn delete_recovery_set_never_resurrects_prepared_old_null_after_new_delete() {
        let bucket = "recover-null-history";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![26; 4096], false).await;
        applied(&store, &disks, bucket, None, 4).await;
        let set = &store.pools[0].disk_set[0];
        set.disks.write().await[3] = None;
        put(&store, bucket, &vec![27; 4096], false).await;
        store
            .delete_object(bucket, "object", ObjectOptions::default())
            .await
            .expect("later visible generation can commit with quorum");
        set.disks.write().await[3] = Some(disks[3].clone());
        store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("later deletion must supersede hidden old null residue");
        assert!(
            store
                .get_object_info(bucket, "object", &ObjectOptions::default())
                .await
                .is_err(),
            "old bytes must never become visible again"
        );
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("both generations' transactions converge");
    }

    #[tokio::test]
    async fn delete_recovery_set_missing_version_does_not_ack_hidden_rollback() {
        let bucket = "recover-version-history";
        let (_dirs, store, disks) = fixture(bucket).await;
        metadata_sys::update_in(&store.ctx, bucket, crate::bucket::metadata::BUCKET_VERSIONING_CONFIG,
            br#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#.to_vec())
            .await.expect("enable versioning");
        let first = put(&store, bucket, &vec![28; 4096], true).await.expect("first version");
        let survivor = vec![29; 4096];
        let second = put(&store, bucket, &survivor, true).await.expect("second version");
        applied(&store, &disks, bucket, Some(first), 4).await;
        let set = &store.pools[0].disk_set[0];
        set.disks.write().await[3] = None;
        let opts = ObjectOptions {
            version_id: Some(first.to_string()),
            versioned: true,
            ..Default::default()
        };
        assert!(
            store.delete_object(bucket, "object", opts.clone()).await.is_err(),
            "hidden prepared version cannot receive an idempotent success while a peer is unavailable"
        );
        set.disks.write().await[3] = Some(disks[3].clone());
        store
            .delete_object(bucket, "object", opts)
            .await
            .expect("recover then execute the currently authorized exact-version delete");
        assert!(
            store
                .get_object_info(
                    bucket,
                    "object",
                    &ObjectOptions {
                        version_id: Some(first.to_string()),
                        ..Default::default()
                    }
                )
                .await
                .is_err()
        );
        assert_eq!(body(&store, bucket, Some(second)).await, survivor);
    }

    #[tokio::test]
    async fn delete_recovery_set_dry_run_preserves_every_file() {
        let bucket = "recover-dry-run";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![30; 4096], false).await;
        let transaction = applied(&store, &disks, bucket, None, 4).await;
        let before = disks[0]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("before inspection");
        let report = store
            .recover_delete_transactions(
                bucket,
                &HealOpts {
                    dry_run: true,
                    ..Default::default()
                },
            )
            .await
            .expect("dry-run report");
        assert!(report.detail.contains("dry run"));
        let after = disks[0]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("after inspection");
        assert_eq!(before.fingerprint, after.fingerprint, "dry run may not modify recovery evidence");
        for dir in dirs {
            assert!(!dir.path().join(bucket).join("object").join(STORAGE_FORMAT_FILE).exists());
        }
    }
    #[tokio::test]
    async fn delete_recovery_set_admin_object_restores_hidden_metadata() {
        let bucket = "recover-admin-object";
        let (_dirs, store, disks) = fixture(bucket).await;
        let payload = vec![41; 4096];
        put(&store, bucket, &payload, false).await;
        applied(&store, &disks, bucket, None, 4).await;
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        let result = store
            .heal_object_at_incarnation(bucket, "object", "", incarnation, &HealOpts::default())
            .await
            .expect("admin object recovery");
        assert!(result.error.is_none(), "recovered object should heal cleanly: {:?}", result.error);
        assert_eq!(body(&store, bucket, None).await, payload);
    }

    #[tokio::test]
    async fn delete_recovery_current_version_delete_preserves_legacy_on_missing_participant() {
        use crate::storage_api_contracts::object::ObjectToDelete;
        for batch in [false, true] {
            let bucket = "recover-current-with-legacy";
            let (dirs, store, disks) = fixture(bucket).await;
            let original = vec![44; 1024 * 1024];
            let old_version = put(&store, bucket, &original, true).await.expect("historical version");
            let legacy = Uuid::new_v4();
            disks[3]
                .delete_version(
                    bucket,
                    "object",
                    FileInfo {
                        name: "object".into(),
                        version_id: Some(old_version),
                        ..Default::default()
                    },
                    false,
                    DeleteOptions {
                        old_data_dir: Some(legacy),
                        ..Default::default()
                    },
                )
                .await
                .expect("historical disk-local mutation without a set decision");
            let backup = dirs[3]
                .path()
                .join(bucket)
                .join("object")
                .join(legacy.to_string())
                .join("xl.meta.bkp");
            let before = tokio::fs::read(&backup).await.expect("historical backup");
            let set = &store.pools[0].disk_set[0];
            set.disks.write().await[3] = None;
            let current = put(&store, bucket, &vec![45; 4096], true)
                .await
                .expect("current version at quorum");
            set.disks.write().await[3] = Some(disks[3].clone());
            if batch {
                let (_, errors) = store
                    .delete_objects(
                        bucket,
                        vec![ObjectToDelete {
                            object_name: "object".into(),
                            version_id: Some(current),
                            ..Default::default()
                        }],
                        ObjectOptions {
                            versioned: true,
                            ..Default::default()
                        },
                    )
                    .await;
                assert!(errors.iter().all(Option::is_none), "current deletion at quorum: {errors:?}");
            } else {
                store
                    .delete_object(
                        bucket,
                        "object",
                        ObjectOptions {
                            versioned: true,
                            version_id: Some(current.to_string()),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("current deletion at quorum");
            }
            assert_eq!(tokio::fs::read(&backup).await.expect("legacy backup retained"), before);
            let state = disks[3]
                .inspect_delete_transaction(bucket, "object", legacy)
                .await
                .expect("legacy inspection");
            assert_eq!(state.state, DeleteRecoveryState::LegacyAmbiguous);
            assert_eq!(body(&store, bucket, Some(old_version)).await, original);
        }
    }

    #[tokio::test]
    async fn delete_recovery_batch_with_missing_version_recovers_after_preparation_failure() {
        use crate::disk::RUSTFS_META_TMP_BUCKET;
        use crate::storage_api_contracts::object::ObjectToDelete;

        let bucket = "recover-batch-missing-version";
        let (dirs, store, disks) = fixture(bucket).await;
        let deleted = put(&store, bucket, &vec![48; 4096], true).await.expect("version to delete");
        let remaining = vec![49; 4096];
        let retained = put(&store, bucket, &remaining, true).await.expect("version to retain");
        let missing = Uuid::new_v4();
        let temporary = dirs[3].path().join(RUSTFS_META_TMP_BUCKET);
        let saved = dirs[3].path().join("saved-delete-tmp");
        tokio::fs::rename(&temporary, &saved)
            .await
            .expect("save returning disk's staging directory");
        tokio::fs::write(&temporary, b"block preparation")
            .await
            .expect("fail staging after the recovery preflight");

        let (objects, errors) = store
            .delete_objects(
                bucket,
                [deleted, missing]
                    .into_iter()
                    .map(|version| ObjectToDelete {
                        object_name: "object".into(),
                        version_id: Some(version),
                        ..Default::default()
                    })
                    .collect(),
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await;
        assert_eq!(objects.len(), 2);
        assert!(errors.iter().all(Option::is_none), "batch deletion succeeds at quorum: {errors:?}");
        assert!(
            disks[3]
                .discover_delete_transactions(bucket, Some("object"), None, 100)
                .await
                .expect("inspect failed preparation")
                .transactions
                .is_empty(),
            "returning disk must adopt the quorum decision without a local preparation"
        );
        tokio::fs::remove_file(&temporary).await.expect("remove preparation failure");
        tokio::fs::rename(&saved, &temporary)
            .await
            .expect("restore returning disk staging");

        let result = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("recover batch containing a missing non-null version");
        assert!(result.detail.contains("blocked=0"), "{}", result.detail);
        assert_eq!(body(&store, bucket, Some(retained)).await, remaining);
        for version in [deleted, missing] {
            assert_eq!(
                disks[3]
                    .read_version(bucket, bucket, "object", &version.to_string(), &ReadOptions::default())
                    .await
                    .expect_err("returning disk must not retain or create a deleted version"),
                DiskError::FileVersionNotFound
            );
        }
        for disk in &disks {
            assert!(
                disk.discover_delete_transactions(bucket, Some("object"), None, 100)
                    .await
                    .expect("inspect converged batch")
                    .transactions
                    .is_empty(),
                "every participant must converge and release the decision"
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_dry_run_matches_adoption_of_already_absent_non_null_version() {
        let bucket = "recover-preview-non-null";
        let (_dirs, store, disks) = fixture(bucket).await;
        let first = put(&store, bucket, &vec![46; 4096], true).await.expect("first version");
        let remaining = vec![47; 4096];
        let second = put(&store, bucket, &remaining, true).await.expect("remaining version");
        disks[3]
            .delete_version(
                bucket,
                "object",
                FileInfo {
                    name: "object".into(),
                    version_id: Some(first),
                    ..Default::default()
                },
                false,
                DeleteOptions::default(),
            )
            .await
            .expect("returning peer already lacks the explicit version");
        let transaction = applied(&store, &disks, bucket, Some(first), 3).await;
        publish(&disks[0], bucket, transaction).await;
        let preview = store
            .recover_delete_transactions(
                bucket,
                &HealOpts {
                    dry_run: true,
                    ..Default::default()
                },
            )
            .await
            .expect("preview certified recovery");
        assert!(
            preview.detail.contains("committed=1") && preview.detail.contains("blocked=0"),
            "{}",
            preview.detail
        );
        let actual = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("recover certified removal");
        assert!(
            actual.detail.contains("committed=1") && actual.detail.contains("blocked=0"),
            "{}",
            actual.detail
        );
        assert_eq!(body(&store, bucket, Some(second)).await, remaining);
        assert!(
            store
                .get_object_info(
                    bucket,
                    "object",
                    &ObjectOptions {
                        version_id: Some(first.to_string()),
                        ..Default::default()
                    }
                )
                .await
                .is_err()
        );
    }

    async fn interrupt_legacy_delete(disks: &[DiskStore], bucket: &str) -> Uuid {
        let transaction = Uuid::new_v4();
        for disk in disks {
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
            .expect("create undecided historical delete shape");
        }
        transaction
    }

    #[tokio::test]
    async fn delete_recovery_operator_discard_requires_complete_unchanged_evidence() {
        let bucket = "recover-operator-proof";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![42; 4096], false).await;
        let transaction = interrupt_legacy_delete(&disks, bucket).await;
        let root = dirs[0].path().join(bucket).join("object");
        let backup = root.join(transaction.to_string()).join("xl.meta.bkp");
        let original = std::fs::read(&backup).expect("historical bytes");
        let preview = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("inspect without writes");
        assert!(preview.complete, "{preview:?}");
        assert_eq!(preview.transactions.len(), 1);
        assert_eq!(preview.participants.len(), 4);
        assert_eq!(preview.transactions[0].copies.len(), 4);
        let proof = preview.fingerprint.expect("eligible legacy layout");
        assert_eq!(proof.len(), 64);

        let sibling = root.join(Uuid::new_v4().to_string());
        std::fs::create_dir(&sibling).expect("introduce a later sibling");
        std::fs::write(sibling.join("xl.meta.bkp"), &original).expect("seed sibling evidence");
        assert!(matches!(
            store.discard_delete_residue(bucket, "object", 0, 0, &proof).await,
            Err(StorageError::PreconditionFailed)
        ));
        assert_eq!(std::fs::read(&backup).expect("first sibling retained"), original);
        assert_eq!(std::fs::read(sibling.join("xl.meta.bkp")).expect("new sibling retained"), original);
        std::fs::remove_dir_all(sibling).expect("restore fixture to previewed evidence");

        let copy = disks[0]
            .inspect_delete_transaction(bucket, "object", transaction)
            .await
            .expect("disk evidence");
        let wrong_disk = disks[1].get_disk_id().await.expect("other disk").expect("formatted");
        for transaction in [None, Some(transaction)] {
            assert!(matches!(
                disks[0]
                    .read_delete_residue_on_disk(bucket, "object", wrong_disk, transaction, 4096)
                    .await,
                Err(DiskError::OutdatedXLMeta)
            ));
        }
        assert!(matches!(
            disks[0]
                .settle_delete_transaction(
                    bucket,
                    "object",
                    transaction,
                    copy.fingerprint,
                    DeleteRecoveryAction::DiscardLegacyOnDisk { disk_id: wrong_disk }
                )
                .await,
            Err(DiskError::OutdatedXLMeta)
        ));
        assert_eq!(std::fs::read(&backup).expect("wrong disk retained all evidence"), original);

        // A duplicate drive cannot stand in for the owner of a missing slot.
        let set = &store.pools[0].disk_set[0];
        let offline = set.disks.write().await[3].replace(disks[1].clone());
        let misplaced = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("partially misconfigured set");
        assert_eq!(misplaced.participants[3].discovery, "disk_identity_mismatch");
        assert_eq!(misplaced.transactions[0].copies[3].state, "disk_identity_mismatch");
        assert!(misplaced.transactions[0].copies[3].fingerprint.is_none());
        assert!(!misplaced.complete && misplaced.fingerprint.is_none());
        assert!(matches!(
            store.discard_delete_residue(bucket, "object", 0, 0, &proof).await,
            Err(StorageError::PreconditionFailed)
        ));

        // An actual missing slot invalidates the same fingerprint even though a quorum is online.
        set.disks.write().await[3] = None;
        let incomplete = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("partial evidence");
        assert!(!incomplete.complete && incomplete.fingerprint.is_none());
        assert!(matches!(
            store.discard_delete_residue(bucket, "object", 0, 0, &proof).await,
            Err(StorageError::PreconditionFailed)
        ));
        set.disks.write().await[3] = offline;

        // A live copy appearing after the preview must not become a fresh ordinary DELETE.
        let current = root.join("xl.meta");
        std::fs::write(&current, &original).expect("publish a live generation");
        let live = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("inspect current object");
        assert!(live.fingerprint.is_none());
        assert!(matches!(
            store.discard_delete_residue(bucket, "object", 0, 0, &proof).await,
            Err(StorageError::PreconditionFailed)
        ));
        assert_eq!(std::fs::read(&current).expect("live object untouched"), original);
        std::fs::remove_file(current).expect("restore absent fixture");

        let proof = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("fresh preview")
            .fingerprint
            .expect("eligible");
        let discarded = store
            .discard_delete_residue(bucket, "object", 0, 0, &proof)
            .await
            .expect("authorized exact discard");
        assert_eq!(discarded.reclaimed, 1);
        assert!(discarded.fingerprint.is_none());
        assert!(dirs.iter().all(|dir| {
            !dir.path()
                .join(bucket)
                .join("object")
                .join(transaction.to_string())
                .join("xl.meta.bkp")
                .exists()
        }));
        assert!(matches!(
            store.discard_delete_residue(bucket, "object", 0, 0, &proof).await,
            Err(StorageError::PreconditionFailed)
        ));
    }

    #[tokio::test]
    async fn delete_recovery_operator_skips_failed_discovery_for_every_sibling() {
        let bucket = "recover-operator-failed-discovery";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, b"inline legacy", false).await;
        let transaction = interrupt_legacy_delete(&disks, bucket).await.to_string();
        let source = dirs[0].path().join(bucket).join("object");
        let sibling = source.join(Uuid::new_v4().to_string());
        std::fs::create_dir(&sibling).expect("sibling transaction");
        std::fs::copy(source.join(&transaction).join("xl.meta.bkp"), sibling.join("xl.meta.bkp")).expect("sibling backup");
        // The participant answers the identity probe, but its discovery encounters
        // a directory where the commit receipt must be a regular file.
        let failed = dirs[3].path().join(bucket).join("object").join(&transaction);
        std::fs::create_dir(failed.join(crate::disk::local::DELETE_QUORUM_COMMITTED_FILE)).expect("invalid receipt");
        let inspections = |slot: usize| {
            disks[slot]
                .metrics_snapshot()
                .expect("local disk metrics")
                .api_calls
                .get("inspect_delete_transaction")
                .copied()
                .unwrap_or(0)
        };
        let before = (inspections(0), inspections(3));
        let report = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("retain partial evidence");
        assert_eq!(report.transactions.len(), 2);
        assert!(!report.complete && report.fingerprint.is_none());
        assert_eq!(report.reason, "incomplete");
        assert_ne!(report.participants[3].discovery, "complete");
        for transaction in &report.transactions {
            let copy = &transaction.copies[3];
            assert_eq!(copy.slot, 3);
            assert_eq!(copy.state, report.participants[3].discovery);
            assert!(copy.fingerprint.is_none() && copy.backup_present.is_none());
        }
        assert_eq!(inspections(0) - before.0, 2, "both siblings checked on the healthy participant");
        assert_eq!(inspections(3), before.1, "no per-transaction inspection after discovery failed");
    }

    #[tokio::test]
    async fn delete_recovery_operator_discards_two_inline_siblings_on_one_disk() {
        let bucket = "recover-operator-siblings";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, b"inline legacy", false).await;
        let source = disks[0]
            .read_version(
                "",
                bucket,
                "object",
                "",
                &ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            )
            .await
            .expect("inline source");
        assert!(source.inline_data() && source.data.is_some());
        let transaction = interrupt_legacy_delete(&disks, bucket).await;
        let root = dirs[0].path().join(bucket).join("object");
        let first = root.join(transaction.to_string()).join("xl.meta.bkp");
        // Make this sibling sort after the original v4 transaction.
        let sibling = root.join(Uuid::from_u128(u128::MAX).to_string());
        std::fs::create_dir(&sibling).expect("second transaction directory");
        let second = sibling.join("xl.meta.bkp");
        std::fs::copy(&first, &second).expect("second inline backup");

        let report = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("discover both transactions");
        assert!(report.complete, "{report:?}");
        assert_eq!(report.transactions.len(), 2);
        assert_eq!(report.reason, "discard_eligible");
        let proof = report.fingerprint.expect("one proof for the complete set");
        let original = std::fs::read(&second).expect("second backup");
        std::fs::write(&second, vec![0; original.len()]).expect("invalidate only the last backup");
        assert!(matches!(
            store.discard_delete_residue(bucket, "object", 0, 0, &proof).await,
            Err(StorageError::PreconditionFailed)
        ));
        assert_eq!(std::fs::read(&first).expect("the first backup is untouched"), original);
        assert!(dirs.iter().all(|dir| {
            dir.path()
                .join(bucket)
                .join("object")
                .join(transaction.to_string())
                .join("xl.meta.bkp")
                .exists()
        }));
        std::fs::write(&second, &original).expect("restore the exact previewed evidence");

        let discarded = store
            .discard_delete_residue(bucket, "object", 0, 0, &proof)
            .await
            .expect("discard both authorized backups without invalidating the sibling");
        assert_eq!(discarded.reclaimed, 2);
        assert!(!first.exists() && !second.exists());
        let after = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("verify cleanup");
        assert!(after.complete && after.transactions.is_empty() && after.fingerprint.is_none());
    }

    #[tokio::test]
    async fn delete_recovery_operator_rejects_siblings_sharing_external_data_before_discard() {
        let bucket = "recover-operator-shared-data";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![74; 2 * 1024 * 1024], false).await;
        let source = disks[0]
            .read_version("", bucket, "object", "", &ReadOptions::default())
            .await
            .expect("external source");
        assert!(!source.inline_data());
        let root = std::path::PathBuf::from(disks[0].endpoint().to_string())
            .join(bucket)
            .join("object");
        let part = root
            .join(source.data_dir.expect("external directory").to_string())
            .join("part.1");
        let original = std::fs::read(&part).expect("external data");

        // Keep the data directory in place and give every disk one legacy
        // backup. Only the first disk will have a competing second claim.
        let transaction = Uuid::new_v4();
        for dir in &dirs {
            let object = dir.path().join(bucket).join("object");
            let backup = object.join(transaction.to_string());
            std::fs::create_dir(&backup).expect("legacy transaction");
            std::fs::rename(object.join(STORAGE_FORMAT_FILE), backup.join("xl.meta.bkp")).expect("stage backup");
        }
        let proof = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("one owner per disk")
            .fingerprint
            .expect("one unambiguous backup is eligible");

        let sibling = Uuid::new_v4();
        let second = root.join(sibling.to_string());
        std::fs::create_dir(&second).expect("sibling directory");
        std::fs::copy(root.join(transaction.to_string()).join("xl.meta.bkp"), second.join("xl.meta.bkp"))
            .expect("same external directory claimed twice");
        for id in [transaction, sibling] {
            let copy = disks[0]
                .inspect_delete_transaction(bucket, "object", id)
                .await
                .expect("each copy is safe in isolation");
            assert!(copy.explicit_delete_safe);
        }
        let blocked = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("report ambiguous group");
        assert_eq!(blocked.transactions.len(), 2);
        assert!(
            blocked
                .participants
                .iter()
                .any(|participant| participant.discovery == "corrupt")
        );
        assert!(!blocked.complete && blocked.fingerprint.is_none());
        assert!(matches!(
            store.discard_delete_residue(bucket, "object", 0, 0, &proof).await,
            Err(StorageError::PreconditionFailed)
        ));
        assert!(dirs.iter().all(|dir| {
            dir.path()
                .join(bucket)
                .join("object")
                .join(transaction.to_string())
                .join("xl.meta.bkp")
                .exists()
        }));
        assert!(second.join("xl.meta.bkp").exists());
        assert_eq!(std::fs::read(part).expect("unmodified data"), original);
    }

    #[cfg(not(windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delete_recovery_operator_cancelled_discard_retains_fences_through_disk_write() {
        use crate::disk::os::prepared_publication_test_hooks as hooks;
        use std::time::Duration;

        let bucket = "recover-operator-cancel";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, b"legacy", false).await;
        let transaction = interrupt_legacy_delete(&disks, bucket).await;
        let mut report = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("eligible legacy residue");
        let proof = report.fingerprint.take().expect("discard proof");
        report.participants.clear();
        report.transactions.clear();

        let crate::disk::Disk::Local(disk) = disks[0].as_ref() else {
            panic!("local disk fixture");
        };
        let backup = disk
            .get_disk()
            .get_object_path_for_io(bucket, "object")
            .expect("pinned object path")
            .join(transaction.to_string())
            .join("xl.meta.bkp");
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let _hook = hooks::install_at(hooks::Stage::Remove, &backup, move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(30));
        });

        // Drop the coordinator while the actual disk executor still owns a write,
        // as happens when the per-disk operation timeout expires.
        let gate = store.ctx.data_movement_operation_gate();
        let movement_guard = gate.clone().read_owned().await;
        let pool = &store.pools[0];
        let mut discard = Box::pin(pool.disk_set[0].operator_delete_residue(
            "object",
            report,
            Some(&proof),
            true,
            &pool.format.erasure.sets[0],
            Arc::new(move || {
                let _guard = &movement_guard;
                true
            }),
        ));
        tokio::select! {
            result = &mut discard => panic!("discard finished before reaching the executor: {result:?}"),
            entered = tokio::time::timeout(Duration::from_secs(10), entered_rx) => {
                entered.expect("reach backup removal").expect("disk entered executor");
            }
        }
        drop(discard);
        assert!(gate.try_write().is_err(), "a deferred write still owns the movement fence");
        release_tx.send(()).expect("resume backup removal");
        let _writer = tokio::time::timeout(Duration::from_secs(10), gate.write())
            .await
            .expect("last executor released its owner");
        assert!(!backup.exists());
    }

    #[tokio::test]
    async fn delete_recovery_operator_preserves_undecided_journal_and_legacy_sibling() {
        let bucket = "recover-operator-prepared";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![39; 4096], false).await;
        let prepared = applied(&store, &disks, bucket, None, 3).await;
        let legacy = interrupt_legacy_delete(&disks[3..], bucket).await;
        let report = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("inspect both transactions");
        assert!(report.complete, "{report:?}");
        assert_eq!(report.transactions.len(), 2);
        assert_eq!(report.reason, "unsafe_layout");
        assert!(report.fingerprint.is_none());
        assert!(matches!(
            store.discard_delete_residue(bucket, "object", 0, 0, &"0".repeat(64)).await,
            Err(StorageError::PreconditionFailed)
        ));
        for (slot, transaction, expected) in [
            (0, prepared, DeleteRecoveryState::NewPrepared),
            (3, legacy, DeleteRecoveryState::LegacyAmbiguous),
        ] {
            let copy = disks[slot]
                .inspect_delete_transaction(bucket, "object", transaction)
                .await
                .expect("retained evidence");
            assert_eq!(copy.state, expected);
        }
    }

    #[tokio::test]
    async fn delete_recovery_operator_rejects_versioning_and_object_lock_after_preview() {
        use crate::bucket::metadata::{BUCKET_VERSIONING_CONFIG, OBJECT_LOCK_CONFIG};
        for (bucket, config, xml) in [
            (
                "recover-operator-enabled",
                BUCKET_VERSIONING_CONFIG,
                "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
            ),
            (
                "recover-operator-suspended",
                BUCKET_VERSIONING_CONFIG,
                "<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>",
            ),
            (
                "recover-operator-lock",
                OBJECT_LOCK_CONFIG,
                "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
            ),
        ] {
            let (dirs, store, disks) = fixture(bucket).await;
            put(&store, bucket, &vec![21; 4096], false).await;
            let transaction = interrupt_legacy_delete(&disks, bucket).await;
            let backup = dirs[0]
                .path()
                .join(bucket)
                .join("object")
                .join(transaction.to_string())
                .join("xl.meta.bkp");
            let original = std::fs::read(&backup).expect("historical bytes");
            let pre = store
                .inspect_delete_residue(bucket, "object", 0, 0)
                .await
                .expect("first inspection");
            let proof = pre.fingerprint.expect("eligible before bucket config change");
            crate::bucket::metadata_sys::update_in(&store.ctx, bucket, config, xml.as_bytes().to_vec())
                .await
                .expect("publish bucket protection");
            let blocked = store
                .inspect_delete_residue(bucket, "object", 0, 0)
                .await
                .expect("inspect protected residue");
            assert_eq!(blocked.reason, "bucket_protected");
            assert!(blocked.fingerprint.is_none());
            assert!(matches!(
                store.discard_delete_residue(bucket, "object", 0, 0, &proof).await,
                Err(StorageError::PreconditionFailed)
            ));
            assert_eq!(std::fs::read(backup).expect("protected evidence retained"), original);
        }
    }

    #[tokio::test]
    async fn delete_recovery_operator_preview_does_not_survive_bucket_recreation() {
        let bucket = "recover-operator-recreate";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, b"stable bytes", false).await;
        interrupt_legacy_delete(&disks, bucket).await;
        let old = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("old generation");
        let old_proof = old.fingerprint.expect("historical shape eligible");
        // Preserve every original byte and drive slot while changing only bucket identity.
        for dir in &dirs {
            std::fs::rename(dir.path().join(bucket).join("object"), dir.path().join("saved-residue"))
                .expect("hold original evidence");
        }
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete empty original bucket");
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("recreate bucket");
        for dir in &dirs {
            std::fs::rename(dir.path().join("saved-residue"), dir.path().join(bucket).join("object"))
                .expect("restore original evidence");
        }
        let new = store
            .inspect_delete_residue(bucket, "object", 0, 0)
            .await
            .expect("new generation");
        assert_ne!(old.incarnation, new.incarnation);
        assert_eq!(old.transactions, new.transactions);
        assert_ne!(new.fingerprint.as_deref(), Some(old_proof.as_str()));
        assert!(matches!(
            store.discard_delete_residue(bucket, "object", 0, 0, &old_proof).await,
            Err(StorageError::PreconditionFailed)
        ));
        assert_eq!(
            store
                .inspect_delete_residue(bucket, "object", 0, 0)
                .await
                .expect("unchanged evidence"),
            new
        );
    }

    #[tokio::test]
    async fn delete_recovery_set_legacy_requires_explicit_removal() {
        let bucket = "recover-legacy-remove";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![42; 4096], false).await;
        let transaction = interrupt_legacy_delete(&disks, bucket).await;
        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("automatic report");
        assert!(report.detail.contains("blocked=1"));
        for dir in &dirs {
            assert!(
                dir.path()
                    .join(bucket)
                    .join("object")
                    .join(transaction.to_string())
                    .join("xl.meta.bkp")
                    .exists()
            );
        }
        let dry = store
            .recover_delete_transactions(
                bucket,
                &HealOpts {
                    dry_run: true,
                    remove: true,
                    ..Default::default()
                },
            )
            .await
            .expect("authorized-removal dry run");
        assert!(dry.detail.contains("reclaimed=1"));
        for dir in &dirs {
            assert!(dir.path().join(bucket).join("object").exists());
        }
        let report = store
            .recover_delete_transactions(
                bucket,
                &HealOpts {
                    remove: true,
                    ..Default::default()
                },
            )
            .await
            .expect("explicit admin removal");
        assert!(report.detail.contains("reclaimed=1"));
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("non-force bucket deletion");
    }

    #[tokio::test]
    async fn delete_recovery_set_old_null_decision_cannot_commit_new_undecided_generation() {
        let bucket = "recover-inverse-null-history";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![51; 4096], false).await;
        let old_transaction = applied(&store, &disks, bucket, None, 4).await;
        let set = &store.pools[0].disk_set[0];
        set.disks.write().await[3] = None;
        set.publish_delete_commit(
            bucket,
            "object",
            old_transaction,
            &set.disk_inventory().await,
            3,
            DeleteRecoveryContext::new(None, &|| true),
        )
        .await
        .expect("old generation decision while peer offline");
        let survivor = vec![52; 4096];
        put(&store, bucket, &survivor, false).await;
        let new_transaction = applied(&store, &disks, bucket, None, 3).await;
        set.disks.write().await[3] = Some(disks[3].clone());
        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("causal recovery across old receipt");
        assert!(report.detail.contains("rolled_back=1"));
        assert_eq!(
            body(&store, bucket, None).await,
            survivor,
            "an old null-version receipt cannot authorize deleting a later generation"
        );
        for disk in &disks {
            assert_eq!(
                disk.inspect_delete_transaction(bucket, "object", new_transaction)
                    .await
                    .expect("new transaction settled")
                    .state,
                DeleteRecoveryState::Absent
            );
        }
        store
            .delete_object(bucket, "object", ObjectOptions::default())
            .await
            .expect("delete recovered generation explicitly");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("all proof is eventually collected");
    }

    #[tokio::test]
    async fn delete_recovery_missing_delete_reuses_locked_discovery() {
        use crate::bucket::metadata_sys::ObjectLockConfigState;
        use crate::object_api::ObjectLockConfigSnapshot;

        for offline in [false, true] {
            let bucket = if offline {
                "missing-probe-degraded"
            } else {
                "missing-probe-healthy"
            };
            let (_dirs, store, disks) = fixture(bucket).await;
            let set = &store.pools[0].disk_set[0];
            if offline {
                disks[3].force_offline_for_test();
            }
            for object in ["missing", "missing/deep/key"] {
                let online = &disks[..if offline { 3 } else { 4 }];
                let before: Vec<_> = online
                    .iter()
                    .map(|disk| {
                        disk.metrics_snapshot()
                            .expect("local disk metrics")
                            .api_calls
                            .get("discover_delete_transactions")
                            .copied()
                            .unwrap_or(0)
                    })
                    .collect();
                let opts = ObjectOptions {
                    object_lock_config_snapshot: Some(Arc::new(ObjectLockConfigSnapshot::new(
                        ObjectLockConfigState::ConfirmedAbsent,
                    ))),
                    ..Default::default()
                };
                let error = set
                    .delete_object(bucket, object, opts)
                    .await
                    .expect_err("set layer retains typed absence");
                assert!(crate::error::is_err_object_not_found(&error), "typed absence: {error:?}");
                for (disk, before) in online.iter().zip(before) {
                    let after = disk
                        .metrics_snapshot()
                        .expect("local disk metrics")
                        .api_calls
                        .get("discover_delete_transactions")
                        .copied()
                        .unwrap_or(0);
                    assert_eq!(
                        after - before,
                        1,
                        "one locked discovery per online drive, offline={offline}, key={object}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn delete_recovery_set_ordinary_missing_single_and_batch_keep_quorum_semantics() {
        let bucket = "recover-missing-quorum";
        let (_dirs, store, disks) = fixture(bucket).await;
        let set = &store.pools[0].disk_set[0];
        set.disks.write().await[3] = None;
        let error = store
            .delete_object(bucket, "single-missing", ObjectOptions::default())
            .await
            .expect_err("ordinary missing storage result");
        assert!(
            crate::error::is_err_object_not_found(&error),
            "S3 may translate missing key into idempotent204; not a bucket/quorum error: {error}"
        );
        let objects = ["batch-one", "batch-two"]
            .into_iter()
            .map(|name| crate::storage_api_contracts::object::ObjectToDelete {
                object_name: name.to_owned(),
                ..Default::default()
            })
            .collect();
        let (deleted, errors) = store.delete_objects(bucket, objects, ObjectOptions::default()).await;
        assert!(
            errors.iter().all(Option::is_none),
            "ordinary batch no-op must succeed at available quorum: {errors:?}"
        );
        assert_eq!(deleted.len(), 2);
        for disk in disks.iter().take(3) {
            for key in ["single-missing", "batch-one", "batch-two"] {
                assert!(
                    disk.discover_delete_transactions(bucket, Some(key), None, 128)
                        .await
                        .expect("no-op leaves no recovery journals")
                        .transactions
                        .is_empty()
                );
            }
        }
        set.disks.write().await[3] = Some(disks[3].clone());
        let payload = vec![53; 4096];
        put(&store, bucket, &payload, false).await;
        assert_eq!(body(&store, bucket, None).await, payload);
    }
    #[tokio::test]
    async fn delete_recovery_set_fresh_delete_resolves_unknown_null_predecessor() {
        let bucket = "recover-unknown-null-history";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![54; 4096], false).await;
        // Visit the blocked preparation first so the later generation
        // exercises the overlap check regardless of random UUID ordering.
        let transaction = Uuid::from_u128(1);
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        disks[3]
            .delete_version_recoverable(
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
            .expect("only future-offline peer prepared old delete");
        let set = &store.pools[0].disk_set[0];
        set.disks.write().await[3] = None;
        put(&store, bucket, &vec![55; 4096], false).await;
        store
            .delete_object(bucket, "object", ObjectOptions::default())
            .await
            .expect("later generation deleted at quorum");
        set.disks.write().await[3] = Some(disks[3].clone());
        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("unknown causal history is reported");
        assert!(
            report.detail.contains("blocked=1"),
            "automatic recovery cannot invent causality: {}",
            report.detail
        );
        store
            .delete_object(bucket, "object", ObjectOptions::default())
            .await
            .expect("fresh authorized delete certifies current absence");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("fresh intent drains all proven unprotected null history");
    }
    #[test]
    fn delete_recovery_network_errors_do_not_mask_application_corruption() {
        assert!(unavailable(&DiskError::RemoteClientUnavailable(
            "transport error: connection refused".to_owned()
        )));
        assert!(unavailable(&DiskError::from(tonic::Status::unavailable("peer disconnected"))));
        assert!(
            unavailable(&DiskError::FaultyDisk),
            "a drive disabled by health cannot vote in recovery inspection"
        );
        assert!(!unavailable(&DiskError::FileCorrupt));
        assert!(!unavailable(&DiskError::other("invalid journal containing connection refused")));
        assert!(!unavailable(&DiskError::from(tonic::Status::internal("connection refused"))));
        assert!(!unavailable(&DiskError::other("bucket unavailable-logs has corrupt metadata")));
    }

    #[tokio::test]
    async fn delete_recovery_chained_committed_versions_finish_after_current_metadata_disappears() {
        let bucket = "recover-chained-versions";
        let (dirs, store, disks) = fixture(bucket).await;
        let first = put(&store, bucket, &vec![61; 1024 * 1024], true)
            .await
            .expect("first version");
        let second = put(&store, bucket, &vec![62; 4096], true).await.expect("second version");
        let set = &store.pools[0].disk_set[0];
        let returning_key = dirs[3].path().join(bucket).join("object");
        let before_outage = snapshot(&returning_key);
        // Simulate a recoverable outage on the attached handle. Reconnect
        // retires the old handle even when it cannot publish a replacement.
        let crate::disk::Disk::Local(returning_disk) = disks[3].as_ref() else {
            panic!("fixture must provide a local disk");
        };
        returning_disk.stop_monitoring().await;
        disks[3].force_offline_for_test();
        assert!(Arc::ptr_eq(set.disks.read().await[3].as_ref().unwrap(), &disks[3]));
        assert_eq!(disks[3].runtime_state(), crate::disk::health_state::RuntimeDriveHealthState::Offline);
        assert!(matches!(discover(&disks[3], bucket, Some("object")).await, Err(DiskError::FaultyDisk)));
        for version in [first, second] {
            store
                .delete_object(
                    bucket,
                    "object",
                    ObjectOptions {
                        versioned: true,
                        version_id: Some(version.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("commit each explicit version at quorum while peer is absent");
        }
        assert!(
            store
                .get_object_info(bucket, "object", &ObjectOptions::default())
                .await
                .is_err()
        );
        assert_eq!(snapshot(&returning_key), before_outage, "offline peer retains both deleted versions");
        assert_eq!(disks[3].runtime_state(), crate::disk::health_state::RuntimeDriveHealthState::Offline);
        disks[3].reset_health_for_store_init_retry();
        returning_disk
            .check_scanner_handle()
            .expect("returning disk must retain a usable attached handle");
        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("older certified target may be superseded by a later certified absence");
        assert!(
            report.detail.contains("committed=2"),
            "both retained decisions must converge: {}",
            report.detail
        );
        for version in [first, second] {
            assert!(
                store
                    .get_object_info(
                        bucket,
                        "object",
                        &ObjectOptions {
                            version_id: Some(version.to_string()),
                            ..Default::default()
                        }
                    )
                    .await
                    .is_err(),
                "certified cleanup must not resurrect either deleted version"
            );
        }
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("no retained version decision may keep the empty bucket nonempty");
    }

    #[tokio::test]
    async fn delete_recovery_partial_batch_receipt_handles_missing_versions() {
        use crate::disk::{
            Disk,
            local::{DELETE_QUORUM_COMMITTED_FILE, set_owned_file_before_open},
        };
        use crate::set_disk::ops::object::DeleteCleanupBarrier;
        use crate::storage_api_contracts::object::ObjectToDelete;

        for include_missing in [false, true] {
            let bucket = "recover-prepared-batch-missing-versions";
            let (_dirs, store, disks) = fixture(bucket).await;
            metadata_sys::update_in(
                &store.ctx,
                bucket,
                crate::bucket::metadata::BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .expect("enable supported versioned bucket");
            let first = put(&store, bucket, &vec![81; 1024 * 1024], true)
                .await
                .expect("first version");
            let second = put(&store, bucket, &vec![82; 4096], true).await.expect("retained version");
            let missing = Uuid::new_v4();
            let barrier = DeleteCleanupBarrier::install(bucket);
            let deleting = store.clone();
            let task = tokio::spawn(async move {
                let mut versions = vec![first];
                if include_missing {
                    versions.push(missing);
                }
                deleting
                    .delete_objects(
                        bucket,
                        versions
                            .into_iter()
                            .map(|version| ObjectToDelete {
                                object_name: "object".into(),
                                version_id: Some(version),
                                ..Default::default()
                            })
                            .collect(),
                        ObjectOptions {
                            versioned: true,
                            ..Default::default()
                        },
                    )
                    .await
            });
            barrier.wait_until_paused().await;
            let transactions = disks[0]
                .discover_delete_transactions(bucket, Some("object"), None, 100)
                .await
                .expect("discover batch preparation")
                .transactions;
            assert_eq!(transactions.len(), 1);
            let transaction = transactions[0].transaction;
            for disk in &disks {
                let state = disk
                    .inspect_delete_transaction(bucket, "object", transaction)
                    .await
                    .expect("inspect prepared batch");
                assert_eq!(state.state, DeleteRecoveryState::NewPrepared);
                let journal = state.journal.expect("prepared journal");
                assert!(journal.original_digest.is_some());
                assert!(journal.original_versions.iter().all(|v| v.version_id != Some(missing)));
            }
            // Fault the receipt destination after inspection, independent of how
            // the receipt is staged.
            let mut blocked_receipts = Vec::new();
            for disk in disks.iter().skip(2) {
                let Disk::Local(local) = disk.as_ref() else {
                    panic!("expected a local test disk");
                };
                let relative = format!("object/{transaction}/{DELETE_QUORUM_COMMITTED_FILE}");
                #[cfg(unix)]
                let receipt = local.get_object_path_for_io(bucket, &relative).expect("receipt path");
                #[cfg(not(unix))]
                let receipt = local.get_object_path_if_local(bucket, &relative).expect("receipt path");
                let blocked = receipt.clone();
                set_owned_file_before_open(&receipt, move || {
                    std::fs::create_dir(&blocked).expect("block receipt publication");
                });
                blocked_receipts.push(receipt);
            }
            barrier.release();
            let (_, errors) = task.await.expect("batch deletion must join");
            drop(barrier);
            assert_eq!(errors.len(), if include_missing { 2 } else { 1 });
            assert!(errors.iter().all(Option::is_some), "partial receipts are indeterminate: {errors:?}");
            for receipt in blocked_receipts {
                tokio::fs::remove_dir(receipt)
                    .await
                    .expect("remove injected receipt obstruction");
            }
            let mut receipts = 0;
            let mut prepared = 0;
            for disk in &disks {
                match disk
                    .inspect_delete_transaction(bucket, "object", transaction)
                    .await
                    .expect("partial decision")
                    .state
                {
                    DeleteRecoveryState::QuorumCommitted => receipts += 1,
                    DeleteRecoveryState::NewPrepared => prepared += 1,
                    state => panic!("unexpected post-publication state: {state:?}"),
                }
            }
            assert_eq!((receipts, prepared), (2, 2));
            store
                .delete_object(
                    bucket,
                    "object",
                    ObjectOptions {
                        versioned: true,
                        version_id: Some(second.to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("later version deletion succeeds");
            store
                .recover_delete_transactions(bucket, &HealOpts::default())
                .await
                .expect("certified batch must recover after later version deletion");
            for disk in &disks {
                assert!(
                    disk.discover_delete_transactions(bucket, Some("object"), None, 100)
                        .await
                        .expect("settled transaction inventory")
                        .transactions
                        .is_empty()
                );
            }
            store
                .delete_bucket(bucket, &DeleteBucketOptions::default())
                .await
                .expect("settled receipts must not block removal of the empty bucket");
        }
    }

    #[test]
    fn delete_recovery_decision_indexes_only_null_generation_evidence() {
        let mut current = DeleteRecoveryVersionIdentity {
            version_id: None,
            mod_time: None,
            data_dir: Some(Uuid::from_u128(1)),
            deleted: false,
            metadata_digest: [0; 32],
        };
        let null_without_id = current.clone();
        current.version_id = Some(Uuid::nil());
        current.data_dir = Some(Uuid::from_u128(2));
        let mut original_versions: Vec<_> = (1..=8_192)
            .map(|id| DeleteRecoveryVersionIdentity {
                version_id: Some(Uuid::from_u128(id)),
                ..current.clone()
            })
            .collect();
        original_versions.extend([null_without_id.clone(), current.clone()]);
        let mut journal = DeleteRecoveryJournal {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            volume: "bucket".to_owned(),
            object: "object".to_owned(),
            transaction: Uuid::from_u128(20_000),
            bucket_incarnation: None,
            original_digest: None,
            target_digest: None,
            data_dirs: Vec::new(),
            deleted_versions: vec![Uuid::from_u128(1)],
            requests: Vec::new(),
            original_versions,
            predecessors: Vec::new(),
        };
        let versioned = DecisionEvidence::from(&journal);
        assert!(versioned.original_null_versions.is_empty());
        assert!(versioned.deleted_versions.contains(&Uuid::from_u128(1)));

        journal.deleted_versions.push(Uuid::nil());
        let mixed = DecisionEvidence::from(&journal);
        assert_eq!(mixed.original_null_versions, HashSet::from([null_without_id, current.clone()]));
        current.metadata_digest = [1; 32];
        assert!(
            !mixed.original_null_versions.contains(&current),
            "reusing the null version ID cannot authorize a different generation"
        );
    }

    #[tokio::test]
    async fn delete_recovery_finished_receipts_do_not_rescan_blocked_siblings() {
        let bucket = "recover-finished-before-legacy";
        let (dirs, store, disks) = fixture(bucket).await;
        let first = put(&store, bucket, &[11; 4096], true).await.expect("first version");
        let second = put(&store, bucket, &[12; 4096], true).await.expect("second version");
        let survivor = put(&store, bucket, &[13; 4096], true).await.expect("surviving version");
        for (id, version) in [(10, first), (20, second)] {
            let transaction = applied_at(&store, &disks, bucket, Some(version), disks.len(), Uuid::from_u128(id)).await;
            for disk in &disks {
                publish(disk, bucket, transaction).await;
                let state = disk
                    .inspect_delete_transaction(bucket, "object", transaction)
                    .await
                    .expect("certified transaction");
                let finished = disk
                    .settle_delete_transaction(
                        bucket,
                        "object",
                        transaction,
                        state.fingerprint,
                        DeleteRecoveryAction::FinishCommit,
                    )
                    .await
                    .expect("finish certified transaction before coordinator retry");
                assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
            }
        }
        let legacy = Uuid::from_u128(30);
        for dir in &dirs {
            let data = dir.path().join(bucket).join("object").join(Uuid::from_u128(40).to_string());
            tokio::fs::create_dir(&data).await.expect("legacy data directory");
            tokio::fs::write(data.join(format!("reserve-delete-data.{legacy}")), [])
                .await
                .expect("legacy reservation without a decision");
        }

        // Admit enough work for complete discovery and exactly one inspection
        // per transaction and drive. No-op settlement must fit this budget.
        let mut entries = 0;
        for disk in &disks {
            let page = disk
                .discover_delete_transactions_bounded(bucket, "object", 4096)
                .await
                .expect("inspect bounded discovery cost");
            assert!(page.complete);
            assert_eq!(page.transactions.len(), 3);
            entries += page.visited;
            for id in page.transactions {
                let cost = disk
                    .inspect_delete_transaction_bounded(bucket, "object", id.transaction, 4096)
                    .await
                    .expect("inspect bounded evidence cost");
                entries += cost.visited;
            }
        }
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        let mut context = DeleteRecoveryContext::new(Some(incarnation), &|| true);
        context.work_budget = Some(Arc::new(crate::object_api::DeleteRecoveryWorkBudget::new(entries)));
        let report = store.pools[0].disk_set[0]
            .recover_delete_object(bucket, "object", context)
            .await
            .expect("finished receipts must not invalidate sibling inspections");
        assert_eq!(report.committed, 2);
        assert_eq!(report.legacy_ambiguous, 1);
        for disk in &disks {
            let page = disk
                .discover_delete_transactions(bucket, Some("object"), None, 128)
                .await
                .expect("unresolved key still retains its evidence");
            assert_eq!(page.transactions.len(), 3, "the key-wide GC barrier keeps certified receipts");
        }
        assert_eq!(body(&store, bucket, Some(survivor)).await, vec![13; 4096]);
    }

    #[tokio::test]
    async fn delete_recovery_partial_receipt_converges_after_later_version_absence() {
        let bucket = "recover-partial-chained-versions";
        let (dirs, store, disks) = fixture(bucket).await;
        let first = put(&store, bucket, &vec![63; 1024 * 1024], true)
            .await
            .expect("first version");
        let second = put(&store, bucket, &vec![64; 4096], true).await.expect("second version");
        let transaction = applied(&store, &disks, bucket, Some(first), 4).await;
        // A crash after the first durable decision leaves other copies prepared.
        publish(&disks[0], bucket, transaction).await;
        let later = applied(&store, &disks, bucket, Some(second), 4).await;
        publish(&disks[0], bucket, later).await;
        let dry = store
            .recover_delete_transactions(
                bucket,
                &HealOpts {
                    dry_run: true,
                    ..Default::default()
                },
            )
            .await
            .expect("dry-run uses the same certified prepared-copy authority");
        assert!(
            dry.detail.contains("committed=2") && dry.detail.contains("blocked=0"),
            "accurate dry-run: {}",
            dry.detail
        );
        for dir in &dirs {
            for id in [transaction, later] {
                assert!(
                    dir.path()
                        .join(bucket)
                        .join("object")
                        .join(id.to_string())
                        .join("delete-prepared")
                        .exists(),
                    "dry-run must retain every preparation record"
                );
            }
        }
        store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("same-transaction receipt certifies each prepared absent copy");
        for dir in &dirs {
            assert!(!dir.path().join(bucket).join("object").exists(), "all related proof must converge");
        }
        for version in [first, second] {
            assert!(
                store
                    .get_object_info(
                        bucket,
                        "object",
                        &ObjectOptions {
                            version_id: Some(version.to_string()),
                            ..Default::default()
                        }
                    )
                    .await
                    .is_err(),
                "no erased version may be recreated by receipt adoption"
            );
        }
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("non-force bucket removal");
    }

    #[tokio::test]
    async fn delete_recovery_causal_cycle_rejects_before_mutation_and_retains_proof() {
        let bucket = "recover-causal-cycle";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![58; 4096], false).await;
        let first = applied(&store, &disks, bucket, None, 4).await;
        put(&store, bucket, &vec![59; 4096], false).await;
        let second = applied(&store, &disks, bucket, None, 4).await;
        let mut evidence = Vec::new();
        for (dir, disk) in dirs.iter().zip(&disks) {
            let root = dir.path().join(bucket).join("object");
            let mut journal = disk
                .inspect_delete_transaction(bucket, "object", first)
                .await
                .expect("inspect first preparation")
                .journal
                .expect("original journal");
            journal.predecessors.push(second);
            let path = root.join(first.to_string()).join("delete-prepared");
            std::fs::write(&path, serde_json::to_vec(&journal).expect("encode cyclic fixture")).expect("write cyclic edge");
            for transaction in [first, second] {
                for file in ["delete-prepared", "xl.meta.bkp"] {
                    let path = root.join(transaction.to_string()).join(file);
                    evidence.push((path.clone(), std::fs::read(path).expect("capture untouched proof")));
                }
            }
        }
        let error = store
            .recover_delete_transactions_at_incarnation(bucket, Some("object"), None, &HealOpts::default())
            .await
            .expect_err("cyclic history cannot settle");
        assert!(
            matches!(error, crate::error::StorageError::FileCorrupt),
            "typed corruption must reject cyclic evidence: {error:?}"
        );
        let report = store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("a bucket report must retain its corrupt-key status");
        assert_eq!(report.delete_recovery.expect("corrupt-key status").failed, 1);
        for (path, bytes) in evidence {
            assert_eq!(std::fs::read(path).expect("all proof retained"), bytes);
        }
        for dir in &dirs {
            assert!(
                !dir.path().join(bucket).join("object").join(STORAGE_FORMAT_FILE).exists(),
                "cycle rejection must not restore or publish metadata"
            );
        }
    }

    #[tokio::test]
    async fn delete_recovery_set_later_null_decision_covers_unapplied_original_peer() {
        let bucket = "recover-unapplied-null-history";
        let (_dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![56; 1024 * 1024], false).await;
        // Every generated v4 UUID sorts before MAX, so the former UUID order
        // deterministically tried the newer decision before its predecessor.
        applied_at(&store, &disks, bucket, None, 3, Uuid::from_u128(u128::MAX)).await;
        let set = &store.pools[0].disk_set[0];
        set.disks.write().await[3] = None;
        put(&store, bucket, &vec![57; 1024 * 1024], false).await;
        store
            .delete_object(bucket, "object", ObjectOptions::default())
            .await
            .expect("later null decision");
        set.disks.write().await[3] = Some(disks[3].clone());
        store
            .recover_delete_transactions(bucket, &HealOpts::default())
            .await
            .expect("causal older original can be removed");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("no stale old body or receipts remain");
    }

    #[tokio::test]
    async fn heal_mrf_inline_overwrite_does_not_strand_rollback_backup() {
        use crate::disk::STORAGE_FORMAT_FILE_BACKUP;
        use crate::disk::local::{DurabilityMode, durability_mode, effective_durability, inline_metadata_rollback_dir};
        use crate::layout::endpoint::Endpoint;
        use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};
        use crate::layout::format::FormatV3;
        use crate::object_api::ShardIntegrityWriteMode;
        use crate::store::init_format::load_format_erasure;
        use rustfs_filemeta::FileMeta;
        use rustfs_heal_contracts::heal_channel::{HealScanMode, LEGACY_OBJECT_IDENTITY_UNVERIFIED_DETAIL};

        const CHILD_MANIFEST: &str = "RUSTFS_HEAL_MRF_RESTART_MANIFEST";
        const CHILD_PHASE: &str = "RUSTFS_HEAL_MRF_RESTART_PHASE";
        const TEST_NAME: &str =
            "set_disk::ops::delete_recovery::tests::heal_mrf_inline_overwrite_does_not_strand_rollback_backup";

        fn object_tree(root: &std::path::Path) -> BTreeMap<std::path::PathBuf, Option<Vec<u8>>> {
            let mut tree = BTreeMap::new();
            let mut pending = vec![root.to_path_buf()];
            while let Some(directory) = pending.pop() {
                for entry in std::fs::read_dir(directory).expect("read object tree") {
                    let path = entry.expect("object tree entry").path();
                    let relative = path
                        .strip_prefix(root)
                        .expect("object tree stays below its root")
                        .to_path_buf();
                    if path.is_dir() {
                        tree.insert(relative, None);
                        pending.push(path);
                    } else {
                        tree.insert(relative, Some(std::fs::read(path).expect("read original object bytes")));
                    }
                }
            }
            tree
        }

        #[derive(serde::Serialize, serde::Deserialize)]
        struct RestartDisk {
            root: std::path::PathBuf,
            slot: [i32; 3],
            disk_id: Uuid,
            format: FormatV3,
            transaction: Uuid,
            evidence: DeleteRecoveryInspection,
            tree: BTreeMap<std::path::PathBuf, Option<Vec<u8>>>,
        }

        #[derive(serde::Serialize, serde::Deserialize)]
        struct RestartFixture {
            writer_pid: u32,
            receipt_nonce: Uuid,
            incoming_inline: bool,
            legacy: bool,
            set_count: usize,
            drives_per_set: usize,
            cmd_line: String,
            platform: String,
            bucket: String,
            object: String,
            incarnation: Uuid,
            reads: Vec<(String, Option<String>, Vec<u8>)>,
            disks: Vec<RestartDisk>,
        }

        fn read_restart_fixture(path: &std::path::Path) -> RestartFixture {
            rmp_serde::from_slice(&std::fs::read(path).expect("read persisted MRF fixture"))
                .expect("decode persisted MRF fixture")
        }

        fn assert_owned_disk_root(owned_root: &std::path::Path, disk_root: &std::path::Path) {
            let owned_root = owned_root.canonicalize().expect("supervisor root must exist");
            let disk_root = disk_root.canonicalize().expect("original disk directory must exist");
            assert_ne!(disk_root, owned_root, "each disk must have its own directory");
            assert!(
                disk_root.starts_with(&owned_root),
                "restart disk must remain below the supervisor-owned root"
            );
        }

        async fn run_restart_process(phase: &str, owned_root: &std::path::Path, manifest_path: &std::path::Path) -> u32 {
            let child_phase = phase.to_string();
            let owned_root = owned_root.to_path_buf();
            let manifest_path = manifest_path.to_path_buf();
            let (child_pid, output, timed_out) = tokio::task::spawn_blocking(move || {
                let mut child = std::process::Command::new(std::env::current_exe().expect("current test executable"))
                    .args(["--exact", TEST_NAME, "--nocapture", "--test-threads=1"])
                    .env(CHILD_PHASE, child_phase)
                    .env(CHILD_MANIFEST, manifest_path)
                    .env("TMPDIR", &owned_root)
                    .env("TMP", &owned_root)
                    .env("TEMP", &owned_root)
                    .env("RUSTFS_DURABILITY_MODE", "strict")
                    .env("RUSTFS_NEW_BUCKET_DURABILITY_MODE", "strict")
                    .env("RUSTFS_EXPERIMENTAL_DST_DIR_FSYNC_GROUP_COMMIT_ENABLE", "false")
                    .env("RUSTFS_EXPERIMENTAL_FILE_FDATASYNC_GROUP_COMMIT_ENABLE", "false")
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .expect("start independent MRF restart process");
                let child_pid = child.id();
                let mut stdout = child.stdout.take().expect("captured child stdout");
                let stdout = std::thread::spawn(move || {
                    let mut bytes = Vec::new();
                    std::io::Read::read_to_end(&mut stdout, &mut bytes).expect("drain child stdout");
                    bytes
                });
                let mut stderr = child.stderr.take().expect("captured child stderr");
                let stderr = std::thread::spawn(move || {
                    let mut bytes = Vec::new();
                    std::io::Read::read_to_end(&mut stderr, &mut bytes).expect("drain child stderr");
                    bytes
                });
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
                let (status, timed_out) = loop {
                    if let Some(status) = child.try_wait().expect("observe restart process") {
                        break (status, false);
                    }
                    if std::time::Instant::now() >= deadline {
                        let _ = child.kill();
                        break (child.wait().expect("reap timed-out restart process"), true);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(25));
                };
                (
                    child_pid,
                    std::process::Output {
                        status,
                        stdout: stdout.join().expect("child stdout reader"),
                        stderr: stderr.join().expect("child stderr reader"),
                    },
                    timed_out,
                )
            })
            .await
            .expect("restart process supervisor");
            println!("MRF {phase} child {child_pid}:\n{}", String::from_utf8_lossy(&output.stdout));
            eprintln!("{}", String::from_utf8_lossy(&output.stderr));
            assert!(!timed_out, "MRF {phase} process exceeded its 60-second deadline");
            assert!(output.status.success(), "MRF {phase} process failed: {}", output.status);
            assert_ne!(child_pid, std::process::id(), "fixture must execute in a separate process");
            child_pid
        }

        let Some(phase) = std::env::var_os(CHILD_PHASE) else {
            for (phase, incoming_inline) in [("writer-inline", true), ("writer-external", false)] {
                let restart_dir = tempfile::tempdir().expect("supervisor-owned restart directory");
                let owned_root = restart_dir.path().to_path_buf();
                let manifest_path = owned_root.join("fixture.msgpack");
                assert!(!manifest_path.exists(), "each writer must produce a fresh manifest");
                let writer_pid = run_restart_process(phase, &owned_root, &manifest_path).await;
                let persisted = read_restart_fixture(&manifest_path);
                assert_eq!(persisted.writer_pid, writer_pid, "the manifest must come from the exited writer");
                assert_eq!(persisted.incoming_inline, incoming_inline, "each destination branch must run");
                for disk in &persisted.disks {
                    assert_owned_disk_root(&owned_root, &disk.root);
                }
                println!("MRF {phase} writer {writer_pid} exited successfully before verifier start");
                let verifier_pid = run_restart_process("verify", &owned_root, &manifest_path).await;
                assert_ne!(verifier_pid, writer_pid, "the verifier must not be the exited writer");
                assert_eq!(
                    std::fs::read_to_string(manifest_path.with_extension("verified"))
                        .expect("verifier must finish the selected test and write its unique receipt"),
                    format!("{}:{writer_pid}:{verifier_pid}", persisted.receipt_nonce)
                );
                for disk in &persisted.disks {
                    assert_eq!(
                        object_tree(&disk.root.join(&persisted.bucket).join(&persisted.object)),
                        disk.tree,
                        "writer exit and verifier exit must leave every original object file and directory unchanged"
                    );
                }
                println!(
                    "MRF_RESTART_RECEIPT {}",
                    serde_json::json!({
                        "case": phase,
                        "writer_pid": writer_pid,
                        "writer_exit": "success",
                        "writer_exit_before_verifier_start": true,
                        "verifier_pid": verifier_pid,
                        "verifier_exit": "success",
                        "nonce": persisted.receipt_nonce,
                    })
                );
            }
            return;
        };
        let phase = phase.to_str().expect("restart phase must be UTF-8");
        let manifest_path =
            std::path::PathBuf::from(std::env::var_os(CHILD_MANIFEST).expect("restart child requires its supervisor manifest"));
        let owned_root = manifest_path
            .parent()
            .expect("manifest must have a supervisor-owned parent")
            .to_path_buf();
        assert!(owned_root.is_dir(), "supervisor root must exist");

        if phase == "verify" {
            let persisted = read_restart_fixture(&manifest_path);
            for disk in &persisted.disks {
                assert_owned_disk_root(&owned_root, &disk.root);
            }
            assert_ne!(persisted.writer_pid, std::process::id(), "reopen must use a fresh process");
            assert_eq!(durability_mode(), DurabilityMode::Strict, "restarted process must actually use strict");
            let endpoints = EndpointServerPools(vec![PoolEndpoints {
                legacy: persisted.legacy,
                set_count: persisted.set_count,
                drives_per_set: persisted.drives_per_set,
                endpoints: Endpoints::from(
                    persisted
                        .disks
                        .iter()
                        .map(|disk| {
                            let mut endpoint = Endpoint::try_from(disk.root.to_str().expect("original UTF-8 disk path"))
                                .expect("original local endpoint");
                            endpoint.set_pool_index(usize::try_from(disk.slot[0]).expect("original pool index"));
                            endpoint.set_set_index(usize::try_from(disk.slot[1]).expect("original set index"));
                            endpoint.set_disk_index(usize::try_from(disk.slot[2]).expect("original disk index"));
                            endpoint
                        })
                        .collect::<Vec<_>>(),
                ),
                cmd_line: persisted.cmd_line.clone(),
                platform: persisted.platform.clone(),
            }]);
            let context = Arc::new(crate::runtime::instance::InstanceContext::new());
            crate::store::init_local_disks_with_instance_ctx(&context, endpoints.clone())
                .await
                .expect("reopen persisted disks with original pool, set and disk indices");
            let reopened = ECStore::new_with_instance_ctx(
                "127.0.0.1:0".parse().expect("test address"),
                endpoints.clone(),
                tokio_util::sync::CancellationToken::new(),
                context,
            )
            .await
            .expect("reopen persisted store in a fresh process");
            reopened
                .background_cancel_token()
                .expect("reopened background token")
                .cancel();
            tokio::task::yield_now().await;
            init_bucket_metadata_sys(reopened.clone(), Vec::new()).await;
            let bucket = persisted.bucket.as_str();
            let object = persisted.object.as_str();
            assert_eq!(
                reopened
                    .bucket_incarnation_id_from_disk(bucket)
                    .await
                    .expect("reopened bucket identity"),
                persisted.incarnation
            );
            assert_eq!(durability_mode(), DurabilityMode::Strict, "reopened process must remain strict");
            assert_eq!(effective_durability(bucket), DurabilityMode::Strict, "reopened bucket must remain strict");
            let set = &reopened.pools[0].disk_set[0];
            let disks: Vec<_> = set
                .disk_inventory()
                .await
                .into_iter()
                .map(|disk| disk.expect("reopened disk"))
                .collect();
            assert_eq!(disks.len(), persisted.disks.len());
            for (index, (disk, expected)) in disks.iter().zip(&persisted.disks).enumerate() {
                assert_eq!(disk.get_disk_id().await.expect("reopened disk identity"), Some(expected.disk_id));
                assert_eq!(disk.endpoint(), endpoints.0[0].endpoints.as_ref()[index]);
                assert_eq!(
                    load_format_erasure(disk, false)
                        .await
                        .expect("reopened persisted disk format"),
                    expected.format,
                    "restart must retain the original deployment and set membership"
                );
                let evidence = disk
                    .inspect_delete_transaction(bucket, object, expected.transaction)
                    .await
                    .expect("query retained C-class backup by its exact UUID");
                assert_eq!(evidence, expected.evidence, "startup must preserve the original C fingerprint");
                assert_eq!(
                    evidence.state,
                    DeleteRecoveryState::Absent,
                    "live backup must not become a delete blocker"
                );
                assert!(
                    evidence.journal.is_none() && evidence.backup_digest.is_some(),
                    "no historical commit authority"
                );
                assert!(!evidence.explicit_delete_safe, "historical versions cannot grant fresh legacy discard");
                assert_eq!(
                    object_tree(&expected.root.join(bucket).join(object)),
                    expected.tree,
                    "startup and inspection preserve the entire original object tree"
                );
            }
            let healthy = reopened
                .heal_mrf_object_at_incarnation(
                    bucket,
                    object,
                    "",
                    persisted.incarnation,
                    &HealOpts {
                        scan_mode: HealScanMode::Normal,
                        ..Default::default()
                    },
                )
                .await
                .expect("restarted MRF check must not create another backup");
            assert!(healthy.error.is_none(), "restarted MRF check: {:?}", healthy.error);
            assert_eq!(healthy.item.drives_healed(), Some(0));
            for (disk, expected) in disks.iter().zip(&persisted.disks) {
                assert_eq!(
                    disk.inspect_delete_transaction(bucket, object, expected.transaction)
                        .await
                        .expect("C evidence after restarted MRF"),
                    expected.evidence,
                    "follow-up MRF must preserve the exact C fingerprint"
                );
                assert_eq!(
                    object_tree(&expected.root.join(bucket).join(object)),
                    expected.tree,
                    "follow-up MRF must not create or remove any backup"
                );
            }
            let inventory = set.disks.read().await.clone();
            *set.disks.write().await = vec![None, None, Some(disks[2].clone()), Some(disks[3].clone())];
            for (key, version_id, expected) in &persisted.reads {
                let mut reader = set
                    .get_object_reader(
                        bucket,
                        key,
                        None,
                        Default::default(),
                        &ObjectOptions {
                            version_id: version_id.clone(),
                            no_lock: true,
                            suppress_read_repair: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("restarted exact-quorum GET using the repaired disk");
                let mut actual = Vec::new();
                reader.read_to_end(&mut actual).await.expect("read complete persisted object");
                assert_eq!(&actual, expected, "restarted content for {key}");
            }
            *set.disks.write().await = inventory;
            std::fs::write(
                manifest_path.with_extension("verified"),
                format!("{}:{}:{}", persisted.receipt_nonce, persisted.writer_pid, std::process::id()),
            )
            .expect("write child completion receipt after every assertion");
            return;
        }

        let incoming_inline = match phase {
            "writer-inline" => true,
            "writer-external" => false,
            _ => panic!("unexpected MRF restart phase: {phase}"),
        };
        assert_eq!(durability_mode(), DurabilityMode::Strict, "writer process must actually use strict");
        let bucket = if incoming_inline {
            "heal-inline-rollback"
        } else {
            "heal-inline-to-external-rollback"
        };
        let (dirs, store, disks) = temp_env::async_with_vars(
            [
                ("RUSTFS_DURABILITY_MODE", Some("strict")),
                ("RUSTFS_NEW_BUCKET_DURABILITY_MODE", Some("strict")),
            ],
            fixture(bucket),
        )
        .await;
        assert_eq!(durability_mode(), DurabilityMode::Strict, "process durability must be strict");
        assert_eq!(effective_durability(bucket), DurabilityMode::Strict, "bucket durability must be strict");
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        let synthetic = inline_metadata_rollback_dir(Uuid::nil(), &FileMeta::new());
        let object = "object";
        let child = format!("{object}/{synthetic}");
        let child_body = b"child bytes must survive parent repair".to_vec();
        let write_options = ObjectOptions {
            shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Legacy),
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        let historical_body = vec![0x41; 1024 * 1024];
        let historical_version = store
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(historical_body.clone()),
                &ObjectOptions {
                    versioned: true,
                    ..write_options.clone()
                },
            )
            .await
            .expect("seed old external version")
            .version_id
            .expect("historical version has a UUID");
        for (key, body) in [(child.as_str(), child_body.as_slice()), (object, b"inline-gen-1".as_slice())] {
            store
                .put_object(bucket, key, &mut PutObjReader::from_vec(body.to_vec()), &write_options)
                .await
                .expect("seed initial inline objects");
        }
        let mut historical_backups = Vec::new();
        for (index, disk) in disks.iter().enumerate() {
            let historical = disk
                .read_version("", bucket, object, &historical_version.to_string(), &ReadOptions::default())
                .await
                .expect("read historical external version");
            assert!(!historical.inline_data(), "historical version must use real data shards");
            let data_dir = historical.data_dir.expect("historical data directory");
            let mut backup = FileMeta::new();
            backup.add_version(historical).expect("retain historical version evidence");
            let bytes = backup.marshal_msg().expect("encode historical backup");
            let backup_path = dirs[index]
                .path()
                .join(bucket)
                .join(object)
                .join(data_dir.to_string())
                .join(STORAGE_FORMAT_FILE_BACKUP);
            tokio::fs::write(&backup_path, &bytes)
                .await
                .expect("seed unreceipted historical backup");
            historical_backups.push((data_dir, bytes));
        }
        let read_options = ReadOptions {
            read_data: true,
            ..Default::default()
        };
        let old_child = disks[3]
            .read_version("", bucket, &child, "", &read_options)
            .await
            .expect("physical child before repair");
        let set = &store.pools[0].disk_set[0];
        set.disks.write().await[3] = None;
        let payload = if incoming_inline {
            b"inline-gen-2-updated".to_vec()
        } else {
            vec![0x53; 1024 * 1024]
        };
        store
            .put_object(bucket, object, &mut PutObjReader::from_vec(payload.clone()), &write_options)
            .await
            .expect("degraded overwrite with a real stale target");
        set.disks.write().await[3] = Some(disks[3].clone());
        let donor = disks[0]
            .read_version("", bucket, object, "", &read_options)
            .await
            .expect("current donor generation");
        assert_eq!(donor.data.is_some(), incoming_inline, "fixture must use the intended commit branch");
        let heal_opts = HealOpts {
            scan_mode: HealScanMode::Normal,
            ..Default::default()
        };
        let first = store
            .heal_mrf_object_at_incarnation(bucket, object, "", incarnation, &heal_opts)
            .await
            .expect("first MRF repair");
        assert!(first.error.is_none(), "first MRF repair: {:?}", first.error);
        assert_eq!(first.item.drives_healed(), Some(1));
        assert!(!first.item.repair_verified);
        assert_eq!(first.item.detail, LEGACY_OBJECT_IDENTITY_UNVERIFIED_DETAIL);
        let target = disks[3]
            .read_version("", bucket, object, "", &read_options)
            .await
            .expect("repaired target generation");
        assert_eq!(target.mod_time, donor.mod_time);
        assert_eq!(target.data_dir, donor.data_dir);
        assert_eq!(target.size, donor.size);
        assert_eq!(target.version_id, donor.version_id);
        let child_after = disks[3]
            .read_version("", bucket, &child, "", &read_options)
            .await
            .expect("physical child survives parent cleanup");
        assert_eq!(child_after.data, old_child.data);
        assert!(child_after.data.is_some(), "child fixture must carry its physical inline bytes");
        let child_dir = dirs[3].path().join(bucket).join(object).join(synthetic.to_string());
        assert!(!child_dir.join(STORAGE_FORMAT_FILE_BACKUP).exists());
        assert!(child_dir.join(STORAGE_FORMAT_FILE).exists());
        let second = store
            .heal_mrf_object_at_incarnation(bucket, object, "", incarnation, &heal_opts)
            .await
            .expect("follow-up MRF check must not return SlowDown");
        assert!(second.error.is_none(), "second MRF check: {:?}", second.error);
        assert_eq!(second.item.drives_healed(), Some(0));
        assert_eq!(second.item.detail, LEGACY_OBJECT_IDENTITY_UNVERIFIED_DETAIL);

        // EC2+2: force the repaired shard to participate in the exact read quorum.
        let inventory = set.disks.read().await.clone();
        *set.disks.write().await = vec![None, None, Some(disks[2].clone()), Some(disks[3].clone())];
        for (key, expected) in [(object, payload.clone()), (child.as_str(), child_body.clone())] {
            let mut reader = set
                .get_object_reader(
                    bucket,
                    key,
                    None,
                    Default::default(),
                    &ObjectOptions {
                        no_lock: true,
                        suppress_read_repair: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("exact-quorum GET using repaired target");
            let mut body = Vec::new();
            reader.read_to_end(&mut body).await.expect("read complete parent/child body");
            assert_eq!(body, expected, "exact-quorum body for {key}");
        }
        *set.disks.write().await = inventory;

        set.disks.write().await[3] = None;
        let final_payload = if incoming_inline {
            b"inline-gen-3-updated-again".to_vec()
        } else {
            vec![0x54; 1024 * 1024]
        };
        store
            .put_object(bucket, object, &mut PutObjReader::from_vec(final_payload.clone()), &write_options)
            .await
            .expect("second degraded overwrite");
        set.disks.write().await[3] = Some(disks[3].clone());
        let second_repair = store
            .heal_mrf_object_at_incarnation(bucket, object, "", incarnation, &heal_opts)
            .await
            .expect("second actual MRF repair");
        assert!(second_repair.error.is_none(), "second repair: {:?}", second_repair.error);
        assert_eq!(second_repair.item.drives_healed(), Some(1));

        assert_eq!(store.pools.len(), 1, "restart fixture retains its original single pool");
        let endpoints = EndpointServerPools(store.pools.iter().map(|pool| pool.endpoints.clone()).collect());
        let disk_ids = join_all(disks.iter().map(|disk| disk.get_disk_id()))
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .expect("original disk identities");
        let formats = join_all(disks.iter().map(|disk| load_format_erasure(disk, false)))
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .expect("original persisted disk formats");
        let mut restart_disks = Vec::with_capacity(disks.len());
        for (index, (disk, format)) in disks.iter().zip(&formats).enumerate() {
            let endpoint = disk.endpoint();
            let disk_id = disk_ids[index].expect("formatted disk has a UUID");
            assert_eq!(endpoint, endpoints.0[0].endpoints.as_ref()[index]);
            assert!(endpoint.is_local, "restart must reopen the original local disk");
            assert_eq!(std::path::Path::new(&endpoint.get_file_path()), dirs[index].path());
            assert_eq!(format.id, store.pools[0].format.id);
            assert_eq!(format.erasure.sets, store.pools[0].format.erasure.sets);
            assert_eq!(format.erasure.this, disk_id);
            let set_index = usize::try_from(endpoint.set_idx).expect("original endpoint set index");
            let disk_index = usize::try_from(endpoint.disk_idx).expect("original endpoint disk index");
            assert_eq!(format.erasure.sets[set_index][disk_index], disk_id);
            let (transaction, backup) = &historical_backups[index];
            let tree = object_tree(&dirs[index].path().join(bucket).join(object));
            assert_eq!(
                tree.get(&std::path::PathBuf::from(format!("{transaction}/{STORAGE_FORMAT_FILE_BACKUP}")))
                    .and_then(Option::as_ref),
                Some(backup),
                "both repairs must retain the original historical backup"
            );
            let evidence = disk
                .inspect_delete_transaction(bucket, object, *transaction)
                .await
                .expect("capture exact pre-restart C evidence");
            assert_eq!(evidence.state, DeleteRecoveryState::Absent);
            assert!(evidence.journal.is_none() && evidence.backup_digest.is_some());
            assert!(!evidence.explicit_delete_safe);
            assert_eq!(object_tree(&dirs[index].path().join(bucket).join(object)), tree);
            restart_disks.push(RestartDisk {
                root: dirs[index].path().to_path_buf(),
                slot: [endpoint.pool_idx, endpoint.set_idx, endpoint.disk_idx],
                disk_id,
                format: format.clone(),
                transaction: *transaction,
                evidence,
                tree,
            });
        }
        let pool = &endpoints.0[0];
        let receipt_nonce = Uuid::new_v4();
        let persisted = RestartFixture {
            writer_pid: std::process::id(),
            receipt_nonce,
            incoming_inline,
            legacy: pool.legacy,
            set_count: pool.set_count,
            drives_per_set: pool.drives_per_set,
            cmd_line: pool.cmd_line.clone(),
            platform: pool.platform.clone(),
            bucket: bucket.to_string(),
            object: object.to_string(),
            incarnation,
            reads: vec![
                (object.to_string(), None, final_payload),
                (child, None, child_body),
                (object.to_string(), Some(historical_version.to_string()), historical_body),
            ],
            disks: restart_disks,
        };
        for dir in dirs {
            assert_owned_disk_root(&owned_root, dir.path());
            let retained = dir.keep();
            assert_owned_disk_root(&owned_root, &retained);
        }
        drop(disks);
        drop(store);
        std::fs::write(
            &manifest_path,
            rmp_serde::to_vec_named(&persisted).expect("encode exact original restart state"),
        )
        .expect("publish writer manifest after every repair assertion");
    }

    #[tokio::test]
    async fn delete_recovery_batch_delete_of_prefix_sharing_keys_leaves_no_proof() {
        // CI s3-tests `test_bucket_list(v2)_delimiter_basic`: one DeleteObjects
        // removes `foo/bar` and its child key `foo/bar/xyzzy` under separate
        // exact-key locks. The child's finalization removes `foo/bar/xyzzy/`
        // between the parent's GC inspection and finalization.
        let bucket = "recover-prefix-sharing-batch";
        let (_dirs, store, disks) = fixture(bucket).await;
        let keys = ["asdf", "boo/bar", "foo/bar", "foo/bar/xyzzy", "quux/thud"];
        for key in keys {
            let mut reader = PutObjReader::from_vec(vec![7; 64]);
            store
                .put_object(
                    bucket,
                    key,
                    &mut reader,
                    &ObjectOptions {
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("put prefix-sharing key");
        }
        let parent_inspected = Arc::new(tokio::sync::Notify::new());
        let parent_paused = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let parent_inspected = parent_inspected.clone();
            let parent_paused = parent_paused.clone();
            let disks = disks.clone();
            test_hooks::before_gc_finalize(
                bucket,
                "foo/bar",
                Arc::new(move || {
                    let parent_inspected = parent_inspected.clone();
                    let parent_paused = parent_paused.clone();
                    let disks = disks.clone();
                    Box::pin(async move {
                        parent_paused.store(true, std::sync::atomic::Ordering::SeqCst);
                        parent_inspected.notify_one();
                        let child_finalized = async {
                            loop {
                                let mut residue = false;
                                for disk in &disks {
                                    // The probe races the child's own cleanup;
                                    // a vanishing directory is retried.
                                    residue |= disk
                                        .discover_delete_transactions(bucket, Some("foo/bar/xyzzy"), None, 128)
                                        .await
                                        .map_or(true, |page| !page.transactions.is_empty());
                                }
                                if !residue {
                                    break;
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                            }
                        };
                        tokio::time::timeout(std::time::Duration::from_secs(30), child_finalized)
                            .await
                            .expect("child key finalizes while the parent is paused");
                    })
                }),
            );
        }
        {
            let parent_inspected = parent_inspected.clone();
            test_hooks::before_gc_finalize(
                bucket,
                "foo/bar/xyzzy",
                Arc::new(move || {
                    let parent_inspected = parent_inspected.clone();
                    Box::pin(async move {
                        tokio::time::timeout(std::time::Duration::from_secs(30), parent_inspected.notified())
                            .await
                            .expect("parent key reaches its GC inspection");
                    })
                }),
            );
        }
        let objects = keys
            .into_iter()
            .map(|name| crate::storage_api_contracts::object::ObjectToDelete {
                object_name: name.to_owned(),
                ..Default::default()
            })
            .collect();
        let (deleted, errors) = store.delete_objects(bucket, objects, ObjectOptions::default()).await;
        assert!(errors.iter().all(Option::is_none), "batch delete must succeed: {errors:?}");
        assert_eq!(deleted.len(), keys.len());
        assert!(
            parent_paused.load(std::sync::atomic::Ordering::SeqCst),
            "the interleaving under test must have been exercised"
        );
        for disk in &disks {
            for key in keys {
                assert!(
                    disk.discover_delete_transactions(bucket, Some(key), None, 128)
                        .await
                        .expect("discover delete proof")
                        .transactions
                        .is_empty(),
                    "inline cleanup must not leave a proof for {key}"
                );
            }
        }
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("an emptied bucket is deletable without background recovery");
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("captured logs").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    struct PublishedCleanup {
        attempts: usize,
        gc_reached: usize,
        proof_retained: bool,
        hint_pending: bool,
        logs: String,
    }

    /// Publishes a certified delete while the first `stale_attempts` inline
    /// cleanup attempts each find a fresh change of this key's own evidence
    /// between GC inspection and finalization.
    async fn published_cleanup(bucket: &str, stale_attempts: usize, lose_fence_after_first: bool) -> PublishedCleanup {
        use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};
        use tracing_subscriber::layer::SubscriberExt as _;

        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![61; 4096], false).await;
        let transaction = applied(&store, &disks, bucket, None, disks.len()).await;
        let set = &store.pools[0].disk_set[0];
        let key = crate::store::delete_recovery_runtime::DeleteRecoveryKey {
            pool: 0,
            set: 0,
            bucket: bucket.to_owned(),
            object: "object".to_owned(),
            incarnation: None,
        };
        let ticket = set.ctx.delete_recovery_hints().register(key.clone());
        let attempts = Arc::new(AtomicUsize::new(0));
        let fence_armed = Arc::new(AtomicBool::new(false));
        let root = dirs[0].path().join(bucket).join("object");
        // One hook per attempt: the stale ones, then one more that observes a
        // retry when the bound allows it.
        for stale in 0..stale_attempts + usize::from(!lose_fence_after_first && stale_attempts < PUBLISHED_CLEANUP_ATTEMPTS) {
            let attempts = attempts.clone();
            let fence_armed = fence_armed.clone();
            let root = root.clone();
            test_hooks::before_gc_finalize(
                bucket,
                "object",
                Arc::new(move || {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    if stale < stale_attempts {
                        // A root file is this key's own evidence.
                        std::fs::write(root.join(format!("stale-{attempt}")), b"x").expect("change own evidence");
                        if lose_fence_after_first {
                            fence_armed.store(true, Ordering::SeqCst);
                        }
                    }
                    Box::pin(async {})
                }),
            );
        }
        // Once armed, the fence survives this attempt's per-drive settlements
        // and is lost before the retry decision.
        let settlements = AtomicIsize::new(isize::try_from(disks.len()).expect("drive count"));
        let can_commit = || !fence_armed.load(Ordering::SeqCst) || settlements.fetch_sub(1, Ordering::SeqCst) > 0;
        let logs = CapturedLogs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .without_time(),
        );
        let _guard = tracing::subscriber::set_default(subscriber);
        let _callsite_pin = crate::test_tracing::pin_callsite_interest_for_test();
        set.publish_delete_commit(
            bucket,
            "object",
            transaction,
            &set.disk_inventory().await,
            set.set_drive_count / 2 + 1,
            DeleteRecoveryContext {
                recovery_ticket: ticket,
                ..DeleteRecoveryContext::new(None, &can_commit)
            },
        )
        .await
        .expect("a certified decision reports success regardless of cleanup");
        let mut proof_retained = false;
        for disk in &disks {
            proof_retained |= !disk
                .discover_delete_transactions(bucket, Some("object"), None, 128)
                .await
                .expect("discover delete proof")
                .transactions
                .is_empty();
        }
        let logs = String::from_utf8(logs.0.lock().expect("captured logs").clone()).expect("UTF-8 logs");
        PublishedCleanup {
            attempts: test_hooks::cleanup_attempts(bucket, "object"),
            gc_reached: attempts.load(Ordering::SeqCst),
            proof_retained,
            hint_pending: set.ctx.delete_recovery_hints().is_pending(&key),
            logs,
        }
    }

    #[tokio::test]
    async fn delete_recovery_published_cleanup_retries_stale_fingerprint() {
        let outcome = published_cleanup("recover-cleanup-retry", 1, false).await;
        assert_eq!(outcome.attempts, 2, "the stale attempt is retried from a fresh inspection");
        assert_eq!(outcome.gc_reached, 2);
        assert!(!outcome.proof_retained, "the retry finalizes the decision");
        assert!(!outcome.hint_pending, "a converged key acknowledges its hint");
        assert!(!outcome.logs.contains(EVENT_DELETE_RECOVERY_CLEANUP_DEFERRED), "{}", outcome.logs);
    }

    #[tokio::test]
    async fn delete_recovery_published_cleanup_retry_is_bounded() {
        let outcome = published_cleanup("recover-cleanup-bounded", PUBLISHED_CLEANUP_ATTEMPTS, false).await;
        assert_eq!(outcome.attempts, PUBLISHED_CLEANUP_ATTEMPTS);
        assert_eq!(outcome.gc_reached, PUBLISHED_CLEANUP_ATTEMPTS, "every attempt met a stale snapshot");
        assert!(outcome.proof_retained, "the decision proof remains for background recovery");
        assert!(outcome.hint_pending, "unfinished cleanup keeps its hint");
        assert!(
            outcome.logs.contains(EVENT_DELETE_RECOVERY_CLEANUP_DEFERRED) && outcome.logs.contains("outdated XL meta"),
            "deferred cleanup must be visible: {}",
            outcome.logs
        );
    }

    #[tokio::test]
    async fn delete_recovery_published_cleanup_does_not_retry_after_fence_loss() {
        let outcome = published_cleanup("recover-cleanup-fence-lost", 1, true).await;
        assert_eq!(outcome.attempts, 1, "a lost fence stops further attempts");
        assert_eq!(outcome.gc_reached, 1);
        assert!(outcome.proof_retained);
        assert!(outcome.hint_pending);
        assert!(
            outcome.logs.contains(EVENT_DELETE_RECOVERY_CLEANUP_DEFERRED) && outcome.logs.contains("outdated XL meta"),
            "the stale snapshot, not a retry under a lost fence, is reported: {}",
            outcome.logs
        );
    }

    #[tokio::test]
    async fn divergent_old_data_dir_overwrite_reclaims_lagging_backup_and_allows_delete_bucket() {
        let bucket = "bug18a-divergent-backup";
        let object = "overwritten.bin";
        let (dirs, store, disks) = fixture(bucket).await;
        let set = &store.pools[0].disk_set[0];

        // 1. Disk 3 must have gen0 before we read it directly and take it offline.
        let payload0 = vec![0x11_u8; 256 * 1024];
        store
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(payload0),
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("put gen0");
        let gen0_fi = disks[3]
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("read gen0 on disk 3");
        let d0 = gen0_fi.data_dir.expect("gen0 must be non-inline");

        // 2. Partition disk 3 and overwrite with non-inline gen1 (D1) on quorum drives 0..3.
        let full_inventory = set.disks.read().await.clone();
        *set.disks.write().await = vec![Some(disks[0].clone()), Some(disks[1].clone()), Some(disks[2].clone()), None];
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let payload1 = vec![0x22_u8; 256 * 1024];
        store
            .put_object(bucket, object, &mut PutObjReader::from_vec(payload1), &ObjectOptions::default())
            .await
            .expect("put gen1 on quorum");

        // 3. Heal disk 3 (still on D0 while quorum drives 0..3 are on D1) and overwrite with gen2 (D2).
        *set.disks.write().await = full_inventory;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let payload2 = vec![0x33_u8; 256 * 1024];
        store
            .put_object(bucket, object, &mut PutObjReader::from_vec(payload2), &ObjectOptions::default())
            .await
            .expect("put gen2 across all drives");

        // Bug #18A: disk 3 had divergent old_data_dir D0 (!= quorum D1); its D0/xl.meta.bkp must be reclaimed.
        let lagging_bkp = dirs[3]
            .path()
            .join(bucket)
            .join(object)
            .join(d0.to_string())
            .join(crate::disk::STORAGE_FORMAT_FILE_BACKUP);
        assert!(
            !lagging_bkp.exists(),
            "divergent lagging drive rollback backup must not be stranded: {}",
            lagging_bkp.display()
        );

        // 4. Delete object and verify DeleteBucket succeeds cleanly with zero residual transactions.
        store
            .delete_object(bucket, object, ObjectOptions::default())
            .await
            .expect("delete gen2");
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("bucket must delete cleanly without BucketNotEmpty");
    }

    async fn overwrite_and_snapshot_inline_metadata(
        store: &Arc<ECStore>,
        bucket: &str,
        object: &str,
        disk: &std::path::Path,
    ) -> Vec<u8> {
        // Both generations must reach the disk we inspect and then take offline.
        let opts = ObjectOptions {
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        store
            .put_object(bucket, object, &mut PutObjReader::from_vec(b"gen0-inline".to_vec()), &opts)
            .await
            .expect("put gen0");
        let gen0_xl = std::fs::read(disk.join(bucket).join(object).join(STORAGE_FORMAT_FILE)).expect("read gen0 xl.meta");
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        store
            .put_object(bucket, object, &mut PutObjReader::from_vec(b"gen1-inline".to_vec()), &opts)
            .await
            .expect("put gen1");
        gen0_xl
    }

    #[tokio::test]
    async fn delete_recovery_deferred_backup_preserves_successor_put() {
        let bucket = "deferred-backup-successor";
        let (dirs, store, disks) = fixture(bucket).await;
        put(&store, bucket, &vec![31; 1024 * 1024], false).await;
        let root = dirs[0].path().join(bucket).join("object");
        let raw = std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("first generation");
        let meta = rustfs_filemeta::FileMeta::load(&raw).expect("decode original");
        let dir = meta.versions[0]
            .into_fileinfo(bucket, "object", true)
            .expect("source")
            .data_dir
            .expect("external shards");
        let data = root.join(dir.to_string());
        let path = format!("object/{dir}");
        let shard = std::fs::read(data.join("part.1")).expect("original shard");
        std::fs::write(data.join("xl.meta.bkp"), &raw).expect("write backup");
        let lease = disks[0].acquire_snapshot_lease(bucket, &path).await.expect("reader");
        let tx = applied(&store, &disks, bucket, None, disks.len()).await;
        for disk in &disks {
            publish(disk, bucket, tx).await;
        }
        let disk = &disks[0];
        let state = disk.inspect_delete_transaction(bucket, "object", tx).await.expect("receipt");
        let result = disk
            .settle_delete_transaction(bucket, "object", tx, state.fingerprint, DeleteRecoveryAction::FinishCommit)
            .await;
        assert_eq!(result.expect_err("snapshot defers cleanup"), DiskError::DiskOngoingReq);
        let marker = data.join(format!("recovery-delete-data.{tx}"));
        assert!(marker.is_file());
        let successor = vec![42; 1024 * 1024];
        put(&store, bucket, &successor, false).await;
        let live = std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("successor metadata");
        assert_ne!(live, raw);
        disk.release_snapshot_lease(bucket, &path, lease)
            .await
            .expect("release beside successor");
        assert!(!marker.exists());
        assert_eq!(std::fs::read(data.join("xl.meta.bkp")).expect("retained backup"), raw);
        assert_eq!(std::fs::read(data.join("part.1")).expect("retained shard"), shard);
        let state = disk.inspect_delete_transaction(bucket, "object", tx).await.expect("refresh");
        let finished = disk
            .settle_delete_transaction(bucket, "object", tx, state.fingerprint, DeleteRecoveryAction::FinishCommit)
            .await
            .expect("resume cleanup");
        assert_eq!(finished.state, DeleteRecoveryState::CommitFinished);
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("incarnation");
        let set = &store.pools[0].disk_set[0];
        for _ in 0..2 {
            let summary = set
                .recover_delete_object(bucket, "object", DeleteRecoveryContext::new(Some(incarnation), &|| true))
                .await
                .expect("set recovery must tolerate the successor and repeated cleanup");
            assert_eq!(summary.pending, 0, "{summary:?}");
            assert_eq!(summary.blocked, summary.legacy_ambiguous, "{summary:?}");
            assert_eq!(summary.conflicting_transaction, None, "{summary:?}");
        }
        assert_eq!(std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("live metadata"), live);
        assert_eq!(body(&store, bucket, None).await, successor);
    }

    #[tokio::test]
    async fn delete_recovery_committed_backup_on_last_drive() {
        let bucket = "committed-backup";
        let (dirs, store, disks) = fixture_with_drive_count(bucket, 8).await;
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("incarnation");
        let set = &store.pools[0].disk_set[0];
        for (foreground, protected) in [(false, false), (true, false), (false, true)] {
            put(&store, bucket, &vec![81; 1024 * 1024], false).await;
            let root = dirs[7].path().join(bucket).join("object");
            let raw = std::fs::read(root.join(STORAGE_FORMAT_FILE)).expect("live metadata");
            let meta = rustfs_filemeta::FileMeta::load(&raw).expect("decode metadata");
            let mut info = meta.versions[0].into_fileinfo(bucket, "object", true).expect("source");
            let data = root.join(info.data_dir.expect("external shards").to_string());
            info.mod_time = Some(info.mod_time.expect("source timestamp") - time::Duration::seconds(1));
            if protected {
                info.metadata.insert("x-amz-object-lock-legal-hold".into(), "ON".into());
            }
            let mut backup = rustfs_filemeta::FileMeta::new();
            backup.add_version(info).expect("heal backup");
            let bytes = backup.marshal_msg().expect("encode backup");
            assert_ne!(bytes, raw);
            std::fs::write(data.join("xl.meta.bkp"), bytes).expect("leave backup alongside shards");
            if foreground {
                store
                    .delete_object(bucket, "object", ObjectOptions::default())
                    .await
                    .expect("foreground delete");
            } else {
                let tx = applied(&store, &disks, bucket, None, 8).await;
                for disk in &disks {
                    publish(disk, bucket, tx).await;
                }
                for disk in &disks[..7] {
                    let state = disk.inspect_delete_transaction(bucket, "object", tx).await.expect("receipt");
                    disk.settle_delete_transaction(bucket, "object", tx, state.fingerprint, DeleteRecoveryAction::FinishCommit)
                        .await
                        .expect("finish healthy drive");
                }
                assert!(data.join("part.1").is_file());
            }
            for _ in 0..2 {
                let summary = set
                    .recover_delete_object(bucket, "object", DeleteRecoveryContext::new(Some(incarnation), &|| true))
                    .await
                    .expect("recover committed delete");
                if protected {
                    assert_eq!(summary.legacy_ambiguous, 1, "{summary:?}");
                    assert!(data.join("xl.meta.bkp").is_file());
                    assert!(data.join("part.1").is_file());
                    continue;
                }
                assert_eq!(summary.blocked + summary.pending, 0, "{summary:?}");
                assert!(!data.exists(), "retired shards and backup must be reclaimed");
                for disk in &disks {
                    assert!(
                        disk.discover_delete_transactions(bucket, Some("object"), None, 128)
                            .await
                            .expect("inventory")
                            .transactions
                            .is_empty()
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn committed_absence_delete_discards_stranded_write_backup_and_finalizes() {
        let bucket = "bug18b-stranded-backup";
        let object = "deleted-with-backup.bin";
        let (dirs, store, disks) = fixture(bucket).await;
        let set = &store.pools[0].disk_set[0];
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");

        // 1. Write gen0 (T1), snapshot its xl.meta bytes, then overwrite with gen1 (T2 > T1).
        let gen0_xl = overwrite_and_snapshot_inline_metadata(&store, bucket, object, dirs[3].path()).await;

        // 2. Plant a stranded pure write rollback backup (no delete evidence) on disk 3, as left
        //    when a partition drops backup_reclaims right after rename_data.
        let backup_tx = Uuid::new_v4();
        let backup_dir = dirs[3].path().join(bucket).join(object).join(backup_tx.to_string());
        std::fs::create_dir_all(&backup_dir).expect("create stranded backup dir");
        std::fs::write(backup_dir.join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), &gen0_xl).expect("write stranded write backup");

        // 3. Partition disk 3 and commit DELETE on quorum drives 0..3 -> T_del commits to absence.
        let full_inventory = set.disks.read().await.clone();
        *set.disks.write().await = vec![Some(disks[0].clone()), Some(disks[1].clone()), Some(disks[2].clone()), None];
        store
            .delete_object(bucket, object, ObjectOptions::default())
            .await
            .expect("quorum delete gen1 while disk 3 partitioned");

        // 4. Heal disk 3 and run background delete recovery (explicit_delete = false).
        *set.disks.write().await = full_inventory;
        let summary = set
            .recover_delete_object(bucket, object, DeleteRecoveryContext::new(Some(incarnation), &|| true))
            .await
            .expect("background delete recovery must succeed");
        assert_eq!(summary.blocked, 0, "stranded write backup must not block recovery: {summary:?}");
        assert_eq!(summary.legacy_ambiguous, 0, "must not remain legacy ambiguous: {summary:?}");
        assert_eq!(summary.pending, 0, "must finalize cleanly in one pass: {summary:?}");

        for disk in &disks {
            let remaining = disk
                .discover_delete_transactions(bucket, Some(object), None, 128)
                .await
                .expect("discover after recovery");
            assert!(
                remaining.transactions.is_empty(),
                "all transactions including T_del and stranded backup must finalize: {:?}",
                remaining.transactions
            );
        }

        // 5. Bucket deletes cleanly without BucketNotEmpty.
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("bucket must delete cleanly after background recovery");
    }

    #[tokio::test]
    async fn committed_absence_delete_preserves_legacy_residue_with_delete_marker() {
        let bucket = "bug18b-fail-closed";
        let object = "legacy-marker.bin";
        let (dirs, store, disks) = fixture(bucket).await;
        let set = &store.pools[0].disk_set[0];
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");

        let gen0_xl = overwrite_and_snapshot_inline_metadata(&store, bucket, object, dirs[3].path()).await;

        // Plant a legacy delete residue WITH a legacy quorum-commit receipt (NOT a pure write rollback backup).
        let legacy_tx = Uuid::new_v4();
        let legacy_dir = dirs[3].path().join(bucket).join(object).join(legacy_tx.to_string());
        std::fs::create_dir_all(&legacy_dir).expect("create legacy dir");
        std::fs::write(legacy_dir.join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), &gen0_xl).expect("write legacy backup");
        std::fs::write(legacy_dir.join(crate::disk::local::DELETE_QUORUM_COMMITTED_FILE), b"")
            .expect("write legacy empty quorum receipt");

        let full_inventory = set.disks.read().await.clone();
        *set.disks.write().await = vec![Some(disks[0].clone()), Some(disks[1].clone()), Some(disks[2].clone()), None];
        store
            .delete_object(bucket, object, ObjectOptions::default())
            .await
            .expect("quorum delete gen1");

        *set.disks.write().await = full_inventory;
        let summary = set
            .recover_delete_object(bucket, object, DeleteRecoveryContext::new(Some(incarnation), &|| true))
            .await
            .expect("recovery runs");
        assert_eq!(
            summary.legacy_ambiguous, 1,
            "real legacy delete residue with delete marker MUST remain fail-closed: {summary:?}"
        );
        assert_eq!(summary.blocked, 1);
    }

    #[test]
    fn select_adoption_authority_picks_matching_receipt_peer() {
        let tx = Uuid::new_v4();
        let incarnation = Some(Uuid::new_v4());
        let t1 = time::OffsetDateTime::from_unix_timestamp(1_700_000_001).expect("t1");
        let t2 = time::OffsetDateTime::from_unix_timestamp(1_700_000_002).expect("t2");
        let gen1 = DeleteRecoveryVersionIdentity {
            version_id: None,
            mod_time: Some(t1),
            data_dir: Some(Uuid::new_v4()),
            deleted: false,
            metadata_digest: [1u8; 32],
        };
        let gen2 = DeleteRecoveryVersionIdentity {
            version_id: None,
            mod_time: Some(t2),
            data_dir: Some(Uuid::new_v4()),
            deleted: false,
            metadata_digest: [2u8; 32],
        };
        let make_journal = |orig: DeleteRecoveryVersionIdentity| DeleteRecoveryJournal {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            volume: "bucket".to_owned(),
            object: "obj".to_owned(),
            transaction: tx,
            bucket_incarnation: incarnation,
            original_digest: Some([3u8; 32]),
            target_digest: None,
            data_dirs: vec![],
            deleted_versions: vec![Uuid::nil()],
            requests: vec![FileInfo {
                name: "obj".to_owned(),
                ..Default::default()
            }],
            original_versions: vec![orig],
            predecessors: vec![],
        };
        let make_inspection = |state, journal, current_digest, current_versions| DeleteRecoveryInspection {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            id: DeleteTransactionId {
                object: "obj".to_owned(),
                transaction: tx,
            },
            state,
            journal,
            current_digest,
            current_versions,
            backup_digest: None,
            rollback_data_complete: true,
            commit_data_safe: true,
            explicit_delete_safe: false,
            fingerprint: [0u8; 32],
        };

        let peer_gen1 = make_inspection(DeleteRecoveryState::QuorumCommitted, Some(make_journal(gen1)), None, vec![]);
        let peer_gen2 = make_inspection(DeleteRecoveryState::QuorumCommitted, Some(make_journal(gen2.clone())), None, vec![]);
        let adopting_gen2 = make_inspection(DeleteRecoveryState::Absent, None, Some([9u8; 32]), vec![gen2.clone()]);
        let copies = vec![peer_gen1, peer_gen2, adopting_gen2];
        let receipts = receipt_journals(&copies);
        let fallback = receipts[0]; // gen1 receipt would fail matches_adoption_source for gen2!

        let chosen = select_adoption_authority(&receipts, &copies[2], fallback);
        assert!(
            chosen.matches_adoption_source(&copies[2].current_versions),
            "must select peer_gen2 rather than returning non-matching peer_gen1"
        );
        assert_eq!(chosen.original_versions, vec![gen2]);
        assert!(
            !has_conflicting_null_generation(&copies, &receipts, fallback),
            "matching receipt peer must not be misclassified as a generation conflict"
        );
    }

    #[test]
    fn has_conflicting_null_generation_classifies_witness_only_receipt_conflict() {
        let tx = Uuid::new_v4();
        let t1 = time::OffsetDateTime::from_unix_timestamp(1_700_000_010).expect("t1");
        let live_null = DeleteRecoveryVersionIdentity {
            version_id: None,
            mod_time: Some(t1),
            data_dir: Some(Uuid::new_v4()),
            deleted: false,
            metadata_digest: [7u8; 32],
        };
        let witness_journal = DeleteRecoveryJournal {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            volume: "bucket".to_owned(),
            object: "obj".to_owned(),
            transaction: tx,
            bucket_incarnation: None,
            original_digest: None,
            target_digest: None,
            data_dirs: vec![],
            deleted_versions: vec![Uuid::nil()],
            requests: vec![],
            original_versions: vec![],
            predecessors: vec![],
        };
        let make_inspection = |state, journal, current_digest, current_versions| DeleteRecoveryInspection {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            id: DeleteTransactionId {
                object: "obj".to_owned(),
                transaction: tx,
            },
            state,
            journal,
            current_digest,
            current_versions,
            backup_digest: None,
            rollback_data_complete: true,
            commit_data_safe: true,
            explicit_delete_safe: false,
            fingerprint: [0u8; 32],
        };
        let copies = vec![
            make_inspection(DeleteRecoveryState::QuorumCommitted, Some(witness_journal.clone()), None, vec![]),
            make_inspection(DeleteRecoveryState::Absent, None, Some([8u8; 32]), vec![live_null]),
        ];
        assert!(
            has_conflicting_null_generation(&copies, &receipt_journals(&copies), &witness_journal),
            "witness-only receipt against live null copy must classify as generation conflict instead of looping on OutdatedXLMeta"
        );
    }

    #[test]
    fn has_conflicting_null_generation_ignores_live_null_on_non_null_delete_with_zero_receipts() {
        let tx = Uuid::new_v4();
        let non_null_vid = Uuid::new_v4();
        let t1 = time::OffsetDateTime::from_unix_timestamp(1_700_000_010).expect("t1");
        let live_null = DeleteRecoveryVersionIdentity {
            version_id: None,
            mod_time: Some(t1),
            data_dir: Some(Uuid::new_v4()),
            deleted: false,
            metadata_digest: [7u8; 32],
        };
        let non_null_journal = DeleteRecoveryJournal {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            volume: "bucket".to_owned(),
            object: "obj".to_owned(),
            transaction: tx,
            bucket_incarnation: None,
            original_digest: None,
            target_digest: None,
            data_dirs: vec![],
            deleted_versions: vec![non_null_vid],
            requests: vec![],
            original_versions: vec![],
            predecessors: vec![],
        };
        let make_inspection = |state, journal, current_digest, current_versions| DeleteRecoveryInspection {
            protocol_version: DELETE_RECOVERY_PROTOCOL_VERSION,
            id: DeleteTransactionId {
                object: "obj".to_owned(),
                transaction: tx,
            },
            state,
            journal,
            current_digest,
            current_versions,
            backup_digest: None,
            rollback_data_complete: true,
            commit_data_safe: true,
            explicit_delete_safe: false,
            fingerprint: [0u8; 32],
        };
        // Zero receipt peers (only Prepared + Absent with live null version): must NOT
        // vacuously treat `witness_only` as true and misclassify the non-null delete.
        let copies = vec![
            make_inspection(DeleteRecoveryState::NewPrepared, Some(non_null_journal.clone()), None, vec![]),
            make_inspection(DeleteRecoveryState::Absent, None, Some([8u8; 32]), vec![live_null]),
        ];
        assert!(
            !has_conflicting_null_generation(&copies, &[], &non_null_journal),
            "zero receipt peers on a non-null delete must not vacuously classify a live null version as conflicting"
        );
    }

    #[tokio::test]
    async fn publish_delete_commits_batch_completes_healthy_and_falls_back_on_non_sole_and_partial_drive() {
        let bucket = "batch-commit-fallback";
        let (dirs, store, disks) = fixture(bucket).await;
        let set = &store.pools[0].disk_set[0];
        let keys = ["k0", "k1", "k2-non-sole", "k3-partial"];
        for key in keys {
            store
                .put_object(bucket, key, &mut PutObjReader::from_vec(b"payload".to_vec()), &ObjectOptions::default())
                .await
                .expect("seed object");
        }
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("source bucket identity");
        let tx = Uuid::new_v4();
        let delete_opts = DeleteOptions {
            old_data_dir: Some(tx),
            recoverable_delete: true,
            delete_recovery_bucket_incarnation: Some(incarnation),
            ..Default::default()
        };
        for key in keys {
            for (disk_idx, disk) in disks.iter().enumerate() {
                if key == "k3-partial" && disk_idx == 0 {
                    // Leave drive 0 unprepared so Round 1 only reaches write quorum (3/4),
                    // triggering per-key fallback for k3 while k0/k1 finish on the fast path.
                    continue;
                }
                disk.delete_version(bucket, key, FileInfo::default(), false, delete_opts.clone())
                    .await
                    .expect("prepare delete");
            }
        }
        // Inject an unrelated UUID sibling directory on drive 0 for k2-non-sole so sole=false
        // after clearing the cached prepared receipt on drive 0.
        let sibling_dir = dirs[0]
            .path()
            .join(bucket)
            .join("k2-non-sole")
            .join(Uuid::new_v4().to_string());
        std::fs::create_dir_all(&sibling_dir).expect("create sibling uuid dir");
        std::fs::write(sibling_dir.join("delete-prepared"), b"corrupt-or-other").expect("seed sibling");

        let disk_options: Vec<Option<DiskStore>> = disks.iter().cloned().map(Some).collect();
        let mut commit_groups = Vec::new();
        let mut hint_keys = Vec::new();
        for key in keys {
            let hint_key = crate::store::delete_recovery_runtime::DeleteRecoveryKey {
                pool: 0,
                set: 0,
                bucket: bucket.to_owned(),
                object: key.to_owned(),
                incarnation: None,
            };
            let ticket = set.ctx.delete_recovery_hints().register(hint_key.clone());
            let guard = set
                .acquire_delete_transaction_lock(bucket, key)
                .await
                .expect("transaction lock");
            hint_keys.push(hint_key);
            commit_groups.push(BatchDeleteCommitGroup {
                object: key.to_owned(),
                recovery_ticket: ticket,
                transaction_guard: Some(guard),
            });
        }
        let budget = Arc::new(crate::object_api::DeleteRecoveryWorkBudget::for_disks(disks.len()));
        let mut timing = BatchDeleteCommitTiming::default();
        let fast_states = set
            .try_publish_delete_commits_batch_fast_path(
                bucket,
                tx,
                &disk_options,
                disks.len() / 2 + 1,
                &commit_groups,
                Some(Arc::clone(&budget)),
                None,
                &|| true,
                Some(&mut timing),
            )
            .await;

        assert_eq!(timing.publish_groups, keys.len());
        assert!(timing.finalize_groups >= 2 && timing.finalize_groups < timing.publish_groups);
        assert_eq!(fast_states.len(), keys.len());
        assert_eq!(fast_states[0], BatchDeleteFastCommitState::Done, "k0 uses batch fast path");
        assert_eq!(fast_states[1], BatchDeleteFastCommitState::Done, "k1 uses batch fast path");
        assert!(
            matches!(
                fast_states[3],
                BatchDeleteFastCommitState::Fallback {
                    fast_receipt_quorum: true,
                    tried_fast_path: true
                }
            ),
            "k3-partial must fall back with fast_receipt_quorum=true, got {:?}",
            fast_states[3]
        );
        for (idx, (state, group)) in fast_states.into_iter().zip(commit_groups).enumerate() {
            if let BatchDeleteFastCommitState::Fallback {
                fast_receipt_quorum,
                tried_fast_path,
            } = state
            {
                let ctx = DeleteRecoveryContext {
                    work_budget: Some(Arc::clone(&budget)),
                    recovery_ticket: group.recovery_ticket,
                    transaction_guard: group.transaction_guard,
                    skip_fast_path: tried_fast_path,
                    initial_fast_receipt_quorum: fast_receipt_quorum,
                    ..DeleteRecoveryContext::new(None, &|| true)
                };
                let result = set
                    .publish_delete_commit(bucket, &group.object, tx, &disk_options, disks.len() / 2 + 1, ctx)
                    .await;
                assert!(result.is_ok(), "fallback group {idx} ({}) failed: {result:?}", keys[idx]);
            }
        }
        // Fast-path groups (k0, k1) ack their hints directly without entering recover_delete_key.
        for idx in [0usize, 1] {
            assert!(
                !set.ctx.delete_recovery_hints().is_pending(&hint_keys[idx]),
                "hint for {} must be acked",
                keys[idx]
            );
        }
        // k0, k1, and k3-partial must all converge cleanly with zero remaining proofs on every drive.
        for idx in [0usize, 1, 3] {
            for disk in &disks {
                assert!(
                    disk.discover_delete_transactions(bucket, Some(keys[idx]), None, 128)
                        .await
                        .expect("discover after commit")
                        .transactions
                        .is_empty(),
                    "proof for {} must be finalized",
                    keys[idx]
                );
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_sixteen_concurrent_batches_leave_no_acknowledged_keys() {
        use crate::disk::local::{DurabilityMode, durability_mode_override};

        let _durability = durability_mode_override::set(DurabilityMode::Strict);
        let bucket = "delete-log-concurrent";
        crate::disk::local::force_delete_log_for_test(true);
        let (_dirs, store, disks) = fixture(bucket).await;
        crate::disk::local::force_delete_log_for_test(false);
        let keys: Vec<_> = (0..1600).map(|i| format!("k{i}")).collect();
        for chunk in keys.chunks(16) {
            futures::future::join_all(chunk.iter().map(|key| async {
                store
                    .put_object(
                        bucket,
                        key,
                        &mut PutObjReader::from_vec(vec![7; 4096]),
                        &ObjectOptions {
                            write_completion: crate::object_api::WriteCompletion::TailDrained,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("seed key");
            }))
            .await;
        }
        let responses = futures::future::join_all(keys.chunks(100).map(|batch| {
            let objects = batch
                .iter()
                .map(|key| crate::storage_api_contracts::object::ObjectToDelete {
                    object_name: key.clone(),
                    ..Default::default()
                })
                .collect();
            store.delete_objects(bucket, objects, ObjectOptions::default())
        }))
        .await;
        let mut failures = Vec::new();
        for (batch, (deleted, errors)) in keys.chunks(100).zip(responses) {
            assert_eq!(errors.len(), batch.len());
            assert_eq!(deleted.len(), batch.len());
            for ((key, error), receipt) in batch.iter().zip(errors).zip(deleted) {
                if let Some(error) = error {
                    failures.push((key, error));
                    continue;
                }
                assert_eq!(receipt.object_name, *key);
                for (index, disk) in disks.iter().enumerate() {
                    let result = disk.read_version("", bucket, key, "", &ReadOptions::default()).await;
                    assert!(
                        matches!(result, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)),
                        "acknowledged key {key} on disk {index}: {result:?}"
                    );
                }
            }
        }
        assert!(failures.is_empty(), "{} failed deletes, first: {:?}", failures.len(), failures.first());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_records_commits_for_single_and_batch_keys() {
        use crate::disk::local::{DurabilityMode, durability_mode_override};

        let _durability = durability_mode_override::set(DurabilityMode::Strict);
        let bucket = "delete-log-erasure";
        crate::disk::local::force_delete_log_for_test(true);
        let (dirs, store, disks) = fixture(bucket).await;
        crate::disk::local::force_delete_log_for_test(false);

        let keys = ["single", "batch-0", "batch-1", "batch-2"];
        for key in keys {
            store
                .put_object(
                    bucket,
                    key,
                    &mut PutObjReader::from_vec(vec![7; 4 * 1024 * 1024]),
                    &ObjectOptions {
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed object with a data directory");
        }
        store
            .delete_object(bucket, keys[0], ObjectOptions::default())
            .await
            .expect("single delete");

        let objects = keys[1..]
            .iter()
            .map(|key| crate::storage_api_contracts::object::ObjectToDelete {
                object_name: (*key).to_owned(),
                ..Default::default()
            })
            .collect();
        let (_, errors) = store.delete_objects(bucket, objects, ObjectOptions::default()).await;
        assert!(errors.iter().all(Option::is_none), "batch delete: {errors:?}");

        for (dir, disk) in dirs.iter().zip(&disks) {
            let commits = crate::disk::local::committed_paths_for_test(dir.path()).expect("read durable delete log");
            for key in keys {
                let path = std::path::Path::new(bucket).join(key);
                assert!(commits.contains(&path), "{key} must have its own durable commit");
                assert!(
                    matches!(
                        disk.read_version("", bucket, key, "", &ReadOptions::default()).await,
                        Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)
                    ),
                    "{key} must have no visible metadata"
                );
                let discovery = disk
                    .discover_delete_transactions(bucket, Some(key), None, 128)
                    .await
                    .expect("discover after cleanup");
                assert!(discovery.transactions.is_empty(), "{key} must have finished cleanup");
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn delete_log_batch_prepare_preserves_missing_version_and_empty_metadata_semantics() {
        use crate::disk::FileInfoVersions;
        use crate::disk::local::{DurabilityMode, durability_mode_override, force_delete_log_for_test};

        let _durability = durability_mode_override::set(DurabilityMode::Strict);
        let bucket = "delete-log-batch-missing-version";
        force_delete_log_for_test(true);
        let (dirs, store, disks) = fixture(bucket).await;
        force_delete_log_for_test(false);

        let contents = vec![17; 4096];
        let present = put(&store, bucket, &contents, true).await.expect("retained version");
        let missing = Uuid::new_v4();
        let request = FileInfo {
            version_id: Some(missing),
            ..Default::default()
        };
        let disk = &disks[0];
        let empty_dir = dirs[0].path().join(bucket).join("empty");
        std::fs::create_dir(&empty_dir).expect("create empty metadata fixture");
        std::fs::write(empty_dir.join(STORAGE_FORMAT_FILE), []).expect("write zero-byte metadata");

        let opts = DeleteOptions {
            old_data_dir: Some(Uuid::new_v4()),
            recoverable_delete: true,
            ..Default::default()
        };
        assert_eq!(
            disk.delete_version(bucket, "object", request.clone(), false, opts.clone())
                .await,
            Err(DiskError::FileVersionNotFound),
            "single-object storage deletion retains its missing-version result"
        );
        let results = disk
            .delete_versions_recoverable_with_namespace_owner(
                bucket,
                ["object", "empty"]
                    .into_iter()
                    .map(|key| FileInfoVersions {
                        name: key.to_owned(),
                        versions: vec![request.clone()],
                        ..Default::default()
                    })
                    .collect(),
                opts,
                None,
            )
            .await;
        assert_eq!(results, vec![None, Some(DiskError::FileNotFound)]);
        assert_eq!(body(&store, bucket, Some(present)).await, contents);
    }

    #[tokio::test]
    async fn publish_delete_commits_batch_defers_cleanup_when_budget_is_exhausted_without_failing() {
        let bucket = "batch-commit-budget-zero";
        let (_dirs, store, disks) = fixture(bucket).await;
        let set = &store.pools[0].disk_set[0];
        let payload = vec![0x6a; 1024 * 1024];
        let keys = ["phys-0", "phys-1"];
        for key in keys {
            put_at(&store, bucket, key, payload.clone(), false).await;
        }
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("source bucket identity");
        let tx = Uuid::new_v4();
        let delete_opts = DeleteOptions {
            old_data_dir: Some(tx),
            recoverable_delete: true,
            delete_recovery_bucket_incarnation: Some(incarnation),
            ..Default::default()
        };
        for key in keys {
            for disk in &disks {
                disk.delete_version(bucket, key, FileInfo::default(), false, delete_opts.clone())
                    .await
                    .expect("prepare non-inline delete");
            }
        }
        let disk_options: Vec<Option<DiskStore>> = disks.iter().cloned().map(Some).collect();
        let mut commit_groups = Vec::new();
        let mut hint_keys = Vec::new();
        for key in keys {
            let hint_key = crate::store::delete_recovery_runtime::DeleteRecoveryKey {
                pool: 0,
                set: 0,
                bucket: bucket.to_owned(),
                object: key.to_owned(),
                incarnation: None,
            };
            let ticket = set.ctx.delete_recovery_hints().register(hint_key.clone());
            let guard = set
                .acquire_delete_transaction_lock(bucket, key)
                .await
                .expect("transaction lock");
            hint_keys.push(hint_key);
            commit_groups.push(BatchDeleteCommitGroup {
                object: key.to_owned(),
                recovery_ticket: ticket,
                transaction_guard: Some(guard),
            });
        }
        let fast_states = set
            .try_publish_delete_commits_batch_fast_path(
                bucket,
                tx,
                &disk_options,
                disks.len() / 2 + 1,
                &commit_groups,
                Some(Arc::new(crate::object_api::DeleteRecoveryWorkBudget::new(0))),
                None,
                &|| true,
                None,
            )
            .await;

        assert_eq!(fast_states, vec![BatchDeleteFastCommitState::Done; keys.len()]);
        for (idx, key) in keys.iter().enumerate() {
            assert!(
                set.ctx.delete_recovery_hints().is_pending(&hint_keys[idx]),
                "deferred cleanup for {key} must retain recovery hint"
            );
            assert!(
                !disks[0]
                    .discover_delete_transactions(bucket, Some(key), None, 128)
                    .await
                    .expect("discover retained proof")
                    .transactions
                    .is_empty(),
                "retained proof for {key} must stay on disk for background recovery"
            );
        }
        drop(commit_groups);
        for key in keys {
            store
                .recover_delete_transactions_at_incarnation(bucket, Some(key), None, &HealOpts::default())
                .await
                .expect("background recovery finishes deferred batch cleanup");
            assert!(
                disks[0]
                    .discover_delete_transactions(bucket, Some(key), None, 128)
                    .await
                    .expect("discover after background recovery")
                    .transactions
                    .is_empty(),
                "background recovery must finalize deferred proof for {key}"
            );
        }
    }

    #[tokio::test]
    async fn healthy_object_heal_and_empty_delete_recovery_do_not_advance_namespace_generation() {
        use crate::storage_api_contracts::heal::HealOperations as _;
        let bucket = "healthy-heal-ns-gen";
        let (_dirs, store, disks) = fixture(bucket).await;
        let object = "fake/0001/chunk";
        store
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(b"healthy-payload".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("seed healthy object");
        // Drain the seeded PUT's post-ACK commit tail before sampling the baseline generation.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while store.ctx.namespace_commits_pending() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "seeded PUT post-ACK namespace commit tail must drain"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        let before = store.ctx.namespace_commit_generation();
        let empty_recovery = store
            .recover_delete_transactions_at_incarnation(bucket, Some(object), None, &HealOpts::default())
            .await
            .expect("empty delete recovery check should succeed");
        assert!(empty_recovery.is_none(), "healthy object has no pending delete transactions");
        assert_eq!(
            store.ctx.namespace_commit_generation(),
            before,
            "empty delete recovery discovery must not advance namespace_commit_generation"
        );

        let (_heal_result, heal_err) = store
            .heal_object(bucket, object, "", &HealOpts::default())
            .await
            .expect("healthy object heal check should succeed");
        assert!(heal_err.is_none(), "healthy object heal check should report no error");
        assert_eq!(
            store.ctx.namespace_commit_generation(),
            before,
            "no-op healthy object heal must not advance namespace_commit_generation or disrupt scanner coverage"
        );

        // An actual pending delete transaction still acquires a namespace commit guard on settlement.
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("bucket incarnation");
        let delete_opts = DeleteOptions {
            old_data_dir: Some(Uuid::new_v4()),
            recoverable_delete: true,
            delete_recovery_bucket_incarnation: Some(incarnation),
            ..Default::default()
        };
        disks[0]
            .delete_version(bucket, object, FileInfo::default(), false, delete_opts)
            .await
            .expect("prepare single-drive delete transaction");

        let _recovered = store
            .recover_delete_transactions_at_incarnation(bucket, Some(object), None, &HealOpts::default())
            .await
            .expect("pending delete transaction recovery should succeed");
        assert!(
            store.ctx.namespace_commit_generation() > before,
            "settling a real pending delete transaction must still advance namespace_commit_generation"
        );
        assert!(
            !store.ctx.namespace_commits_pending(),
            "namespace commit guard must drop after delete recovery settlement completes"
        );
    }
}
