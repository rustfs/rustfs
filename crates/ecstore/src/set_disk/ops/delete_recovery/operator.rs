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

//! Read-only exact-key evidence and conditional legacy-only disposal for administrators.

use super::*;
use crate::disk::{DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES, DELETE_RECOVERY_MAX_INSPECTION_ENTRIES, DeleteRecoveryRpcReply};
use crate::error::Result as StorageResult;
use crate::object_api::DeleteRecoveryWorkBudget;
use rustfs_madmin::heal_commands::{
    DeleteResidueCopy, DeleteResidueInspection, DeleteResidueParticipant, DeleteResidueTransaction,
};
use sha2::{Digest, Sha256};

fn status(error: &DiskError) -> &'static str {
    if unsupported_recovery(error) {
        "unsupported"
    } else {
        match error {
            DiskError::DeleteRecoveryWorkLimit => "work_limit",
            DiskError::FileCorrupt => "corrupt",
            DiskError::InconsistentDisk => "disk_identity_mismatch",
            _ if unavailable(error) => "unavailable",
            _ => "failed",
        }
    }
}

fn hex_digest(bytes: &[u8]) -> String {
    hex_simd::encode_to_string(bytes, hex_simd::AsciiCase::Lower)
}

fn evidence_copy(slot: usize, inspection: &DeleteRecoveryInspection) -> DeleteResidueCopy {
    let state = match inspection.state {
        DeleteRecoveryState::Absent => "absent",
        DeleteRecoveryState::NewPrepared => "prepared",
        DeleteRecoveryState::QuorumCommitted => "committed",
        DeleteRecoveryState::CommitFinished => "finished",
        DeleteRecoveryState::LegacyAmbiguous => "legacy_ambiguous",
    };
    DeleteResidueCopy {
        slot,
        state: state.to_owned(),
        current_metadata_present: Some(inspection.current_digest.is_some()),
        backup_present: Some(inspection.backup_digest.is_some()),
        journal_present: Some(inspection.journal.is_some()),
        fingerprint: Some(hex_digest(&inspection.fingerprint)),
    }
}

async fn inspect_copy(
    disk: &DiskStore,
    disk_id: Uuid,
    bucket: &str,
    object: &str,
    transaction: Uuid,
    budget: &DeleteRecoveryWorkBudget,
) -> Result<DeleteRecoveryInspection> {
    let admitted = budget.admit(DELETE_RECOVERY_MAX_INSPECTION_ENTRIES)?;
    let DeleteRecoveryRpcReply::InspectedBounded(reply) = disk
        .read_delete_residue_on_disk(bucket, object, disk_id, Some(transaction), admitted)
        .await?
    else {
        return Err(DiskError::FileCorrupt);
    };
    if reply.visited > admitted {
        return Err(DiskError::FileCorrupt);
    }
    budget.charge(reply.visited);
    validate(&reply.inspection, object, transaction)?;
    if let Some(journal) = &reply.inspection.journal
        && (journal.protocol_version != DELETE_RECOVERY_PROTOCOL_VERSION
            || journal.volume != bucket
            || journal.object != object
            || journal.transaction != transaction)
    {
        return Err(DiskError::FileCorrupt);
    }
    Ok(reply.inspection)
}

struct DiskDiscard<'a> {
    disk: &'a DiskStore,
    primary: &'a DeleteRecoveryInspection,
    action: DeleteRecoveryAction,
}

/// Each legacy fingerprint covers sibling directories too. Settle every legacy
/// copy on a disk under a single disk mutation lease, in transaction UUID order.
/// Before issuing a proof, have the disk verify that no two copies own the
/// same data directory and that the complete group fits its settlement budget.
async fn plan_disk_discard<'a>(
    bucket: &str,
    disk: Option<&'a DiskStore>,
    disk_id: Uuid,
    slot: usize,
    groups: &'a BTreeMap<Uuid, Vec<DeleteRecoveryInspection>>,
    budget: &DeleteRecoveryWorkBudget,
) -> Result<Option<DiskDiscard<'a>>> {
    let disk = disk.ok_or(DiskError::DiskNotFound)?;
    let mut primary = None;
    let mut siblings = Vec::new();
    for copies in groups.values() {
        let copy = copies.get(slot).ok_or(DiskError::InconsistentDisk)?;
        if copy.state != DeleteRecoveryState::LegacyAmbiguous {
            continue;
        }
        if primary.is_none() {
            primary = Some(copy);
        } else {
            siblings.push((copy.id.transaction, copy.fingerprint));
        }
    }
    let Some(primary) = primary else { return Ok(None) };
    let action = if siblings.is_empty() {
        DeleteRecoveryAction::DiscardLegacyOnDisk { disk_id }
    } else {
        let action = DeleteRecoveryAction::DiscardLegacyGroupOnDisk { disk_id, siblings };
        let admitted = budget.admit(DELETE_RECOVERY_MAX_INSPECTION_ENTRIES)?;
        let request = crate::disk::BoundedDeleteRecoverySettlement {
            object: primary.id.object.clone(),
            transaction: primary.id.transaction,
            expected_fingerprint: primary.fingerprint,
            action: action.clone(),
            max_entries: admitted,
        };
        let (observed_disk_id, visited) = disk.probe_delete_residue_group_disk(bucket, request).await?;
        if visited > admitted {
            return Err(DiskError::FileCorrupt);
        }
        budget.charge(visited);
        if observed_disk_id != disk_id {
            return Err(DiskError::InconsistentDisk);
        }
        action
    };
    Ok(Some(DiskDiscard { disk, primary, action }))
}

impl SetDisks {
    /// Retains the original exact-key and transaction guards through the discard write tail.
    pub(crate) async fn operator_delete_residue(
        &self,
        object: &str,
        mut report: DeleteResidueInspection,
        expected: Option<&str>,
        bucket_allows_discard: bool,
        expected_disks: &[Uuid],
        can_commit: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> StorageResult<DeleteResidueInspection> {
        let bucket = &report.bucket;
        let incarnation = Uuid::parse_str(&report.incarnation).map_err(|_| StorageError::PreconditionFailed)?;
        // Lock order matches normal recovery: the caller holds lifecycle, movement
        // and config guards before the raw object and set-local transaction locks.
        let object_guard = Arc::new(self.acquire_write_lock_diag("inspect_delete_residue", bucket, object).await?);
        let transaction_guard = self.acquire_delete_transaction_lock(bucket, object).await?;
        let fence = || can_commit() && !object_guard.is_lock_lost() && !transaction_guard.is_lock_lost();
        let disks = self.disk_inventory().await;
        let budget = &DeleteRecoveryWorkBudget::for_disks(self.set_drive_count);
        let pages = join_all(disks.iter().enumerate().map(|(slot, disk)| async move {
            let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
            let id = disk.probe_delete_residue_disk(bucket).await?;
            if id.is_nil() || expected_disks.get(slot) != Some(&id) {
                return Ok((disk, id, Err(DiskError::InconsistentDisk)));
            }
            let admitted = budget.admit(DELETE_RECOVERY_MAX_DISCOVERY_ENTRIES)?;
            let page = match disk.read_delete_residue_on_disk(bucket, object, id, None, admitted).await {
                Ok(DeleteRecoveryRpcReply::DiscoveredBounded(page)) => {
                    checked_bounded_discovery(page, object, admitted, budget).map(|(ids, _)| ids)
                }
                Ok(_) => Err(DiskError::FileCorrupt),
                Err(error) => Err(error),
            };
            Ok::<_, DiskError>((disk, id, page))
        }))
        .await;
        let mut ids = BTreeSet::new();
        let mut disk_ids = HashSet::new();
        // Keep one result per physical slot. A failed discovery cannot contribute
        // evidence and must not trigger another locked RPC for every sibling.
        let mut readers = Vec::with_capacity(disks.len());
        report.complete = disks.len() == self.set_drive_count && !disks.is_empty() && expected_disks.len() == disks.len();
        for (slot, page) in pages.into_iter().enumerate() {
            let (disk_id, reader) = match page {
                Ok((disk, id, Ok(page))) if disk_ids.insert(id) => {
                    ids.extend(page.into_iter().map(|item| item.transaction));
                    (Some(id.to_string()), Ok((disk, id)))
                }
                Ok((_, id, Ok(_))) => (Some(id.to_string()), Err("disk_identity_mismatch")),
                Ok((_, id, Err(error))) => (Some(id.to_string()), Err(status(&error))),
                Err(error) => (None, Err(status(&error))),
            };
            report.complete &= reader.is_ok();
            readers.push(reader);
            report.participants.push(DeleteResidueParticipant {
                slot,
                disk_id,
                discovery: reader.err().unwrap_or("complete").to_owned(),
            });
        }

        let mut groups = BTreeMap::new();
        let mut legacy = false;
        let mut valid_generation = true;
        // Apply the single-drive discovery bound across the whole set too. A
        // divergent set must not multiply that bound into an unbounded response.
        let truncated = ids.len() > MAX_BOUNDED_TRANSACTIONS;
        report.complete &= !truncated;
        for id in ids.into_iter().take(MAX_BOUNDED_TRANSACTIONS) {
            let observations = join_all(readers.iter().map(|&reader| async move {
                let (disk, disk_id) = reader?;
                inspect_copy(disk, disk_id, bucket, object, id, budget)
                    .await
                    .map_err(|error| status(&error))
            }))
            .await;
            let mut copies = Vec::with_capacity(observations.len());
            let mut states = Vec::with_capacity(observations.len());
            for (slot, observation) in observations.into_iter().enumerate() {
                match observation {
                    Ok(mut state) => {
                        legacy |= state.state == DeleteRecoveryState::LegacyAmbiguous;
                        valid_generation &= state
                            .journal
                            .as_ref()
                            .is_none_or(|journal| journal.bucket_incarnation == Some(incarnation));
                        copies.push(evidence_copy(slot, &state));
                        // Only the causal edges, classification and fingerprints survive
                        // this iteration. Never retain full version histories or request
                        // payloads across the bounded list of sibling transactions.
                        state.current_versions = Vec::new();
                        if let Some(journal) = &mut state.journal {
                            journal.requests = Vec::new();
                            journal.original_versions = Vec::new();
                            journal.data_dirs = Vec::new();
                            journal.deleted_versions = Vec::new();
                        }
                        states.push(state);
                    }
                    Err(failure) => {
                        report.complete = false;
                        copies.push(DeleteResidueCopy {
                            slot,
                            state: failure.to_owned(),
                            current_metadata_present: None,
                            backup_present: None,
                            journal_present: None,
                            fingerprint: None,
                        });
                    }
                }
            }
            report.transactions.push(DeleteResidueTransaction {
                id: id.to_string(),
                copies,
            });
            groups.insert(id, states);
        }

        let reason = if truncated {
            "work_limit"
        } else if !report.complete {
            "incomplete"
        } else if !legacy {
            "no_legacy_residue"
        } else if !bucket_allows_discard {
            "bucket_protected"
        } else if !valid_generation || causal_transaction_order(&groups).is_err() {
            "conflicting_history"
        } else if groups.values().flatten().any(|copy| copy.current_digest.is_some()) {
            "current_object_present"
        } else if !groups.values().flatten().all(explicit_legacy_copy_safe) {
            "unsafe_layout"
        } else {
            "discard_eligible"
        };
        report.reason = reason.to_owned();
        let mut plan = Vec::new();
        if reason == "discard_eligible" {
            let participants = disks.iter().zip(expected_disks).enumerate();
            let plans = join_all(
                participants.map(|(slot, (disk, id))| plan_disk_discard(bucket, disk.as_ref(), *id, slot, &groups, budget)),
            )
            .await;
            for (slot, result) in plans.into_iter().enumerate() {
                match result {
                    Ok(Some(action)) => plan.push(action),
                    Ok(None) => {}
                    Err(error) => {
                        report.participants[slot].discovery = status(&error).to_owned();
                        report.complete = false;
                        report.reason = "incomplete".to_owned();
                    }
                }
            }
        }
        if !fence() {
            return Err(StorageError::PreconditionFailed);
        }
        if !report.complete || plan.is_empty() {
            return match expected {
                None => Ok(report),
                Some(_) => Err(StorageError::PreconditionFailed),
            };
        }
        // Fixed-order structs and sorted transaction UUIDs cover the exact action,
        // logical/physical identities, all siblings and every disk fingerprint.
        let serialized = serde_json::to_vec(&("rustfs:discard-legacy:v1", &report)).map_err(StorageError::other)?;
        report.fingerprint = Some(hex_digest(&Sha256::digest(serialized)));
        let Some(expected) = expected else { return Ok(report) };
        if report.fingerprint.as_deref() != Some(expected) {
            return Err(StorageError::PreconditionFailed);
        }

        // A timed-out local disk call may still have a blocking write in flight.
        // Its namespace owner also pins the lifecycle, movement and config guards
        // captured by the caller until that write drops the mutation lease.
        let owner: Arc<dyn Send + Sync> = Arc::new((
            self.ctx.begin_namespace_commit_for_bucket(bucket),
            can_commit.clone(),
            object_guard.clone(),
            transaction_guard.clone(),
        ));
        let work = RecoveryWorkScope {
            namespace_owner: Some(&owner),
            budget: Some(budget),
        };
        // All disks have been admitted before the first write. A partial I/O
        // failure still requires a new inspection of the remaining evidence.
        let results = join_all(
            plan.into_iter()
                .map(|item| settle(item.disk, bucket, item.primary, item.action, &fence, work)),
        )
        .await;
        for result in results {
            match result {
                Err(DiskError::DiskOngoingReq | DiskError::OutdatedXLMeta | DiskError::InconsistentDisk) => {
                    return Err(StorageError::PreconditionFailed);
                }
                Ok(next) if next.state == DeleteRecoveryState::Absent && next.current_digest.is_none() => {}
                Ok(_) => return Err(StorageError::PreconditionFailed),
                Err(error) => return Err(error.into()),
            }
        }
        if !fence() {
            return Err(StorageError::PreconditionFailed);
        }
        report.reclaimed = groups
            .values()
            .filter(|copies| copies.iter().any(|copy| copy.state == DeleteRecoveryState::LegacyAmbiguous))
            .count();
        report.reason = "discarded".to_owned();
        report.fingerprint = None;
        Ok(report)
    }
}
