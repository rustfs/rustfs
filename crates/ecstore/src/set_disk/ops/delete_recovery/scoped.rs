use super::*;

use crate::error::Result as StorageResult;
use crate::object_api::DeleteRecoveryWorkBudget;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_SELECTED: usize = 16;
const MAX_GROUPS: usize = 256;

/// Operator request for selected historical delete-marker transactions on one exact key.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct HistoricalMarkerHealRequest {
    pub bucket: String,
    pub object: String,
    pub pool: usize,
    pub set: usize,
    pub incarnation: Uuid,
    pub transaction_ids: Vec<Uuid>,
    pub dry_run: bool,
    pub expected_fingerprint: Option<String>,
}

impl HistoricalMarkerHealRequest {
    pub(crate) fn validate(&mut self) -> StorageResult<()> {
        self.transaction_ids.sort_unstable();
        let fingerprint_valid =
            |value: &str| value.len() == 64 && value.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
        if self.incarnation.is_nil()
            || self.transaction_ids.is_empty()
            || self.transaction_ids.len() > MAX_SELECTED
            || self.transaction_ids.iter().any(Uuid::is_nil)
            || self.transaction_ids.windows(2).any(|ids| ids[0] == ids[1])
            || match &self.expected_fingerprint {
                None => !self.dry_run,
                Some(value) => self.dry_run || !fingerprint_valid(value),
            }
        {
            return Err(StorageError::InvalidArgument(
                "delete marker recovery".into(),
                "transactionIds/incarnation/expectedFingerprint".into(),
                "provide 1–16 distinct non-nil transaction UUIDs, a non-nil incarnation, and a dry-run fingerprint only for apply".into(),
            ));
        }
        Ok(())
    }
}

/// A dry run authorizes apply only when every selected group is safe.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoricalMarkerHealReport {
    pub dry_run: bool,
    pub transactions: Vec<HistoricalMarkerHealTransaction>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoricalMarkerHealTransaction {
    pub id: Uuid,
    pub state: &'static str,
}

struct ApprovedMarker<'a> {
    journal: &'a DeleteRecoveryJournal,
    marker: DeleteRecoveryVersionIdentity,
}

fn approved_marker<'a>(
    copies: &'a [DeleteRecoveryInspection],
    incarnation: Uuid,
    purge_targets: &HashSet<Uuid>,
    write_quorum: usize,
) -> std::result::Result<ApprovedMarker<'a>, &'static str> {
    let journal = copies
        .iter()
        .filter(|copy| receipt(copy.state))
        .filter_map(|copy| copy.journal.as_ref())
        .max_by_key(|journal| !journal.requests.is_empty())
        .ok_or("commit_receipt_missing")?;
    let marker = certified_historical_marker(copies, journal, Some(incarnation), purge_targets, write_quorum)
        .ok_or("historical_marker_unproven")?;
    for copy in copies {
        let eligible = if copy.state == DeleteRecoveryState::Absent {
            copy.journal.is_none()
                && copy.current_digest.is_some()
                && journal.matches_historical_marker_source(&copy.current_versions, &marker)
        } else {
            receipt(copy.state)
                && copy.commit_data_safe
                && copy.current_versions.contains(&marker)
                && copy.journal.as_ref().is_some_and(|local| {
                    local.matches_prepared_authority(journal)
                        && local.historical_marker_identity().as_ref() == Some(&marker)
                        // FinishCommit can replace metadata at the original digest.
                        && (copy.current_digest != local.original_digest || local.original_digest == local.target_digest)
                })
        };
        if !eligible {
            return Err("unsafe_disk_copy");
        }
    }
    Ok(ApprovedMarker { journal, marker })
}

/// This optional rollout gate leaves dry-run available while restricting
/// live historical adoption to explicitly approved transactions.
async fn historical_marker_replay_allowed(gate: Option<&std::path::Path>, incarnation: Option<Uuid>, transaction: Uuid) -> bool {
    use tokio::io::AsyncReadExt as _;

    let Some(gate) = gate else { return true };
    let Some(incarnation) = incarnation else { return false };
    let Ok(file) = tokio::fs::File::open(gate).await else { return false };
    let mut entries = String::new();
    if file.take(4097).read_to_string(&mut entries).await.is_err() || entries.len() > 4096 {
        return false;
    }
    let identity = format!("{incarnation} {transaction}");
    entries.lines().any(|entry| entry == identity)
}

/// A live majority carrying the same marker and receipts for the same
/// creation distinguishes replay from resurrection after a later purge.
fn certified_historical_marker(
    copies: &[DeleteRecoveryInspection],
    authority: &DeleteRecoveryJournal,
    incarnation: Option<Uuid>,
    purge_targets: &HashSet<Uuid>,
    write_quorum: usize,
) -> Option<DeleteRecoveryVersionIdentity> {
    let expected = authority.historical_marker_identity()?;
    let marker_id = expected.version_id?;
    if authority.bucket_incarnation != incarnation || purge_targets.contains(&marker_id) {
        return None;
    }
    let mut votes = 0;
    for copy in copies {
        let mut matching_id = copy
            .current_versions
            .iter()
            .filter(|version| version.version_id == Some(marker_id));
        let Some(observed) = matching_id.next() else { continue };
        if matching_id.next().is_some() || observed != &expected {
            return None;
        }
        if receipt(copy.state)
            && copy
                .journal
                .as_ref()
                .is_some_and(|journal| journal.matches_prepared_authority(authority))
        {
            votes += 1;
        }
    }
    (votes >= write_quorum).then_some(expected)
}

async fn inspect_group(
    disks: &[Option<DiskStore>],
    bucket: &str,
    object: &str,
    id: Uuid,
    budget: &DeleteRecoveryWorkBudget,
) -> Result<Vec<DeleteRecoveryInspection>> {
    inspect(disks, bucket, object, id, Some(budget)).await.into_iter().collect()
}

impl SetDisks {
    pub(crate) async fn recover_historical_markers(
        &self,
        object: &str,
        request: HistoricalMarkerHealRequest,
        expected_disks: &[Uuid],
        lifecycle_owner: Arc<dyn Send + Sync>,
        can_commit: &(dyn Fn() -> bool + Sync),
    ) -> StorageResult<HistoricalMarkerHealReport> {
        let bucket = &request.bucket;
        // The caller holds bucket incarnation and movement fences. Keep the key and transaction locks
        // in the same order as foreground writes and ordinary recovery.
        let key_guard = Arc::new(self.acquire_write_lock_diag("recover_delete", bucket, object).await?);
        let transaction_guard = self.acquire_delete_transaction_lock(bucket, object).await?;
        let fence = || can_commit() && !key_guard.is_lock_lost() && !transaction_guard.is_lock_lost();

        let inventory = self.disk_inventory().await;
        if inventory.len() != expected_disks.len() || inventory.len() != self.set_drive_count {
            return Err(StorageError::PreconditionFailed);
        }
        let budget = DeleteRecoveryWorkBudget::for_disks(inventory.len());
        let discoveries = join_all(inventory.iter().zip(expected_disks).map(|(disk, expected_id)| {
            let budget = &budget;
            async move {
                let disk = disk.as_ref().ok_or(DiskError::DiskNotFound)?;
                if disk.get_disk_id().await? != Some(*expected_id) {
                    return Err(DiskError::InconsistentDisk);
                }
                discover_bounded(disk, bucket, object, budget).await
            }
        }))
        .await;
        let mut ids = BTreeSet::new();
        if expected_disks.iter().any(Uuid::is_nil) || expected_disks.iter().collect::<HashSet<_>>().len() != inventory.len() {
            return Err(StorageError::PreconditionFailed);
        }
        for page in discoveries {
            ids.extend(page?.into_iter().map(|entry| entry.transaction));
            if ids.len() > MAX_GROUPS {
                return Err(DiskError::DeleteRecoveryWorkLimit.into());
            }
        }

        // All siblings contribute to purge evidence, causal ordering and the dry-run fingerprint.
        // Retain full histories only for selected groups.
        let binding = serde_json::to_vec(&(
            "rustfs:recover-historical-markers:v1",
            bucket,
            &request.object,
            request.pool,
            request.set,
            request.incarnation,
            &request.transaction_ids,
            expected_disks,
        ))
        .map_err(StorageError::other)?;
        let mut digest = Sha256::new_with_prefix(binding);
        let mut groups = BTreeMap::new();
        let mut selected = BTreeMap::new();
        let mut purge_targets = HashSet::new();
        let mut safe_siblings = true;
        for id in ids {
            let is_selected = request.transaction_ids.binary_search(&id).is_ok();
            let mut copies = inspect_group(&inventory, bucket, object, id, &budget).await?;
            digest.update(id.as_bytes());
            for copy in &copies {
                digest.update(copy.fingerprint);
                // Historical adoption changes xl.meta. An unfinished sibling can
                // still depend on its original or target digest on any disk.
                safe_siblings &= match copy.state {
                    DeleteRecoveryState::Absent | DeleteRecoveryState::CommitFinished => true,
                    DeleteRecoveryState::NewPrepared | DeleteRecoveryState::QuorumCommitted => is_selected,
                    DeleteRecoveryState::LegacyAmbiguous => false,
                };
                if let Some(journal) = &copy.journal {
                    safe_siblings &= journal.bucket_incarnation == Some(request.incarnation);
                    purge_targets.extend(journal.deleted_versions.iter().copied());
                }
            }
            if is_selected {
                selected.insert(id, copies.clone());
            }
            for copy in &mut copies {
                copy.current_versions = Vec::new();
                if let Some(journal) = &mut copy.journal {
                    journal.requests = Vec::new();
                    journal.original_versions = Vec::new();
                    journal.data_dirs = Vec::new();
                    journal.deleted_versions = Vec::new();
                }
            }
            groups.insert(id, copies);
        }
        let order = causal_transaction_order(&groups)?;
        let write_quorum = self.set_drive_count / 2 + 1;
        let transactions: Vec<_> = request
            .transaction_ids
            .iter()
            .map(|&id| {
                let state = match selected.get(&id) {
                    None => "transaction_not_found",
                    Some(_) if !safe_siblings => "conflicting_sibling_history",
                    Some(copies) => match approved_marker(copies, request.incarnation, &purge_targets, write_quorum) {
                        Err(reason) => reason,
                        Ok(_) if copies.iter().all(|copy| copy.state == DeleteRecoveryState::CommitFinished) => "finished",
                        Ok(_) => "ready",
                    },
                };
                HistoricalMarkerHealTransaction { id, state }
            })
            .collect();
        let ready = transactions.iter().all(|row| matches!(row.state, "ready" | "finished"));
        let fingerprint = ready.then(|| hex_simd::encode_to_string(digest.finalize(), hex_simd::AsciiCase::Lower));
        if !fence() {
            return Err(StorageError::PreconditionFailed);
        }
        if request.dry_run {
            return Ok(HistoricalMarkerHealReport {
                dry_run: true,
                transactions,
                fingerprint,
            });
        }
        if fingerprint.is_none() || fingerprint != request.expected_fingerprint {
            return Err(StorageError::PreconditionFailed);
        }

        let approval = std::env::var_os("RUSTFS_HISTORICAL_MARKER_APPROVAL_FILE");
        for row in transactions.iter().filter(|row| row.state == "ready") {
            if !historical_marker_replay_allowed(approval.as_deref().map(std::path::Path::new), Some(request.incarnation), row.id)
                .await
            {
                return Err(StorageError::PreconditionFailed);
            }
        }

        let owner: Arc<dyn Send + Sync> = Arc::new((
            lifecycle_owner,
            self.ctx.begin_namespace_commit_for_bucket(bucket),
            key_guard.clone(),
            transaction_guard.clone(),
        ));
        let work = RecoveryWorkScope {
            namespace_owner: Some(&owner),
            budget: Some(&budget),
        };
        let mut transactions = transactions;
        self.invalidate_get_object_metadata_cache(bucket, object).await;
        let result = async {
            for id in order
                .into_iter()
                .filter(|id| request.transaction_ids.binary_search(id).is_ok())
            {
                // Earlier selected repairs can change xl.meta on the same disk.
                let mut copies = inspect_group(&inventory, bucket, object, id, &budget).await?;
                let ApprovedMarker { journal, marker } =
                    approved_marker(&copies, request.incarnation, &purge_targets, write_quorum)
                        .map_err(|_| StorageError::PreconditionFailed)?;
                let journal = journal.clone();
                let mut removed = HashSet::new();
                if settle_group(
                    &inventory,
                    bucket,
                    &mut copies,
                    |copy| {
                        (copy.state == DeleteRecoveryState::Absent).then(|| DeleteRecoveryAction::AdoptHistoricalMarker {
                            authority: Box::new(journal.clone()),
                            marker: marker.clone(),
                        })
                    },
                    &fence,
                    work,
                    &mut removed,
                )
                .await?
                {
                    return Err(StorageError::SlowDown);
                }
                approved_marker(&copies, request.incarnation, &purge_targets, write_quorum)
                    .map_err(|_| StorageError::PreconditionFailed)?;
                if settle_group(
                    &inventory,
                    bucket,
                    &mut copies,
                    |copy| (copy.state == DeleteRecoveryState::QuorumCommitted).then_some(DeleteRecoveryAction::FinishCommit),
                    &fence,
                    work,
                    &mut removed,
                )
                .await?
                    || !removed.is_empty()
                    || copies.iter().any(|copy| copy.state != DeleteRecoveryState::CommitFinished)
                {
                    return Err(StorageError::SlowDown);
                }
            }
            Ok::<_, StorageError>(())
        }
        .await;
        self.invalidate_get_object_metadata_cache(bucket, object).await;
        result?;
        if !fence() {
            return Err(StorageError::PreconditionFailed);
        }
        for row in &mut transactions {
            row.state = "finished";
        }
        // Keep receipts until ordinary recovery can prove the key-wide GC barrier.
        Ok(HistoricalMarkerHealReport {
            dry_run: false,
            transactions,
            fingerprint: None,
        })
    }
}
