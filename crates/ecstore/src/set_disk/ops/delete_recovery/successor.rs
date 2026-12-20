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
use rustfs_filemeta::FileInfo;

/// A prepared purge has no decision of its own. Never replay its entire
/// backup across a later decision: that could resurrect the deleted payload.
pub(super) struct MarkerRollback {
    pub(super) prepared: Uuid,
    pub(super) successor: DeleteRecoveryJournal,
    pub(super) markers: Vec<FileInfo>,
}

type Groups = BTreeMap<Uuid, Vec<DeleteRecoveryInspection>>;

pub(super) fn plan(groups: &Groups, incarnation: Uuid, drives: usize) -> Option<MarkerRollback> {
    let quorum = drives / 2 + 1;
    let mut undecided = groups.iter().filter(|(_, group)| {
        group.iter().any(|c| c.state == DeleteRecoveryState::NewPrepared) && !group.iter().any(|c| receipt(c.state))
    });
    let (&prepared, copies) = undecided.next()?;
    if undecided.next().is_some() || incarnation.is_nil() || copies.len() != drives {
        return None;
    }
    let batch = copies.iter().find_map(|c| c.journal.as_ref())?;
    if batch.requests.len() < 2 || batch.requests.len() > 1000 || !batch.data_dirs.is_empty() {
        return None;
    }
    let mut targets = BTreeSet::new();
    for r in &batch.requests {
        if r.deleted || r.mark_deleted || r.tier_free_version() || !targets.insert(r.version_id.filter(|v| !v.is_nil())?) {
            return None;
        }
    }

    // Only a unanimous interpretation of a write quorum of receipts
    // permits adoption. A later receipt alone is not a decision for batch.
    let mut successors = groups.values().filter_map(|group| {
        let j = group
            .iter()
            .filter(|c| receipt(c.state))
            .filter_map(|c| c.journal.as_ref())
            .find(|j| {
                j.predecessors.contains(&prepared) && j.target_digest.is_none() && j.original_versions.iter().any(|v| !v.deleted)
            })?;
        Some((group, j))
    });
    let (decision, successor) = successors.next()?;
    if successors.next().is_some()
        || decision.len() != drives
        || decision.iter().filter(|c| receipt(c.state)).count() < quorum
        || successor.requests.is_empty()
        || successor.requests.iter().any(|r| {
            r.deleted
                || r.mark_deleted
                || r.tier_free_version()
                || r.version_id.is_none_or(|id| id.is_nil() || targets.contains(&id))
        })
        || successor
            .original_versions
            .iter()
            .any(|v| !crate::disk::purges_generation(successor, v))
        || successor.deleted_versions.iter().any(|id| targets.contains(id))
    {
        return None;
    }

    // Build the set once. A key can have hundreds of sibling transactions.
    let purged: HashSet<_> = groups
        .values()
        .flatten()
        .filter(|c| receipt(c.state))
        .filter_map(|c| c.journal.as_ref())
        .flat_map(|j| {
            j.original_versions
                .iter()
                .filter(move |v| v.deleted && !j.deleted_versions.is_empty() && crate::disk::purges_generation(j, v))
        })
        .collect();
    let mut certified = BTreeMap::new();
    for (&id, group) in groups {
        if id == prepared || id == successor.transaction {
            continue;
        }
        let mut candidate = None;
        let mut votes = 0;
        for c in group {
            if c.state == DeleteRecoveryState::Absent {
                continue;
            }
            let j = c.journal.as_ref()?;
            if !receipt(c.state)
                || !c.commit_data_safe
                || j.bucket_incarnation != Some(incarnation)
                || j.deleted_versions.iter().any(|v| targets.contains(v))
                || j.requests
                    .iter()
                    .any(|r| r.version_id.is_some_and(|v| targets.contains(&v)) && !r.mark_deleted)
            {
                return None;
            }
            if j.requests.iter().any(|r| r.mark_deleted) {
                let marker = marker_identity(j, incarnation)?;
                let key = marker.version_id.filter(|v| !v.is_nil())?;
                if targets.contains(&key) {
                    let request = j.requests.first()?;
                    if !request.is_canonical_delete_marker()
                        || request.delete_marker_incarnation().is_some_and(|id| id != incarnation)
                        || j.predecessors.contains(&prepared)
                        || candidate.as_ref().is_some_and(|(m, _)| m != &marker)
                    {
                        return None;
                    }
                    candidate = Some((marker, request));
                    votes += 1;
                } else if !purged.contains(&marker) {
                    return None;
                }
            }
        }
        if let Some((marker, request)) = candidate
            && (votes < quorum || certified.insert(marker.version_id?, (marker, request)).is_some())
        {
            return None;
        }
    }
    if certified.len() != targets.len() {
        return None;
    }
    let restored = |live: &[DeleteRecoveryVersionIdentity]| {
        live.len() == certified.len() && certified.values().all(|(m, _)| live.contains(m))
    };
    for (c, d) in copies.iter().zip(decision) {
        if c.current_digest != d.current_digest || c.current_versions != d.current_versions {
            return None;
        }
        match d.state {
            DeleteRecoveryState::Absent
                if d.current_digest.is_some()
                    && successor.matches_adoption_source(&d.current_versions)
                    && d.current_versions
                        .iter()
                        .all(|v| crate::disk::purges_generation(successor, v)) => {}
            _ if (receipt(d.state) || d.state == DeleteRecoveryState::NewPrepared)
                && d.commit_data_safe
                && d.journal.as_ref().is_some_and(|j| {
                    j.bucket_incarnation == Some(incarnation)
                        && j.target_digest.is_none()
                        && j.predecessors.contains(&prepared)
                        && j.matches_prepared_authority(successor)
                        && j.original_versions == successor.original_versions
                })
                && (d.current_digest.is_none()
                    || restored(&d.current_versions)
                    || (d.state != DeleteRecoveryState::CommitFinished
                        && d.journal.as_ref().is_some_and(|j| d.current_digest == j.original_digest))) => {}
            _ => return None,
        }
        if restored(&c.current_versions) && !decision.iter().all(|v| v.state == DeleteRecoveryState::CommitFinished) {
            return None;
        }
        if c.state == DeleteRecoveryState::Absent && restored(&c.current_versions) {
            continue;
        }
        let j = c.journal.as_ref()?;
        if c.state != DeleteRecoveryState::NewPrepared
            || j.bucket_incarnation != Some(incarnation)
            || j.requests != batch.requests
            || j.deleted_versions.is_empty()
            || !j.data_dirs.is_empty()
            || j.predecessors.contains(&successor.transaction)
            || j.original_digest.is_none()
            || (!restored(&c.current_versions) && c.backup_digest != j.original_digest)
            || !j.original_versions.iter().any(|v| !v.deleted)
            || !j.original_versions.iter().all(|v| {
                crate::disk::purges_generation(successor, v)
                    || (v.version_id.and_then(|id| certified.get(&id)).is_some_and(|(m, _)| m == v)
                        && crate::disk::purges_generation(j, v))
            })
            || !j.deleted_versions.iter().all(|id| targets.contains(id))
        {
            return None;
        }
    }
    Some(MarkerRollback {
        prepared,
        successor: successor.clone(),
        markers: certified.values().map(|(_, request)| (*request).clone()).collect(),
    })
}

impl MarkerRollback {
    pub(super) async fn advance(
        self,
        all_states: &mut Groups,
        disks: &[Option<DiskStore>],
        bucket: &str,
        can_commit: &(dyn Fn() -> bool + Sync),
        scope: RecoveryWorkScope<'_>,
        summary: &mut DeleteRecoverySummary,
    ) -> Result<()> {
        let decision = all_states
            .get_mut(&self.successor.transaction)
            .ok_or(DiskError::FileCorrupt)?;
        if decision.iter().any(|c| c.state != DeleteRecoveryState::CommitFinished) {
            let pending = settle_group(
                disks,
                bucket,
                decision,
                |c| match c.state {
                    DeleteRecoveryState::Absent => Some(DeleteRecoveryAction::AdoptCommit {
                        authority: Box::new(self.successor.clone()),
                    }),
                    DeleteRecoveryState::NewPrepared => Some(DeleteRecoveryAction::PublishCommit),
                    _ => None,
                },
                can_commit,
                scope,
                &mut summary.removed_versions,
            )
            .await?;
            if !pending {
                settle_group(
                    disks,
                    bucket,
                    decision,
                    |c| (c.state == DeleteRecoveryState::QuorumCommitted).then_some(DeleteRecoveryAction::FinishCommit),
                    can_commit,
                    scope,
                    &mut summary.removed_versions,
                )
                .await?;
            }
        } else {
            let copies = all_states.get_mut(&self.prepared).ok_or(DiskError::FileCorrupt)?;
            if !settle_group(
                disks,
                bucket,
                copies,
                |c| {
                    (c.state == DeleteRecoveryState::NewPrepared).then(|| DeleteRecoveryAction::RollbackMarkersAfterPurge {
                        successor: self.successor.transaction,
                        markers: self.markers.clone(),
                    })
                },
                can_commit,
                scope,
                &mut summary.removed_versions,
            )
            .await?
            {
                summary.rolled_back += 1;
            }
        }

        Ok(())
    }
}
