// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::super::{MrfLifecycleControlError, snapshot::SnapshotError};
use super::{
    MrfManagementActionResult, MrfManagementAttempt, MrfManagementDiagnostics, MrfManagementReceipt, MrfManagementTerminal,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::{HashSet, VecDeque};
use std::sync::LazyLock;
use uuid::Uuid;

const MAX_RECORDS: usize = 512;
const RETENTION_MS: u64 = 86_400_000;
const MAX_ATTEMPTS: usize = 1024;
const ATTEMPT_RETENTION_MS: u64 = 600_000;
pub(in crate::heal::mrf_queue) const HISTORY_MAX_BYTES: usize = 2 * 1024 * 1024;
pub(in crate::heal::mrf_queue) const HISTORY_PATHS: [&str; 2] = [".heal-mrf-management.0.bin", ".heal-mrf-management.1.bin"];
static PROCESS_EPOCH: LazyLock<Uuid> = LazyLock::new(Uuid::new_v4);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::heal::mrf_queue) struct StoredAction {
    pub request_id: Uuid,
    pub expected_revision: String,
    pub actor: String,
    pub request_digest: [u8; 32],
    pub accepted_at_ms: u64,
    pub action: MrfManagementActionResult,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredTerminal {
    responsibility_id: Uuid,
    terminal: MrfManagementTerminal,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::heal::mrf_queue) struct HistoryRecords {
    actions: VecDeque<StoredAction>,
    terminals: VecDeque<StoredTerminal>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    version: u8,
    owner: Uuid,
    sequence: u64,
    records: HistoryRecords,
}

#[derive(Default)]
pub(in crate::heal::mrf_queue) struct ManagementHistory {
    committed: HistoryRecords,
    pub staged_action: Option<StoredAction>,
    staged_terminals: VecDeque<StoredTerminal>,
    replace_uncommitted_companion: bool,
    attempts: VecDeque<(Uuid, MrfManagementAttempt)>,
    unreadable: bool,
    pub pending_replay: Option<(Uuid, u64)>,
}

impl HistoryRecords {
    pub fn encode(&self, owner: Uuid, sequence: u64) -> Option<bytes::Bytes> {
        let checkpoint = Checkpoint {
            version: 1,
            owner,
            sequence,
            records: self.clone(),
        };
        let json = serde_json::to_vec(&checkpoint).ok()?;
        if json.len().saturating_add(32) > HISTORY_MAX_BYTES {
            return None;
        }
        let mut output = Vec::with_capacity(json.len() + 32);
        output.extend_from_slice(&Sha256::digest(&json));
        output.extend_from_slice(&json);
        Some(output.into())
    }

    pub fn decode(bytes: &[u8], owner: Uuid, sequence: u64) -> Result<Option<Self>, SnapshotError> {
        if bytes.len() <= 32 || bytes.len() > HISTORY_MAX_BYTES {
            return Err(SnapshotError::Corrupt);
        }
        let (digest, json) = bytes.split_at(32);
        if digest != &Sha256::digest(json)[..] {
            return Err(SnapshotError::Corrupt);
        }
        let checkpoint: Checkpoint = serde_json::from_slice(json).map_err(|_| SnapshotError::Corrupt)?;
        if checkpoint.owner != owner || checkpoint.sequence != sequence {
            // Older writers can reuse a slot without updating this optional companion.
            return Ok(None);
        }
        if checkpoint.version != 1 {
            return Err(SnapshotError::Unsupported);
        }
        let records = checkpoint.records;
        let mut actions = HashSet::new();
        let mut terminals = HashSet::new();
        if records.actions.len() > MAX_RECORDS
            || records.terminals.len() > MAX_RECORDS
            || !records.actions.iter().all(|entry| {
                !entry.request_id.is_nil()
                    && !entry.action.responsibility_id.is_nil()
                    && !entry.actor.trim().is_empty()
                    && entry.actor.len() <= 256
                    && super::valid_revision(&entry.expected_revision)
                    && matches!(entry.action.state.as_str(), "refreshed" | "active" | "operatorAcceptedUnverified")
                    && !entry.action.data_verified
                    && entry.action.durable_responsibility_retained
                    && actions.insert((entry.action.responsibility_id, entry.request_id))
            })
            || !records.terminals.iter().all(|entry| {
                !entry.responsibility_id.is_nil()
                    && matches!(entry.terminal.state.as_str(), "repair_evidence" | "verified_absence" | "scope_retired")
                    && terminals.insert(entry.responsibility_id)
            })
        {
            return Err(SnapshotError::Corrupt);
        }
        Ok(Some(records))
    }
}

impl ManagementHistory {
    pub fn is_readable(&self) -> bool {
        !self.unreadable
    }

    pub fn restore(&mut self, history: Result<Option<HistoryRecords>, SnapshotError>) {
        match history {
            Ok(records) => {
                self.committed(records.unwrap_or_default());
                self.unreadable = false;
                self.pending_replay = None;
            }
            Err(_) => self.unreadable = true,
        }
    }

    // A request ID names one action on this owner. Receipt queries still
    // require the exact target and must never disclose another target's action.
    pub fn action_committed(&self, candidate: &StoredAction, now: u64) -> Result<bool, MrfLifecycleControlError> {
        let mut matched = false;
        for previous in self
            .committed
            .actions
            .iter()
            .filter(|entry| entry.request_id == candidate.request_id && within_retention(entry.accepted_at_ms, now))
        {
            if previous.action.responsibility_id != candidate.action.responsibility_id
                || previous.request_digest != candidate.request_digest
            {
                return Err(MrfLifecycleControlError::RequestIdConflict);
            }
            matched = true;
        }
        Ok(matched)
    }

    pub fn find_action(&self, id: Uuid, request_id: Uuid, now: u64) -> Option<&StoredAction> {
        self.committed.actions.iter().find(|entry| {
            entry.action.responsibility_id == id && entry.request_id == request_id && within_retention(entry.accepted_at_ms, now)
        })
    }

    pub fn receipt(&self, id: Uuid, request_id: Uuid, now: u64) -> MrfManagementReceipt {
        let stored = self.find_action(id, request_id, now);
        MrfManagementReceipt {
            contract_version: 1,
            responsibility_id: id,
            request_id,
            expected_revision: stored.map(|entry| entry.expected_revision.clone()),
            actor: stored.map(|entry| entry.actor.clone()),
            request_digest: stored.map(|entry| super::format_digest(&entry.request_digest)),
            action: stored.map(|entry| entry.action.clone()),
        }
    }

    pub fn diagnostics(&self, id: Uuid, now: u64) -> MrfManagementDiagnostics {
        let attempts =
            self.attempts.iter().rev().filter(|(stored_id, attempt)| {
                *stored_id == id && now.saturating_sub(attempt.observed_at_ms) < ATTEMPT_RETENTION_MS
            });
        MrfManagementDiagnostics {
            contract_version: 1,
            observed_at_ms: now,
            process_epoch: *PROCESS_EPOCH,
            responsibility_id: id,
            attempts: attempts.take(16).map(|(_, attempt)| attempt.clone()).collect(),
            terminal: self
                .committed
                .terminals
                .iter()
                .find(|proof| proof.responsibility_id == id && within_retention(proof.terminal.completed_at_ms, now))
                .map(|proof| proof.terminal.clone()),
        }
    }

    pub fn record_attempt(&mut self, id: Uuid, attempt: MrfManagementAttempt) {
        if let Some(task_id) = &attempt.task_id {
            self.attempts
                .retain(|(stored_id, previous)| *stored_id != id || previous.task_id.as_ref() != Some(task_id));
        }
        if self.attempts.len() == MAX_ATTEMPTS {
            self.attempts.pop_front();
        }
        self.attempts.push_back((id, attempt));
    }

    pub fn stage_terminal(&mut self, id: Uuid, state: &str, now: u64) {
        self.staged_terminals.retain(|proof| proof.responsibility_id != id);
        if self.staged_terminals.len() == MAX_RECORDS {
            self.staged_terminals.pop_front();
        }
        self.staged_terminals.push_back(StoredTerminal {
            responsibility_id: id,
            terminal: MrfManagementTerminal {
                state: state.into(),
                completed_at_ms: now,
            },
        });
    }

    pub fn discard_failed_action(&mut self) {
        // A failed manifest CAS can leave the receipt in the inactive slot.
        // Reuse of this generation must publish a replacement, even if empty.
        self.staged_action = None;
        self.replace_uncommitted_companion = true;
    }

    pub fn has_staged_records(&self) -> bool {
        self.replace_uncommitted_companion || self.staged_action.is_some() || !self.staged_terminals.is_empty()
    }

    pub fn needs_checkpoint(&self, now: u64) -> bool {
        !self.unreadable
            && (self.has_staged_records()
                || self
                    .committed
                    .actions
                    .iter()
                    .any(|entry| within_retention(entry.accepted_at_ms, now))
                || self
                    .committed
                    .terminals
                    .iter()
                    .any(|proof| within_retention(proof.terminal.completed_at_ms, now)))
    }

    pub fn candidate(&self, now: u64) -> Option<HistoryRecords> {
        if !self.needs_checkpoint(now) {
            return None;
        }
        let mut candidate = self.committed.clone();
        // A clock step can make an expired record visible again after admission.
        // The newly staged value wins by identity, independent of timestamps.
        candidate.actions.retain(|entry| {
            within_retention(entry.accepted_at_ms, now)
                && self
                    .staged_action
                    .as_ref()
                    .is_none_or(|staged| staged.request_id != entry.request_id)
        });
        let replaced: HashSet<_> = self.staged_terminals.iter().map(|proof| proof.responsibility_id).collect();
        candidate.terminals.retain(|entry| {
            within_retention(entry.terminal.completed_at_ms, now) && !replaced.contains(&entry.responsibility_id)
        });
        if let Some(action) = &self.staged_action {
            candidate.actions.push_back(action.clone());
        }
        candidate.terminals.extend(self.staged_terminals.iter().cloned());
        if candidate.actions.len() > MAX_RECORDS {
            candidate.actions.drain(..candidate.actions.len() - MAX_RECORDS);
        }
        if candidate.terminals.len() > MAX_RECORDS {
            candidate.terminals.drain(..candidate.terminals.len() - MAX_RECORDS);
        }
        Some(candidate)
    }

    pub fn committed(&mut self, records: HistoryRecords) {
        // Lifecycle retries publish a frozen candidate. Acknowledge only the
        // records in it, including when resolving a late commit by readback.
        if self.staged_action.as_ref().is_some_and(|staged| {
            records.actions.iter().any(|entry| {
                entry.action.responsibility_id == staged.action.responsibility_id
                    && entry.request_id == staged.request_id
                    && entry.request_digest == staged.request_digest
                    && entry.accepted_at_ms == staged.accepted_at_ms
            })
        }) {
            self.staged_action = None;
        }
        if !self.staged_terminals.is_empty() {
            fn identity(proof: &StoredTerminal) -> (Uuid, u64, &str) {
                (proof.responsibility_id, proof.terminal.completed_at_ms, proof.terminal.state.as_str())
            }
            let published: HashSet<_> = records.terminals.iter().map(identity).collect();
            self.staged_terminals.retain(|proof| !published.contains(&identity(proof)));
        }
        self.replace_uncommitted_companion = false;
        self.committed = records;
    }
}

fn within_retention(timestamp: u64, now: u64) -> bool {
    now.saturating_sub(timestamp) < RETENTION_MS
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::heal::mrf_queue::management::{MrfManagementAction, MrfManagementActionRequest};

    #[test]
    fn only_the_committed_generation_exposes_receipts_and_terminal_evidence() {
        let owner = Uuid::new_v4();
        let id = Uuid::new_v4();
        let request_id = Uuid::new_v4();
        let action = MrfManagementActionRequest {
            responsibility_id: id,
            request_id,
            expected_revision: "c".repeat(64),
            actor: "operator".into(),
            action: MrfManagementAction::Refresh {
                expected_bucket_incarnation_id: None,
            },
        };
        let mut history = ManagementHistory {
            staged_action: Some(action.record(100).expect("encode request")),
            ..Default::default()
        };
        history.stage_terminal(id, "verified_absence", 101);
        assert!(history.receipt(id, request_id, 101).action.is_none());
        assert!(history.diagnostics(id, 101).terminal.is_none());
        let bytes = history.candidate(101).expect("candidate").encode(owner, 2).expect("encode");
        assert!(HistoryRecords::decode(&bytes, owner, 1).expect("old slot").is_none());
        let records = HistoryRecords::decode(&bytes, owner, 2)
            .expect("matching slot")
            .expect("records");
        let mut replayed = ManagementHistory::default();
        replayed.restore(Ok(Some(records)));
        assert_eq!(
            replayed.receipt(id, request_id, 102).action.expect("committed receipt").state,
            "refreshed"
        );
        assert_eq!(
            replayed.diagnostics(id, 102).terminal.expect("committed evidence").state,
            "verified_absence"
        );
        assert!(replayed.receipt(id, request_id, 100 + RETENTION_MS).action.is_none());
        let mut damaged = bytes.to_vec();
        damaged[0] ^= 1;
        assert!(HistoryRecords::decode(&damaged, owner, 2).is_err());
    }

    #[test]
    fn clock_rollback_and_repeated_proofs_preserve_unique_checkpoint_keys() {
        let owner = Uuid::new_v4();
        let id = Uuid::new_v4();
        let request = MrfManagementActionRequest {
            responsibility_id: id,
            request_id: Uuid::new_v4(),
            expected_revision: "a".repeat(64),
            actor: "operator".into(),
            action: MrfManagementAction::Refresh {
                expected_bucket_incarnation_id: None,
            },
        };
        let mut history = ManagementHistory {
            staged_action: Some(request.record(100).expect("first action")),
            ..Default::default()
        };
        history.stage_terminal(id, "verified_absence", 100);
        history.committed(history.candidate(100).expect("first checkpoint"));
        let expired = 100 + RETENTION_MS;
        assert!(history.find_action(id, request.request_id, expired).is_none());
        history.staged_action = Some(request.record(expired).expect("reused request ID"));
        history.stage_terminal(id, "scope_retired", expired);
        history.stage_terminal(id, "repair_evidence", 99);
        let bytes = history.candidate(99).expect("successor").encode(owner, 2).expect("encode");
        let records = HistoryRecords::decode(&bytes, owner, 2)
            .expect("unique keys")
            .expect("matching generation");
        assert_eq!(records.actions.len(), 1);
        assert_eq!(records.actions[0].accepted_at_ms, expired);
        assert_eq!(records.terminals.len(), 1);
        assert_eq!(records.terminals[0].terminal.state, "repair_evidence");
        history.committed(records);
        assert!(!history.has_staged_records());
    }

    #[test]
    fn readback_of_a_late_commit_removes_only_already_persisted_terminals() {
        let id = Uuid::new_v4();
        let next = Uuid::new_v4();
        let mut history = ManagementHistory::default();
        history.stage_terminal(id, "repair_evidence", 100);
        let committed = history.candidate(101).expect("staged history");
        history.stage_terminal(next, "scope_retired", 101);
        history.stage_terminal(id, "verified_absence", 102);
        history.restore(Err(SnapshotError::Conflict));
        assert!(!history.is_readable());
        assert!(history.candidate(101).is_none());
        history.restore(Ok(Some(committed)));
        assert_eq!(history.diagnostics(id, 102).terminal.expect("published proof").state, "repair_evidence");
        let successor = history.candidate(102).expect("next checkpoint");
        assert!(
            successor
                .terminals
                .iter()
                .any(|entry| entry.responsibility_id == id && entry.terminal.state == "verified_absence")
        );
        assert_eq!(
            successor
                .terminals
                .iter()
                .filter(|entry| entry.responsibility_id == id)
                .count(),
            1
        );
        assert!(successor.terminals.iter().any(|entry| entry.responsibility_id == next));
    }

    #[test]
    fn a_merged_admission_retains_only_one_canonical_task_per_responsibility() {
        let id = Uuid::new_v4();
        let mut history = ManagementHistory::default();
        for admission in ["accepted", "merged"] {
            history.record_attempt(
                id,
                MrfManagementAttempt {
                    task_id: Some(String::from("canonical-task")),
                    source: String::from("mrf"),
                    admission: admission.into(),
                    observed_at_ms: 100,
                    task_source: None,
                    task_status: None,
                },
            );
        }
        let report = history.diagnostics(id, 101);
        assert_eq!(report.attempts.len(), 1);
        assert_eq!(report.attempts[0].task_id.as_deref(), Some("canonical-task"));
        assert!(history.diagnostics(Uuid::new_v4(), 101).attempts.is_empty());
    }
}
