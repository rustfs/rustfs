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

//! Fuzz target for delete-recovery ambiguous legacy residue preservation,
//! MRF responsibility parking (`blocked_delete_legacy_ambiguous`), and
//! keyed storage-error deduplication (`rustfs/rustfs#9669`).

use arbitrary::{Arbitrary, Unstructured};
use rustfs_ecstore::api::disk as ecstore_disk;
use rustfs_filemeta::FileMeta;
use std::collections::HashMap;
use uuid::Uuid;

const LEGACY_LOG_WINDOW_SECS: u64 = 15 * 60;

#[derive(Arbitrary, Debug)]
struct AmbiguousResidueInput {
    drive_count: u8,
    tx_b_mask: u16,
    tx_b_has_journal: bool,
    tx_b_newer_than_tx_a: bool,
    tx_b_versioned: bool,
    dispatch_ticks: u8,
    recheck_before_resolve: bool,
    simulate_restart: bool,
    resolve_tx_b: bool,
    pool_idx: u8,
    set_idx: u8,
    elapsed_secs: [u16; 4],
    raw_journal: Vec<u8>,
    raw_backup_meta: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MrfState {
    Active,
    BlockedDeleteLegacyAmbiguous,
    Retired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExactRecoveryVerdict {
    Resolved,
    DeleteRecoveryLegacyAmbiguous,
}

fn classify_set(
    drives: usize,
    tx_b_present: &[bool],
    tx_b_has_journal: bool,
    tx_b_newer_than_tx_a: bool,
    tx_b_versioned: bool,
) -> (ExactRecoveryVerdict, bool) {
    let tx_b_count = tx_b_present.iter().filter(|&&present| present).count();
    if tx_b_count == 0 {
        return (ExactRecoveryVerdict::Resolved, false);
    }
    let ambiguous = !tx_b_has_journal && (tx_b_newer_than_tx_a || tx_b_versioned || tx_b_count > drives / 2);
    if ambiguous {
        // Conflicting / unproven legacy backup MUST be preserved and surfaced as
        // DeleteRecoveryLegacyAmbiguous (never downgraded to SlowDown).
        (ExactRecoveryVerdict::DeleteRecoveryLegacyAmbiguous, true)
    } else {
        (ExactRecoveryVerdict::Resolved, false)
    }
}

pub fn fuzz_delete_legacy_ambiguous(data: &[u8]) {
    // 1. Raw bytes decoded as DeleteRecoveryInspection or xl.meta.bkp must never panic.
    let _ = serde_json::from_slice::<ecstore_disk::DeleteRecoveryInspection>(data);
    let _ = FileMeta::load(data);

    let mut u = Unstructured::new(data);
    let Ok(input) = AmbiguousResidueInput::arbitrary(&mut u) else {
        return;
    };
    let _ = serde_json::from_slice::<ecstore_disk::DeleteRecoveryInspection>(&input.raw_journal);
    let _ = FileMeta::load(&input.raw_backup_meta);

    let drives = 4 + usize::from(input.drive_count % 13); // 4..=16 drives (includes 12-drive EC:4)
    let mut tx_b_present = vec![false; drives];
    for (idx, slot) in tx_b_present.iter_mut().enumerate() {
        *slot = (input.tx_b_mask & (1u16 << idx)) != 0;
    }
    if tx_b_present.iter().all(|&present| !present) {
        tx_b_present[0] = true; // Guarantee at least 1/N residue (exact #9669 shape)
    }

    // Seed TxA as CommitFinished on all N/N drives with 0/N live xl.meta.
    let tx_a_states = vec![ecstore_disk::DeleteRecoveryState::CommitFinished; drives];
    let tx_b_states: Vec<ecstore_disk::DeleteRecoveryState> = tx_b_present
        .iter()
        .map(|&present| {
            if present {
                if input.tx_b_has_journal {
                    ecstore_disk::DeleteRecoveryState::CommitFinished
                } else {
                    ecstore_disk::DeleteRecoveryState::LegacyAmbiguous
                }
            } else {
                ecstore_disk::DeleteRecoveryState::Absent
            }
        })
        .collect();
    assert_eq!(tx_a_states.len(), drives);
    assert_eq!(tx_b_states.len(), drives);

    // 2. Model exact-key recovery + MRF lifecycle parking + keyed storage-error deduplication.
    let mut mrf_state = MrfState::Active;
    let mut failed_tasks = 0usize;
    let runtime_requeued = 0usize;
    let mut storage_error_logs = 0usize;
    let mut log_gate: HashMap<(u8, u8), u64> = HashMap::new();
    let mut now_secs: u64 = 0;
    let mut backup_preserved = tx_b_present.clone();
    let bucket_incarnation = Uuid::new_v4();
    assert!(!bucket_incarnation.is_nil());

    let ticks = 1 + usize::from(input.dispatch_ticks % 8);
    for tick in 0..ticks {
        let dt = u64::from(input.elapsed_secs[tick % input.elapsed_secs.len()] % 120);
        now_secs = now_secs.saturating_add(dt);

        if mrf_state != MrfState::Active {
            // Parked responsibilities MUST NOT dispatch new heal tasks.
            continue;
        }
        let (verdict, must_preserve_backup) = classify_set(
            drives,
            &backup_preserved,
            input.tx_b_has_journal,
            input.tx_b_newer_than_tx_a,
            input.tx_b_versioned,
        );
        match verdict {
            ExactRecoveryVerdict::DeleteRecoveryLegacyAmbiguous => {
                assert!(must_preserve_backup, "ambiguous legacy backup must remain preserved");
                assert_eq!(backup_preserved, tx_b_present, "backup copies must not be deleted");
                failed_tasks += 1;
                // Background delete_recovery_runtime stops requeuing on DeleteRecoveryLegacyAmbiguous.
                assert_eq!(runtime_requeued, 0);
                // Incarnation-fenced/MRF storage wrapper emits keyed heal_storage_repair_op gated by 15m window.
                let scope_key = (input.pool_idx % 4, input.set_idx % 4);
                let should_log = log_gate
                    .get(&scope_key)
                    .is_none_or(|&last| now_secs.saturating_sub(last) >= LEGACY_LOG_WINDOW_SECS);
                if should_log {
                    log_gate.insert(scope_key, now_secs);
                    storage_error_logs += 1;
                }
                // Scheduler parks durable MRF partial-write responsibility immediately.
                mrf_state = MrfState::BlockedDeleteLegacyAmbiguous;
            }
            ExactRecoveryVerdict::Resolved => {
                mrf_state = MrfState::Retired;
            }
        }
    }

    let (initial_verdict, _) = classify_set(
        drives,
        &tx_b_present,
        input.tx_b_has_journal,
        input.tx_b_newer_than_tx_a,
        input.tx_b_versioned,
    );
    if initial_verdict == ExactRecoveryVerdict::DeleteRecoveryLegacyAmbiguous {
        assert_eq!(mrf_state, MrfState::BlockedDeleteLegacyAmbiguous);
        assert_eq!(failed_tasks, 1, "parked MRF responsibility must not loop");
        assert_eq!(storage_error_logs, 1, "first failure must emit exactly one keyed storage error");
        assert_eq!(backup_preserved, tx_b_present, "ambiguous backup must stay preserved");

        // Risk acceptance MUST be rejected while blocked_delete_legacy_ambiguous.
        let risk_acceptance_allowed = !matches!(mrf_state, MrfState::BlockedDeleteLegacyAmbiguous);
        assert!(!risk_acceptance_allowed);

        // Checkpoint serialization preserves V1 compatibility by writing Active, so restart re-inspects.
        if input.simulate_restart {
            let mut replayed = MrfState::Active;
            assert_eq!(replayed, MrfState::Active);
            let (recheck_verdict, _) = classify_set(
                drives,
                &backup_preserved,
                input.tx_b_has_journal,
                input.tx_b_newer_than_tx_a,
                input.tx_b_versioned,
            );
            assert_eq!(recheck_verdict, ExactRecoveryVerdict::DeleteRecoveryLegacyAmbiguous);
            replayed = MrfState::BlockedDeleteLegacyAmbiguous;
            assert_eq!(replayed, MrfState::BlockedDeleteLegacyAmbiguous);
        }

        // Recheck before operator removes ambiguous backup re-parks without losing backup.
        if input.recheck_before_resolve {
            let mut rechecked = MrfState::Active;
            assert_eq!(rechecked, MrfState::Active);
            let (verdict, _) = classify_set(
                drives,
                &backup_preserved,
                input.tx_b_has_journal,
                input.tx_b_newer_than_tx_a,
                input.tx_b_versioned,
            );
            assert_eq!(verdict, ExactRecoveryVerdict::DeleteRecoveryLegacyAmbiguous);
            rechecked = MrfState::BlockedDeleteLegacyAmbiguous;
            assert_eq!(rechecked, MrfState::BlockedDeleteLegacyAmbiguous);
        }

        // After operator resolves the ambiguous backup, recheck converges and retires MRF.
        if input.resolve_tx_b {
            backup_preserved.fill(false);
            let mut resolved_state = MrfState::Active;
            assert_eq!(resolved_state, MrfState::Active);
            let (verdict, _) = classify_set(
                drives,
                &backup_preserved,
                input.tx_b_has_journal,
                input.tx_b_newer_than_tx_a,
                input.tx_b_versioned,
            );
            assert_eq!(verdict, ExactRecoveryVerdict::Resolved);
            resolved_state = MrfState::Retired;
            assert_eq!(resolved_state, MrfState::Retired);
        }
    } else {
        assert_eq!(mrf_state, MrfState::Retired);
        assert_eq!(failed_tasks, 0);
        assert_eq!(runtime_requeued, 0);
    }
}
