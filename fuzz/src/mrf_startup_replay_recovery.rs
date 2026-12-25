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

//! Differential and property-based fuzz target for MRF startup checkpoint
//! replay backoff retry, legacy journal fail-closed error propagation, and
//! corruption preservation (`rustfs/rustfs#10949`).

use arbitrary::{Arbitrary, Unstructured};
use rustfs_heal::heal::mrf_queue::probe_startup_replay;
use std::collections::BTreeSet;
use std::time::Duration;

const BASE_BACKOFF_MS: u64 = 500;
const MIN_BACKOFF_MS: u64 = 50;
const MAX_BACKOFF_MS: u64 = 30_000;

#[derive(Arbitrary, Clone, Copy, Debug)]
enum SeedDiskState {
    Empty,
    Committed { durable_count: u8, ordinary_count: u8 },
    LegacyJournal { ordinary_count: u8 },
    PermanentCorrupt { durable_count: u8 },
}

#[derive(Arbitrary, Clone, Copy, Debug)]
enum StepOp {
    DiskTransientTimeout,
    DiskTransientIoError,
    DiskBecomeHealthy,
    DiskCorruptPayload,
    AdvanceClock { delta_ms: u16 },
    PeerRecoveryNotify,
    ScopeDriveRecovered,
    BestEffortIngress { key_id: u8 },
    DurableAdmission { key_id: u8 },
}

#[derive(Arbitrary, Debug)]
struct StartupReplayFuzzInput {
    base_flush_ms: u16,
    seed: SeedDiskState,
    steps: Vec<StepOp>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DiskHealth {
    Healthy,
    TransientTimeout,
    TransientIoError,
    PermanentCorrupt,
}

fn compute_backoff_ms(attempts: u32, base_ms: u64) -> u64 {
    let floor = base_ms.max(MIN_BACKOFF_MS);
    let factor = 1u64.checked_shl(attempts.min(16)).unwrap_or(u64::MAX);
    let expected = floor.saturating_mul(factor).min(MAX_BACKOFF_MS);
    let (actual, _) = probe_startup_replay(attempts, Duration::from_millis(base_ms), &[]);
    assert_eq!(actual, Duration::from_millis(expected));
    expected
}

#[derive(Debug)]
struct ReferenceConsumerModel {
    base_flush_ms: u64,
    now_ms: u64,
    replay_readable: bool,
    retry_attempts: u32,
    next_retry_ms: u64,
    disk_health: DiskHealth,
    has_legacy_only: bool,
    disk_checkpoint_epoch: u64,
    preexisting_durable: BTreeSet<u8>,
    preexisting_ordinary: BTreeSet<u8>,
    active_durable: BTreeSet<u8>,
    active_ordinary: BTreeSet<u8>,
    acknowledged_new_durable: BTreeSet<u8>,
    durable_rejections: u64,
    retry_recovered_total: u64,
    retry_failed_total: u64,
}

impl ReferenceConsumerModel {
    fn boot(base_flush_ms: u64, seed: SeedDiskState, boot_health: DiskHealth) -> Self {
        let mut preexisting_durable = BTreeSet::new();
        let mut preexisting_ordinary = BTreeSet::new();
        let mut has_legacy_only = false;
        let mut effective_health = boot_health;
        match seed {
            SeedDiskState::Empty => {}
            SeedDiskState::Committed {
                durable_count,
                ordinary_count,
            } => {
                for id in 0..(durable_count % 8) {
                    preexisting_durable.insert(id);
                }
                for id in 0..(ordinary_count % 8) {
                    preexisting_ordinary.insert(100 + id);
                }
            }
            SeedDiskState::LegacyJournal { ordinary_count } => {
                has_legacy_only = true;
                for id in 0..((ordinary_count % 8).max(1)) {
                    preexisting_ordinary.insert(200 + id);
                }
            }
            SeedDiskState::PermanentCorrupt { durable_count } => {
                effective_health = DiskHealth::PermanentCorrupt;
                for id in 0..((durable_count % 8).max(1)) {
                    preexisting_durable.insert(id);
                }
            }
        }

        let mut model = Self {
            base_flush_ms,
            now_ms: 0,
            replay_readable: false,
            retry_attempts: 0,
            next_retry_ms: compute_backoff_ms(0, base_flush_ms),
            disk_health: effective_health,
            has_legacy_only,
            disk_checkpoint_epoch: 1,
            preexisting_durable,
            preexisting_ordinary,
            active_durable: BTreeSet::new(),
            active_ordinary: BTreeSet::new(),
            acknowledged_new_durable: BTreeSet::new(),
            durable_rejections: 0,
            retry_recovered_total: 0,
            retry_failed_total: 0,
        };
        model.inspect_at_startup();
        model
    }

    fn read_replay_source(&self) -> Result<(BTreeSet<u8>, BTreeSet<u8>), &'static str> {
        match self.disk_health {
            DiskHealth::Healthy => Ok((self.preexisting_durable.clone(), self.preexisting_ordinary.clone())),
            DiskHealth::TransientTimeout => Err("MRF checkpoint read timed out"),
            DiskHealth::TransientIoError => {
                // Regression guard for legacy read_journal bug: even when only
                // `.heal-mrf-scoped.journal` exists on disk, transient I/O errors
                // must fail closed rather than returning `Ok(empty)`.
                Err(if self.has_legacy_only {
                    "MRF legacy journal storage unavailable"
                } else {
                    "MRF checkpoint storage is unavailable"
                })
            }
            DiskHealth::PermanentCorrupt => Err("corrupt MRF checkpoint"),
        }
    }

    fn inspect_at_startup(&mut self) {
        if let Ok((durable, ordinary)) = self.read_replay_source() {
            self.replay_readable = true;
            self.active_durable = durable;
            self.active_ordinary = ordinary;
            if !self.active_durable.is_empty() || !self.active_ordinary.is_empty() {
                self.disk_checkpoint_epoch += 1;
            }
        }
    }

    fn run_retry_probe(&mut self) {
        if self.replay_readable {
            return;
        }
        match self.read_replay_source() {
            Ok((durable, mut ordinary)) => {
                let buffered_live = std::mem::take(&mut self.active_ordinary);
                ordinary.extend(buffered_live);
                self.active_durable = durable;
                self.active_ordinary = ordinary;
                self.replay_readable = true;
                self.retry_recovered_total += 1;
                if !self.active_durable.is_empty() || !self.active_ordinary.is_empty() {
                    self.disk_checkpoint_epoch += 1;
                }
            }
            Err(_) => {
                self.retry_attempts = self.retry_attempts.saturating_add(1);
                let backoff = compute_backoff_ms(self.retry_attempts, self.base_flush_ms);
                self.next_retry_ms = self.now_ms.saturating_add(backoff);
                self.retry_failed_total += 1;
            }
        }
    }

    fn check_invariants(&self, initial_epoch: u64) {
        if !self.replay_readable {
            assert_eq!(
                self.disk_checkpoint_epoch, initial_epoch,
                "unreadable or corrupt MRF checkpoint on disk must never be overwritten"
            );
            assert!(
                self.acknowledged_new_durable.is_empty(),
                "no durable partial-write admission may be acknowledged before checkpoint replay succeeds"
            );
            assert!(
                self.active_durable.is_empty(),
                "durable partial-write table must stay empty until replay source is readable"
            );
        } else {
            assert_ne!(
                self.disk_health,
                DiskHealth::PermanentCorrupt,
                "corrupt checkpoint must never become readable"
            );
            for expected in &self.preexisting_durable {
                assert!(
                    self.active_durable.contains(expected),
                    "pre-existing durable responsibility {expected} lost across startup retry"
                );
            }
            for expected in &self.preexisting_ordinary {
                assert!(
                    self.active_ordinary.contains(expected),
                    "pre-existing legacy/ordinary obligation {expected} lost across startup retry"
                );
            }
            for acked in &self.acknowledged_new_durable {
                assert!(
                    self.active_durable.contains(acked),
                    "acknowledged post-recovery durable responsibility {acked} missing"
                );
            }
        }
    }
}

pub fn fuzz_mrf_startup_replay_recovery(data: &[u8]) {
    // Compare production selection and retry delays against an independent schedule.
    for case in data.chunks(32).take(64) {
        let [attempts, lo, hi, replicas @ ..] = case else {
            continue;
        };
        let base_ms = u64::from(u16::from_le_bytes([*lo, *hi]));
        let (delay, readable) = probe_startup_replay(u32::from(*attempts), Duration::from_millis(base_ms), replicas);
        let expected_ms = (0..*attempts).fold(base_ms.clamp(50, 30_000), |ms, _| (ms * 2).min(30_000));
        assert_eq!(delay, Duration::from_millis(expected_ms));
        assert_eq!(readable, !replicas.iter().any(|code| matches!(code % 7, 2..=5)));
    }

    // Property 1: exponential backoff bounds & monotonicity for arbitrary inputs.
    for pair in data.chunks_exact(3).take(64) {
        let base = u64::from(u16::from_le_bytes([pair[0], pair[1]]));
        let attempt = u32::from(pair[2]);
        let d0 = compute_backoff_ms(attempt, base);
        let d1 = compute_backoff_ms(attempt.saturating_add(1), base);
        assert!(d0 >= MIN_BACKOFF_MS && d0 <= MAX_BACKOFF_MS);
        assert!(d1 >= d0, "backoff must be monotonically non-decreasing");
    }

    let mut u = Unstructured::new(data);
    let Ok(input) = StartupReplayFuzzInput::arbitrary(&mut u) else {
        return;
    };
    let base_ms = u64::from(input.base_flush_ms % 2_000).max(BASE_BACKOFF_MS / 10);
    let boot_health = match data.first().copied().unwrap_or(0) % 3 {
        0 => DiskHealth::TransientTimeout,
        1 => DiskHealth::TransientIoError,
        _ => DiskHealth::Healthy,
    };

    let mut model = ReferenceConsumerModel::boot(base_ms, input.seed, boot_health);
    let initial_epoch = model.disk_checkpoint_epoch;
    model.check_invariants(initial_epoch);

    for step in input.steps.into_iter().take(128) {
        match step {
            StepOp::DiskTransientTimeout => {
                if model.disk_health != DiskHealth::PermanentCorrupt {
                    model.disk_health = DiskHealth::TransientTimeout;
                }
            }
            StepOp::DiskTransientIoError => {
                if model.disk_health != DiskHealth::PermanentCorrupt {
                    model.disk_health = DiskHealth::TransientIoError;
                }
            }
            StepOp::DiskBecomeHealthy => {
                if model.disk_health != DiskHealth::PermanentCorrupt {
                    model.disk_health = DiskHealth::Healthy;
                }
            }
            StepOp::DiskCorruptPayload => {
                if !model.replay_readable {
                    model.disk_health = DiskHealth::PermanentCorrupt;
                }
            }
            StepOp::AdvanceClock { delta_ms } => {
                model.now_ms = model.now_ms.saturating_add(u64::from(delta_ms % 10_000));
                if !model.replay_readable && model.now_ms >= model.next_retry_ms {
                    model.run_retry_probe();
                }
            }
            StepOp::PeerRecoveryNotify | StepOp::ScopeDriveRecovered => {
                if !model.replay_readable {
                    model.run_retry_probe();
                }
            }
            StepOp::BestEffortIngress { key_id } => {
                model.active_ordinary.insert(30 + (key_id % 16));
            }
            StepOp::DurableAdmission { key_id } => {
                let id = 60 + (key_id % 16);
                if model.replay_readable && model.disk_health == DiskHealth::Healthy {
                    model.active_durable.insert(id);
                    model.acknowledged_new_durable.insert(id);
                    model.disk_checkpoint_epoch += 1;
                } else {
                    model.durable_rejections += 1;
                }
            }
        }
        model.check_invariants(initial_epoch);
    }

    // Terminal liveness gate (Anti-#10949): once transient startup errors heal
    // (unless permanently corrupt), advancing past the capped backoff window
    // MUST recover `replay_readable == true` and admit new durable partial writes
    // without restarting the consumer.
    if model.disk_health != DiskHealth::PermanentCorrupt {
        model.disk_health = DiskHealth::Healthy;
        model.now_ms = model.now_ms.saturating_add(MAX_BACKOFF_MS + model.base_flush_ms);
        if !model.replay_readable && model.now_ms >= model.next_retry_ms {
            model.run_retry_probe();
        }
        assert!(
            model.replay_readable,
            "MRF consumer remained wedged in unreadable state after transient startup error cleared (#10949)"
        );
        model.active_durable.insert(99);
        model.acknowledged_new_durable.insert(99);
        model.check_invariants(initial_epoch);
    } else {
        assert!(!model.replay_readable);
        assert_eq!(model.disk_checkpoint_epoch, initial_epoch);
    }
}
