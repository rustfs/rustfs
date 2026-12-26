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

//! Durable operational accounting for scanner pauses and bounded catch-up.
//!
//! This ledger is replicated outside the authoritative data-usage publication
//! path so it can advance while that path is fenced by data movement. It never
//! grants publication admission; scanner usage still passes the storage-owned
//! movement epoch and final publication fences.

use super::ScannerCycleOutcome;
use crate::data_usage_define::DataUsageCacheRevision;
use crate::storage_api::ScannerStorage;
use crate::storage_api::owner::ObjectIO as _;
use crate::storage_api::owner::{
    MAX_SCANNER_PAUSE_BACKLOG_BYTES, ScannerPauseBacklogRetirementError, ScannerPauseBacklogRetirementPlan,
    ScannerPauseBacklogRetirementReplica, register_scanner_maintenance_change_hook,
    register_scanner_pause_backlog_retirement_planner,
};
use crate::{BUCKET_META_PREFIX, ECStore, EcstoreError, RUSTFS_META_BUCKET, ScannerObjectOptions, SetDisks};
use futures::stream::{self, StreamExt as _};
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, LazyLock, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncReadExt;

const SCANNER_PAUSE_BACKLOG_SCHEMA_VERSION: u16 = 1;
const SCANNER_PAUSE_BACKLOG_REPLICA_SCHEMA_VERSION: u16 = 1;
const SCANNER_PAUSE_BACKLOG_OBJECT: &str = ".scanner-pause-backlog.json";
/// No commit survives; the selector rolled forward to the newest stable ledger.
const SCANNER_PAUSE_BACKLOG_ROLLED_FORWARD: &str = "rolled_forward_partial_commit";
const SCANNER_PAUSE_REFRESH_INTERVAL_SECONDS: u64 = 5 * 60;
const SCANNER_CATCH_UP_MIN_INTERVAL_SECONDS: u64 = 5 * 60;
const SCANNER_CATCH_UP_WINDOW_SECONDS: u64 = 60 * 60;
const SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW: u32 = 4;
const SCANNER_CATCH_UP_FAILURE_LIMIT: u32 = 5;
const SCANNER_CATCH_UP_EXHAUSTED_PROBE_SECONDS: u64 = 60 * 60;
const SCANNER_PAUSE_DURATION_ALERT_SECONDS: u64 = 24 * 60 * 60;
const SCANNER_PAUSE_DEFERRED_CYCLES_ALERT: u64 = 3;
const SCANNER_PAUSE_BACKLOG_ITEMS_ALERT: u64 = 10_000;

const METRIC_SCANNER_PAUSE_BACKLOG_PHASE: &str = "rustfs_scanner_pause_backlog_phase";
const METRIC_SCANNER_PAUSE_BACKLOG_PAUSE_DURATION_SECONDS: &str = "rustfs_scanner_pause_backlog_pause_duration_seconds";
const METRIC_SCANNER_PAUSE_BACKLOG_PENDING_WORK_ITEMS: &str = "rustfs_scanner_pause_backlog_pending_work_items";
const METRIC_SCANNER_PAUSE_BACKLOG_CONSECUTIVE_FAILURES: &str = "rustfs_scanner_pause_backlog_consecutive_failures";
const METRIC_SCANNER_PAUSE_BACKLOG_RATE_LIMITED: &str = "rustfs_scanner_pause_backlog_rate_limited";
const METRIC_SCANNER_PAUSE_BACKLOG_RETRY_EXHAUSTED: &str = "rustfs_scanner_pause_backlog_retry_exhausted";
const METRIC_SCANNER_PAUSE_BACKLOG_ALERTING: &str = "rustfs_scanner_pause_backlog_alerting";
const METRIC_SCANNER_PAUSE_BACKLOG_REPLICA_DEGRADED: &str = "rustfs_scanner_pause_backlog_replica_degraded";

static SCANNER_PAUSE_BACKLOG_PATH: LazyLock<String> =
    LazyLock::new(|| format!("{BUCKET_META_PREFIX}/{SCANNER_PAUSE_BACKLOG_OBJECT}"));
static SCANNER_PAUSE_BACKLOG_RUNTIME_ERROR: LazyLock<RwLock<Option<String>>> = LazyLock::new(|| RwLock::new(None));

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScannerPauseBacklogPhase {
    #[default]
    Idle,
    Paused,
    CatchingUp,
    RetryExhausted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScannerPauseBacklogAlertReason {
    PauseDurationThreshold,
    DeferredCyclesThreshold,
    BacklogItemsThreshold,
    RetryBudgetExhausted,
    CounterExhausted,
    ReplicaDegraded,
    PersistenceUnavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ScannerPauseBacklogThresholds {
    pub pause_duration_seconds: u64,
    pub deferred_cycles: u64,
    pub backlog_work_items: u64,
    pub catch_up_min_interval_seconds: u64,
    pub catch_up_window_seconds: u64,
    pub catch_up_max_attempts_per_window: u32,
    pub catch_up_failure_limit: u32,
    pub retry_exhausted_probe_seconds: u64,
}

impl Default for ScannerPauseBacklogThresholds {
    fn default() -> Self {
        Self {
            pause_duration_seconds: SCANNER_PAUSE_DURATION_ALERT_SECONDS,
            deferred_cycles: SCANNER_PAUSE_DEFERRED_CYCLES_ALERT,
            backlog_work_items: SCANNER_PAUSE_BACKLOG_ITEMS_ALERT,
            catch_up_min_interval_seconds: SCANNER_CATCH_UP_MIN_INTERVAL_SECONDS,
            catch_up_window_seconds: SCANNER_CATCH_UP_WINDOW_SECONDS,
            catch_up_max_attempts_per_window: SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW,
            catch_up_failure_limit: SCANNER_CATCH_UP_FAILURE_LIMIT,
            retry_exhausted_probe_seconds: SCANNER_CATCH_UP_EXHAUSTED_PROBE_SECONDS,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ScannerPauseBacklogStatus {
    pub path: String,
    pub persistence_state: String,
    pub durable: bool,
    pub schema_version: u16,
    pub generation: u64,
    pub writer_epoch: u64,
    pub phase: ScannerPauseBacklogPhase,
    pub movement_generation: u64,
    pub movement_work_items: u64,
    pub pause_started_at_unix_secs: u64,
    pub pause_ended_at_unix_secs: u64,
    pub pause_duration_seconds: u64,
    pub last_updated_at_unix_secs: u64,
    pub deferred_cycles: u64,
    pub pending_full_scan: bool,
    pub dirty_usage_buckets: u64,
    pub discovered_expiry_items: u64,
    pub discovered_transition_items: u64,
    pub pending_work_items: u64,
    pub catch_up_attempts: u64,
    pub consecutive_failures: u32,
    pub attempts_in_current_window: u32,
    pub current_window_started_at_unix_secs: u64,
    pub last_attempt_at_unix_secs: u64,
    pub next_attempt_at_unix_secs: u64,
    pub rate_limited: bool,
    pub retry_exhausted: bool,
    pub replica_count: usize,
    pub healthy_replicas: usize,
    pub stale_or_unavailable_replicas: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replica_diagnostics: Option<Vec<ScannerPauseBacklogReplicaStatus>>,
    pub alerting: bool,
    pub alert_reasons: Vec<ScannerPauseBacklogAlertReason>,
    pub thresholds: ScannerPauseBacklogThresholds,
    pub error: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScannerPauseBacklogReplicaStatusState {
    Missing,
    Valid,
    Invalid,
    FutureSchema,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ScannerPauseBacklogReplicaStatus {
    pub pool_index: usize,
    pub set_index: usize,
    pub state: ScannerPauseBacklogReplicaStatusState,
    pub revision: Option<String>,
    pub stable_generation: Option<u64>,
    pub stable_writer_epoch: Option<u64>,
    pub committed_generation: Option<u64>,
    pub committed_writer_epoch: Option<u64>,
    pub committed_replica_count: Option<usize>,
    pub committed_replicas: Option<Vec<ScannerPauseBacklogReplicaId>>,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct ScannerPauseBacklogLedger {
    schema_version: u16,
    generation: u64,
    writer_epoch: u64,
    phase: ScannerPauseBacklogPhase,
    movement_generation: u64,
    movement_work_items: u64,
    pause_started_at_unix_secs: u64,
    pause_ended_at_unix_secs: u64,
    last_updated_at_unix_secs: u64,
    deferred_cycles: u64,
    pending_full_scan: bool,
    dirty_usage_buckets: u64,
    discovered_expiry_items: u64,
    discovered_transition_items: u64,
    catch_up_attempts: u64,
    consecutive_failures: u32,
    current_window_started_at_unix_secs: u64,
    attempts_in_current_window: u32,
    last_attempt_at_unix_secs: u64,
    next_attempt_at_unix_secs: u64,
    current_attempt_serial: u64,
    last_finished_attempt_serial: u64,
    counter_exhausted: bool,
}

impl Default for ScannerPauseBacklogLedger {
    fn default() -> Self {
        Self {
            schema_version: SCANNER_PAUSE_BACKLOG_SCHEMA_VERSION,
            generation: 0,
            writer_epoch: 0,
            phase: ScannerPauseBacklogPhase::Idle,
            movement_generation: 0,
            movement_work_items: 0,
            pause_started_at_unix_secs: 0,
            pause_ended_at_unix_secs: 0,
            last_updated_at_unix_secs: 0,
            deferred_cycles: 0,
            pending_full_scan: false,
            dirty_usage_buckets: 0,
            discovered_expiry_items: 0,
            discovered_transition_items: 0,
            catch_up_attempts: 0,
            consecutive_failures: 0,
            current_window_started_at_unix_secs: 0,
            attempts_in_current_window: 0,
            last_attempt_at_unix_secs: 0,
            next_attempt_at_unix_secs: 0,
            current_attempt_serial: 0,
            last_finished_attempt_serial: 0,
            counter_exhausted: false,
        }
    }
}

impl ScannerPauseBacklogLedger {
    fn validate(&self) -> Result<(), String> {
        if self.schema_version != SCANNER_PAUSE_BACKLOG_SCHEMA_VERSION {
            return Err(format!("unsupported scanner pause backlog schema {}", self.schema_version));
        }
        if self.generation == 0 || self.writer_epoch == 0 || self.last_updated_at_unix_secs == 0 {
            return Err("scanner pause backlog has an invalid durable fence".to_string());
        }
        if self.last_finished_attempt_serial > self.current_attempt_serial {
            return Err("scanner pause backlog finished attempt exceeds the current attempt".to_string());
        }
        if self.attempts_in_current_window > SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW {
            return Err("scanner pause backlog rate window exceeds its attempt limit".to_string());
        }
        if self.phase != ScannerPauseBacklogPhase::Idle && self.last_attempt_at_unix_secs > self.next_attempt_at_unix_secs {
            return Err("scanner pause backlog next attempt precedes its last attempt".to_string());
        }
        if self.phase == ScannerPauseBacklogPhase::Paused && !self.pending_full_scan {
            return Err("scanner pause backlog lost its required post-pause scan".to_string());
        }
        if self.phase == ScannerPauseBacklogPhase::Paused && self.pause_started_at_unix_secs == 0 {
            return Err("scanner pause backlog has no pause start time".to_string());
        }
        if matches!(
            self.phase,
            ScannerPauseBacklogPhase::CatchingUp | ScannerPauseBacklogPhase::RetryExhausted
        ) && (self.pause_started_at_unix_secs == 0 || self.pause_ended_at_unix_secs == 0)
        {
            return Err("scanner pause backlog has incomplete catch-up timestamps".to_string());
        }
        if self.pause_ended_at_unix_secs != 0 && self.pause_ended_at_unix_secs < self.pause_started_at_unix_secs {
            return Err("scanner pause backlog ends before its pause start".to_string());
        }
        if self.phase == ScannerPauseBacklogPhase::Idle && self.pending_full_scan {
            return Err("idle scanner pause backlog still requires a full scan".to_string());
        }
        Ok(())
    }

    fn pending_work_items(&self) -> u64 {
        (if self.pending_full_scan { 1_u64 } else { 0 })
            .saturating_add(self.dirty_usage_buckets)
            .saturating_add(self.discovered_expiry_items)
            .saturating_add(self.discovered_transition_items)
    }

    fn pause_duration_seconds(&self, now: u64) -> u64 {
        if self.pause_started_at_unix_secs == 0 {
            return 0;
        }
        let end = if self.phase == ScannerPauseBacklogPhase::Paused {
            now
        } else {
            self.pause_ended_at_unix_secs
        };
        end.saturating_sub(self.pause_started_at_unix_secs)
    }

    fn has_unfinished_attempt(&self) -> bool {
        self.current_attempt_serial > self.last_finished_attempt_serial
    }

    fn rate_limit_floor(&self) -> u64 {
        let mut floor = self.next_attempt_at_unix_secs;
        if self.last_attempt_at_unix_secs > 0 {
            floor = floor.max(
                self.last_attempt_at_unix_secs
                    .saturating_add(SCANNER_CATCH_UP_MIN_INTERVAL_SECONDS),
            );
        }
        if self.current_window_started_at_unix_secs > 0
            && self.attempts_in_current_window >= SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW
        {
            floor = floor.max(
                self.current_window_started_at_unix_secs
                    .saturating_add(SCANNER_CATCH_UP_WINDOW_SECONDS),
            );
        }
        floor
    }

    fn claim_writer(&mut self, now: u64) -> Result<(), String> {
        if self.has_unfinished_attempt() {
            self.last_finished_attempt_serial = self.current_attempt_serial;
            if matches!(
                self.phase,
                ScannerPauseBacklogPhase::CatchingUp | ScannerPauseBacklogPhase::RetryExhausted
            ) {
                increment_u32(&mut self.consecutive_failures, &mut self.counter_exhausted);
                self.exhaust_retry_budget(now);
            }
        }
        self.writer_epoch = self
            .writer_epoch
            .checked_add(1)
            .ok_or_else(|| "scanner pause backlog writer epoch is exhausted".to_string())?;
        Ok(())
    }

    fn apply_observation(&mut self, observation: ScannerPauseBacklogObservation) {
        if !observation.paused
            && observation.movement_generation != 0
            && observation.movement_generation != self.movement_generation
        {
            self.apply_observation(ScannerPauseBacklogObservation {
                paused: true,
                pause_started_at_unix_secs: observation.now_unix_secs,
                ..observation
            });
            self.apply_observation(observation);
            return;
        }
        if !observation.paused && self.phase == ScannerPauseBacklogPhase::Idle {
            self.movement_generation = observation.movement_generation;
            self.movement_work_items = 0;
            return;
        }
        self.movement_work_items = observation.movement_work_items;
        self.dirty_usage_buckets = observation.dirty_usage_buckets;
        self.discovered_expiry_items = observation.discovered_expiry_items;
        self.discovered_transition_items = observation.discovered_transition_items;

        if observation.paused {
            let new_pause =
                self.phase != ScannerPauseBacklogPhase::Paused || self.movement_generation != observation.movement_generation;
            if new_pause {
                increment_u64(&mut self.deferred_cycles, &mut self.counter_exhausted);
                self.pause_started_at_unix_secs = if observation.pause_started_at_unix_secs == 0 {
                    observation.now_unix_secs
                } else {
                    observation.pause_started_at_unix_secs
                };
                self.pause_ended_at_unix_secs = 0;
                self.consecutive_failures = 0;
            } else if observation.pause_started_at_unix_secs > 0 {
                self.pause_started_at_unix_secs = self.pause_started_at_unix_secs.min(observation.pause_started_at_unix_secs);
            }
            self.phase = ScannerPauseBacklogPhase::Paused;
            self.movement_generation = observation.movement_generation;
            self.pending_full_scan = true;
            self.next_attempt_at_unix_secs = self.rate_limit_floor();
            return;
        }

        self.movement_generation = observation.movement_generation;
        if self.phase == ScannerPauseBacklogPhase::Paused {
            self.phase = ScannerPauseBacklogPhase::CatchingUp;
            self.pause_ended_at_unix_secs = observation.now_unix_secs.max(self.pause_started_at_unix_secs);
            self.pending_full_scan = true;
            self.consecutive_failures = 0;
            self.next_attempt_at_unix_secs = self.next_attempt_at_unix_secs.max(observation.now_unix_secs);
        } else if matches!(
            self.phase,
            ScannerPauseBacklogPhase::CatchingUp | ScannerPauseBacklogPhase::RetryExhausted
        ) && !self.pending_full_scan
            && self.pending_work_items() == 0
        {
            self.phase = ScannerPauseBacklogPhase::Idle;
            self.deferred_cycles = 0;
            self.consecutive_failures = 0;
            self.next_attempt_at_unix_secs = 0;
        }
    }

    fn begin_attempt(&mut self, now: u64) -> ScannerPauseBacklogAttemptDecision {
        if !matches!(
            self.phase,
            ScannerPauseBacklogPhase::CatchingUp | ScannerPauseBacklogPhase::RetryExhausted
        ) {
            return ScannerPauseBacklogAttemptDecision::Untracked;
        }
        if !self.pending_full_scan && self.pending_work_items() == 0 {
            self.next_attempt_at_unix_secs = now.saturating_add(SCANNER_PAUSE_REFRESH_INTERVAL_SECONDS);
            return ScannerPauseBacklogAttemptDecision::RateLimited;
        }
        if self.has_unfinished_attempt() || now < self.next_attempt_at_unix_secs {
            return ScannerPauseBacklogAttemptDecision::RateLimited;
        }

        if self.phase == ScannerPauseBacklogPhase::CatchingUp {
            let window_end = self
                .current_window_started_at_unix_secs
                .saturating_add(SCANNER_CATCH_UP_WINDOW_SECONDS);
            if self.current_window_started_at_unix_secs == 0 || now >= window_end {
                self.current_window_started_at_unix_secs = now;
                self.attempts_in_current_window = 0;
            }
            if self.attempts_in_current_window >= SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW {
                self.next_attempt_at_unix_secs = self
                    .current_window_started_at_unix_secs
                    .saturating_add(SCANNER_CATCH_UP_WINDOW_SECONDS);
                return ScannerPauseBacklogAttemptDecision::RateLimited;
            }
        }

        let Some(serial) = self.current_attempt_serial.checked_add(1) else {
            self.counter_exhausted = true;
            self.phase = ScannerPauseBacklogPhase::RetryExhausted;
            self.next_attempt_at_unix_secs = now.saturating_add(SCANNER_CATCH_UP_EXHAUSTED_PROBE_SECONDS);
            return ScannerPauseBacklogAttemptDecision::RateLimited;
        };
        self.current_attempt_serial = serial;
        increment_u64(&mut self.catch_up_attempts, &mut self.counter_exhausted);
        self.last_attempt_at_unix_secs = now;

        if self.phase == ScannerPauseBacklogPhase::CatchingUp {
            increment_u32(&mut self.attempts_in_current_window, &mut self.counter_exhausted);
            self.next_attempt_at_unix_secs = if self.attempts_in_current_window >= SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW {
                self.current_window_started_at_unix_secs
                    .saturating_add(SCANNER_CATCH_UP_WINDOW_SECONDS)
            } else {
                now.saturating_add(SCANNER_CATCH_UP_MIN_INTERVAL_SECONDS)
            };
        } else {
            self.next_attempt_at_unix_secs = now.saturating_add(SCANNER_CATCH_UP_EXHAUSTED_PROBE_SECONDS);
        }
        self.exhaust_retry_budget(now);

        ScannerPauseBacklogAttemptDecision::Tracked(serial)
    }

    fn blocks_usage_bootstrap_rebuild(&self) -> bool {
        match self.phase {
            ScannerPauseBacklogPhase::Idle => false,
            ScannerPauseBacklogPhase::Paused => true,
            ScannerPauseBacklogPhase::CatchingUp | ScannerPauseBacklogPhase::RetryExhausted => {
                self.pending_full_scan || self.pending_work_items() != 0 || self.has_unfinished_attempt()
            }
        }
    }

    fn begin_usage_bootstrap_rebuild_attempt(&mut self, now: u64) -> ScannerPauseBacklogAttemptDecision {
        if !self.blocks_usage_bootstrap_rebuild() {
            return ScannerPauseBacklogAttemptDecision::Untracked;
        }
        self.begin_attempt(now)
    }

    fn finish_attempt(
        &mut self,
        serial: u64,
        outcome: ScannerPauseBacklogCycleOutcome,
        observation: ScannerPauseBacklogObservation,
    ) {
        if serial == 0 || serial != self.current_attempt_serial || serial <= self.last_finished_attempt_serial {
            return;
        }
        let movement_generation_advanced =
            observation.movement_generation != 0 && observation.movement_generation != self.movement_generation;
        let retry_exhausted_probe = self.phase == ScannerPauseBacklogPhase::RetryExhausted;
        let successful_probe = matches!(
            outcome,
            ScannerPauseBacklogCycleOutcome::Completed
                | ScannerPauseBacklogCycleOutcome::PendingMaintenance
                | ScannerPauseBacklogCycleOutcome::Progressed
        );
        let scheduled_retry_at = self.rate_limit_floor();
        let attempt_retry_at = if movement_generation_advanced || outcome == ScannerPauseBacklogCycleOutcome::DataMovementDeferred
        {
            scheduled_retry_at.max(
                observation
                    .now_unix_secs
                    .saturating_add(SCANNER_CATCH_UP_MIN_INTERVAL_SECONDS),
            )
        } else {
            scheduled_retry_at
        };
        self.last_finished_attempt_serial = serial;
        self.observe_cycle_outcome(outcome, observation);
        let recovered_probe = retry_exhausted_probe && successful_probe && !self.counter_exhausted;
        if self.phase == ScannerPauseBacklogPhase::Paused {
            if recovered_probe {
                self.consecutive_failures = 0;
                self.current_window_started_at_unix_secs = observation.now_unix_secs;
                self.attempts_in_current_window = 0;
                self.next_attempt_at_unix_secs = observation
                    .now_unix_secs
                    .saturating_add(SCANNER_CATCH_UP_MIN_INTERVAL_SECONDS);
            } else {
                self.next_attempt_at_unix_secs = self.next_attempt_at_unix_secs.max(attempt_retry_at);
            }
            return;
        }

        match outcome {
            ScannerPauseBacklogCycleOutcome::Completed => {
                self.consecutive_failures = 0;
                if movement_generation_advanced {
                    self.phase = ScannerPauseBacklogPhase::CatchingUp;
                    self.pending_full_scan = true;
                } else {
                    self.pending_full_scan = false;
                    if self.pending_work_items() == 0 {
                        self.phase = ScannerPauseBacklogPhase::Idle;
                        self.deferred_cycles = 0;
                        self.next_attempt_at_unix_secs = 0;
                    } else {
                        self.phase = ScannerPauseBacklogPhase::CatchingUp;
                        self.next_attempt_at_unix_secs = observation
                            .now_unix_secs
                            .saturating_add(SCANNER_PAUSE_REFRESH_INTERVAL_SECONDS);
                    }
                }
            }
            ScannerPauseBacklogCycleOutcome::Progressed => {
                self.consecutive_failures = 0;
                self.phase = ScannerPauseBacklogPhase::CatchingUp;
            }
            ScannerPauseBacklogCycleOutcome::PendingMaintenance => {
                self.consecutive_failures = 0;
                self.phase = ScannerPauseBacklogPhase::CatchingUp;
                self.pending_full_scan = true;
            }
            ScannerPauseBacklogCycleOutcome::DataMovementDeferred => {}
            ScannerPauseBacklogCycleOutcome::RetryableFailure => {
                increment_u32(&mut self.consecutive_failures, &mut self.counter_exhausted);
                self.exhaust_retry_budget(observation.now_unix_secs);
            }
        }
        if retry_exhausted_probe && !recovered_probe {
            self.phase = ScannerPauseBacklogPhase::RetryExhausted;
        }
        if self.phase != ScannerPauseBacklogPhase::Idle {
            if recovered_probe {
                self.current_window_started_at_unix_secs = observation.now_unix_secs;
                self.attempts_in_current_window = 0;
                self.next_attempt_at_unix_secs = observation
                    .now_unix_secs
                    .saturating_add(SCANNER_CATCH_UP_MIN_INTERVAL_SECONDS);
            } else {
                self.next_attempt_at_unix_secs = self.next_attempt_at_unix_secs.max(attempt_retry_at);
            }
        }
    }

    fn observe_cycle_outcome(&mut self, outcome: ScannerPauseBacklogCycleOutcome, observation: ScannerPauseBacklogObservation) {
        if outcome == ScannerPauseBacklogCycleOutcome::DataMovementDeferred && !observation.paused {
            self.apply_observation(ScannerPauseBacklogObservation {
                paused: true,
                pause_started_at_unix_secs: observation.now_unix_secs,
                ..observation
            });
        }
        self.apply_observation(observation);
    }

    fn exhaust_retry_budget(&mut self, now: u64) {
        if self.counter_exhausted || self.consecutive_failures >= SCANNER_CATCH_UP_FAILURE_LIMIT {
            self.phase = ScannerPauseBacklogPhase::RetryExhausted;
            self.next_attempt_at_unix_secs = now.saturating_add(SCANNER_CATCH_UP_EXHAUSTED_PROBE_SECONDS);
        }
    }

    fn alert_reasons(
        &self,
        now: u64,
        replica_degraded: bool,
        persistence_unavailable: bool,
    ) -> Vec<ScannerPauseBacklogAlertReason> {
        let mut reasons = Vec::new();
        if self.phase != ScannerPauseBacklogPhase::Idle
            && self.pause_duration_seconds(now) >= SCANNER_PAUSE_DURATION_ALERT_SECONDS
        {
            reasons.push(ScannerPauseBacklogAlertReason::PauseDurationThreshold);
        }
        if self.phase != ScannerPauseBacklogPhase::Idle && self.deferred_cycles >= SCANNER_PAUSE_DEFERRED_CYCLES_ALERT {
            reasons.push(ScannerPauseBacklogAlertReason::DeferredCyclesThreshold);
        }
        if self.pending_work_items() >= SCANNER_PAUSE_BACKLOG_ITEMS_ALERT {
            reasons.push(ScannerPauseBacklogAlertReason::BacklogItemsThreshold);
        }
        if self.phase == ScannerPauseBacklogPhase::RetryExhausted {
            reasons.push(ScannerPauseBacklogAlertReason::RetryBudgetExhausted);
        }
        if self.counter_exhausted {
            reasons.push(ScannerPauseBacklogAlertReason::CounterExhausted);
        }
        if replica_degraded {
            reasons.push(ScannerPauseBacklogAlertReason::ReplicaDegraded);
        }
        if persistence_unavailable {
            reasons.push(ScannerPauseBacklogAlertReason::PersistenceUnavailable);
        }
        reasons
    }
}

fn increment_u64(value: &mut u64, exhausted: &mut bool) {
    if let Some(next) = value.checked_add(1) {
        *value = next;
    } else {
        *exhausted = true;
    }
}

fn increment_u32(value: &mut u32, exhausted: &mut bool) {
    if let Some(next) = value.checked_add(1) {
        *value = next;
    } else {
        *exhausted = true;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ScannerPauseBacklogObservation {
    pub(super) now_unix_secs: u64,
    pub(super) paused: bool,
    pub(super) movement_generation: u64,
    pub(super) movement_work_items: u64,
    pub(super) pause_started_at_unix_secs: u64,
    pub(super) dirty_usage_buckets: u64,
    pub(super) discovered_expiry_items: u64,
    pub(super) discovered_transition_items: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScannerPauseBacklogCycleOutcome {
    Completed,
    PendingMaintenance,
    Progressed,
    DataMovementDeferred,
    RetryableFailure,
}

impl From<ScannerCycleOutcome> for ScannerPauseBacklogCycleOutcome {
    fn from(outcome: ScannerCycleOutcome) -> Self {
        match outcome {
            ScannerCycleOutcome::Completed => Self::Completed,
            ScannerCycleOutcome::CompletedWithPendingMaintenance => Self::PendingMaintenance,
            ScannerCycleOutcome::Partial => Self::Progressed,
            ScannerCycleOutcome::Deferred(super::ScannerCycleDeferReason::DataMovement) => Self::DataMovementDeferred,
            ScannerCycleOutcome::Superseded
            | ScannerCycleOutcome::Deferred(_)
            | ScannerCycleOutcome::Failed
            | ScannerCycleOutcome::StatePersistenceFailed => Self::RetryableFailure,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ScannerPauseBacklogAttemptDecision {
    Untracked,
    RateLimited,
    Tracked(u64),
    /// The ledger is not durable. The cycle still runs, untracked, behind the
    /// data-movement fence; the claim is retried on later observations.
    Degraded,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub struct ScannerPauseBacklogReplicaId {
    pub pool_index: usize,
    pub set_index: usize,
    /// Stable format identity; indices are only the current routing location.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub set_id: Option<uuid::Uuid>,
}

impl ScannerPauseBacklogReplicaId {
    fn from_set(set: &SetDisks) -> Result<Self, EcstoreError> {
        Ok(Self {
            pool_index: set.pool_index,
            set_index: set.set_index,
            set_id: Some(set.persistent_set_id()?),
        })
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct ScannerPauseBacklogCommitRecord {
    ledger: ScannerPauseBacklogLedger,
    replicas: Vec<ScannerPauseBacklogReplicaId>,
}

impl ScannerPauseBacklogCommitRecord {
    fn new(ledger: ScannerPauseBacklogLedger, replicas: Vec<ScannerPauseBacklogReplicaId>) -> Self {
        Self { ledger, replicas }
    }

    fn validate(&self) -> Result<(), String> {
        self.ledger.validate()?;
        if self.replicas.is_empty()
            || !self
                .replicas
                .windows(2)
                .all(|pair| (pair[0].pool_index, pair[0].set_index) < (pair[1].pool_index, pair[1].set_index))
        {
            return Err("scanner pause backlog commit has invalid replica membership".to_string());
        }
        let mut identities = BTreeSet::new();
        if self
            .replicas
            .iter()
            .filter_map(|id| id.set_id)
            .any(|id| id.is_nil() || !identities.insert(id))
        {
            return Err("scanner pause backlog commit has invalid persistent set identities".to_string());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct ScannerPauseBacklogReplicaRecord {
    replica_schema_version: u16,
    /// Last generation known to be safe without consulting commit records.
    stable: Option<ScannerPauseBacklogLedger>,
    /// Candidate authority only when every surviving set stores it exactly.
    committed: Option<ScannerPauseBacklogCommitRecord>,
}

impl ScannerPauseBacklogReplicaRecord {
    fn new(stable: Option<ScannerPauseBacklogLedger>, committed: Option<ScannerPauseBacklogCommitRecord>) -> Self {
        Self {
            replica_schema_version: SCANNER_PAUSE_BACKLOG_REPLICA_SCHEMA_VERSION,
            stable,
            committed,
        }
    }

    fn validate(&self) -> Result<(), String> {
        if self.replica_schema_version != SCANNER_PAUSE_BACKLOG_REPLICA_SCHEMA_VERSION {
            return Err(format!(
                "unsupported scanner pause backlog replica schema {}",
                self.replica_schema_version
            ));
        }
        if self.stable.is_none() && self.committed.is_none() {
            return Err("scanner pause backlog replica has no durable state".to_string());
        }
        if let Some(stable) = &self.stable {
            stable.validate()?;
        }
        if let Some(committed) = &self.committed {
            committed.validate()?;
            if committed.replicas.iter().any(|id| id.set_id.is_some()) && committed.replicas.iter().any(|id| id.set_id.is_none())
            {
                return Err("scanner pause backlog membership mixes positional and persistent identities".to_string());
            }
            if let Some(stable) = &self.stable {
                let stable_key = (stable.writer_epoch, stable.generation);
                let committed_key = (committed.ledger.writer_epoch, committed.ledger.generation);
                if committed_key < stable_key || (committed_key == stable_key && &committed.ledger != stable) {
                    return Err("scanner pause backlog commit precedes or diverges from its stable generation".to_string());
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
enum ScannerPauseBacklogReplicaState {
    Missing,
    Valid(Box<ScannerPauseBacklogReplicaRecord>),
    Invalid(String),
    FutureSchema(u64),
    Unavailable(String),
}

#[derive(Clone)]
struct ScannerPauseBacklogReplica {
    id: ScannerPauseBacklogReplicaId,
    revision: Option<DataUsageCacheRevision>,
    state: ScannerPauseBacklogReplicaState,
}

#[derive(Clone)]
struct LoadedScannerPauseBacklog {
    ledger: ScannerPauseBacklogLedger,
    durable: bool,
    persistence_state: String,
    replicas: Vec<ScannerPauseBacklogReplica>,
    replica_count: usize,
    healthy_replicas: usize,
    stale_or_unavailable_replicas: usize,
    stable_matches_ledger: bool,
    authoritative_commit: Option<ScannerPauseBacklogCommitRecord>,
    requires_reload: bool,
}

impl LoadedScannerPauseBacklog {
    fn all_current_replicas_stable(&self) -> bool {
        // Stability of an authoritative old cohort does not seed newly writable
        // members. Every current replica must retain the same rollback state
        // before a new commit can replace that cohort's proof.
        self.durable && self.stable_matches_ledger && !self.replicas.is_empty() && self.healthy_replicas == self.replicas.len()
    }

    fn status(&self, now: u64, error: Option<String>) -> ScannerPauseBacklogStatus {
        let persistence_unavailable = error.is_some();
        let replica_degraded = self.durable && self.stale_or_unavailable_replicas > 0;
        status_from_ledger(
            &self.ledger,
            now,
            self.persistence_state.clone(),
            self.durable,
            self.replica_count,
            self.healthy_replicas,
            self.stale_or_unavailable_replicas,
            replica_degraded,
            persistence_unavailable,
            error,
            None,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn status_from_ledger(
    ledger: &ScannerPauseBacklogLedger,
    now: u64,
    persistence_state: String,
    durable: bool,
    replica_count: usize,
    healthy_replicas: usize,
    stale_or_unavailable_replicas: usize,
    replica_degraded: bool,
    persistence_unavailable: bool,
    error: Option<String>,
    replica_diagnostics: Option<Vec<ScannerPauseBacklogReplicaStatus>>,
) -> ScannerPauseBacklogStatus {
    let alert_reasons = ledger.alert_reasons(now, replica_degraded, persistence_unavailable);
    let status = ScannerPauseBacklogStatus {
        path: SCANNER_PAUSE_BACKLOG_PATH.clone(),
        persistence_state,
        durable,
        schema_version: ledger.schema_version,
        generation: ledger.generation,
        writer_epoch: ledger.writer_epoch,
        phase: ledger.phase,
        movement_generation: ledger.movement_generation,
        movement_work_items: ledger.movement_work_items,
        pause_started_at_unix_secs: ledger.pause_started_at_unix_secs,
        pause_ended_at_unix_secs: ledger.pause_ended_at_unix_secs,
        pause_duration_seconds: ledger.pause_duration_seconds(now),
        last_updated_at_unix_secs: ledger.last_updated_at_unix_secs,
        deferred_cycles: ledger.deferred_cycles,
        pending_full_scan: ledger.pending_full_scan,
        dirty_usage_buckets: ledger.dirty_usage_buckets,
        discovered_expiry_items: ledger.discovered_expiry_items,
        discovered_transition_items: ledger.discovered_transition_items,
        pending_work_items: ledger.pending_work_items(),
        catch_up_attempts: ledger.catch_up_attempts,
        consecutive_failures: ledger.consecutive_failures,
        attempts_in_current_window: ledger.attempts_in_current_window,
        current_window_started_at_unix_secs: ledger.current_window_started_at_unix_secs,
        last_attempt_at_unix_secs: ledger.last_attempt_at_unix_secs,
        next_attempt_at_unix_secs: ledger.next_attempt_at_unix_secs,
        rate_limited: ledger.has_unfinished_attempt()
            || matches!(
                ledger.phase,
                ScannerPauseBacklogPhase::CatchingUp | ScannerPauseBacklogPhase::RetryExhausted
            ) && now < ledger.next_attempt_at_unix_secs,
        retry_exhausted: ledger.phase == ScannerPauseBacklogPhase::RetryExhausted,
        replica_count,
        healthy_replicas,
        stale_or_unavailable_replicas,
        replica_diagnostics,
        alerting: !alert_reasons.is_empty(),
        alert_reasons,
        thresholds: ScannerPauseBacklogThresholds::default(),
        error,
    };
    record_scanner_pause_backlog_status(&status);
    status
}

fn record_scanner_pause_backlog_status(status: &ScannerPauseBacklogStatus) {
    let phase: u32 = match status.phase {
        ScannerPauseBacklogPhase::Idle => 0,
        ScannerPauseBacklogPhase::Paused => 1,
        ScannerPauseBacklogPhase::CatchingUp => 2,
        ScannerPauseBacklogPhase::RetryExhausted => 3,
    };
    metrics::gauge!(METRIC_SCANNER_PAUSE_BACKLOG_PHASE).set(f64::from(phase));
    metrics::gauge!(METRIC_SCANNER_PAUSE_BACKLOG_PAUSE_DURATION_SECONDS).set(metric_u64(status.pause_duration_seconds));
    metrics::gauge!(METRIC_SCANNER_PAUSE_BACKLOG_PENDING_WORK_ITEMS).set(metric_u64(status.pending_work_items));
    metrics::gauge!(METRIC_SCANNER_PAUSE_BACKLOG_CONSECUTIVE_FAILURES).set(f64::from(status.consecutive_failures));
    metrics::gauge!(METRIC_SCANNER_PAUSE_BACKLOG_RATE_LIMITED).set(bool_metric(status.rate_limited));
    metrics::gauge!(METRIC_SCANNER_PAUSE_BACKLOG_RETRY_EXHAUSTED).set(bool_metric(status.retry_exhausted));
    metrics::gauge!(METRIC_SCANNER_PAUSE_BACKLOG_ALERTING).set(bool_metric(status.alerting));
    metrics::gauge!(METRIC_SCANNER_PAUSE_BACKLOG_REPLICA_DEGRADED)
        .set(bool_metric(status.durable && status.stale_or_unavailable_replicas > 0));
}

fn metric_u64(value: u64) -> f64 {
    f64::from(u32::try_from(value).unwrap_or(u32::MAX))
}

fn bool_metric(value: bool) -> f64 {
    if value { 1.0 } else { 0.0 }
}

fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

async fn read_scanner_pause_backlog_replica(store: Arc<SetDisks>) -> ScannerPauseBacklogReplica {
    let id = match ScannerPauseBacklogReplicaId::from_set(&store) {
        Ok(id) => id,
        Err(error) => {
            return ScannerPauseBacklogReplica {
                id: ScannerPauseBacklogReplicaId {
                    pool_index: store.pool_index,
                    set_index: store.set_index,
                    set_id: None,
                },
                revision: None,
                state: ScannerPauseBacklogReplicaState::Unavailable(error.to_string()),
            };
        }
    };
    let reader = match store
        .get_object_reader(
            RUSTFS_META_BUCKET,
            SCANNER_PAUSE_BACKLOG_PATH.as_str(),
            None,
            HeaderMap::new(),
            &ScannerObjectOptions {
                no_lock: true,
                ..Default::default()
            },
        )
        .await
    {
        Ok(reader) => reader,
        Err(
            EcstoreError::ConfigNotFound
            | EcstoreError::FileNotFound
            | EcstoreError::VolumeNotFound
            | EcstoreError::ObjectNotFound(_, _)
            | EcstoreError::BucketNotFound(_),
        ) => {
            return ScannerPauseBacklogReplica {
                id,
                revision: Some(DataUsageCacheRevision::Missing),
                state: ScannerPauseBacklogReplicaState::Missing,
            };
        }
        Err(err) => {
            return ScannerPauseBacklogReplica {
                id,
                revision: None,
                state: ScannerPauseBacklogReplicaState::Unavailable(err.to_string()),
            };
        }
    };

    let revision = reader
        .object_info
        .etag
        .as_ref()
        .filter(|etag| !etag.is_empty())
        .cloned()
        .map(DataUsageCacheRevision::Etag);
    let max_size = i64::try_from(MAX_SCANNER_PAUSE_BACKLOG_BYTES).unwrap_or(i64::MAX);
    if revision.is_none() || reader.object_info.is_dir || reader.object_info.size < 0 || reader.object_info.size > max_size {
        return ScannerPauseBacklogReplica {
            id,
            revision,
            state: ScannerPauseBacklogReplicaState::Invalid(
                "scanner pause backlog replica is oversized or has no revision".to_string(),
            ),
        };
    }

    let mut data = Vec::new();
    let max_len = usize::try_from(MAX_SCANNER_PAUSE_BACKLOG_BYTES).unwrap_or(usize::MAX);
    let read_result = reader
        .take(MAX_SCANNER_PAUSE_BACKLOG_BYTES.saturating_add(1))
        .read_to_end(&mut data)
        .await;
    let state = match read_result {
        Err(err) => ScannerPauseBacklogReplicaState::Unavailable(err.to_string()),
        Ok(_) if data.len() > max_len => {
            ScannerPauseBacklogReplicaState::Invalid("scanner pause backlog replica exceeds its size bound".to_string())
        }
        Ok(_) => decode_scanner_pause_backlog_ledger(&data),
    };
    ScannerPauseBacklogReplica { id, revision, state }
}

fn scanner_pause_backlog_replica_diagnostics(replicas: Vec<ScannerPauseBacklogReplica>) -> Vec<ScannerPauseBacklogReplicaStatus> {
    replicas
        .into_iter()
        .map(|replica| {
            let mut status = ScannerPauseBacklogReplicaStatus {
                pool_index: replica.id.pool_index,
                set_index: replica.id.set_index,
                state: ScannerPauseBacklogReplicaStatusState::Missing,
                revision: match replica.revision {
                    Some(DataUsageCacheRevision::Etag(etag)) => Some(etag),
                    Some(DataUsageCacheRevision::Missing) | None => None,
                },
                stable_generation: None,
                stable_writer_epoch: None,
                committed_generation: None,
                committed_writer_epoch: None,
                committed_replica_count: None,
                committed_replicas: None,
                error: None,
            };
            match replica.state {
                ScannerPauseBacklogReplicaState::Missing => {}
                ScannerPauseBacklogReplicaState::Valid(record) => {
                    status.state = ScannerPauseBacklogReplicaStatusState::Valid;
                    if let Some(stable) = record.stable {
                        status.stable_generation = Some(stable.generation);
                        status.stable_writer_epoch = Some(stable.writer_epoch);
                    }
                    if let Some(committed) = record.committed {
                        status.committed_generation = Some(committed.ledger.generation);
                        status.committed_writer_epoch = Some(committed.ledger.writer_epoch);
                        status.committed_replica_count = Some(committed.replicas.len());
                        status.committed_replicas = Some(committed.replicas);
                    }
                }
                ScannerPauseBacklogReplicaState::Invalid(reason) => {
                    status.state = ScannerPauseBacklogReplicaStatusState::Invalid;
                    status.error = Some(reason);
                }
                ScannerPauseBacklogReplicaState::FutureSchema(version) => {
                    status.state = ScannerPauseBacklogReplicaStatusState::FutureSchema;
                    status.error = Some(format!("unsupported future schema {version}"));
                }
                ScannerPauseBacklogReplicaState::Unavailable(reason) => {
                    status.state = ScannerPauseBacklogReplicaStatusState::Unavailable;
                    status.error = Some(reason);
                }
            }
            status
        })
        .collect()
}

fn decode_scanner_pause_backlog_ledger(data: &[u8]) -> ScannerPauseBacklogReplicaState {
    let value = match serde_json::from_slice::<serde_json::Value>(data) {
        Ok(value) => value,
        Err(err) => return ScannerPauseBacklogReplicaState::Invalid(err.to_string()),
    };
    if let Some(version) = value.get("replica_schema_version").and_then(serde_json::Value::as_u64) {
        if version > u64::from(SCANNER_PAUSE_BACKLOG_REPLICA_SCHEMA_VERSION) {
            return ScannerPauseBacklogReplicaState::FutureSchema(version);
        }
        let record = match serde_json::from_value::<ScannerPauseBacklogReplicaRecord>(value) {
            Ok(record) => record,
            Err(err) => return ScannerPauseBacklogReplicaState::Invalid(err.to_string()),
        };
        return match record.validate() {
            Ok(()) => ScannerPauseBacklogReplicaState::Valid(Box::new(record)),
            Err(err) => ScannerPauseBacklogReplicaState::Invalid(err),
        };
    }

    let version = value.get("schema_version").and_then(serde_json::Value::as_u64).unwrap_or(0);
    if version > u64::from(SCANNER_PAUSE_BACKLOG_SCHEMA_VERSION) {
        return ScannerPauseBacklogReplicaState::FutureSchema(version);
    }
    let ledger = match serde_json::from_value::<ScannerPauseBacklogLedger>(value) {
        Ok(ledger) => ledger,
        Err(err) => return ScannerPauseBacklogReplicaState::Invalid(err.to_string()),
    };
    match ledger.validate() {
        Ok(()) => ScannerPauseBacklogReplicaState::Valid(Box::new(ScannerPauseBacklogReplicaRecord::new(Some(ledger), None))),
        Err(err) => ScannerPauseBacklogReplicaState::Invalid(err),
    }
}

fn scanner_pause_backlog_consensus<'a, T: Clone + PartialEq + 'a>(
    values: impl Iterator<Item = Option<&'a T>>,
) -> Result<Option<T>, ()> {
    let mut values = values;
    let first = values.next().ok_or(())?;
    if values.all(|candidate| candidate == first) {
        Ok(first.cloned())
    } else {
        Err(())
    }
}

fn scanner_pause_backlog_replica_ids(replicas: &[ScannerPauseBacklogReplica]) -> Vec<ScannerPauseBacklogReplicaId> {
    let mut ids = replicas.iter().map(|replica| replica.id).collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

#[derive(Clone, Debug)]
enum ScannerPauseBacklogCommitSelectionError {
    ConflictingMaximumMembershipCommitProofs,
}

impl fmt::Display for ScannerPauseBacklogCommitSelectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("scanner pause backlog has conflicting maximum-membership commit proofs")
    }
}

#[derive(Clone, Debug)]
enum ScannerPauseBacklogSelectionError {
    RetryableHandoffConflict,
    AuthorityConflict(String),
    InvalidRecord(String),
}

#[derive(Clone)]
struct ScannerPauseBacklogSelectionFailure {
    error: ScannerPauseBacklogSelectionError,
    replicas: Vec<ScannerPauseBacklogReplica>,
}

impl fmt::Debug for ScannerPauseBacklogSelectionFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScannerPauseBacklogSelectionFailure")
            .field("error", &self.error)
            .finish()
    }
}

impl fmt::Display for ScannerPauseBacklogSelectionFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, f)
    }
}

fn scanner_pause_backlog_selection_failure(
    replicas: Vec<ScannerPauseBacklogReplica>,
    error: ScannerPauseBacklogSelectionError,
) -> ScannerPauseBacklogSelectionFailure {
    ScannerPauseBacklogSelectionFailure { error, replicas }
}

impl fmt::Display for ScannerPauseBacklogSelectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RetryableHandoffConflict => {
                f.write_str("scanner pause backlog has conflicting maximum-membership commit proofs")
            }
            Self::AuthorityConflict(reason) | Self::InvalidRecord(reason) => f.write_str(reason),
        }
    }
}

impl From<ScannerPauseBacklogCommitSelectionError> for ScannerPauseBacklogSelectionError {
    fn from(_err: ScannerPauseBacklogCommitSelectionError) -> Self {
        Self::RetryableHandoffConflict
    }
}

fn scanner_pause_backlog_retirement_selection_error(
    error: ScannerPauseBacklogSelectionError,
) -> ScannerPauseBacklogRetirementError {
    let reason = error.to_string();
    match error {
        ScannerPauseBacklogSelectionError::RetryableHandoffConflict => {
            ScannerPauseBacklogRetirementError::HandoffConflict { reason }
        }
        ScannerPauseBacklogSelectionError::AuthorityConflict(reason) => {
            ScannerPauseBacklogRetirementError::AuthorityConflict { reason }
        }
        ScannerPauseBacklogSelectionError::InvalidRecord(reason) => ScannerPauseBacklogRetirementError::InvalidRecord { reason },
    }
}

fn scanner_pause_backlog_retirement_commit_error(
    err: ScannerPauseBacklogCommitSelectionError,
) -> ScannerPauseBacklogRetirementError {
    scanner_pause_backlog_retirement_handoff_conflict(err.to_string())
}

fn scanner_pause_backlog_retirement_handoff_conflict(reason: impl Into<String>) -> ScannerPauseBacklogRetirementError {
    ScannerPauseBacklogRetirementError::HandoffConflict { reason: reason.into() }
}

fn scanner_pause_backlog_retirement_authority_conflict(reason: impl Into<String>) -> ScannerPauseBacklogRetirementError {
    ScannerPauseBacklogRetirementError::AuthorityConflict { reason: reason.into() }
}

fn scanner_pause_backlog_retirement_invalid_record(reason: impl Into<String>) -> ScannerPauseBacklogRetirementError {
    ScannerPauseBacklogRetirementError::InvalidRecord { reason: reason.into() }
}

fn select_scanner_pause_backlog_commit(
    replicas: &[ScannerPauseBacklogReplica],
    replica_ids: &[ScannerPauseBacklogReplicaId],
) -> Result<Option<ScannerPauseBacklogCommitRecord>, ScannerPauseBacklogCommitSelectionError> {
    let current_ids = replica_ids.iter().copied().collect::<BTreeSet<_>>();
    let replicas_by_id = replicas
        .iter()
        .map(|replica| (replica.id, replica))
        .collect::<HashMap<_, _>>();
    let mut valid = Vec::<ScannerPauseBacklogCommitRecord>::new();

    for committed in replicas.iter().filter_map(|replica| match &replica.state {
        ScannerPauseBacklogReplicaState::Valid(record) => record.committed.as_ref(),
        _ => None,
    }) {
        if valid.contains(committed)
            || !committed.replicas.iter().all(|id| {
                current_ids.contains(id)
                    && replicas_by_id.get(id).is_some_and(|replica| {
                        matches!(
                            &replica.state,
                            ScannerPauseBacklogReplicaState::Valid(record)
                                if record.committed.as_ref() == Some(committed)
                        )
                    })
            })
        {
            continue;
        }
        valid.push(committed.clone());
    }

    if valid.is_empty()
        && replicas
            .iter()
            .any(|replica| matches!(replica.state, ScannerPauseBacklogReplicaState::Missing))
    {
        // A partial expansion commit can replace the old commit records while
        // retaining their stable ledger on every old member. Adding another
        // pool then breaks global stable consensus because its replicas are
        // missing. An advertised old membership whose every member still has
        // that exact stable ledger remains a rollback proof. A missing old
        // member or a merely proposed generation cannot satisfy this proof.
        for committed in replicas.iter().filter_map(|replica| match &replica.state {
            ScannerPauseBacklogReplicaState::Valid(record) => record.committed.as_ref(),
            _ => None,
        }) {
            if !valid.contains(committed)
                && committed.replicas.iter().all(|id| {
                    current_ids.contains(id)
                        && replicas_by_id.get(id).is_some_and(|replica| {
                            matches!(
                                &replica.state,
                                ScannerPauseBacklogReplicaState::Valid(record)
                                    if record.stable.as_ref() == Some(&committed.ledger)
                            )
                        })
                })
            {
                valid.push(committed.clone());
            }
        }
    }

    let Some(max_membership_len) = valid.iter().map(|committed| committed.replicas.len()).max() else {
        return Ok(None);
    };
    let largest = valid
        .into_iter()
        .filter(|committed| committed.replicas.len() == max_membership_len);
    let largest = largest.collect::<Vec<_>>();
    let Some(mut selected) = largest.first().cloned() else {
        return Ok(None);
    };
    if largest.iter().any(|committed| committed.ledger != selected.ledger) {
        return Err(ScannerPauseBacklogCommitSelectionError::ConflictingMaximumMembershipCommitProofs);
    }
    for committed in largest.into_iter().skip(1) {
        if committed.ledger != selected.ledger {
            unreachable!("conflicting maximum-membership commit proofs were checked above");
        }
        if committed.replicas < selected.replicas {
            selected = committed;
        }
    }
    Ok(Some(selected))
}

fn scanner_pause_backlog_ledger_key(ledger: &ScannerPauseBacklogLedger) -> (u64, u64) {
    (ledger.writer_epoch, ledger.generation)
}

/// Recover the last proven ledger after interleaved publications.
///
/// Two writers can leave no surviving commit and different stable fields. One
/// writer reads another writer's partial commit and selects the stable rollback
/// point. The committing writer then completes and verifies its commit. The
/// first writer's stabilization overwrites the members it read after they
/// received the commit, and the committing writer stabilizes only the rest.
/// Neither commit survives and the stable fields differ, so no later claim
/// could write again.
///
/// A stable field is published only after its ledger was selected as the
/// authority, and each later generation of a lineage has a larger
/// (writer epoch, generation) key. The unique newest stable ledger is
/// therefore the last proven authority. The older stable field is its
/// superseded rollback point, and a newer unstabilized commit was never proven.
///
/// Everything else stays fail-closed: an invalid or unreadable replica, two
/// different stable ledgers at the newest key, and a stored commit that names
/// a member which is missing or outside this read, because that member's
/// record may hold a newer stable ledger. Missing replicas that no stored
/// commit names are new members and hold no ledger.
fn select_scanner_pause_backlog_roll_forward(replicas: &[ScannerPauseBacklogReplica]) -> Option<ScannerPauseBacklogLedger> {
    let missing = replicas
        .iter()
        .filter(|replica| matches!(replica.state, ScannerPauseBacklogReplicaState::Missing))
        .map(|replica| replica.id)
        .collect::<BTreeSet<_>>();
    let read = replicas.iter().map(|replica| replica.id).collect::<BTreeSet<_>>();
    let mut stables = Vec::with_capacity(replicas.len());
    for replica in replicas {
        match &replica.state {
            ScannerPauseBacklogReplicaState::Missing => {}
            ScannerPauseBacklogReplicaState::Valid(record) => {
                // A named member that this selection could not read, such as a
                // retiring source outside the writable set, may hold the newest
                // stable ledger. Retirement reads those members and decides.
                if record
                    .committed
                    .as_ref()
                    .is_some_and(|committed| committed.replicas.iter().any(|id| missing.contains(id) || !read.contains(id)))
                {
                    return None;
                }
                stables.extend(record.stable.as_ref());
            }
            ScannerPauseBacklogReplicaState::Invalid(_)
            | ScannerPauseBacklogReplicaState::FutureSchema(_)
            | ScannerPauseBacklogReplicaState::Unavailable(_) => return None,
        }
    }
    let newest = stables
        .iter()
        .copied()
        .max_by_key(|stable| scanner_pause_backlog_ledger_key(stable))?;
    let newest_key = scanner_pause_backlog_ledger_key(newest);
    stables
        .iter()
        .all(|stable| scanner_pause_backlog_ledger_key(stable) != newest_key || *stable == newest)
        .then(|| newest.clone())
}

/// Resolve stored membership against immutable set identities before checking
/// commit proofs. A missing identity is never rebound to a new set at its old
/// index. Legacy records retain their positional interpretation until an
/// existing commit or rollback proof permits publishing the bound membership.
fn normalize_scanner_pause_backlog_membership(
    replicas: &mut [ScannerPauseBacklogReplica],
) -> Result<(), ScannerPauseBacklogSelectionError> {
    let mut by_location = HashMap::with_capacity(replicas.len());
    let mut by_identity = HashMap::with_capacity(replicas.len());
    for replica in replicas.iter() {
        let id = replica.id;
        if by_location.insert((id.pool_index, id.set_index), id).is_some()
            || id
                .set_id
                .is_some_and(|identity| identity.is_nil() || by_identity.insert(identity, id).is_some())
        {
            return Err(ScannerPauseBacklogSelectionError::AuthorityConflict(
                "scanner pause backlog has duplicate or invalid storage identities".to_string(),
            ));
        }
    }
    for replica in replicas {
        if let ScannerPauseBacklogReplicaState::Valid(record) = &mut replica.state
            && let Some(commit) = record.committed.as_mut()
        {
            for member in &mut commit.replicas {
                let current = match member.set_id {
                    Some(identity) => by_identity.get(&identity),
                    None => by_location.get(&(member.pool_index, member.set_index)),
                };
                if let Some(current) = current {
                    *member = *current;
                }
            }
            commit.replicas.sort_unstable();
        }
    }
    Ok(())
}

fn select_scanner_pause_backlog_replicas(
    mut replicas: Vec<ScannerPauseBacklogReplica>,
) -> Result<LoadedScannerPauseBacklog, ScannerPauseBacklogSelectionFailure> {
    if replicas.is_empty() {
        return Err(scanner_pause_backlog_selection_failure(
            replicas,
            ScannerPauseBacklogSelectionError::AuthorityConflict("scanner pause backlog has no storage replicas".to_string()),
        ));
    }
    if let Some((replica_id, version)) = replicas.iter().find_map(|replica| match &replica.state {
        ScannerPauseBacklogReplicaState::FutureSchema(version) => Some((replica.id, *version)),
        _ => None,
    }) {
        return Err(scanner_pause_backlog_selection_failure(
            replicas,
            ScannerPauseBacklogSelectionError::InvalidRecord(format!(
                "scanner pause backlog pool {} set {} uses future schema {version}",
                replica_id.pool_index, replica_id.set_index
            )),
        ));
    }
    if let Err(error) = normalize_scanner_pause_backlog_membership(&mut replicas) {
        return Err(scanner_pause_backlog_selection_failure(replicas, error));
    }

    let replica_ids = scanner_pause_backlog_replica_ids(&replicas);
    let authoritative_commit = match select_scanner_pause_backlog_commit(&replicas, &replica_ids) {
        Ok(commit) => commit,
        Err(error) => {
            return Err(scanner_pause_backlog_selection_failure(replicas, error.into()));
        }
    };
    let stable_consensus = if replicas.iter().all(|replica| {
        matches!(
            &replica.state,
            ScannerPauseBacklogReplicaState::Valid(_) | ScannerPauseBacklogReplicaState::Missing
        )
    }) {
        scanner_pause_backlog_consensus(replicas.iter().map(|replica| match &replica.state {
            ScannerPauseBacklogReplicaState::Valid(record) => record.stable.as_ref(),
            ScannerPauseBacklogReplicaState::Missing => None,
            _ => unreachable!("replica states were checked above"),
        }))
    } else {
        Err(())
    };

    let mut rolled_forward = false;
    let selected = match &authoritative_commit {
        Some(committed) => Some(committed.ledger.clone()),
        None => {
            if let Some(replica) = replicas.iter().find(|replica| {
                matches!(
                    &replica.state,
                    ScannerPauseBacklogReplicaState::Invalid(_) | ScannerPauseBacklogReplicaState::Unavailable(_)
                )
            }) {
                let reason = match &replica.state {
                    ScannerPauseBacklogReplicaState::Invalid(reason) | ScannerPauseBacklogReplicaState::Unavailable(reason) => {
                        reason
                    }
                    _ => unreachable!("replica state was checked above"),
                };
                let reason = format!(
                    "scanner pause backlog pool {} set {} is unavailable: {reason}",
                    replica.id.pool_index, replica.id.set_index
                );
                let error = match &replica.state {
                    ScannerPauseBacklogReplicaState::Invalid(_) => ScannerPauseBacklogSelectionError::InvalidRecord(reason),
                    _ => ScannerPauseBacklogSelectionError::AuthorityConflict(reason),
                };
                return Err(scanner_pause_backlog_selection_failure(replicas, error));
            }
            match &stable_consensus {
                Ok(stable) => stable.clone(),
                Err(()) => match select_scanner_pause_backlog_roll_forward(&replicas) {
                    Some(newest) => {
                        rolled_forward = true;
                        Some(newest)
                    }
                    None => {
                        return Err(scanner_pause_backlog_selection_failure(
                            replicas,
                            ScannerPauseBacklogSelectionError::AuthorityConflict(
                                "scanner pause backlog has neither a surviving membership commit nor a stable rollback point"
                                    .to_string(),
                            ),
                        ));
                    }
                },
            }
        }
    };
    let Some(selected) = selected else {
        let replica_count = replicas.len();
        return Ok(LoadedScannerPauseBacklog {
            ledger: ScannerPauseBacklogLedger::default(),
            durable: false,
            persistence_state: "missing".to_string(),
            replica_count,
            healthy_replicas: 0,
            stale_or_unavailable_replicas: replica_count,
            stable_matches_ledger: true,
            authoritative_commit: None,
            requires_reload: false,
            replicas,
        });
    };

    let stable_matches_ledger = match &authoritative_commit {
        Some(committed) => {
            committed.ledger == selected
                && committed.replicas.iter().all(|id| {
                    replicas.iter().any(|replica| {
                        replica.id == *id
                            && matches!(
                                &replica.state,
                                ScannerPauseBacklogReplicaState::Valid(record)
                                    if record.stable.as_ref() == Some(&selected)
                                        && record.committed.as_ref() == Some(committed)
                            )
                    })
                })
        }
        None => matches!(&stable_consensus, Ok(Some(stable)) if stable == &selected),
    };
    let healthy_replicas = replicas
        .iter()
        .filter(|replica| {
            matches!(
                &replica.state,
                ScannerPauseBacklogReplicaState::Valid(record)
                    if record.stable.as_ref() == Some(&selected)
                        && match &authoritative_commit {
                            Some(committed) => record.committed.as_ref() == Some(committed),
                            None => record.committed.is_none(),
                        }
            )
        })
        .count();
    let replica_count = replicas.len();
    let stale_or_unavailable_replicas = replica_count.saturating_sub(healthy_replicas);
    let membership_repair_pending = authoritative_commit
        .as_ref()
        .is_some_and(|committed| committed.replicas.as_slice() != replica_ids.as_slice());
    Ok(LoadedScannerPauseBacklog {
        ledger: selected,
        durable: true,
        persistence_state: if membership_repair_pending {
            "membership_repair_pending"
        } else if authoritative_commit.is_some() && !stable_matches_ledger {
            "committed_pending_stabilization"
        } else if rolled_forward {
            SCANNER_PAUSE_BACKLOG_ROLLED_FORWARD
        } else if stale_or_unavailable_replicas > 0 {
            "rolled_back_partial_commit"
        } else {
            "healthy"
        }
        .to_string(),
        replica_count,
        replicas,
        healthy_replicas,
        stale_or_unavailable_replicas,
        stable_matches_ledger,
        authoritative_commit,
        requires_reload: false,
    })
}

/// Register the native record authority check before ECStore can resume a
/// retirement worker, including when periodic scanning is disabled.
pub fn register_scanner_pause_backlog_retirement() {
    register_scanner_pause_backlog_retirement_planner(plan_scanner_pause_backlog_retirement);
    crate::prefix_usage::ensure_prefix_usage_invalidation_hook_registered();
    let _ = register_scanner_maintenance_change_hook(Some(Arc::new(crate::scanner_io::record_scanner_maintenance_change)));
}

fn decode_scanner_pause_backlog_retirement_replicas(
    source_pool_index: usize,
    replicas: &[ScannerPauseBacklogRetirementReplica],
) -> Result<(Vec<ScannerPauseBacklogReplica>, Vec<ScannerPauseBacklogReplica>), ScannerPauseBacklogRetirementError> {
    let mut ids = BTreeSet::new();
    let mut decoded = Vec::with_capacity(replicas.len());
    let mut writable_ids = BTreeSet::new();
    let mut has_source = false;
    for replica in replicas {
        let id = ScannerPauseBacklogReplicaId {
            pool_index: replica.pool_index,
            set_index: replica.set_index,
            set_id: replica.set_id,
        };
        if !ids.insert(id) {
            return Err(scanner_pause_backlog_retirement_invalid_record(
                "scanner pause backlog retirement has duplicate replica membership",
            ));
        }
        let state = match replica.data.as_deref() {
            Some(data) if data.len() <= MAX_SCANNER_PAUSE_BACKLOG_BYTES as usize => {
                let state = decode_scanner_pause_backlog_ledger(data);
                if !matches!(state, ScannerPauseBacklogReplicaState::Valid(_)) {
                    return Err(scanner_pause_backlog_retirement_invalid_record(
                        "scanner pause backlog retirement found an invalid or unsupported native record",
                    ));
                }
                has_source |= replica.pool_index == source_pool_index;
                state
            }
            None => ScannerPauseBacklogReplicaState::Missing,
            _ => {
                return Err(scanner_pause_backlog_retirement_invalid_record(
                    "scanner pause backlog retirement has an oversized replica",
                ));
            }
        };
        let decoded_replica = ScannerPauseBacklogReplica {
            id,
            revision: None,
            state,
        };
        if replica.pool_index != source_pool_index && replica.writable {
            writable_ids.insert(id);
        }
        decoded.push(decoded_replica);
    }
    if !has_source {
        return Err(scanner_pause_backlog_retirement_invalid_record(
            "scanner pause backlog retirement has no native source record",
        ));
    }
    normalize_scanner_pause_backlog_membership(&mut decoded).map_err(scanner_pause_backlog_retirement_selection_error)?;
    let surviving = decoded
        .iter()
        .filter(|replica| writable_ids.contains(&replica.id))
        .cloned()
        .collect();
    Ok((decoded, surviving))
}

fn verify_scanner_pause_backlog_retirement(
    source_pool_index: usize,
    replicas: &[ScannerPauseBacklogRetirementReplica],
) -> Result<(), ScannerPauseBacklogRetirementError> {
    let (mut decoded, surviving) = decode_scanner_pause_backlog_retirement_replicas(source_pool_index, replicas)?;
    if surviving
        .iter()
        .any(|replica| matches!(replica.state, ScannerPauseBacklogReplicaState::Missing))
    {
        return Err(scanner_pause_backlog_retirement_authority_conflict(
            "scanner pause backlog retirement has a missing surviving replica",
        ));
    }
    // Earlier entries may already have removed a source sibling after a
    // successful handoff. It contributes no stored authority to final cleanup.
    decoded.retain(|replica| !matches!(replica.state, ScannerPauseBacklogReplicaState::Missing));
    let selected = select_scanner_pause_backlog_replicas(surviving)
        .map_err(|failure| scanner_pause_backlog_retirement_selection_error(failure.error))?;
    if !selected.durable || !selected.stable_matches_ledger {
        return Err(scanner_pause_backlog_retirement_authority_conflict(
            "scanner pause backlog retirement requires stable authority on the complete surviving membership",
        ));
    }
    let before = select_scanner_pause_backlog_replicas(decoded)
        .map_err(|failure| scanner_pause_backlog_retirement_selection_error(failure.error))?;
    if !before.durable || before.ledger != selected.ledger {
        return Err(scanner_pause_backlog_retirement_authority_conflict(
            "scanner pause backlog retirement would change the native ledger authority",
        ));
    }
    Ok(())
}

fn plan_scanner_pause_backlog_retirement(
    source_pool_index: usize,
    replicas: &[ScannerPauseBacklogRetirementReplica],
) -> Result<Option<ScannerPauseBacklogRetirementPlan>, ScannerPauseBacklogRetirementError> {
    // Missing entries stay in the native selection. Omitting them could turn
    // an incomplete old cohort into a fabricated stable consensus.
    let (decoded, surviving) = decode_scanner_pause_backlog_retirement_replicas(source_pool_index, replicas)?;
    if surviving.is_empty() {
        return Err(scanner_pause_backlog_retirement_authority_conflict(
            "scanner pause backlog retirement has no surviving membership",
        ));
    }
    let all_ids = scanner_pause_backlog_replica_ids(&decoded);
    let surviving_ids = scanner_pause_backlog_replica_ids(&surviving);
    let full_commit =
        select_scanner_pause_backlog_commit(&decoded, &all_ids).map_err(scanner_pause_backlog_retirement_commit_error)?;
    let surviving_commit =
        select_scanner_pause_backlog_commit(&surviving, &surviving_ids).map_err(scanner_pause_backlog_retirement_commit_error)?;
    let selected = select_scanner_pause_backlog_replicas(surviving.clone());
    let full_selection = select_scanner_pause_backlog_replicas(decoded.clone());
    if full_commit.is_none()
        && let (Ok(all), Ok(current)) = (&full_selection, &selected)
        && !all.durable
        && !current.durable
    {
        // A failed first claim may have left only an unacknowledged candidate.
        // The native selector, including every Missing replica, must establish
        // the empty bootstrap state. Never promote that candidate's ledger.
        if decoded.iter().any(|replica| {
            matches!(&replica.state, ScannerPauseBacklogReplicaState::Valid(record)
                if record.committed.as_ref().is_some_and(|committed|
                    committed.replicas.iter().any(|id| !all_ids.contains(id))))
        }) {
            return Err(scanner_pause_backlog_retirement_invalid_record(
                "scanner pause backlog bootstrap has an unread native commit member",
            ));
        }
        let ledger = claim_scanner_pause_backlog_writer(&all.ledger, unix_now())
            .map_err(scanner_pause_backlog_retirement_invalid_record)?;
        let committed = commit_scanner_pause_backlog_record(None, &ledger, &surviving_ids);
        let stable = stable_scanner_pause_backlog_record(&ledger, committed.committed.as_ref(), &surviving_ids);
        return Ok(Some(ScannerPauseBacklogRetirementPlan {
            seed_record: None,
            commit_record: encode_scanner_pause_backlog_record(&committed)
                .map_err(scanner_pause_backlog_retirement_invalid_record)?,
            stable_record: encode_scanner_pause_backlog_record(&stable)
                .map_err(scanner_pause_backlog_retirement_invalid_record)?,
        }));
    }
    if full_commit.is_none()
        && let Ok(all) = &full_selection
        && all.persistence_state == SCANNER_PAUSE_BACKLOG_ROLLED_FORWARD
        && !selected.as_ref().is_ok_and(|current| current.ledger != all.ledger)
    {
        // Interleaved writers left no surviving commit. The same native
        // selector, over every read member including the retiring source and
        // queued pools, proves the newest stable ledger. Retirement holds the
        // writers' object fence, so it stabilizes that ledger on the survivors
        // itself instead of waiting for a scanner writer that may not run.
        // Survivors that select a different ledger on their own keep the
        // existing source-authority checks below.
        //
        // A survivor read as missing is seeded first with a rollback proof that
        // names only the survivors that store a record, and the executor stops
        // at the first failed create. A failed create therefore never leaves a
        // proof that names a still-missing member, and a member that only read
        // as missing rejects the create before any proof can omit its record.
        // The commit then names every survivor.
        let mut present = surviving
            .iter()
            .filter(|replica| !matches!(replica.state, ScannerPauseBacklogReplicaState::Missing))
            .map(|replica| replica.id)
            .collect::<Vec<_>>();
        present.sort_unstable();
        let seed_record = if present.len() == surviving_ids.len() {
            None
        } else if present.is_empty() {
            return Err(scanner_pause_backlog_retirement_authority_conflict(
                "scanner pause backlog retirement has no stored survivor for a rolled-forward ledger",
            ));
        } else {
            Some(
                encode_scanner_pause_backlog_record(&stable_scanner_pause_backlog_record(&all.ledger, None, &present))
                    .map_err(scanner_pause_backlog_retirement_invalid_record)?,
            )
        };
        let committed = commit_scanner_pause_backlog_record(Some(&all.ledger), &all.ledger, &surviving_ids);
        let stable = stable_scanner_pause_backlog_record(&all.ledger, committed.committed.as_ref(), &surviving_ids);
        return Ok(Some(ScannerPauseBacklogRetirementPlan {
            seed_record,
            commit_record: encode_scanner_pause_backlog_record(&committed)
                .map_err(scanner_pause_backlog_retirement_invalid_record)?,
            stable_record: encode_scanner_pause_backlog_record(&stable)
                .map_err(scanner_pause_backlog_retirement_invalid_record)?,
        }));
    }
    let ledger = if let Some(committed) = &full_commit {
        if surviving_commit
            .as_ref()
            .is_some_and(|current| current.ledger != committed.ledger)
        {
            return Err(scanner_pause_backlog_retirement_authority_conflict(
                "scanner pause backlog retirement found a different surviving native commit",
            ));
        }
        if let Ok(current) = &selected
            && current.durable
            && current.ledger != committed.ledger
        {
            // This exception is the native stabilization of the exact full
            // commit these surviving members already acknowledged. An
            // independent source-only proof cannot replace their stable ledger.
            let acknowledged_full_commit = surviving.iter().all(|replica| {
                committed.replicas.contains(&replica.id)
                    && matches!(&replica.state, ScannerPauseBacklogReplicaState::Valid(record)
                        if record.committed.as_ref() == Some(committed))
            });
            if !acknowledged_full_commit {
                return Err(scanner_pause_backlog_retirement_authority_conflict(
                    "scanner pause backlog retirement would replace surviving stable authority",
                ));
            }
        }
        // Use the same native selector that validates the full commit, rather
        // than inferring authority from source epoch or physical object time.
        full_selection
            .map_err(|failure| scanner_pause_backlog_retirement_selection_error(failure.error))?
            .ledger
    } else {
        // An interrupted cohort switch can invalidate the old full commit
        // while all survivors still have its stable rollback point. Source
        // stable fields need not match, but any valid conflicting commit above
        // must have been rejected before this recovery path.
        let current = selected
            .as_ref()
            .map_err(|failure| scanner_pause_backlog_retirement_selection_error(failure.error.clone()))?;
        if !current.durable {
            return Err(scanner_pause_backlog_retirement_authority_conflict(
                "scanner pause backlog retirement has no proven native authority",
            ));
        }
        if decoded
            .iter()
            .filter(|replica| !surviving_ids.contains(&replica.id))
            .any(|replica| {
                matches!(&replica.state, ScannerPauseBacklogReplicaState::Valid(record)
                if record.stable.as_ref() != Some(&current.ledger)
                    && record.committed.as_ref().is_none_or(|committed| committed.ledger != current.ledger))
            })
        {
            return Err(scanner_pause_backlog_retirement_authority_conflict(
                "scanner pause backlog retirement has unrelated source stable authority",
            ));
        }
        current.ledger.clone()
    };
    let stable_on_survivors = selected
        .as_ref()
        .is_ok_and(|current| current.durable && current.ledger == ledger && current.stable_matches_ledger);
    let current_membership_committed = surviving_commit
        .as_ref()
        .is_some_and(|committed| committed.ledger == ledger && committed.replicas == surviving_ids);
    if stable_on_survivors && current_membership_committed {
        verify_scanner_pause_backlog_retirement(source_pool_index, replicas)?;
        return Ok(None);
    }

    let seed_record = if stable_on_survivors {
        None
    } else {
        let authority = full_commit
            .as_ref()
            .filter(|committed| committed.ledger == ledger)
            .or_else(|| surviving_commit.as_ref().filter(|committed| committed.ledger == ledger))
            .ok_or_else(|| {
                scanner_pause_backlog_retirement_authority_conflict(
                    "scanner pause backlog retirement cannot seed without a native commit proof",
                )
            })?;
        Some(
            encode_scanner_pause_backlog_record(&stable_scanner_pause_backlog_record(&ledger, Some(authority), &surviving_ids))
                .map_err(scanner_pause_backlog_retirement_invalid_record)?,
        )
    };
    let committed = commit_scanner_pause_backlog_record(Some(&ledger), &ledger, &surviving_ids);
    let stable = stable_scanner_pause_backlog_record(&ledger, committed.committed.as_ref(), &surviving_ids);
    Ok(Some(ScannerPauseBacklogRetirementPlan {
        seed_record,
        commit_record: encode_scanner_pause_backlog_record(&committed)
            .map_err(scanner_pause_backlog_retirement_invalid_record)?,
        stable_record: encode_scanner_pause_backlog_record(&stable).map_err(scanner_pause_backlog_retirement_invalid_record)?,
    }))
}

fn encode_scanner_pause_backlog_record(record: &ScannerPauseBacklogReplicaRecord) -> Result<Vec<u8>, String> {
    let data = serde_json::to_vec(record).map_err(|err| format!("failed to encode scanner pause backlog: {err}"))?;
    if data.len() > usize::try_from(MAX_SCANNER_PAUSE_BACKLOG_BYTES).unwrap_or(usize::MAX) {
        return Err("scanner pause backlog exceeds its size bound".to_string());
    }
    Ok(data)
}

fn stable_scanner_pause_backlog_record(
    ledger: &ScannerPauseBacklogLedger,
    committed: Option<&ScannerPauseBacklogCommitRecord>,
    replicas: &[ScannerPauseBacklogReplicaId],
) -> ScannerPauseBacklogReplicaRecord {
    let committed = committed
        .cloned()
        .unwrap_or_else(|| ScannerPauseBacklogCommitRecord::new(ledger.clone(), replicas.to_vec()));
    ScannerPauseBacklogReplicaRecord::new(Some(ledger.clone()), Some(committed))
}

fn commit_scanner_pause_backlog_record(
    stable: Option<&ScannerPauseBacklogLedger>,
    ledger: &ScannerPauseBacklogLedger,
    replicas: &[ScannerPauseBacklogReplicaId],
) -> ScannerPauseBacklogReplicaRecord {
    ScannerPauseBacklogReplicaRecord::new(
        stable.cloned(),
        Some(ScannerPauseBacklogCommitRecord::new(ledger.clone(), replicas.to_vec())),
    )
}

fn claim_scanner_pause_backlog_writer(ledger: &ScannerPauseBacklogLedger, now: u64) -> Result<ScannerPauseBacklogLedger, String> {
    let mut ledger = ledger.clone();
    ledger.claim_writer(now)?;
    prepare_scanner_pause_backlog_persist(&mut ledger, now)?;
    Ok(ledger)
}

async fn load_scanner_pause_backlog<S>(storeapi: Arc<S>) -> Result<LoadedScannerPauseBacklog, String>
where
    S: ScannerStorage,
{
    let replicas = read_scanner_pause_backlog_replicas(storeapi).await;
    if replicas.is_empty() {
        return Err("scanner pause backlog has no surviving storage replicas".to_string());
    }
    select_scanner_pause_backlog_replicas(replicas).map_err(|failure| failure.to_string())
}

async fn ensure_no_pending_retiring_pool_handoff<S>(storeapi: Arc<S>, loaded: &LoadedScannerPauseBacklog) -> Result<(), String>
where
    S: ScannerStorage,
{
    if loaded.durable {
        return Ok(());
    }
    // When a newly expanded cluster immediately starts decommissioning the
    // source pool before the scanner has repaired membership onto the new
    // writable pool(s), all writable sets read as `Missing` while the
    // retiring source pool still holds the authoritative native ledger.
    // Bootstrapping an independent generation on the new writable pool(s)
    // here would create equal-size or competing source/target commit proofs
    // that block decommission retirement (`HandoffConflict`). Defer writer
    // bootstrap until decommission hands off and retires the source replica.
    let writable_pools = loaded
        .replicas
        .iter()
        .map(|replica| replica.id.pool_index)
        .collect::<BTreeSet<_>>();
    let mut retiring_sets = Vec::new();
    for set in storeapi.all_set_disks() {
        let id = ScannerPauseBacklogReplicaId::from_set(&set).map_err(|err| err.to_string())?;
        if !writable_pools.contains(&id.pool_index) {
            retiring_sets.push(set);
        }
    }
    if !retiring_sets.is_empty() {
        let retiring_cohort = select_scanner_pause_backlog_cohort_from_sets(&retiring_sets);
        let retiring_replicas = stream::iter(retiring_cohort.into_iter().map(read_scanner_pause_backlog_replica))
            .buffer_unordered(16)
            .collect::<Vec<_>>()
            .await;
        if retiring_replicas
            .iter()
            .any(|replica| !matches!(replica.state, ScannerPauseBacklogReplicaState::Missing))
        {
            return Err(
                "scanner pause backlog handoff from a retiring pool is still pending on surviving writable sets".to_string(),
            );
        }
    }
    Ok(())
}

fn select_scanner_pause_backlog_cohort_from_sets(sets: &[Arc<SetDisks>]) -> Vec<Arc<SetDisks>> {
    let mut by_pool: std::collections::BTreeMap<usize, Vec<Arc<SetDisks>>> = std::collections::BTreeMap::new();
    for set in sets {
        by_pool.entry(set.pool_index).or_default().push(Arc::clone(set));
    }
    let mut selected = Vec::new();
    for (_, mut pool_sets) in by_pool {
        pool_sets.sort_by_key(|set| set.set_index);
        if pool_sets.len() <= ECStore::SCANNER_PAUSE_BACKLOG_COHORT_POOL_THRESHOLD {
            selected.extend(pool_sets);
        } else {
            let mid = pool_sets.len() / 2;
            let last = pool_sets.len() - 1;
            selected.push(Arc::clone(&pool_sets[0]));
            selected.push(Arc::clone(&pool_sets[mid]));
            selected.push(Arc::clone(&pool_sets[last]));
        }
    }
    selected
}

fn cohort_replica_requires_full_membership(replica: &ScannerPauseBacklogReplica, cohort: &[ScannerPauseBacklogReplica]) -> bool {
    match &replica.state {
        ScannerPauseBacklogReplicaState::Valid(record) => match &record.committed {
            Some(committed) => committed.replicas.iter().any(|member| {
                !cohort.iter().any(|candidate| {
                    member.set_id.is_some_and(|id| candidate.id.set_id == Some(id))
                        || (member.set_id.is_none()
                            && candidate.id.pool_index == member.pool_index
                            && candidate.id.set_index == member.set_index)
                })
            }),
            // Legacy stable-only record without a commit membership proof: consult all
            // writable sets so stable consensus cannot drop legacy members.
            None => record.stable.is_some(),
        },
        // If a cohort member could not be read cleanly, read full membership so we
        // never miss a legacy commit proof stored on other sets.
        ScannerPauseBacklogReplicaState::Unavailable(_) | ScannerPauseBacklogReplicaState::Invalid(_) => true,
        ScannerPauseBacklogReplicaState::Missing | ScannerPauseBacklogReplicaState::FutureSchema(_) => false,
    }
}

async fn read_scanner_pause_backlog_replicas<S>(storeapi: Arc<S>) -> Vec<ScannerPauseBacklogReplica>
where
    S: ScannerStorage,
{
    let all_writable = storeapi.scanner_pause_backlog_writable_set_disks().await;
    let cohort = select_scanner_pause_backlog_cohort_from_sets(&all_writable);
    let mut replicas = stream::iter(cohort.iter().cloned().map(read_scanner_pause_backlog_replica))
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    if cohort.len() < all_writable.len()
        && replicas
            .iter()
            .any(|replica| cohort_replica_requires_full_membership(replica, &replicas))
    {
        let cohort_keys: BTreeSet<(usize, usize)> = cohort.iter().map(|set| (set.pool_index, set.set_index)).collect();
        let remaining = all_writable
            .into_iter()
            .filter(|set| !cohort_keys.contains(&(set.pool_index, set.set_index)));
        let extra = stream::iter(remaining.map(read_scanner_pause_backlog_replica))
            .buffer_unordered(16)
            .collect::<Vec<_>>()
            .await;
        replicas.extend(extra);
        replicas.sort_by_key(|replica| (replica.id.pool_index, replica.id.set_index));
    }
    replicas
}

async fn write_scanner_pause_backlog_record<S>(
    storeapi: Arc<S>,
    loaded: &LoadedScannerPauseBacklog,
    record: ScannerPauseBacklogReplicaRecord,
) -> Result<(), String>
where
    S: ScannerStorage,
{
    write_scanner_pause_backlog_record_to(storeapi, loaded, record, None).await
}

/// Publish `record` to the loaded cohort, or only to `only` when given. A
/// subset publication stops at its first failure so no later member is written.
async fn write_scanner_pause_backlog_record_to<S>(
    storeapi: Arc<S>,
    loaded: &LoadedScannerPauseBacklog,
    record: ScannerPauseBacklogReplicaRecord,
    only: Option<BTreeSet<ScannerPauseBacklogReplicaId>>,
) -> Result<(), String>
where
    S: ScannerStorage,
{
    let data = encode_scanner_pause_backlog_record(&record)?;

    let all_writable = storeapi.scanner_pause_backlog_writable_set_disks().await;
    if all_writable.is_empty() {
        return Err("scanner pause backlog has no surviving writable set".to_string());
    }
    let loaded_ids = loaded.replicas.iter().map(|replica| replica.id).collect::<BTreeSet<_>>();
    let cohort = select_scanner_pause_backlog_cohort_from_sets(&all_writable);
    let cohort_ids = cohort
        .iter()
        .map(|set| ScannerPauseBacklogReplicaId::from_set(set))
        .collect::<Result<BTreeSet<_>, _>>()
        .map_err(|error| error.to_string())?;
    let all_writable_ids = all_writable
        .iter()
        .map(|set| ScannerPauseBacklogReplicaId::from_set(set))
        .collect::<Result<BTreeSet<_>, _>>()
        .map_err(|error| error.to_string())?;
    let (writable, writable_ids) = if loaded_ids == cohort_ids {
        (cohort, cohort_ids)
    } else if loaded_ids == all_writable_ids {
        (all_writable, all_writable_ids)
    } else {
        return Err("scanner pause backlog replica topology changed during commit".to_string());
    };

    let revisions = loaded
        .replicas
        .iter()
        .filter_map(|replica| replica.revision.clone().map(|revision| (replica.id, revision)))
        .collect::<HashMap<_, _>>();
    let writable_pool_indices: Arc<[usize]> = writable_ids
        .iter()
        .map(|id| id.pool_index)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    // Replica writes can share the pool namespace or the fixed multipool lock.
    // Finish each write before starting another acquisition for this publication.
    // Own the whole selected cohort so canceling the waiter cannot abandon
    // replicas that have not started their serialized write yet.
    let results = tokio::spawn(async move {
        let mut results = Vec::with_capacity(writable.len());
        for set in writable {
            let id = ScannerPauseBacklogReplicaId::from_set(&set).map_err(|error| error.to_string())?;
            if only.as_ref().is_some_and(|only| !only.contains(&id)) {
                continue;
            }
            let result = match revisions.get(&id) {
                Some(revision) => storeapi
                    .clone()
                    .save_scanner_pause_backlog_replica_for_membership(
                        id.pool_index,
                        id.set_index,
                        data.clone(),
                        revision.preconditions(),
                        Arc::clone(&writable_pool_indices),
                    )
                    .await
                    .map_err(|err| err.to_string()),
                None => Err("replica revision is unavailable".to_string()),
            };
            let failed = result.is_err();
            results.push((id, result));
            if failed && only.is_some() {
                break;
            }
        }
        Ok::<_, String>(results)
    })
    .await
    .map_err(|err| format!("scanner pause backlog publication owner failed: {err}"))??;

    let failures = results
        .iter()
        .filter_map(|(id, result)| {
            result
                .as_ref()
                .err()
                .map(|err| format!("pool {} set {}: {err}", id.pool_index, id.set_index))
        })
        .collect::<Vec<_>>();
    if !failures.is_empty() {
        return Err(format!(
            "scanner pause backlog commit did not reach every surviving set ({})",
            failures.join("; ")
        ));
    }
    Ok(())
}

async fn stabilize_scanner_pause_backlog<S>(
    storeapi: Arc<S>,
    loaded: &LoadedScannerPauseBacklog,
) -> Result<LoadedScannerPauseBacklog, String>
where
    S: ScannerStorage,
{
    // A new rollback proof names only members that already store a record, so
    // a missing member that fails this write never becomes a named member whose
    // absence reads as a lost record. Missing members are written first and the
    // first failure stops the publication: a member that only read as missing
    // rejects the create, and no proof, new or seeded from an old commit, then
    // overwrites the other members while omitting its record. Once every member
    // holds this proof, the next commit adopts the full membership.
    let missing = loaded
        .replicas
        .iter()
        .filter(|replica| matches!(replica.state, ScannerPauseBacklogReplicaState::Missing))
        .map(|replica| replica.id)
        .collect::<BTreeSet<_>>();
    let mut members = loaded
        .replicas
        .iter()
        .map(|replica| replica.id)
        .filter(|id| !missing.contains(id))
        .collect::<Vec<_>>();
    members.sort_unstable();
    let record = stable_scanner_pause_backlog_record(&loaded.ledger, loaded.authoritative_commit.as_ref(), &members);
    if !missing.is_empty() {
        write_scanner_pause_backlog_record_to(storeapi.clone(), loaded, record.clone(), Some(missing)).await?;
        write_scanner_pause_backlog_record_to(storeapi.clone(), loaded, record, Some(members.iter().copied().collect())).await?;
    } else {
        write_scanner_pause_backlog_record(storeapi.clone(), loaded, record).await?;
    }
    let stabilized = load_scanner_pause_backlog(storeapi).await?;
    if stabilized.ledger != loaded.ledger || !stabilized.all_current_replicas_stable() {
        return Err("scanner pause backlog failed to stabilize its last committed generation".to_string());
    }
    Ok(stabilized)
}

fn committed_scanner_pause_backlog_pending_reload(
    ledger: ScannerPauseBacklogLedger,
    replica_count: usize,
) -> LoadedScannerPauseBacklog {
    LoadedScannerPauseBacklog {
        ledger,
        durable: true,
        persistence_state: "committed_reload_pending".to_string(),
        replicas: Vec::new(),
        replica_count,
        healthy_replicas: 0,
        stale_or_unavailable_replicas: replica_count,
        stable_matches_ledger: false,
        authoritative_commit: None,
        requires_reload: true,
    }
}

async fn persist_scanner_pause_backlog<S>(
    storeapi: Arc<S>,
    loaded: &LoadedScannerPauseBacklog,
    ledger: ScannerPauseBacklogLedger,
) -> Result<LoadedScannerPauseBacklog, String>
where
    S: ScannerStorage,
{
    let mut base = if loaded.requires_reload {
        let reloaded = load_scanner_pause_backlog(storeapi.clone()).await?;
        if reloaded.ledger != loaded.ledger {
            return Err(format!(
                "scanner pause backlog reload advanced to writer epoch {} generation {}",
                reloaded.ledger.writer_epoch, reloaded.ledger.generation
            ));
        }
        reloaded
    } else {
        loaded.clone()
    };
    if base.durable && !base.all_current_replicas_stable() {
        base = stabilize_scanner_pause_backlog(storeapi.clone(), &base).await?;
    } else if !base.durable {
        ensure_no_pending_retiring_pool_handoff(storeapi.clone(), &base).await?;
    }

    let replicas = scanner_pause_backlog_replica_ids(&base.replicas);
    let record = commit_scanner_pause_backlog_record(base.durable.then_some(&base.ledger), &ledger, &replicas);
    write_scanner_pause_backlog_record(storeapi.clone(), &base, record).await?;

    match load_scanner_pause_backlog(storeapi.clone()).await {
        Ok(committed) if committed.ledger == ledger => match stabilize_scanner_pause_backlog(storeapi, &committed).await {
            Ok(stabilized) => Ok(stabilized),
            Err(_) => Ok(committed_scanner_pause_backlog_pending_reload(ledger, base.replica_count)),
        },
        Ok(_) | Err(_) => Ok(committed_scanner_pause_backlog_pending_reload(ledger, base.replica_count)),
    }
}

pub(super) struct ScannerPauseBacklogController<S: ScannerStorage> {
    storeapi: Arc<S>,
    loaded: LoadedScannerPauseBacklog,
    persistence_disabled: bool,
    persistence_retry_at_unix_secs: u64,
}

impl<S> ScannerPauseBacklogController<S>
where
    S: ScannerStorage,
{
    pub(super) async fn claim(storeapi: Arc<S>, now: u64) -> Result<Self, String> {
        let loaded = load_scanner_pause_backlog(storeapi.clone()).await?;
        ensure_no_pending_retiring_pool_handoff(storeapi.clone(), &loaded).await?;
        let ledger = claim_scanner_pause_backlog_writer(&loaded.ledger, now)?;
        let loaded = persist_scanner_pause_backlog(storeapi.clone(), &loaded, ledger).await?;
        set_runtime_error(None);
        let controller = Self {
            storeapi,
            loaded,
            persistence_disabled: false,
            persistence_retry_at_unix_secs: 0,
        };
        controller.record_status(now);
        Ok(controller)
    }

    /// Run without a durable ledger (rustfs/rustfs#8251). Cycles are not
    /// skipped: publication stays fenced by data movement, and the claim is
    /// retried by `observe` once the refresh interval has passed.
    pub(super) fn unavailable(storeapi: Arc<S>, error: String, now: u64) -> Self {
        set_runtime_error(Some(degraded_runtime_error(error)));
        let loaded = LoadedScannerPauseBacklog {
            ledger: ScannerPauseBacklogLedger::default(),
            durable: false,
            persistence_state: SCANNER_PAUSE_BACKLOG_PERSISTENCE_DEGRADED.to_string(),
            replicas: Vec::new(),
            replica_count: 0,
            healthy_replicas: 0,
            stale_or_unavailable_replicas: 0,
            stable_matches_ledger: true,
            authoritative_commit: None,
            requires_reload: false,
        };
        let controller = Self {
            storeapi,
            loaded,
            persistence_disabled: true,
            persistence_retry_at_unix_secs: now.saturating_add(SCANNER_PAUSE_REFRESH_INTERVAL_SECONDS),
        };
        controller.record_status(now);
        controller
    }

    pub(super) fn scheduling_delay(&self, now: u64, usage_bootstrap_rebuild_pending: bool) -> Option<Duration> {
        if self.persistence_disabled {
            // A degraded ledger follows the ordinary cadence; the claim retry
            // rides on each observation instead of forcing a probe schedule.
            return None;
        }
        if usage_bootstrap_rebuild_pending && !self.loaded.ledger.blocks_usage_bootstrap_rebuild() {
            return None;
        }
        match self.loaded.ledger.phase {
            ScannerPauseBacklogPhase::Idle => None,
            ScannerPauseBacklogPhase::Paused => Some(Duration::from_secs(SCANNER_PAUSE_REFRESH_INTERVAL_SECONDS)),
            ScannerPauseBacklogPhase::CatchingUp => {
                Some(Duration::from_secs(self.loaded.ledger.next_attempt_at_unix_secs.saturating_sub(now)))
            }
            ScannerPauseBacklogPhase::RetryExhausted => {
                Some(Duration::from_secs(self.loaded.ledger.next_attempt_at_unix_secs.saturating_sub(now)))
            }
        }
    }

    pub(super) async fn observe(&mut self, observation: ScannerPauseBacklogObservation) {
        if !self.try_recover_persistence(observation.now_unix_secs).await {
            return;
        }
        self.persist_mutation(observation.now_unix_secs, |ledger| ledger.apply_observation(observation))
            .await;
    }

    pub(super) async fn begin_attempt(&mut self, now: u64) -> ScannerPauseBacklogAttemptDecision {
        self.begin_attempt_with(now, ScannerPauseBacklogLedger::begin_attempt).await
    }

    pub(super) async fn begin_usage_bootstrap_rebuild_attempt(&mut self, now: u64) -> ScannerPauseBacklogAttemptDecision {
        self.begin_attempt_with(now, ScannerPauseBacklogLedger::begin_usage_bootstrap_rebuild_attempt)
            .await
    }

    async fn begin_attempt_with(
        &mut self,
        now: u64,
        begin: fn(&mut ScannerPauseBacklogLedger, u64) -> ScannerPauseBacklogAttemptDecision,
    ) -> ScannerPauseBacklogAttemptDecision {
        if self.persistence_disabled {
            return ScannerPauseBacklogAttemptDecision::Degraded;
        }
        let mut candidate = self.loaded.ledger.clone();
        let decision = begin(&mut candidate, now);
        if candidate == self.loaded.ledger {
            self.record_status(now);
            return decision;
        }
        if let Err(err) = prepare_scanner_pause_backlog_persist(&mut candidate, now) {
            self.disable_persistence(err, now);
            return ScannerPauseBacklogAttemptDecision::Degraded;
        }
        match persist_scanner_pause_backlog(self.storeapi.clone(), &self.loaded, candidate).await {
            Ok(loaded) => {
                self.loaded = loaded;
                set_runtime_error(None);
                self.record_status(now);
                decision
            }
            Err(err) => {
                self.disable_persistence(err, now);
                ScannerPauseBacklogAttemptDecision::Degraded
            }
        }
    }

    pub(super) async fn finish_attempt(
        &mut self,
        serial: u64,
        outcome: ScannerCycleOutcome,
        observation: ScannerPauseBacklogObservation,
    ) {
        self.persist_mutation(observation.now_unix_secs, |ledger| {
            ledger.finish_attempt(serial, outcome.into(), observation)
        })
        .await;
    }

    pub(super) async fn observe_cycle_outcome(
        &mut self,
        outcome: ScannerCycleOutcome,
        observation: ScannerPauseBacklogObservation,
    ) {
        self.persist_mutation(observation.now_unix_secs, |ledger| {
            ledger.observe_cycle_outcome(outcome.into(), observation)
        })
        .await;
    }

    async fn persist_mutation(&mut self, now: u64, mutate: impl FnOnce(&mut ScannerPauseBacklogLedger)) {
        if self.persistence_disabled {
            return;
        }
        let mut candidate = self.loaded.ledger.clone();
        mutate(&mut candidate);
        if candidate == self.loaded.ledger {
            self.record_status(now);
            return;
        }
        if let Err(err) = prepare_scanner_pause_backlog_persist(&mut candidate, now) {
            self.disable_persistence(err, now);
            return;
        }
        match persist_scanner_pause_backlog(self.storeapi.clone(), &self.loaded, candidate).await {
            Ok(loaded) => {
                self.loaded = loaded;
                set_runtime_error(None);
                self.record_status(now);
            }
            Err(err) => self.disable_persistence(err, now),
        }
    }

    fn disable_persistence(&mut self, error: String, now: u64) {
        self.persistence_disabled = true;
        self.persistence_retry_at_unix_secs = now.saturating_add(SCANNER_PAUSE_REFRESH_INTERVAL_SECONDS);
        self.loaded.persistence_state = SCANNER_PAUSE_BACKLOG_PERSISTENCE_DEGRADED.to_string();
        set_runtime_error(Some(degraded_runtime_error(error)));
        self.record_status(now);
    }

    async fn try_recover_persistence(&mut self, now: u64) -> bool {
        if !self.persistence_disabled {
            return true;
        }
        if now < self.persistence_retry_at_unix_secs {
            self.record_status(now);
            return false;
        }
        match Self::claim(self.storeapi.clone(), now).await {
            Ok(controller) => {
                *self = controller;
                true
            }
            Err(error) => {
                self.persistence_retry_at_unix_secs = now.saturating_add(SCANNER_PAUSE_REFRESH_INTERVAL_SECONDS);
                set_runtime_error(Some(degraded_runtime_error(error)));
                self.record_status(now);
                false
            }
        }
    }

    fn record_status(&self, now: u64) {
        let _ = self.loaded.status(now, runtime_error());
    }
}

fn prepare_scanner_pause_backlog_persist(ledger: &mut ScannerPauseBacklogLedger, now: u64) -> Result<(), String> {
    ledger.generation = ledger
        .generation
        .checked_add(1)
        .ok_or_else(|| "scanner pause backlog generation is exhausted".to_string())?;
    ledger.last_updated_at_unix_secs = now;
    ledger.validate()
}

const SCANNER_PAUSE_BACKLOG_PERSISTENCE_DEGRADED: &str = "degraded";

fn degraded_runtime_error(error: String) -> String {
    format!(
        "{error}; scanner cycles continue without a durable pause ledger behind the data-movement fence and the ledger claim is retried at most every {SCANNER_PAUSE_REFRESH_INTERVAL_SECONDS} seconds"
    )
}

fn set_runtime_error(error: Option<String>) {
    *SCANNER_PAUSE_BACKLOG_RUNTIME_ERROR
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = error;
}

fn runtime_error() -> Option<String> {
    SCANNER_PAUSE_BACKLOG_RUNTIME_ERROR
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
}

pub async fn scanner_pause_backlog_status(storeapi: Arc<ECStore>) -> ScannerPauseBacklogStatus {
    let now = unix_now();
    let replicas = read_scanner_pause_backlog_replicas(storeapi).await;
    let replica_count = replicas.len();
    match select_scanner_pause_backlog_replicas(replicas) {
        Ok(loaded) => {
            let mut status = loaded.status(now, runtime_error());
            if status.error.is_some() {
                status.persistence_state = SCANNER_PAUSE_BACKLOG_PERSISTENCE_DEGRADED.to_string();
            }
            if status.error.is_some()
                || !status.durable
                || status.stale_or_unavailable_replicas > 0
                || status.persistence_state != "healthy"
            {
                status.replica_diagnostics = Some(scanner_pause_backlog_replica_diagnostics(loaded.replicas));
            }
            status
        }
        Err(failure) => {
            let runtime = runtime_error();
            let persistence_state = if runtime.is_some() {
                SCANNER_PAUSE_BACKLOG_PERSISTENCE_DEGRADED
            } else {
                "unavailable"
            };
            let error = runtime.map_or(failure.to_string(), |runtime| format!("{failure}; {runtime}"));
            let replica_diagnostics = scanner_pause_backlog_replica_diagnostics(failure.replicas);
            status_from_ledger(
                &ScannerPauseBacklogLedger::default(),
                now,
                persistence_state.to_string(),
                false,
                replica_count,
                0,
                replica_count,
                false,
                true,
                Some(error),
                Some(replica_diagnostics),
            )
        }
    }
}

pub(super) fn scanner_pause_backlog_now() -> u64 {
    unix_now()
}

#[cfg(test)]
mod tests {
    use super::*;

    const NATIVE_RETIREMENT_DRIVES_PER_SET: usize = 2;

    #[test]
    fn replica_diagnostics_move_snapshot_buffers_and_preserve_json() {
        let mut stable = durable_ledger(100);
        stable.generation = 7;
        stable.writer_epoch = 3;
        let mut committed = stable.clone();
        committed.generation = 11;
        committed.writer_epoch = 5;
        let members = vec![replica_id(0, 1), replica_id(1, 0)];
        let members_buffer = members.as_ptr();
        let revision = "native-revision".to_string();
        let revision_buffer = revision.as_ptr();
        let reason = "temporary read error".to_string();
        let reason_buffer = reason.as_ptr();
        let record =
            ScannerPauseBacklogReplicaRecord::new(Some(stable), Some(ScannerPauseBacklogCommitRecord::new(committed, members)));
        record
            .validate()
            .expect("the diagnostic fixture must satisfy the persisted record contract");
        let diagnostics = scanner_pause_backlog_replica_diagnostics(vec![
            ScannerPauseBacklogReplica {
                id: replica_id(0, 1),
                revision: Some(DataUsageCacheRevision::Etag(revision)),
                state: ScannerPauseBacklogReplicaState::Valid(Box::new(record)),
            },
            ScannerPauseBacklogReplica {
                id: replica_id(1, 0),
                revision: None,
                state: ScannerPauseBacklogReplicaState::Unavailable(reason),
            },
        ]);
        assert_eq!(diagnostics[0].revision.as_ref().expect("revision").as_ptr(), revision_buffer);
        assert_eq!(diagnostics[0].committed_replicas.as_ref().expect("membership").as_ptr(), members_buffer);
        assert_eq!(diagnostics[1].error.as_ref().expect("read error").as_ptr(), reason_buffer);
        assert_eq!(
            serde_json::to_value(diagnostics).expect("diagnostics must serialize"),
            serde_json::json!([
                {
                    "pool_index": 0, "set_index": 1, "state": "valid", "revision": "native-revision",
                    "stable_generation": 7, "stable_writer_epoch": 3,
                    "committed_generation": 11, "committed_writer_epoch": 5,
                    "committed_replica_count": 2,
                    "committed_replicas": [{"pool_index": 0, "set_index": 1}, {"pool_index": 1, "set_index": 0}],
                    "error": null
                },
                {
                    "pool_index": 1, "set_index": 0, "state": "unavailable", "revision": null,
                    "stable_generation": null, "stable_writer_epoch": null,
                    "committed_generation": null, "committed_writer_epoch": null,
                    "committed_replica_count": null, "committed_replicas": null,
                    "error": "temporary read error"
                }
            ])
        );
    }

    fn run_native_retirement_test<C, F>(case: C)
    where
        C: FnOnce() -> F + Send + 'static,
        F: std::future::Future<Output = ()> + 'static,
    {
        run_native_retirement_test_with_budget(Duration::from_secs(180), case);
    }

    fn run_native_retirement_test_with_budget<C, F>(budget: Duration, case: C)
    where
        C: FnOnce() -> F + Send + 'static,
        F: std::future::Future<Output = ()> + 'static,
    {
        std::thread::Builder::new()
            .name("native-scanner-retirement".to_string())
            .stack_size(8 * rustfs_config::DEFAULT_THREAD_STACK_SIZE)
            .spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("native retirement test runtime")
                    .block_on(async {
                        tokio::time::timeout(budget, case())
                            .await
                            .expect("native retirement scenario must finish within its fixed budget");
                    });
            })
            .expect("native retirement test thread")
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    }

    async fn native_retirement_store() -> (tempfile::TempDir, Arc<ECStore>) {
        native_pause_backlog_store(3, 2).await
    }

    async fn native_pause_backlog_store(pool_count: usize, sets_per_pool: usize) -> (tempfile::TempDir, Arc<ECStore>) {
        register_scanner_pause_backlog_retirement();
        let root = tempfile::tempdir().expect("native retirement fixture directory");
        let store = super::super::tests::setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(
            root.path(),
            false,
            pool_count,
            sets_per_pool,
            NATIVE_RETIREMENT_DRIVES_PER_SET,
            false,
        )
        .await;
        (root, store)
    }

    #[test]
    #[serial_test::serial]
    fn native_legacy_upgrade_and_pool_reindex_preserve_backlog_authority() {
        assert_native_legacy_upgrade_and_pool_reindex_preserve_backlog_authority(false);
    }

    #[test]
    #[serial_test::serial]
    fn native_pool_reindex_with_failed_membership_publication_preserves_authority() {
        assert_native_legacy_upgrade_and_pool_reindex_preserve_backlog_authority(true);
    }

    fn assert_native_legacy_upgrade_and_pool_reindex_preserve_backlog_authority(fail_publication: bool) {
        run_native_retirement_test(async move || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

            let (root, store) = native_pause_backlog_store(3, 1).await;
            let now = unix_now();
            let original = seed_native_expansion_ledger(&store, now).await;
            // Model bytes written by the previous positional-membership writer.
            for id in native_replica_ids(&store) {
                let (bytes, _) = native_replica_bytes(&store.pools[id.pool_index].disk_set[0]).await;
                let ScannerPauseBacklogReplicaState::Valid(mut record) = decode_scanner_pause_backlog_ledger(&bytes) else {
                    panic!("native seed is valid");
                };
                record.replica_schema_version = 1;
                for member in &mut record.committed.as_mut().expect("seed commit").replicas {
                    member.set_id = None;
                }
                record.validate().expect("previous schema fixture");
                replace_native_pause_backlog_replica(&store, id, *record).await;
            }
            let fault =
                NativeScannerPauseBacklogWriteFault::fail_before_write(Arc::clone(&store.pools[1].disk_set[0]), "publish", 1);
            assert!(
                ScannerPauseBacklogController::claim(Arc::clone(&store), now + 60)
                    .await
                    .is_err()
            );
            drop(fault);
            let interrupted = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("mixed legacy and bound records retain the rollback proof");
            assert_eq!(interrupted.ledger, original);
            let upgraded = ScannerPauseBacklogController::claim(Arc::clone(&store), now + 61)
                .await
                .expect("retry finishes the format upgrade");
            let expected = upgraded.loaded.ledger.clone();
            drop(upgraded);
            for pool in &store.pools {
                let (bytes, _) = native_replica_bytes(&pool.disk_set[0]).await;
                let ScannerPauseBacklogReplicaState::Valid(record) = decode_scanner_pause_backlog_ledger(&bytes) else {
                    panic!("upgraded native record is valid");
                };
                assert_eq!(record.replica_schema_version, 1);
                assert!(
                    record
                        .committed
                        .expect("upgraded membership")
                        .replicas
                        .iter()
                        .all(|id| id.set_id.is_some())
                );
            }
            let surviving_id = native_replica_id(&store, 2, 0).set_id;
            let (source, _) = native_replica_bytes(&store.pools[1].disk_set[0]).await;
            store
                .prepare_scanner_pause_backlog_retirement_for_test(1, source.len() * 2)
                .await
                .expect("start retiring the middle pool");
            store
                .retire_scanner_pause_backlog_for_test(1, 0)
                .await
                .expect("hand off the native backlog");
            store
                .complete_scanner_pause_backlog_retirement_for_test(1)
                .await
                .expect("persist the completed middle pool through the ILM receipt checks");
            shutdown_native_retirement_store(store).await;

            // Persist the retirement before appending a replacement pool.
            let surviving = super::super::tests::setup_scanner_cycle_store_with_pool_order(
                root.path(),
                false,
                &[0, 2],
                1,
                NATIVE_RETIREMENT_DRIVES_PER_SET,
                false,
            )
            .await;
            assert_eq!(native_replica_id(&surviving, 1, 0).set_id, surviving_id);
            shutdown_native_retirement_store(surviving).await;

            let reordered = super::super::tests::setup_scanner_cycle_store_with_pool_order(
                root.path(),
                false,
                &[0, 2, 3],
                1,
                NATIVE_RETIREMENT_DRIVES_PER_SET,
                false,
            )
            .await;
            assert_eq!(native_replica_id(&reordered, 1, 0).set_id, surviving_id);
            assert_ne!(native_replica_id(&reordered, 2, 0).set_id, surviving_id);
            let loaded = load_scanner_pause_backlog(Arc::clone(&reordered))
                .await
                .expect("removing a middle pool and appending a new one preserves native authority");
            assert_eq!(loaded.ledger, expected);
            assert_eq!(loaded.persistence_state, "membership_repair_pending");
            if fail_publication {
                // Match the reported partial publication: the two existing
                // pools reject the new commit while the replacement accepts it.
                let faults = [0, 1].map(|pool| {
                    NativeScannerPauseBacklogWriteFault::fail_before_write(
                        Arc::clone(&reordered.pools[pool].disk_set[0]),
                        "publish",
                        2,
                    )
                });
                let error = ScannerPauseBacklogController::claim(Arc::clone(&reordered), now + 120)
                    .await
                    .err()
                    .expect("the incomplete publication must fail");
                assert!(error.contains("pool 0 set 0") && error.contains("pool 1 set 0"), "{error}");
                drop(faults);
                let recovered = load_scanner_pause_backlog(Arc::clone(&reordered))
                    .await
                    .expect("partial publication after reindexing retains proven authority");
                assert_eq!(recovered.ledger, expected);
                assert!(recovered.durable);
            }
            let (source, _) = native_replica_bytes(&reordered.pools[1].disk_set[0]).await;
            reordered
                .prepare_scanner_pause_backlog_retirement_for_test(1, source.len() * 2)
                .await
                .expect("retire the reindexed member before a scanner writer completes the membership change");
            reordered
                .retire_scanner_pause_backlog_for_test(1, 0)
                .await
                .expect("retirement uses the same bound authority");
            let surviving = load_scanner_pause_backlog(Arc::clone(&reordered))
                .await
                .expect("remaining members retain the complete ledger");
            assert_eq!(surviving.ledger, expected);
            assert!(surviving.all_current_replicas_stable());
            shutdown_native_retirement_store(reordered).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_wide_pool_upgrade_recovers_full_membership_commit_before_stabilization() {
        run_native_retirement_test(async || {
            let (_root, store) = native_pause_backlog_store(1, 5).await;
            let now = unix_now();
            let stable = durable_ledger(now);
            let committed = claim_scanner_pause_backlog_writer(&stable, now + 1).expect("next durable generation");
            let members = native_replica_ids(&store);
            assert_eq!(members.len(), 5);
            let record = replica_record_for_members(&stable, &committed, &members);
            for member in &members {
                replace_native_pause_backlog_replica(&store, *member, record.clone()).await;
            }

            // Older writers acknowledge a complete commit even if stabilization
            // fails. An upgrade must read every member of that existing proof.
            let recovered = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("recover old complete commit");
            assert_eq!(
                recovered.ledger, committed,
                "a committed generation must not roll back to its older stable value"
            );
            assert_eq!(recovered.replica_count, members.len());
            assert_eq!(recovered.persistence_state, "committed_pending_stabilization");
            let stabilized = stabilize_scanner_pause_backlog(Arc::clone(&store), &recovered)
                .await
                .expect("stabilize every legacy member");
            assert_eq!(stabilized.ledger, committed);
            assert!(stabilized.all_current_replicas_stable());
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_ultrawide_pool_uses_bounded_three_set_cohort_on_fresh_bootstrap() {
        run_native_retirement_test(async || {
            let (_root, store) = native_pause_backlog_store(1, 36).await;
            let now = unix_now();
            let controller = ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .expect("bootstrap ultra-wide 36-set pool with bounded 3-set cohort");
            assert_eq!(controller.loaded.replica_count, 3);
            // Selection is ordered, but the concurrent reads can finish in any order.
            let writable = store.scanner_pause_backlog_writable_set_disks().await;
            let selected = select_scanner_pause_backlog_cohort_from_sets(&writable);
            assert_eq!(selected.iter().map(|set| set.set_index).collect::<Vec<_>>(), [0, 18, 35]);
            let expected = [0, 18, 35].map(|index| native_replica_id(&store, 0, index));
            assert_eq!(scanner_pause_backlog_replica_ids(&controller.loaded.replicas), expected);
            assert!(controller.loaded.all_current_replicas_stable());
            let reloaded = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("reload bounded 3-set cohort");
            assert_eq!(reloaded.replica_count, 3);
            assert_eq!(scanner_pause_backlog_replica_ids(&reloaded.replicas), expected);
            assert_eq!(reloaded.ledger, controller.loaded.ledger);
            drop(controller);
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_ultrawide_pool_upgrade_recovers_full_membership_commit_before_stabilization() {
        run_native_retirement_test(async || {
            let (_root, store) = native_pause_backlog_store(1, 36).await;
            let now = unix_now();
            let stable = durable_ledger(now);
            let committed = claim_scanner_pause_backlog_writer(&stable, now + 1).expect("next durable generation");
            let members = native_replica_ids(&store);
            assert_eq!(members.len(), 36);
            let record = replica_record_for_members(&stable, &committed, &members);
            for member in &members {
                replace_native_pause_backlog_replica(&store, *member, record.clone()).await;
            }

            // Even when a pool exceeds the 32-set cohort threshold, probing the 3-set
            // cohort discovers the legacy 36-member commit proof and reads every member.
            let recovered = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("recover legacy 36-set commit proof");
            assert_eq!(recovered.ledger, committed);
            assert_eq!(recovered.replica_count, 36);
            assert_eq!(recovered.persistence_state, "committed_pending_stabilization");
            let stabilized = stabilize_scanner_pause_backlog(Arc::clone(&store), &recovered)
                .await
                .expect("stabilize every legacy member");
            assert_eq!(stabilized.ledger, committed);
            assert_eq!(stabilized.replica_count, 36);
            assert!(stabilized.all_current_replicas_stable());
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_single_pool_partial_commit_converges_across_24_sets() {
        run_native_retirement_test(async || {
            set_runtime_error(None);
            let (_root, store) = native_pause_backlog_store(1, 24).await;
            let now = unix_now();
            let mut controller = ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .expect("bootstrap the single-pool ledger");
            controller.observe(observation(now + 1, true, 7)).await;
            controller.observe(observation(now + 2, false, 7)).await;
            let stable = controller.loaded.ledger.clone();
            assert!(stable.pending_full_scan);
            let ids = scanner_pause_backlog_replica_ids(&controller.loaded.replicas);
            assert_eq!(ids.len(), 24);
            let old_commit = controller
                .loaded
                .authoritative_commit
                .clone()
                .expect("initial full membership proof");
            drop(controller);
            let candidate = claim_scanner_pause_backlog_writer(&stable, now + 3).expect("interrupted writer generation");
            let new_commit = ScannerPauseBacklogCommitRecord::new(candidate, ids.clone());
            for (index, id) in ids.iter().enumerate() {
                let commit = if index < 12 { &new_commit } else { &old_commit };
                replace_native_pause_backlog_replica(
                    &store,
                    *id,
                    ScannerPauseBacklogReplicaRecord::new(Some(stable.clone()), Some(commit.clone())),
                )
                .await;
            }

            let metric_status = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("the common rollback must be selectable")
                .status(now + 3, None);
            assert_eq!(metric_status.persistence_state, "rolled_back_partial_commit");
            assert!(
                metric_status.replica_diagnostics.is_none(),
                "metrics must not allocate discarded replica diagnostics"
            );
            let status = scanner_pause_backlog_status(Arc::clone(&store)).await;
            assert_eq!(status.persistence_state, "rolled_back_partial_commit");
            assert_eq!(status.healthy_replicas, 0);
            assert_eq!(status.replica_count, 24);
            assert_eq!(status.generation, stable.generation);
            let diagnostics = status.replica_diagnostics.expect("partial commit must expose every replica");
            assert_eq!(diagnostics.len(), 24);
            assert!(
                diagnostics
                    .iter()
                    .all(|replica| replica.committed_replicas.as_ref() == Some(&ids))
            );
            let expected = claim_scanner_pause_backlog_writer(&stable, now + 4).expect("recovery writer generation");
            let recovered = ScannerPauseBacklogController::claim(Arc::clone(&store), now + 4)
                .await
                .expect("the common stable rollback must converge without resetting the ledger");
            assert_current_native_writer_ledger(&store, &expected).await;
            assert!(recovered.loaded.ledger.pending_full_scan);
            assert_eq!(recovered.loaded.ledger.dirty_usage_buckets, 7);
            assert_eq!(recovered.loaded.ledger.writer_epoch, stable.writer_epoch + 1);
            drop(recovered);
            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_single_pool_conflicting_stable_proofs_preserve_all_24_sets() {
        run_native_retirement_test(async || {
            set_runtime_error(None);
            let (_root, store) = native_pause_backlog_store(1, 24).await;
            let now = unix_now();
            let controller = ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .expect("bootstrap the single-pool ledger");
            let stable = controller.loaded.ledger.clone();
            let ids = scanner_pause_backlog_replica_ids(&controller.loaded.replicas);
            assert_eq!(ids.len(), 24);
            drop(controller);
            let first = claim_scanner_pause_backlog_writer(&stable, now + 1).expect("first valid fork");
            let second = claim_scanner_pause_backlog_writer(&stable, now + 2).expect("second valid fork");
            for (index, id) in ids.iter().enumerate() {
                let ledger = if index < 12 { &first } else { &second };
                let commit = ScannerPauseBacklogCommitRecord::new(ledger.clone(), ids.clone());
                replace_native_pause_backlog_replica(
                    &store,
                    *id,
                    ScannerPauseBacklogReplicaRecord::new(Some(ledger.clone()), Some(commit)),
                )
                .await;
            }
            let mut before = Vec::with_capacity(24);
            for set in &store.pools[0].disk_set {
                before.push(native_replica_bytes(set).await);
            }
            let error = match ScannerPauseBacklogController::claim(Arc::clone(&store), now + 3).await {
                Ok(_) => panic!("conflicting rollback proofs must never be reset or arbitrarily selected"),
                Err(error) => error,
            };
            assert!(
                error.contains("neither a surviving membership commit nor a stable rollback point"),
                "{error}"
            );
            let status = scanner_pause_backlog_status(Arc::clone(&store)).await;
            assert_eq!(status.persistence_state, "unavailable");
            assert_eq!(status.replica_count, 24);
            assert_eq!(status.replica_diagnostics.as_ref().map(Vec::len), Some(24));
            for (index, set) in store.pools[0].disk_set.iter().enumerate() {
                assert_eq!(
                    native_replica_bytes(set).await,
                    before[index],
                    "failed recovery must preserve bytes and CAS revisions"
                );
            }
            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_status_reports_missing_and_conflicting_pause_backlog_replicas() {
        run_native_retirement_test(async || {
            set_runtime_error(None);
            let (_root, store) = native_retirement_store().await;

            let empty = scanner_pause_backlog_status(Arc::clone(&store)).await;
            assert_eq!(empty.persistence_state, "missing");
            assert_eq!(empty.replica_count, 6);
            assert_eq!(
                empty.replica_diagnostics.as_ref().map(Vec::len),
                Some(6),
                "initial all-missing membership should be visible without being treated as an error"
            );
            assert!(
                empty
                    .replica_diagnostics
                    .as_ref()
                    .expect("missing replicas should be diagnosed")
                    .iter()
                    .all(|replica| replica.state == ScannerPauseBacklogReplicaStatusState::Missing)
            );

            let stable = durable_ledger(unix_now());
            let members = native_replica_ids(&store);
            let committed = ScannerPauseBacklogCommitRecord::new(stable.clone(), members);
            let record = ScannerPauseBacklogReplicaRecord::new(Some(stable), Some(committed));
            let bytes = encode_scanner_pause_backlog_record(&record).expect("stable replica should encode");
            Arc::clone(&store)
                .save_scanner_pause_backlog_replica(0, 0, bytes, DataUsageCacheRevision::Missing.preconditions())
                .await
                .expect("native fixture should publish its one stable replica");

            let conflicted = scanner_pause_backlog_status(Arc::clone(&store)).await;
            assert_eq!(conflicted.persistence_state, "unavailable");
            assert_eq!(conflicted.replica_count, 6, "failed selection must preserve the actual replica count");
            assert!(
                conflicted
                    .error
                    .as_deref()
                    .is_some_and(|error| error.contains("neither a surviving membership commit"))
            );
            let diagnostics = conflicted
                .replica_diagnostics
                .as_ref()
                .expect("authority conflict should expose per-replica diagnostics");
            assert_eq!(diagnostics.len(), 6);
            assert!(diagnostics.iter().any(|replica| {
                replica.pool_index == 0
                    && replica.set_index == 0
                    && replica.state == ScannerPauseBacklogReplicaStatusState::Valid
                    && replica.stable_generation == Some(1)
                    && replica.committed_generation == Some(1)
                    && replica.committed_replica_count == Some(6)
                    && replica.revision.is_some()
            }));
            assert_eq!(
                diagnostics
                    .iter()
                    .filter(|replica| replica.state == ScannerPauseBacklogReplicaStatusState::Missing)
                    .count(),
                5
            );
            let conflicted_json = serde_json::to_value(&conflicted).expect("status diagnostics should encode as JSON");
            let conflicted_diagnostics = conflicted_json["replica_diagnostics"]
                .as_array()
                .expect("replica diagnostics should serialize as an array");
            assert!(
                conflicted_diagnostics
                    .iter()
                    .any(|replica| { replica["pool_index"] == 0 && replica["set_index"] == 0 && replica["state"] == "valid" })
            );

            for (pool_index, set_index, bytes) in [
                (0, 1, b"invalid backlog JSON".to_vec()),
                (1, 0, br#"{"replica_schema_version":999}"#.to_vec()),
            ] {
                Arc::clone(&store)
                    .save_scanner_pause_backlog_replica(
                        pool_index,
                        set_index,
                        bytes,
                        DataUsageCacheRevision::Missing.preconditions(),
                    )
                    .await
                    .expect("native fixture should publish malformed and future-schema replicas");
            }

            let classified = scanner_pause_backlog_status(Arc::clone(&store)).await;
            assert!(
                classified
                    .error
                    .as_deref()
                    .is_some_and(|error| error.contains("future schema 999"))
            );
            let classified_json = serde_json::to_value(&classified).expect("classified status should encode as JSON");
            let classified_diagnostics = classified_json["replica_diagnostics"]
                .as_array()
                .expect("classified diagnostics should serialize as an array");
            assert!(
                classified_diagnostics
                    .iter()
                    .any(|replica| { replica["pool_index"] == 0 && replica["set_index"] == 1 && replica["state"] == "invalid" })
            );
            assert!(classified_diagnostics.iter().any(|replica| {
                replica["pool_index"] == 1 && replica["set_index"] == 0 && replica["state"] == "future_schema"
            }));
            assert!(classified_diagnostics.iter().any(|replica| {
                replica["pool_index"] == 0
                    && replica["set_index"] == 1
                    && replica["error"].as_str().is_some_and(|reason| !reason.is_empty())
            }));

            let unavailable = scanner_pause_backlog_replica_diagnostics(vec![ScannerPauseBacklogReplica {
                id: replica_id(9, 9),
                revision: None,
                state: ScannerPauseBacklogReplicaState::Unavailable("read failed".to_string()),
            }]);
            assert_eq!(unavailable[0].state, ScannerPauseBacklogReplicaStatusState::Unavailable);
            assert_eq!(unavailable[0].error.as_deref(), Some("read failed"));

            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_status_omits_replica_diagnostics_for_healthy_backlog() {
        run_native_retirement_test(async || {
            set_runtime_error(None);
            let (_root, store) = native_retirement_store().await;
            ScannerPauseBacklogController::claim(Arc::clone(&store), unix_now())
                .await
                .expect("all-missing native backlog should claim and stabilize");

            let status = scanner_pause_backlog_status(Arc::clone(&store)).await;
            assert_eq!(status.persistence_state, "healthy");
            assert!(status.durable);
            assert_eq!(status.replica_count, 6);
            assert!(status.replica_diagnostics.is_none());
            let status_json = serde_json::to_value(status).expect("healthy status should encode");
            assert!(status_json.get("replica_diagnostics").is_none());

            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_status_reports_competing_maximum_membership_commits() {
        run_native_retirement_test(async || {
            set_runtime_error(None);
            let (_root, store) = native_retirement_store().await;
            let controller = ScannerPauseBacklogController::claim(Arc::clone(&store), unix_now())
                .await
                .expect("all-missing native backlog should claim and stabilize");
            let stable = controller.loaded.ledger.clone();
            let replica_ids = scanner_pause_backlog_replica_ids(&controller.loaded.replicas);
            drop(controller);

            let split = replica_ids.len() / 2;
            let first_membership = replica_ids[..split].to_vec();
            let second_membership = replica_ids[split..].to_vec();
            let now = stable.last_updated_at_unix_secs.saturating_add(10);
            let first_ledger = claim_scanner_pause_backlog_writer(&stable, now).expect("first proof should advance");
            let second_ledger = claim_scanner_pause_backlog_writer(&stable, now + 1).expect("second proof should advance");
            assert_ne!(first_ledger, second_ledger);
            let first_commit = ScannerPauseBacklogCommitRecord::new(first_ledger, first_membership);
            let second_commit = ScannerPauseBacklogCommitRecord::new(second_ledger, second_membership);

            for (index, id) in replica_ids.iter().enumerate() {
                let committed = if index < split { &first_commit } else { &second_commit };
                replace_native_pause_backlog_replica(
                    &store,
                    *id,
                    ScannerPauseBacklogReplicaRecord::new(Some(stable.clone()), Some(committed.clone())),
                )
                .await;
            }

            let status = scanner_pause_backlog_status(Arc::clone(&store)).await;
            assert_eq!(status.persistence_state, "unavailable");
            assert_eq!(status.replica_count, replica_ids.len());
            assert!(
                status
                    .error
                    .as_deref()
                    .is_some_and(|error| error.contains("conflicting maximum-membership commit proofs"))
            );
            let diagnostics = status
                .replica_diagnostics
                .as_ref()
                .expect("competing proofs should expose replica diagnostics");
            assert_eq!(diagnostics.len(), replica_ids.len());
            assert!(
                diagnostics
                    .iter()
                    .all(|replica| replica.committed_replica_count == Some(split) && replica.revision.is_some())
            );
            let revisions = diagnostics
                .iter()
                .filter_map(|replica| replica.revision.as_ref())
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(revisions.len(), 2, "each competing proof cohort should have its own record revision");

            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    async fn shutdown_native_retirement_store(store: Arc<ECStore>) {
        if let Some(token) = store.background_cancel_token() {
            token.cancel();
        }
        drop(store);
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    async fn native_replica_bytes(set: &SetDisks) -> (Vec<u8>, String) {
        let mut reader = set
            .get_object_reader(
                RUSTFS_META_BUCKET,
                &SCANNER_PAUSE_BACKLOG_PATH,
                None,
                HeaderMap::new(),
                &ScannerObjectOptions::default(),
            )
            .await
            .expect("native replica remains readable");
        assert!(reader.object_info.version_id.is_none_or(|version| version.is_nil()));
        let revision = reader.object_info.etag.clone().expect("native CAS revision");
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.expect("native replica bytes");
        (bytes, revision)
    }

    async fn replace_native_pause_backlog_replica(
        store: &Arc<ECStore>,
        id: ScannerPauseBacklogReplicaId,
        record: ScannerPauseBacklogReplicaRecord,
    ) {
        let set = Arc::clone(&store.pools[id.pool_index].disk_set[id.set_index]);
        let current = read_scanner_pause_backlog_replica(set).await;
        let revision = current.revision.expect("native backlog record should have a CAS revision");
        let bytes = encode_scanner_pause_backlog_record(&record).expect("native backlog record should encode");
        Arc::clone(store)
            .save_scanner_pause_backlog_replica(id.pool_index, id.set_index, bytes, revision.preconditions())
            .await
            .expect("native backlog replica should accept its current CAS revision");
    }

    async fn assert_native_source_missing(store: &ECStore, set_index: usize) {
        let source = store.pools[0].disk_set[set_index]
            .get_object_reader(
                RUSTFS_META_BUCKET,
                &SCANNER_PAUSE_BACKLOG_PATH,
                None,
                HeaderMap::new(),
                &ScannerObjectOptions::default(),
            )
            .await;
        assert!(matches!(
            source,
            Err(EcstoreError::ObjectNotFound(_, _) | EcstoreError::VersionNotFound(_, _, _) | EcstoreError::FileNotFound)
        ));
    }

    async fn native_expanded_backlog_store(
        old_pool_count: usize,
        unstable_source: bool,
    ) -> (tempfile::TempDir, Arc<ECStore>, ScannerPauseBacklogLedger) {
        use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

        register_scanner_pause_backlog_retirement();
        let root = tempfile::tempdir().unwrap();
        eprintln!("native expansion fixture old_pools={old_pool_count} stage=initialize_old_store");
        let old = super::super::tests::setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(
            root.path(),
            false,
            old_pool_count,
            2,
            NATIVE_RETIREMENT_DRIVES_PER_SET,
            false,
        )
        .await;
        eprintln!("native expansion fixture old_pools={old_pool_count} stage=seed_old_authority");
        let now = unix_now();
        let original = if unstable_source {
            let fault =
                NativeScannerPauseBacklogWriteFault::fail_before_write(Arc::clone(&old.pools[0].disk_set[0]), "publish", 2);
            let controller = ScannerPauseBacklogController::claim(Arc::clone(&old), now)
                .await
                .expect("the native controller commits the actual old cohort");
            assert!(controller.loaded.requires_reload);
            let (bytes, _) = native_replica_bytes(&old.pools[0].disk_set[0]).await;
            let ScannerPauseBacklogReplicaState::Valid(record) = decode_scanner_pause_backlog_ledger(&bytes) else {
                panic!("actual native source record");
            };
            assert!(record.stable.is_none());
            assert_eq!(record.committed.unwrap().ledger, controller.loaded.ledger);
            let original = controller.loaded.ledger.clone();
            assert!(controller.loaded.durable);
            drop(controller);
            drop(fault);
            original
        } else {
            seed_native_expansion_ledger(&old, now).await
        };
        old.pool_meta_write_status()
            .await
            .expect("healthy pool metadata keeps the background recovery loop read-only");
        eprintln!("native expansion fixture old_pools={old_pool_count} stage=shutdown_old_store");
        shutdown_native_retirement_store(old).await;
        eprintln!("native expansion fixture old_pools={old_pool_count} stage=initialize_expanded_store");
        let expanded = super::super::tests::setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(
            root.path(),
            false,
            3,
            2,
            NATIVE_RETIREMENT_DRIVES_PER_SET,
            false,
        )
        .await;
        for pool in expanded.pools.iter().skip(old_pool_count) {
            for set in &pool.disk_set {
                let replica = read_scanner_pause_backlog_replica(Arc::clone(set)).await;
                assert!(matches!(replica.state, ScannerPauseBacklogReplicaState::Missing));
            }
        }
        (root, expanded, original)
    }

    async fn seed_native_expansion_ledger(store: &Arc<ECStore>, now: u64) -> ScannerPauseBacklogLedger {
        let loaded = load_scanner_pause_backlog(Arc::clone(store))
            .await
            .expect("empty native expansion cohort");
        assert!(
            loaded
                .replicas
                .iter()
                .all(|replica| matches!(replica.state, ScannerPauseBacklogReplicaState::Missing))
        );
        let mut ledger = claim_scanner_pause_backlog_writer(&loaded.ledger, now).expect("fixture writer generation");
        // The fixture needs the final unfinished attempt, not four separate
        // durable controller transitions before the fault under test. Retain
        // their generations and timestamps, then publish the final state once
        // through the real native commit and stabilization protocol.
        ledger.apply_observation(observation(now + 1, true, 4));
        prepare_scanner_pause_backlog_persist(&mut ledger, now + 1).expect("fixture pause generation");
        ledger.apply_observation(observation(now + 2, false, 4));
        prepare_scanner_pause_backlog_persist(&mut ledger, now + 2).expect("fixture resume generation");
        assert!(matches!(ledger.begin_attempt(now + 2), ScannerPauseBacklogAttemptDecision::Tracked(_)));
        prepare_scanner_pause_backlog_persist(&mut ledger, now + 2).expect("fixture unfinished attempt generation");
        let published = persist_scanner_pause_backlog(Arc::clone(store), &loaded, ledger.clone())
            .await
            .expect("publish the complete native expansion fixture");
        assert!(published.durable && published.stable_matches_ledger && !published.requires_reload);
        assert!(ledger.has_unfinished_attempt());
        assert_current_native_writer_ledger(store, &ledger).await;
        set_runtime_error(None);
        ledger
    }

    #[test]
    #[serial_test::serial]
    fn native_expansion_fixture_retains_controller_state_and_complete_disk_proof() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

            let (_reference_root, reference) = native_pause_backlog_store(1, 2).await;
            let now = unix_now();
            let mut controller = ScannerPauseBacklogController::claim(Arc::clone(&reference), now)
                .await
                .expect("reference native writer claim");
            controller.observe(observation(now + 1, true, 4)).await;
            controller.observe(observation(now + 2, false, 4)).await;
            assert!(matches!(
                controller.begin_attempt(now + 2).await,
                ScannerPauseBacklogAttemptDecision::Tracked(_)
            ));
            let expected = controller.loaded.ledger.clone();
            assert_current_native_writer_ledger(&reference, &expected).await;

            let (_fixture_root, fixture) = native_pause_backlog_store(1, 2).await;
            // A third preparation write would fail: the complete native commit
            // and stabilization must suffice, without replaying the unrelated
            // pause/resume transitions to disk in every recovery matrix cell.
            let fault =
                NativeScannerPauseBacklogWriteFault::fail_before_write(Arc::clone(&fixture.pools[0].disk_set[0]), "publish", 3);
            let actual = seed_native_expansion_ledger(&fixture, now).await;
            assert_eq!(actual, expected, "all generations, timestamps and unfinished work must be retained");
            assert_current_native_writer_ledger(&fixture, &expected).await;
            drop(fault);
            drop(controller);
            shutdown_native_retirement_store(reference).await;
            shutdown_native_retirement_store(fixture).await;
        });
    }

    #[test]
    #[should_panic(expected = "original native scenario failure")]
    fn native_retirement_runner_preserves_scenario_failure_payload() {
        run_native_retirement_test_with_budget(Duration::from_secs(1), async || {
            panic!("original native scenario failure");
        });
    }

    async fn native_expanded_retirement_store(
        old_pool_count: usize,
        unstable_source: bool,
    ) -> (tempfile::TempDir, Arc<ECStore>, ScannerPauseBacklogLedger) {
        let (root, expanded, original) = native_expanded_backlog_store(old_pool_count, unstable_source).await;
        let (source, _) = native_replica_bytes(&expanded.pools[0].disk_set[0]).await;
        expanded
            .prepare_scanner_pause_backlog_retirement_for_test(0, source.len() * 2)
            .await
            .expect("activate the expanded source cohort");
        (root, expanded, original)
    }

    async fn assert_native_writer_expansion_recovers(old_pool_count: usize, failed_pool: usize, failed_write: usize) {
        use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

        let started = std::time::Instant::now();
        let stage = |name: &str| {
            eprintln!(
                "native expansion old_pools={old_pool_count} failed_pool={failed_pool} failed_write={failed_write} stage={name} elapsed={:?}",
                started.elapsed()
            );
        };
        stage("create_expanded_fixture");
        let (root, store, original) = native_expanded_backlog_store(old_pool_count, false).await;
        stage("load_old_authority");
        let before = load_scanner_pause_backlog(Arc::clone(&store))
            .await
            .expect("old cohort is authoritative before expansion publication");
        assert_eq!(before.ledger, original);
        assert!(before.durable && before.stable_matches_ledger);
        assert_eq!(before.persistence_state, "membership_repair_pending");
        assert_eq!(before.healthy_replicas, old_pool_count * 2);
        assert_eq!(before.replica_count, 6);
        let current_ids = scanner_pause_backlog_replica_ids(&before.replicas);
        let old_commit = before.authoritative_commit.expect("complete old cohort proof");
        let now = unix_now().saturating_add(60);
        let replacement = claim_scanner_pause_backlog_writer(&original, now).expect("next writer generation");
        let new_commit = ScannerPauseBacklogCommitRecord::new(replacement.clone(), current_ids.clone());
        let failed_id = native_replica_id(&store, failed_pool, 0);
        let fault = NativeScannerPauseBacklogWriteFault::fail_before_write(
            Arc::clone(&store.pools[failed_pool].disk_set[0]),
            "publish",
            failed_write,
        );
        stage("publish_with_fault");
        let result = ScannerPauseBacklogController::claim(Arc::clone(&store), now).await;
        if failed_write == 3 {
            let controller = result.expect("a complete new commit survives failed stabilization");
            assert!(controller.loaded.requires_reload);
            assert_eq!(controller.loaded.ledger, replacement);
        } else {
            let error = result.err().expect("an incomplete publication must stop the writer claim");
            assert!(error.contains("injected native scanner backlog publish"), "{error}");
        }
        drop(fault);

        stage("load_partial_commit");
        let recovered = load_scanner_pause_backlog(Arc::clone(&store))
            .await
            .expect("partial publication must leave a native authority or stable rollback point");
        let expected = if failed_write == 3 { &replacement } else { &original };
        assert_eq!(&recovered.ledger, expected, "a failed publication must not fabricate or reset the ledger");
        assert!(recovered.durable);
        match failed_write {
            1 => assert_eq!(recovered.authoritative_commit, Some(old_commit.clone())),
            2 => assert!(recovered.authoritative_commit.is_none(), "neither partial commit is acknowledged"),
            3 => assert_eq!(recovered.authoritative_commit, Some(new_commit.clone())),
            _ => panic!("only seed, commit and stabilization writes belong in this matrix"),
        }
        for replica in &recovered.replicas {
            // Missing members are seeded first and the first failure stops the
            // seed, so the failed new member and every later new member stay missing.
            if failed_write == 1
                && failed_pool >= old_pool_count
                && replica.id.pool_index >= old_pool_count
                && replica.id >= failed_id
            {
                assert!(matches!(replica.state, ScannerPauseBacklogReplicaState::Missing));
                continue;
            }
            let ScannerPauseBacklogReplicaState::Valid(record) = &replica.state else {
                panic!("every other member must retain its native record");
            };
            let expected_stable = if failed_write == 3 && replica.id != failed_id {
                &replacement
            } else {
                &original
            };
            let expected_commit = if failed_write == 1 || (failed_write == 2 && replica.id == failed_id) {
                &old_commit
            } else {
                &new_commit
            };
            assert_eq!(record.stable.as_ref(), Some(expected_stable));
            assert_eq!(record.committed.as_ref(), Some(expected_commit));
        }

        stage("check_pool_metadata");
        store.pool_meta_write_status().await.expect("healthy metadata before restart");
        stage("shutdown");
        shutdown_native_retirement_store(store).await;
        stage("restart");
        let restarted = super::super::tests::setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(
            root.path(),
            false,
            3,
            2,
            NATIVE_RETIREMENT_DRIVES_PER_SET,
            false,
        )
        .await;
        stage("load_after_restart");
        let reloaded = load_scanner_pause_backlog(Arc::clone(&restarted))
            .await
            .expect("a new store must recover from disk without the failed controller");
        assert_eq!(&reloaded.ledger, expected);
        let retry_now = now.saturating_add(1);
        let retry_ledger = claim_scanner_pause_backlog_writer(expected, retry_now).expect("retry writer generation");
        stage("retry_writer_claim");
        let retried = ScannerPauseBacklogController::claim(Arc::clone(&restarted), retry_now)
            .await
            .expect("retry must converge the entire expanded membership");
        assert!(!retried.loaded.requires_reload);
        stage("verify_recovered_membership");
        assert_current_native_writer_ledger(&restarted, &retry_ledger).await;
        assert_eq!(retry_ledger.pending_full_scan, original.pending_full_scan);
        assert_eq!(retry_ledger.dirty_usage_buckets, original.dirty_usage_buckets);
        assert_eq!(retry_ledger.current_attempt_serial, original.current_attempt_serial);
        assert_eq!(retry_ledger.last_finished_attempt_serial, original.current_attempt_serial);
        assert_eq!(retry_ledger.consecutive_failures, original.consecutive_failures + 1);
        drop(retried);
        stage("final_shutdown");
        shutdown_native_retirement_store(restarted).await;
        stage("complete");
    }

    async fn assert_current_native_writer_ledger(store: &Arc<ECStore>, expected: &ScannerPauseBacklogLedger) {
        let loaded = load_scanner_pause_backlog(Arc::clone(store))
            .await
            .expect("read the native writer result");
        assert_eq!(&loaded.ledger, expected);
        assert!(loaded.durable && loaded.stable_matches_ledger);
        assert_eq!(loaded.persistence_state, "healthy");
        assert_eq!(loaded.healthy_replicas, loaded.replicas.len());
        let ids = scanner_pause_backlog_replica_ids(&loaded.replicas);
        let commit = loaded.authoritative_commit.expect("complete current membership proof");
        assert_eq!(commit.replicas, ids);
        for replica in loaded.replicas {
            let ScannerPauseBacklogReplicaState::Valid(record) = replica.state else {
                panic!("every current member must be durable");
            };
            assert_eq!(record.stable.as_ref(), Some(expected));
            assert_eq!(record.committed.as_ref(), Some(&commit));
        }
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_does_not_spend_replica_lock_budget_waiting_for_its_own_write() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::{PutObjectCommitBarrier, PutObjectCommitPause, ecstore_get_lock_acquire_timeout};

            let (_root, store) = native_retirement_store().await;
            let before = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("load the native multipool cohort before its first claim");
            assert_eq!(before.replicas.len(), 6);
            let now = unix_now();
            let expected = claim_scanner_pause_backlog_writer(&before.ledger, now).expect("the first writer generation");
            let acquire_timeout = ecstore_get_lock_acquire_timeout();
            assert_eq!(acquire_timeout, Duration::from_secs(5), "retain the production acquisition budget");
            let barrier = PutObjectCommitBarrier::install(
                RUSTFS_META_BUCKET,
                &SCANNER_PAUSE_BACKLOG_PATH,
                PutObjectCommitPause::AfterNamespace,
            );
            let writer_store = Arc::clone(&store);
            let writer = tokio::spawn(async move { ScannerPauseBacklogController::claim(writer_store, now).await });
            barrier.wait_until_paused().await;

            // Every native multipool replica takes the same fixed outer lock.
            // A parallel sibling would exhaust its unchanged budget while this
            // write owns that lock. Keep real time and the native lock budget.
            tokio::time::sleep(acquire_timeout + Duration::from_secs(1)).await;
            assert!(!writer.is_finished(), "the first native write must remain behind the barrier");
            drop(barrier);

            let controller = writer
                .await
                .expect("the native writer task completes")
                .expect("one publication must not time out acquiring locks held by its own replica writes");
            assert!(!controller.loaded.requires_reload);
            assert_current_native_writer_ledger(&store, &expected).await;
            drop(controller);
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_expansion_seed_failure_preserves_old_authority() {
        run_native_retirement_test(async || {
            for old_pool_count in [1, 2] {
                for failed_pool in [0, 2] {
                    assert_native_writer_expansion_recovers(old_pool_count, failed_pool, 1).await;
                }
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_expansion_partial_commit_recovers_after_restart() {
        // Independently runnable cells let nextest isolate fixture workers
        // and identify the failing topology. Divide the original 180s
        // matrix budget across all four cells.
        run_native_retirement_test_with_budget(Duration::from_secs(45), async || {
            assert_native_writer_expansion_recovers(1, 0, 2).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_expansion_partial_commit_recovers_after_restart_one_pool_new_member() {
        run_native_retirement_test_with_budget(Duration::from_secs(45), async || {
            assert_native_writer_expansion_recovers(1, 2, 2).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_expansion_partial_commit_recovers_after_restart_two_pools_old_member() {
        run_native_retirement_test_with_budget(Duration::from_secs(45), async || {
            assert_native_writer_expansion_recovers(2, 0, 2).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_expansion_partial_commit_recovers_after_restart_two_pools_new_member() {
        run_native_retirement_test_with_budget(Duration::from_secs(45), async || {
            assert_native_writer_expansion_recovers(2, 2, 2).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_recovers_partial_expansion_before_another_pool_is_added() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

            let (root, store, original) = native_expanded_backlog_store(1, false).await;
            let fault =
                NativeScannerPauseBacklogWriteFault::fail_before_write(Arc::clone(&store.pools[0].disk_set[0]), "publish", 2);
            let now = unix_now().saturating_add(60);
            let error = ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .err()
                .expect("the new membership commit must be interrupted");
            assert!(error.contains("injected native scanner backlog publish"), "{error}");
            drop(fault);
            let partial = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("old rollback state");
            assert_eq!(partial.ledger, original);
            assert!(partial.authoritative_commit.is_none());
            store
                .pool_meta_write_status()
                .await
                .expect("persist pool metadata before restart");
            shutdown_native_retirement_store(store).await;

            // The operator can expand again before a replacement scanner gets
            // to repair the interrupted commit. The fourth pool has no ledger.
            let expanded = super::super::tests::setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(
                root.path(),
                false,
                4,
                2,
                NATIVE_RETIREMENT_DRIVES_PER_SET,
                false,
            )
            .await;
            let recovered = load_scanner_pause_backlog(Arc::clone(&expanded))
                .await
                .expect("new missing members must not hide the old stable membership proof");
            assert_eq!(recovered.ledger, original);
            assert_eq!(recovered.replica_count, 8);
            assert!(!recovered.all_current_replicas_stable());
            let expected = claim_scanner_pause_backlog_writer(&original, now + 1).expect("recover the unfinished attempt");
            let controller = ScannerPauseBacklogController::claim(Arc::clone(&expanded), now + 1)
                .await
                .expect("seed the new pool and stabilize the complete membership");
            assert_current_native_writer_ledger(&expanded, &expected).await;
            assert_eq!(expected.dirty_usage_buckets, original.dirty_usage_buckets);
            assert_eq!(expected.consecutive_failures, original.consecutive_failures + 1);
            drop(controller);

            let (source, _) = native_replica_bytes(&expanded.pools[0].disk_set[0]).await;
            expanded
                .prepare_scanner_pause_backlog_retirement_for_test(0, source.len() * 2)
                .await
                .expect("activate retirement after recovering the ledger");
            for set in 0..2 {
                expanded
                    .retire_scanner_pause_backlog_for_test(0, set)
                    .await
                    .expect("retire the old pool safely");
                assert_native_source_missing(&expanded, set).await;
            }
            let surviving = load_scanner_pause_backlog(Arc::clone(&expanded))
                .await
                .expect("surviving ledger");
            assert_eq!(surviving.ledger, expected);
            assert!(surviving.all_current_replicas_stable());
            shutdown_native_retirement_store(expanded).await;
        });
    }

    /// Records left by two interleaved expansion claims (backlog#2873 defect E).
    struct NativeInterleavedWedge {
        /// Ledger the committing writer verified on the full membership.
        acknowledged: ScannerPauseBacklogLedger,
        /// Rollback proof the racing writer stabilized over the other members.
        rollback: ScannerPauseBacklogReplicaRecord,
        /// The only member that holds the acknowledged stable ledger.
        last: ScannerPauseBacklogReplicaId,
    }

    /// Replay the interleaving deterministically with the native writer steps.
    ///
    /// Writer A seeds the new members and commits the expanded membership. Writer
    /// B reads while A's commit has not reached the last new member, so B selects
    /// the common stable rollback point. A's commit then lands and A verifies it.
    /// B's rollback stabilization overwrites every member it read after A's
    /// commit and loses only the last member's CAS race. A's stabilization
    /// reaches only that last member. No commit survives and the stable fields
    /// differ.
    async fn native_interleaved_expansion_wedge(
        store: &Arc<ECStore>,
        original: &ScannerPauseBacklogLedger,
        now: u64,
    ) -> NativeInterleavedWedge {
        let expanded = load_scanner_pause_backlog(Arc::clone(store))
            .await
            .expect("the old cohort is authoritative after expansion");
        assert_eq!(expanded.persistence_state, "membership_repair_pending");
        let seeded = stabilize_scanner_pause_backlog(Arc::clone(store), &expanded)
            .await
            .expect("writer A seeds every new member with the old commit");
        assert!(seeded.all_current_replicas_stable());
        let ids = scanner_pause_backlog_replica_ids(&seeded.replicas);
        let acknowledged = claim_scanner_pause_backlog_writer(original, now).expect("writer A generation");
        let commit = commit_scanner_pause_backlog_record(Some(original), &acknowledged, &ids);
        let (last, earlier) = ids.split_last().expect("expanded membership");
        for id in earlier {
            replace_native_pause_backlog_replica(store, *id, commit.clone()).await;
        }

        let racing = load_scanner_pause_backlog(Arc::clone(store))
            .await
            .expect("writer B reads the partial commit");
        assert_eq!(&racing.ledger, original);
        assert!(racing.authoritative_commit.is_none());
        assert_eq!(racing.persistence_state, "rolled_back_partial_commit");

        replace_native_pause_backlog_replica(store, *last, commit.clone()).await;
        let committed = load_scanner_pause_backlog(Arc::clone(store))
            .await
            .expect("writer A verifies its complete commit");
        assert_eq!(committed.ledger, acknowledged);
        assert_eq!(committed.authoritative_commit.as_ref(), commit.committed.as_ref());

        let racing_error = stabilize_scanner_pause_backlog(Arc::clone(store), &racing)
            .await
            .err()
            .expect("writer B loses the CAS race on the last member");
        assert!(racing_error.contains("commit did not reach every surviving set"), "{racing_error}");
        let committing_error = stabilize_scanner_pause_backlog(Arc::clone(store), &committed)
            .await
            .err()
            .expect("writer A loses the CAS race on every other member");
        assert!(
            committing_error.contains("commit did not reach every surviving set"),
            "{committing_error}"
        );

        let rollback = ScannerPauseBacklogReplicaRecord::new(
            Some(original.clone()),
            Some(ScannerPauseBacklogCommitRecord::new(original.clone(), ids.clone())),
        );
        let acknowledged_record = ScannerPauseBacklogReplicaRecord::new(Some(acknowledged.clone()), commit.committed.clone());
        for replica in read_scanner_pause_backlog_replicas(Arc::clone(store)).await {
            let ScannerPauseBacklogReplicaState::Valid(record) = replica.state else {
                panic!("every member keeps a valid native record");
            };
            let expected = if replica.id == *last {
                &acknowledged_record
            } else {
                &rollback
            };
            assert_eq!(record.as_ref(), expected, "pool {} set {}", replica.id.pool_index, replica.id.set_index);
        }
        NativeInterleavedWedge {
            acknowledged,
            rollback,
            last: *last,
        }
    }

    /// Bytes and CAS revisions of every member that stores a record.
    async fn native_replica_snapshot_present(store: &ECStore) -> Vec<(ScannerPauseBacklogReplicaId, Vec<u8>, String)> {
        let mut snapshot = Vec::new();
        for pool in &store.pools {
            for set in &pool.disk_set {
                let replica = read_scanner_pause_backlog_replica(Arc::clone(set)).await;
                if !matches!(replica.state, ScannerPauseBacklogReplicaState::Missing) {
                    let (bytes, revision) = native_replica_bytes(set).await;
                    snapshot.push((replica.id, bytes, revision));
                }
            }
        }
        snapshot
    }

    async fn native_replica_snapshot(store: &ECStore) -> Vec<(Vec<u8>, String)> {
        let mut snapshot = Vec::new();
        for pool in &store.pools {
            for set in &pool.disk_set {
                snapshot.push(native_replica_bytes(set).await);
            }
        }
        snapshot
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_rolls_forward_interleaved_wedge_without_a_writer() {
        run_native_retirement_test(async || {
            set_runtime_error(None);
            let (_root, store, original) = native_expanded_backlog_store(1, false).await;
            let now = unix_now().saturating_add(60);
            let wedge = native_interleaved_expansion_wedge(&store, &original, now).await;

            let loaded = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("the newest proven stable ledger must stay selectable");
            assert_eq!(loaded.ledger, wedge.acknowledged, "the verified commit must not be rolled back");
            assert_eq!(loaded.persistence_state, SCANNER_PAUSE_BACKLOG_ROLLED_FORWARD);
            assert!(loaded.durable && !loaded.stable_matches_ledger && loaded.authoritative_commit.is_none());

            // A decommission reaches the ledger before any scanner writer runs
            // again. Retirement holds the writers' fence and stabilizes the
            // proven ledger itself; it neither waits for nor needs a writer.
            let (source_bytes, _) = native_replica_bytes(&store.pools[0].disk_set[0]).await;
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, source_bytes.len() * 2)
                .await
                .expect("activate the source retirement");
            for set in 0..2 {
                store
                    .retire_scanner_pause_backlog_for_test(0, set)
                    .await
                    .expect("retirement must converge the interleaved publication on its first attempt");
                assert_native_source_missing(&store, set).await;
            }
            let surviving = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("surviving ledger");
            assert_eq!(surviving.ledger, wedge.acknowledged, "retirement keeps the proven ledger");
            assert!(surviving.all_current_replicas_stable());

            // A later writer claim advances from the retired, stable ledger.
            let expected = claim_scanner_pause_backlog_writer(&wedge.acknowledged, now + 1).expect("writer generation");
            let recovered = ScannerPauseBacklogController::claim(Arc::clone(&store), now + 1)
                .await
                .expect("the surviving ledger accepts a writer");
            assert_current_native_writer_ledger(&store, &expected).await;
            assert_eq!(expected.dirty_usage_buckets, original.dirty_usage_buckets);
            assert_eq!(expected.current_attempt_serial, original.current_attempt_serial);
            drop(recovered);
            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_failed_new_member_create_retries_to_convergence() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

            set_runtime_error(None);
            let (root, store, original) = native_expanded_backlog_store(1, false).await;
            let now = unix_now().saturating_add(60);
            let wedge = native_interleaved_expansion_wedge(&store, &original, now).await;
            store
                .pool_meta_write_status()
                .await
                .expect("persist pool metadata before restart");
            shutdown_native_retirement_store(store).await;
            // Another pool joins before any writer runs. Its sets have no record.
            let expanded = super::super::tests::setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(
                root.path(),
                false,
                4,
                2,
                NATIVE_RETIREMENT_DRIVES_PER_SET,
                false,
            )
            .await;
            let (source_bytes, _) = native_replica_bytes(&expanded.pools[0].disk_set[0]).await;
            expanded
                .prepare_scanner_pause_backlog_retirement_for_test(0, source_bytes.len() * 2)
                .await
                .expect("activate the source retirement");

            // The first create on the last new set fails transiently, whichever
            // native retirement phase reaches it first.
            let target = Arc::clone(&expanded.pools[3].disk_set[1]);
            let seed_fault = NativeScannerPauseBacklogWriteFault::fail_before_write(Arc::clone(&target), "seed", 1);
            let commit_fault = NativeScannerPauseBacklogWriteFault::fail_before_write(target, "commit", 1);
            let failed = expanded
                .retire_scanner_pause_backlog_for_test(0, 0)
                .await
                .expect_err("the injected create failure stops this attempt");
            assert!(failed.to_string().contains("injected native scanner backlog"), "{failed}");
            drop(seed_fault);
            drop(commit_fault);
            assert!(matches!(
                read_scanner_pause_backlog_replica(Arc::clone(&expanded.pools[3].disk_set[1]))
                    .await
                    .state,
                ScannerPauseBacklogReplicaState::Missing
            ));

            // The retry re-plans from the same authority and converges.
            for set in 0..2 {
                expanded
                    .retire_scanner_pause_backlog_for_test(0, set)
                    .await
                    .expect("the retry converges and retires the source");
                assert_native_source_missing(&expanded, set).await;
            }
            let surviving = load_scanner_pause_backlog(Arc::clone(&expanded))
                .await
                .expect("surviving ledger");
            assert_eq!(surviving.ledger, wedge.acknowledged);
            assert_eq!(surviving.replica_count, 6);
            assert!(surviving.all_current_replicas_stable());
            shutdown_native_retirement_store(expanded).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_spurious_missing_read_cannot_seed_an_old_commit_over_a_newer_member() {
        run_native_retirement_test(async || {
            set_runtime_error(None);
            let (_root, store, original) = native_expanded_backlog_store(1, false).await;
            let old_commit = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("old cohort authority")
                .authoritative_commit
                .expect("old cohort commit");
            let now = unix_now().saturating_add(60);
            let ids = native_replica_ids(&store);
            let newer_member = native_replica_id(&store, 2, 1);
            let newer = claim_scanner_pause_backlog_writer(&original, now).expect("newer generation");
            let newer_commit = ScannerPauseBacklogCommitRecord::new(newer.clone(), ids.clone());
            for id in &ids {
                let record = if id.pool_index == 0 {
                    ScannerPauseBacklogReplicaRecord::new(Some(original.clone()), Some(newer_commit.clone()))
                } else if *id == newer_member {
                    ScannerPauseBacklogReplicaRecord::new(Some(newer.clone()), Some(newer_commit.clone()))
                } else {
                    ScannerPauseBacklogReplicaRecord::new(Some(original.clone()), Some(old_commit.clone()))
                };
                replace_native_pause_backlog_replica(&store, *id, record).await;
            }
            let actual = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("a complete read rolls forward to the newest member");
            assert_eq!(actual.ledger, newer);

            // A read that reports the newest member as missing selects the old
            // commit as a rollback proof.
            let mut spurious = actual.replicas.clone();
            for replica in &mut spurious {
                if replica.id == newer_member {
                    replica.revision = Some(DataUsageCacheRevision::Missing);
                    replica.state = ScannerPauseBacklogReplicaState::Missing;
                }
            }
            let misread = select_scanner_pause_backlog_replicas(spurious).expect("the misread view is selectable");
            assert_eq!(misread.ledger, original);
            assert_eq!(misread.authoritative_commit.as_ref(), Some(&old_commit));
            let before = native_replica_snapshot(&store).await;
            let error = stabilize_scanner_pause_backlog(Arc::clone(&store), &misread)
                .await
                .err()
                .expect("the member that read as missing rejects the create");
            assert!(error.contains("commit did not reach every surviving set"), "{error}");
            assert_eq!(
                native_replica_snapshot(&store).await,
                before,
                "the old commit must not be seeded over the other members"
            );

            let expected = claim_scanner_pause_backlog_writer(&newer, now + 1).expect("recovery generation");
            let recovered = ScannerPauseBacklogController::claim(Arc::clone(&store), now + 1)
                .await
                .expect("the next complete read converges on the newest ledger");
            assert_current_native_writer_ledger(&store, &expected).await;
            drop(recovered);
            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_roll_forward_refuses_commit_members_outside_its_read() {
        run_native_retirement_test(async || {
            set_runtime_error(None);
            let (_root, store, original) = native_expanded_backlog_store(1, false).await;
            let now = unix_now().saturating_add(60);
            let wedge = native_interleaved_expansion_wedge(&store, &original, now).await;
            let ids = native_replica_ids(&store);
            // The retiring source holds the newest stable ledger.
            let newest = claim_scanner_pause_backlog_writer(&wedge.acknowledged, now + 1).expect("newest generation");
            replace_native_pause_backlog_replica(
                &store,
                native_replica_id(&store, 0, 0),
                ScannerPauseBacklogReplicaRecord::new(
                    Some(newest.clone()),
                    Some(ScannerPauseBacklogCommitRecord::new(newest.clone(), ids)),
                ),
            )
            .await;
            let (source_bytes, _) = native_replica_bytes(&store.pools[0].disk_set[0]).await;
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, source_bytes.len() * 2)
                .await
                .expect("activate the source retirement");

            // The writer reads only the survivors. Their newest stable ledger is
            // older than the source's, so the writer must not roll forward.
            let before = native_replica_snapshot(&store).await;
            let error = ScannerPauseBacklogController::claim(Arc::clone(&store), now + 2)
                .await
                .err()
                .expect("a writer must not roll forward past members it cannot read");
            assert!(
                error.contains("neither a surviving membership commit nor a stable rollback point"),
                "{error}"
            );
            assert_eq!(native_replica_snapshot(&store).await, before, "a refused claim keeps every record");

            // Retirement reads the source too and keeps its newest ledger.
            for set in 0..2 {
                store
                    .retire_scanner_pause_backlog_for_test(0, set)
                    .await
                    .expect("retirement converges with the source's newest ledger");
                assert_native_source_missing(&store, set).await;
            }
            let surviving = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("surviving ledger");
            assert_eq!(surviving.ledger, newest);
            assert!(surviving.all_current_replicas_stable());
            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_spurious_missing_read_cannot_omit_a_newer_member() {
        run_native_retirement_test(async || {
            set_runtime_error(None);
            let (_root, store, original) = native_expanded_backlog_store(1, false).await;
            let now = unix_now().saturating_add(60);
            let ids = native_replica_ids(&store);
            let newer_member = native_replica_id(&store, 2, 1);
            let others = ids.iter().copied().filter(|id| *id != newer_member).collect::<Vec<_>>();
            let middle = claim_scanner_pause_backlog_writer(&original, now).expect("middle generation");
            let newest = claim_scanner_pause_backlog_writer(&middle, now + 1).expect("newest generation");
            for (index, id) in others.iter().enumerate() {
                let ledger = if index < 3 { &original } else { &middle };
                replace_native_pause_backlog_replica(
                    &store,
                    *id,
                    ScannerPauseBacklogReplicaRecord::new(
                        Some(ledger.clone()),
                        Some(ScannerPauseBacklogCommitRecord::new(ledger.clone(), others.clone())),
                    ),
                )
                .await;
            }
            replace_native_pause_backlog_replica(
                &store,
                newer_member,
                ScannerPauseBacklogReplicaRecord::new(
                    Some(newest.clone()),
                    Some(ScannerPauseBacklogCommitRecord::new(newest.clone(), ids.clone())),
                ),
            )
            .await;
            let actual = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("a complete read rolls forward to the newest member");
            assert_eq!(actual.ledger, newest);

            // A startup read reports the newest member as missing. The selector
            // rolls forward to the older ledger it can see, and the writer
            // stabilizes that view.
            let mut spurious = actual.replicas.clone();
            for replica in &mut spurious {
                if replica.id == newer_member {
                    replica.revision = Some(DataUsageCacheRevision::Missing);
                    replica.state = ScannerPauseBacklogReplicaState::Missing;
                }
            }
            let misread = select_scanner_pause_backlog_replicas(spurious).expect("the misread view is selectable");
            assert_eq!(misread.ledger, middle);
            let before = native_replica_snapshot(&store).await;
            let error = stabilize_scanner_pause_backlog(Arc::clone(&store), &misread)
                .await
                .err()
                .expect("the member that read as missing rejects the create");
            assert!(error.contains("commit did not reach every surviving set"), "{error}");
            assert_eq!(
                native_replica_snapshot(&store).await,
                before,
                "no surviving proof may omit the member that read as missing"
            );

            let expected = claim_scanner_pause_backlog_writer(&newest, now + 2).expect("recovery generation");
            let recovered = ScannerPauseBacklogController::claim(Arc::clone(&store), now + 2)
                .await
                .expect("the next complete read converges on the newest ledger");
            assert_current_native_writer_ledger(&store, &expected).await;
            drop(recovered);
            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_interleaved_wedge_converges_after_another_expansion() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

            set_runtime_error(None);
            let (root, store, original) = native_expanded_backlog_store(1, false).await;
            let now = unix_now().saturating_add(60);
            let wedge = native_interleaved_expansion_wedge(&store, &original, now).await;
            store
                .pool_meta_write_status()
                .await
                .expect("persist pool metadata before restart");
            shutdown_native_retirement_store(store).await;

            // The next expansion adds members that no stored commit names.
            let expanded = super::super::tests::setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(
                root.path(),
                false,
                4,
                2,
                NATIVE_RETIREMENT_DRIVES_PER_SET,
                false,
            )
            .await;
            let loaded = load_scanner_pause_backlog(Arc::clone(&expanded))
                .await
                .expect("new missing members must not hide the newest proven stable ledger");
            assert_eq!(loaded.ledger, wedge.acknowledged);
            assert_eq!(loaded.persistence_state, SCANNER_PAUSE_BACKLOG_ROLLED_FORWARD);
            assert_eq!(loaded.replica_count, 8);

            // The first publication to a new member fails transiently. Missing
            // members are written first, so no other record changes.
            let before = native_replica_snapshot_present(&expanded).await;
            let fault =
                NativeScannerPauseBacklogWriteFault::fail_before_write(Arc::clone(&expanded.pools[3].disk_set[0]), "publish", 1);
            let error = ScannerPauseBacklogController::claim(Arc::clone(&expanded), now + 1)
                .await
                .err()
                .expect("the injected new-member failure stops this claim");
            assert!(error.contains("injected native scanner backlog publish"), "{error}");
            drop(fault);
            assert_eq!(
                native_replica_snapshot_present(&expanded).await,
                before,
                "a failed first write to a new member changes no stored record"
            );
            let partial = load_scanner_pause_backlog(Arc::clone(&expanded))
                .await
                .expect("the wedge stays selectable after the failed write");
            assert_eq!(partial.ledger, wedge.acknowledged);
            assert_eq!(partial.persistence_state, SCANNER_PAUSE_BACKLOG_ROLLED_FORWARD);

            let expected = claim_scanner_pause_backlog_writer(&wedge.acknowledged, now + 2).expect("recovery generation");
            let recovered = ScannerPauseBacklogController::claim(Arc::clone(&expanded), now + 2)
                .await
                .expect("a later claim must converge without operator action");
            assert_current_native_writer_ledger(&expanded, &expected).await;
            drop(recovered);

            let (source, _) = native_replica_bytes(&expanded.pools[0].disk_set[0]).await;
            expanded
                .prepare_scanner_pause_backlog_retirement_for_test(0, source.len() * 2)
                .await
                .expect("activate retirement after recovering the ledger");
            for set in 0..2 {
                expanded
                    .retire_scanner_pause_backlog_for_test(0, set)
                    .await
                    .expect("retire the old pool safely");
                assert_native_source_missing(&expanded, set).await;
            }
            let surviving = load_scanner_pause_backlog(Arc::clone(&expanded))
                .await
                .expect("surviving ledger");
            assert_eq!(surviving.ledger, expected);
            assert!(surviving.all_current_replicas_stable());
            shutdown_native_retirement_store(expanded).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_interleaved_wedge_keeps_genuine_conflicts_fail_closed() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::ObjectOperations as _;

            set_runtime_error(None);
            let (_root, store, original) = native_expanded_backlog_store(1, false).await;
            let now = unix_now().saturating_add(60);
            let wedge = native_interleaved_expansion_wedge(&store, &original, now).await;
            let ids = native_replica_ids(&store);
            assert_eq!(wedge.last, native_replica_id(&store, 2, 1));

            // A different stable ledger at the newest key is a fork.
            let fork = claim_scanner_pause_backlog_writer(&original, now + 7).expect("forked writer generation");
            assert_eq!(
                scanner_pause_backlog_ledger_key(&fork),
                scanner_pause_backlog_ledger_key(&wedge.acknowledged)
            );
            assert_ne!(fork, wedge.acknowledged);
            replace_native_pause_backlog_replica(
                &store,
                native_replica_id(&store, 1, 0),
                ScannerPauseBacklogReplicaRecord::new(
                    Some(fork.clone()),
                    Some(ScannerPauseBacklogCommitRecord::new(fork, ids.clone())),
                ),
            )
            .await;
            let forked = native_replica_snapshot(&store).await;
            let error = ScannerPauseBacklogController::claim(Arc::clone(&store), now + 8)
                .await
                .err()
                .expect("a fork at the newest key must never be resolved by choice");
            assert!(
                error.contains("neither a surviving membership commit nor a stable rollback point"),
                "{error}"
            );
            assert_eq!(native_replica_snapshot(&store).await, forked, "a refused claim keeps every record");
            replace_native_pause_backlog_replica(&store, native_replica_id(&store, 1, 0), wedge.rollback.clone()).await;

            // A missing member that a stored commit names may have lost a
            // newer stable ledger.
            let lost = &store.pools[1].disk_set[1];
            lost.delete_object(
                RUSTFS_META_BUCKET,
                &SCANNER_PAUSE_BACKLOG_PATH,
                ScannerObjectOptions {
                    delete_prefix: true,
                    delete_prefix_object: true,
                    ..Default::default()
                },
            )
            .await
            .expect("remove a named member to model replica loss");
            let error = ScannerPauseBacklogController::claim(Arc::clone(&store), now + 9)
                .await
                .err()
                .expect("a lost named member must not be skipped");
            assert!(
                error.contains("neither a surviving membership commit nor a stable rollback point"),
                "{error}"
            );
            let (source_bytes, _) = native_replica_bytes(&store.pools[0].disk_set[0]).await;
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, source_bytes.len() * 2)
                .await
                .expect("activate the source retirement");
            let refused = store
                .retire_scanner_pause_backlog_for_test(0, 0)
                .await
                .expect_err("retirement must refuse an unproven authority");
            assert!(refused.to_string().contains("unsafe authority conflict"), "{refused}");
            assert_eq!(native_replica_bytes(&store.pools[0].disk_set[0]).await.0, source_bytes);
            replace_native_pause_backlog_replica(&store, native_replica_id(&store, 1, 1), wedge.rollback.clone()).await;

            // The same records without the conflict converge and retire.
            for set in 0..2 {
                store
                    .retire_scanner_pause_backlog_for_test(0, set)
                    .await
                    .expect("the unconflicted wedge converges and retires");
                assert_native_source_missing(&store, set).await;
            }
            let surviving = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("surviving ledger");
            assert_eq!(surviving.ledger, wedge.acknowledged);
            assert!(surviving.all_current_replicas_stable());
            shutdown_native_retirement_store(store).await;
            set_runtime_error(None);
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_expansion_stabilization_failure_recovers_after_restart() {
        run_native_retirement_test(async || {
            for old_pool_count in [1, 2] {
                for failed_pool in [0, 2] {
                    assert_native_writer_expansion_recovers(old_pool_count, failed_pool, 3).await;
                }
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_expansion_seeds_stale_member_before_new_commit() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

            let (_root, store, original) = native_expanded_backlog_store(1, false).await;
            let target = Arc::clone(&store.pools[2].disk_set[0]);
            let missing = read_scanner_pause_backlog_replica(Arc::clone(&target)).await;
            let stale = ScannerPauseBacklogReplicaRecord::new(Some(durable_ledger(10)), None);
            Arc::clone(&store)
                .save_scanner_pause_backlog_replica(
                    2,
                    0,
                    encode_scanner_pause_backlog_record(&stale).expect("stale native record"),
                    missing.revision.expect("missing member revision").preconditions(),
                )
                .await
                .expect("persist an older rejoined member without seeding it");
            let before = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("old cohort still wins");
            assert!(before.stable_matches_ledger);
            assert_eq!(before.healthy_replicas, 2);
            let fault = NativeScannerPauseBacklogWriteFault::fail_before_write(Arc::clone(&target), "publish", 1);
            let now = unix_now().saturating_add(60);
            let error = ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .err()
                .expect("failed stale-member seeding must reject the claim");
            assert!(error.contains("injected native scanner backlog publish"), "{error}");
            drop(fault);
            let recovered = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("the old cohort proof must survive a stale-member seed failure");
            assert_eq!(recovered.ledger, original);
            assert_eq!(recovered.authoritative_commit, before.authoritative_commit);
            let (bytes, _) = native_replica_bytes(&target).await;
            assert_eq!(bytes, encode_scanner_pause_backlog_record(&stale).expect("unchanged stale payload"));

            let expected = claim_scanner_pause_backlog_writer(&original, now).expect("retry claims the old ledger");
            ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .expect("retry must seed, commit and stabilize the stale member");
            assert_current_native_writer_ledger(&store, &expected).await;
            drop(target);
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_expansion_canceled_seed_retains_fences_and_old_authority() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;
            use crate::storage_api::scan::NamespaceLocking as _;

            let (_root, store, original) = native_expanded_backlog_store(1, false).await;
            let barrier =
                NativeScannerPauseBacklogWriteFault::pause_after_write(Arc::clone(&store.pools[2].disk_set[0]), "publish");
            let now = unix_now().saturating_add(60);
            let writer_store = Arc::clone(&store);
            let writer = tokio::spawn(async move { ScannerPauseBacklogController::claim(writer_store, now).await });
            tokio::time::timeout(Duration::from_secs(30), barrier.wait_until_paused())
                .await
                .expect("a seed write must reach the native persistence barrier");
            writer.abort();
            let canceled = writer.await.err().expect("the caller was canceled");
            assert!(canceled.is_cancelled());
            let pool_meta_lock = store
                .new_ns_lock(RUSTFS_META_BUCKET, "pool.bin")
                .await
                .expect("durable membership lock");
            assert!(pool_meta_lock.get_write_lock_quiet(Duration::from_millis(100)).await.is_err());
            barrier.release();
            tokio::time::timeout(Duration::from_secs(30), async {
                let loaded = loop {
                    let loaded = load_scanner_pause_backlog(Arc::clone(&store))
                        .await
                        .expect("cancellation cannot erase the old authority");
                    assert_eq!(loaded.ledger, original);
                    let committed = loaded
                        .authoritative_commit
                        .as_ref()
                        .expect("seed retains the old cohort proof");
                    assert_eq!(committed.replicas, vec![native_replica_id(&store, 0, 0), native_replica_id(&store, 0, 1)]);
                    assert_eq!(loaded.replica_count, 6);
                    if loaded.healthy_replicas == loaded.replica_count {
                        break loaded;
                    }
                    tokio::task::yield_now().await;
                };
                let drained_fence = pool_meta_lock
                    .get_write_lock_quiet(Duration::from_secs(30))
                    .await
                    .expect("the detached seed owner releases its membership fence after persistence");
                drop(drained_fence);
                assert_eq!(loaded.ledger, original);
                let committed = loaded
                    .authoritative_commit
                    .as_ref()
                    .expect("seed retains the old cohort proof");
                assert_eq!(committed.replicas, vec![native_replica_id(&store, 0, 0), native_replica_id(&store, 0, 1)]);
                assert_eq!(loaded.replica_count, 6);
                assert_eq!(loaded.healthy_replicas, 6);
                let seeded = loaded
                    .replicas
                    .iter()
                    .find(|replica| replica.id == native_replica_id(&store, 2, 0))
                    .expect("the canceled caller's admitted seed replica");
                assert!(matches!(
                    &seeded.state,
                    ScannerPauseBacklogReplicaState::Valid(record)
                        if record.stable.as_ref() == Some(&original) && record.committed.as_ref() == Some(committed)
                ));
                // The detached publication owner finishes every selected replica
                // without advancing beyond the old committed authority.
                let remaining = loaded
                    .replicas
                    .iter()
                    .find(|replica| replica.id == native_replica_id(&store, 2, 1))
                    .expect("the remaining seed replica");
                assert!(matches!(
                    &remaining.state,
                    ScannerPauseBacklogReplicaState::Valid(record)
                        if record.stable.as_ref() == Some(&original) && record.committed.as_ref() == Some(committed)
                ));
            })
            .await
            .expect("detached native seed owners must drain without the canceled caller");
            drop(barrier);

            let expected = claim_scanner_pause_backlog_writer(&original, now).expect("retry generation");
            ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .expect("a fresh caller may finish the seeded membership transition");
            assert_current_native_writer_ledger(&store, &expected).await;
            drop(pool_meta_lock);
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_expansion_rejects_an_incomplete_startup_membership() {
        run_native_retirement_test(async || {
            let (_root, store, original) = native_expanded_backlog_store(1, false).await;
            let later_member = store.pool_meta.write().await.pools.pop().expect("third pool visibility");
            let before = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("initial writable view");
            assert_eq!(before.replica_count, 4);
            assert_eq!(before.healthy_replicas, 2);
            let now = unix_now().saturating_add(60);
            let result = ScannerPauseBacklogController::claim(Arc::clone(&store), now).await;
            store.pool_meta.write().await.pools.push(later_member);
            let error = result
                .err()
                .expect("durable membership must reject the incomplete startup view");
            assert!(error.contains("commit did not reach every surviving set"), "{error}");

            let loaded = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("the old authority must survive a rejected startup publication");
            assert_eq!(loaded.ledger, original);
            assert_eq!(loaded.authoritative_commit, before.authoritative_commit);
            assert_eq!(loaded.replica_count, 6);
            assert_eq!(loaded.healthy_replicas, 2);
            for pool in store.pools.iter().skip(1) {
                for set in &pool.disk_set {
                    assert!(matches!(
                        read_scanner_pause_backlog_replica(Arc::clone(set)).await.state,
                        ScannerPauseBacklogReplicaState::Missing
                    ));
                }
            }
            let expected = claim_scanner_pause_backlog_writer(&original, now).expect("retry writer generation");
            ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .expect("the complete membership seeds every new member before committing");
            assert_current_native_writer_ledger(&store, &expected).await;
            shutdown_native_retirement_store(store).await;
        });
    }

    async fn assert_current_native_ledger(store: &Arc<ECStore>, expected: &ScannerPauseBacklogLedger) {
        let loaded = load_scanner_pause_backlog(Arc::clone(store))
            .await
            .expect("fresh native disk selection");
        assert_eq!(&loaded.ledger, expected, "membership repair preserves every ledger field");
        assert!(
            loaded.durable && loaded.stable_matches_ledger,
            "unexpected loaded state: persistence_state={}, durable={}, stable_matches_ledger={}, healthy_replicas={}, stale_or_unavailable_replicas={}",
            loaded.persistence_state,
            loaded.durable,
            loaded.stable_matches_ledger,
            loaded.healthy_replicas,
            loaded.stale_or_unavailable_replicas
        );
        assert_eq!(loaded.healthy_replicas, 4);
        let committed = loaded.authoritative_commit.expect("complete current cohort proof");
        let mut healthy_ids = loaded
            .replicas
            .iter()
            .filter_map(|replica| {
                matches!(
                    &replica.state,
                    ScannerPauseBacklogReplicaState::Valid(record)
                        if record.stable.as_ref() == Some(expected)
                            && record.committed.as_ref() == Some(&committed)
                )
                .then_some(replica.id)
            })
            .collect::<Vec<_>>();
        healthy_ids.sort_unstable();
        assert_eq!(committed.replicas, healthy_ids);
        for id in &committed.replicas {
            let set = &store.pools[id.pool_index].disk_set[id.set_index];
            let (bytes, _) = native_replica_bytes(set).await;
            let ScannerPauseBacklogReplicaState::Valid(record) = decode_scanner_pause_backlog_ledger(&bytes) else {
                panic!("native survivor record");
            };
            assert_eq!(record.stable.as_ref(), Some(expected));
            assert_eq!(record.committed.as_ref(), Some(&committed));
        }
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_expansion_repairs_missing_members_without_claiming_writer() {
        run_native_retirement_test(async || {
            for old_pool_count in [1, 2] {
                let (_root, store, original) = native_expanded_retirement_store(old_pool_count, false).await;
                for set_index in 0..2 {
                    store.retire_scanner_pause_backlog_for_test(0, set_index).await.unwrap();
                    assert_native_source_missing(&store, set_index).await;
                    assert_current_native_ledger(&store, &original).await;
                }
                assert!(original.has_unfinished_attempt());
                shutdown_native_retirement_store(store).await;
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_stale_cohort_cannot_roll_back_expansion_commit() {
        run_native_retirement_test(async || {
            let (_root, store) = native_pause_backlog_store(3, 1).await;
            let now = unix_now();
            let old = ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .expect("initial stable cohort")
                .loaded;
            let next = claim_scanner_pause_backlog_writer(&old.ledger, now + 1).expect("next native writer");
            let members = scanner_pause_backlog_replica_ids(&old.replicas);
            write_scanner_pause_backlog_record(
                Arc::clone(&store),
                &old,
                commit_scanner_pause_backlog_record(Some(&old.ledger), &next, &members),
            )
            .await
            .expect("complete expanded membership commit before stabilization");
            let pending = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("expanded commit must be authoritative");
            assert_eq!(pending.ledger, next);
            let mut before = Vec::new();
            for pool in &store.pools {
                before.push(native_replica_bytes(&pool.disk_set[0]).await);
            }

            // Startup can expose an older node-local membership while durable
            // pool metadata already includes every configured pool. That view
            // cannot recognize the expanded commit and selects its rollback.
            let later_member = store.pool_meta.write().await.pools.pop().expect("last pool visibility");
            let stale = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("old view selects its stable rollback");
            assert_eq!(stale.ledger, old.ledger);
            assert!(stale.authoritative_commit.is_none());
            let stale_members = scanner_pause_backlog_replica_ids(&stale.replicas);
            let result = write_scanner_pause_backlog_record(
                Arc::clone(&store),
                &stale,
                stable_scanner_pause_backlog_record(&stale.ledger, None, &stale_members),
            )
            .await;
            store.pool_meta.write().await.pools.push(later_member);
            result.expect_err("a smaller stale cohort must not overwrite the expanded commit proof");
            for (pool, expected) in store.pools.iter().zip(before) {
                assert_eq!(
                    native_replica_bytes(&pool.disk_set[0]).await,
                    expected,
                    "rejected publication preserves each payload and CAS revision"
                );
            }
            let stabilized = stabilize_scanner_pause_backlog(Arc::clone(&store), &pending)
                .await
                .expect("the acknowledged expanded commit remains recoverable");
            assert!(stabilized.all_current_replicas_stable());
            assert_current_native_writer_ledger(&store, &next).await;
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_writer_stale_cohort_cannot_stabilize_survivors_after_retirement() {
        run_native_retirement_test(async || {
            let (_root, store) = native_pause_backlog_store(3, 2).await;
            let now = unix_now();
            let old = ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .expect("initial stable cohort")
                .loaded;
            let next = claim_scanner_pause_backlog_writer(&old.ledger, now + 1).expect("next native writer");
            let members = scanner_pause_backlog_replica_ids(&old.replicas);
            let committed = commit_scanner_pause_backlog_record(Some(&old.ledger), &next, &members);
            write_scanner_pause_backlog_record(Arc::clone(&store), &old, committed)
                .await
                .expect("commit before stabilization");
            let pending = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("pending stabilization");
            assert_eq!(pending.ledger, next);
            assert!(!pending.stable_matches_ledger);
            let stale_topology = store.pool_meta.read().await.clone();
            let source_before = native_replica_bytes(&store.pools[0].disk_set[0]).await.0;
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, source_before.len() * 2)
                .await
                .expect("retire the old cohort's first pool");
            let surviving = [
                native_replica_id(&store, 1, 0),
                native_replica_id(&store, 1, 1),
                native_replica_id(&store, 2, 0),
                native_replica_id(&store, 2, 1),
            ];
            let newer = claim_scanner_pause_backlog_writer(&old.ledger, now + 2).expect("surviving writer");
            replace_native_pause_backlog_replica(
                &store,
                surviving[0],
                commit_scanner_pause_backlog_record(Some(&old.ledger), &newer, &surviving),
            )
            .await;
            let mut before = Vec::new();
            for id in surviving {
                before.push(native_replica_bytes(&store.pools[id.pool_index].disk_set[id.set_index]).await);
            }
            // A node may still expose the old writable view while durable pool
            // metadata has fenced retirement. Admission must use the latter.
            *store.pool_meta.write().await = stale_topology;
            let stale = stable_scanner_pause_backlog_record(&pending.ledger, pending.authoritative_commit.as_ref(), &members);
            write_scanner_pause_backlog_record(Arc::clone(&store), &pending, stale)
                .await
                .expect_err("the old cohort must reject publication after retirement");
            for (id, expected) in surviving.into_iter().zip(before) {
                assert_eq!(
                    native_replica_bytes(&store.pools[id.pool_index].disk_set[id.set_index]).await,
                    expected,
                    "a rejected old cohort must preserve every survivor's payload and revision"
                );
            }
            assert_eq!(native_replica_bytes(&store.pools[0].disk_set[0]).await.0, source_before);
            let invalid = Arc::clone(&store)
                .save_scanner_pause_backlog_replica_for_membership(0, 0, source_before, Default::default(), Arc::from([1, 2]))
                .await
                .expect_err("a replica outside the captured cohort must be rejected");
            assert!(matches!(invalid, EcstoreError::InvalidArgument(_, _, _)));
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_reads_queued_pool_authority_without_writing_it() {
        run_native_retirement_test(async || {
            let (_root, store, original) = native_expanded_backlog_store(2, false).await;
            let queued_before = native_replica_bytes(&store.pools[1].disk_set[0]).await.0;
            store
                .prepare_scanner_pause_backlog_retirement_targets_for_test(&[0, 1], queued_before.len() * 2)
                .await
                .expect("queue both old-cohort pools for retirement");
            for set_index in 0..2 {
                store
                    .retire_scanner_pause_backlog_for_test(0, set_index)
                    .await
                    .expect("the queued pool must remain available to prove old authority");
                assert_native_source_missing(&store, set_index).await;
                for queued_set in &store.pools[1].disk_set {
                    assert_eq!(
                        native_replica_bytes(queued_set).await.0,
                        queued_before,
                        "queued authority replicas must never be rewritten"
                    );
                }
                let loaded = load_scanner_pause_backlog(Arc::clone(&store))
                    .await
                    .expect("active survivors must own the unchanged ledger");
                assert_eq!(loaded.ledger, original);
                assert!(loaded.durable && loaded.stable_matches_ledger);
                let committed = loaded.authoritative_commit.expect("survivor commit proof");
                assert_eq!(committed.replicas, vec![native_replica_id(&store, 2, 0), native_replica_id(&store, 2, 1)]);
            }
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_partial_native_phases_resume_from_persisted_authority() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

            for phase in ["seed", "commit", "stabilize"] {
                let (root, store, original) = native_expanded_retirement_store(2, true).await;
                let (source, _) = native_replica_bytes(&store.pools[0].disk_set[0]).await;
                let failed_pool = if phase == "seed" { 2 } else { 1 };
                let fault = NativeScannerPauseBacklogWriteFault::fail_before_write(
                    Arc::clone(&store.pools[failed_pool].disk_set[0]),
                    phase,
                    1,
                );
                let error = store.retire_scanner_pause_backlog_for_test(0, 0).await.unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains(&format!("injected native scanner backlog {phase}")),
                    "{error}"
                );
                assert_eq!(native_replica_bytes(&store.pools[0].disk_set[0]).await.0, source);
                let written = read_scanner_pause_backlog_replica(Arc::clone(&store.pools[2].disk_set[1])).await;
                if phase == "seed" {
                    // Missing survivors are created one at a time and the first
                    // failed create stops the phase before any later create.
                    assert!(
                        matches!(written.state, ScannerPauseBacklogReplicaState::Missing),
                        "no create may follow a failed create"
                    );
                } else {
                    let ScannerPauseBacklogReplicaState::Valid(record) = written.state else {
                        panic!("a sibling must perform its actual native CAS before the phase returns an error");
                    };
                    assert_eq!(record.stable, Some(original.clone()));
                }
                if phase == "commit" {
                    let current = load_scanner_pause_backlog(Arc::clone(&store)).await.unwrap();
                    assert_eq!(current.ledger, original);
                    assert!(
                        current.authoritative_commit.is_none(),
                        "partial old and new proofs must not be acknowledged"
                    );
                }
                drop(fault);
                store
                    .pool_meta_write_status()
                    .await
                    .expect("healthy pool metadata keeps the background recovery loop read-only");
                shutdown_native_retirement_store(store).await;
                let restarted = super::super::tests::setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(
                    root.path(),
                    false,
                    3,
                    2,
                    NATIVE_RETIREMENT_DRIVES_PER_SET,
                    false,
                )
                .await;
                for set_index in 0..2 {
                    restarted.retire_scanner_pause_backlog_for_test(0, set_index).await.unwrap();
                    assert_native_source_missing(&restarted, set_index).await;
                }
                assert_current_native_ledger(&restarted, &original).await;
                shutdown_native_retirement_store(restarted).await;
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_bootstraps_an_unacknowledged_first_claim_and_retries_partial_commit() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;

            let (root, store) = native_retirement_store().await;
            let future_now = unix_now().saturating_add(10_000);
            let fault =
                NativeScannerPauseBacklogWriteFault::fail_before_write(Arc::clone(&store.pools[1].disk_set[0]), "publish", 1);
            assert!(
                ScannerPauseBacklogController::claim(Arc::clone(&store), future_now)
                    .await
                    .is_err()
            );
            drop(fault);
            let empty = load_scanner_pause_backlog(Arc::clone(&store)).await.unwrap();
            assert!(!empty.durable);
            assert_eq!(empty.ledger, ScannerPauseBacklogLedger::default());
            let (source, _) = native_replica_bytes(&store.pools[0].disk_set[0]).await;
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, source.len() * 2)
                .await
                .unwrap();
            let fault =
                NativeScannerPauseBacklogWriteFault::fail_before_write(Arc::clone(&store.pools[2].disk_set[0]), "commit", 1);
            let error = store.retire_scanner_pause_backlog_for_test(0, 0).await.unwrap_err();
            assert!(error.to_string().contains("injected native scanner backlog commit"), "{error}");
            assert_eq!(native_replica_bytes(&store.pools[0].disk_set[0]).await.0, source);
            assert!(!load_scanner_pause_backlog(Arc::clone(&store)).await.unwrap().durable);
            drop(fault);
            store
                .pool_meta_write_status()
                .await
                .expect("healthy pool metadata keeps the background recovery loop read-only");
            shutdown_native_retirement_store(store).await;
            let restarted = super::super::tests::setup_scanner_cycle_store_at_path_with_layout_and_disk_preinit(
                root.path(),
                false,
                3,
                2,
                NATIVE_RETIREMENT_DRIVES_PER_SET,
                false,
            )
            .await;
            for set_index in 0..2 {
                restarted.retire_scanner_pause_backlog_for_test(0, set_index).await.unwrap();
                assert_native_source_missing(&restarted, set_index).await;
            }
            let bootstrapped = load_scanner_pause_backlog(Arc::clone(&restarted)).await.unwrap();
            assert_eq!(bootstrapped.ledger.writer_epoch, 1);
            assert_eq!(bootstrapped.ledger.generation, 1);
            assert!(bootstrapped.ledger.last_updated_at_unix_secs < future_now);
            assert_current_native_ledger(&restarted, &bootstrapped.ledger).await;
            shutdown_native_retirement_store(restarted).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_canceled_waiter_keeps_fences_through_partial_native_write() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::NativeScannerPauseBacklogWriteFault;
            use crate::storage_api::scan::NamespaceLocking as _;

            let (_root, store, original) = native_expanded_retirement_store(2, true).await;
            let barrier =
                NativeScannerPauseBacklogWriteFault::pause_after_write(Arc::clone(&store.pools[1].disk_set[0]), "commit");
            let caller_store = Arc::clone(&store);
            let caller = tokio::spawn(async move { caller_store.retire_scanner_pause_backlog_for_test(0, 0).await });
            tokio::time::timeout(Duration::from_secs(30), barrier.wait_until_paused())
                .await
                .unwrap();
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            let pool_meta_lock = store.new_ns_lock(RUSTFS_META_BUCKET, "pool.bin").await.unwrap();
            assert!(pool_meta_lock.get_write_lock_quiet(Duration::from_millis(100)).await.is_err());
            let writer_store = Arc::clone(&store);
            let mut writer = tokio::spawn(async move {
                writer_store
                    .save_scanner_pause_backlog_replica(
                        1,
                        0,
                        b"must not replace the native record".to_vec(),
                        crate::storage_api::owner::HTTPPreconditions {
                            if_match: Some("deliberately-stale-revision".to_string()),
                            ..Default::default()
                        },
                    )
                    .await
            });
            assert!(tokio::time::timeout(Duration::from_millis(100), &mut writer).await.is_err());
            barrier.release();
            let result = tokio::time::timeout(Duration::from_secs(30), writer).await.unwrap().unwrap();
            assert!(matches!(result, Err(EcstoreError::PreconditionFailed)));
            store.retire_scanner_pause_backlog_for_test(0, 0).await.unwrap();
            assert_native_source_missing(&store, 0).await;
            assert_current_native_ledger(&store, &original).await;
            store.retire_scanner_pause_backlog_for_test(0, 1).await.unwrap();
            assert_native_source_missing(&store, 1).await;
            drop(pool_meta_lock);
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_old_cohort_survives_multiset_cleanup_and_canceled_waiter() {
        run_native_retirement_test(async || {
            let (_root, store) = native_retirement_store().await;
            let now = unix_now();
            let seeded = ScannerPauseBacklogController::claim(Arc::clone(&store), now)
                .await
                .expect("native controller commits its actual record to every set");
            let original = seeded.loaded.ledger.clone();
            assert_eq!(seeded.loaded.healthy_replicas, 6);
            drop(seeded);
            let (source_bytes, _) = native_replica_bytes(&store.pools[0].disk_set[0]).await;
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, source_bytes.len() * 2)
                .await
                .expect("activate durable retirement with the old full-cohort record intact");
            let after_activation = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("native stable rollback");
            assert_eq!(after_activation.ledger, original);
            assert!(after_activation.authoritative_commit.is_none());
            assert!(after_activation.stable_matches_ledger);

            store
                .retire_scanner_pause_backlog_for_test(0, 0)
                .await
                .expect("retire the first source set");
            assert_native_source_missing(&store, 0).await;
            store
                .retire_scanner_pause_backlog_for_test(0, 0)
                .await
                .expect("an already removed source entry can resume");

            let (target_bytes, target_revision) = native_replica_bytes(&store.pools[1].disk_set[0]).await;
            let barrier =
                crate::storage_api::owner::SourceCleanupDeleteBarrier::install(RUSTFS_META_BUCKET, &SCANNER_PAUSE_BACKLOG_PATH);
            let caller_store = Arc::clone(&store);
            let caller = tokio::spawn(async move { caller_store.retire_scanner_pause_backlog_for_test(0, 1).await });
            tokio::time::timeout(Duration::from_secs(30), barrier.wait_until_paused())
                .await
                .expect("native retirement reaches physical source deletion");
            caller.abort();
            assert!(caller.await.expect_err("the entry waiter was canceled").is_cancelled());
            use crate::storage_api::scan::NamespaceLocking as _;
            let pool_meta_lock = store.new_ns_lock(RUSTFS_META_BUCKET, "pool.bin").await.unwrap();
            assert!(
                pool_meta_lock.get_write_lock_quiet(Duration::from_millis(100)).await.is_err(),
                "canceling the waiter must retain the durable pool metadata snapshot fence"
            );
            let writer_store = Arc::clone(&store);
            let unchanged = target_bytes.clone();
            let mut writer = tokio::spawn(async move {
                writer_store
                    .save_scanner_pause_backlog_replica(
                        1,
                        0,
                        unchanged,
                        crate::storage_api::owner::HTTPPreconditions {
                            if_match: Some(target_revision),
                            ..Default::default()
                        },
                    )
                    .await
            });
            assert!(
                tokio::time::timeout(Duration::from_millis(100), &mut writer).await.is_err(),
                "canceling the entry waiter must not release the native snapshot fence before physical cleanup"
            );
            barrier.release();
            tokio::time::timeout(Duration::from_secs(30), writer)
                .await
                .expect("native writer resumes within its lock budget")
                .expect("native writer task")
                .expect("native CAS resumes after cleanup");
            assert_native_source_missing(&store, 1).await;
            store
                .retire_scanner_pause_backlog_for_test(0, 1)
                .await
                .expect("retry after owned cleanup finished");
            let after = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("reload surviving native records");
            assert_eq!(after.ledger, original);
            assert!(after.durable && after.stable_matches_ledger);
            for set in store.scanner_pause_backlog_writable_set_disks().await {
                assert_eq!(
                    native_replica_bytes(&set).await.0,
                    target_bytes,
                    "retirement never copied a stale source record"
                );
            }
            drop(pool_meta_lock);
            drop(barrier);
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_missing_or_invalid_survivor_preserves_source_until_native_repair() {
        run_native_retirement_test(async || {
            use crate::storage_api::owner::ObjectOperations as _;

            let (_root, store) = native_retirement_store().await;
            let seeded = ScannerPauseBacklogController::claim(Arc::clone(&store), unix_now())
                .await
                .expect("seed the real native replica schema");
            let old_ledger = seeded.loaded.ledger.clone();
            drop(seeded);
            let (source_bytes, _) = native_replica_bytes(&store.pools[0].disk_set[0]).await;
            store.pools[0].disk_set[0]
                .put_object(
                    RUSTFS_META_BUCKET,
                    &SCANNER_PAUSE_BACKLOG_PATH,
                    &mut crate::ScannerPutObjReader::from_vec(source_bytes.clone()),
                    &ScannerObjectOptions {
                        max_parity: true,
                        mod_time: Some(time::OffsetDateTime::now_utc() + time::Duration::hours(1)),
                        ..Default::default()
                    },
                )
                .await
                .expect("a source clock skew must not outrank the native ledger commit");
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, source_bytes.len() * 2)
                .await
                .expect("activate the source retirement");
            let hash_set = store.pools[1].get_disks_by_key(&SCANNER_PAUSE_BACKLOG_PATH).set_index;
            let missing_set = 1 - hash_set;
            let target = &store.pools[1].disk_set[missing_set];
            let (target_bytes, _) = native_replica_bytes(target).await;
            target
                .delete_object(
                    RUSTFS_META_BUCKET,
                    &SCANNER_PAUSE_BACKLOG_PATH,
                    ScannerObjectOptions {
                        delete_prefix: true,
                        delete_prefix_object: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("remove a non-hash-routed survivor to model replica loss");
            let missing = store
                .retire_scanner_pause_backlog_for_test(0, 0)
                .await
                .expect_err("every surviving set is required");
            assert!(
                missing
                    .to_string()
                    .contains("neither a surviving membership commit nor a stable rollback point"),
                "{missing}"
            );
            assert_eq!(native_replica_bytes(&store.pools[0].disk_set[0]).await.0, source_bytes);
            assert!(
                target
                    .get_object_reader(
                        RUSTFS_META_BUCKET,
                        &SCANNER_PAUSE_BACKLOG_PATH,
                        None,
                        HeaderMap::new(),
                        &ScannerObjectOptions::default()
                    )
                    .await
                    .is_err(),
                "retirement must not fill the missing survivor with its stale source payload"
            );
            Arc::clone(&store)
                .save_scanner_pause_backlog_replica(
                    1,
                    missing_set,
                    target_bytes.clone(),
                    crate::storage_api::owner::HTTPPreconditions {
                        if_none_match: Some("*".to_string()),
                        ..Default::default()
                    },
                )
                .await
                .expect("native CAS repairs the missing replica");
            for invalid in [b"invalid native JSON".to_vec(), br#"{"replica_schema_version":999}"#.to_vec()] {
                let (_, revision) = native_replica_bytes(target).await;
                Arc::clone(&store)
                    .save_scanner_pause_backlog_replica(
                        1,
                        missing_set,
                        invalid.clone(),
                        crate::storage_api::owner::HTTPPreconditions {
                            if_match: Some(revision),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("inject a corrupt or unsupported native record through the storage write path");
                store
                    .retire_scanner_pause_backlog_for_test(0, 0)
                    .await
                    .expect_err("invalid native records must retain the source");
                assert_eq!(native_replica_bytes(&store.pools[0].disk_set[0]).await.0, source_bytes);
                let (actual, revision) = native_replica_bytes(target).await;
                assert_eq!(actual, invalid);
                Arc::clone(&store)
                    .save_scanner_pause_backlog_replica(
                        1,
                        missing_set,
                        target_bytes.clone(),
                        crate::storage_api::owner::HTTPPreconditions {
                            if_match: Some(revision),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("restore the native replica with CAS");
            }
            let replacement = ScannerPauseBacklogController::claim(Arc::clone(&store), unix_now().saturating_add(1))
                .await
                .expect("native writer advances the surviving membership");
            let new_ledger = replacement.loaded.ledger.clone();
            assert!(new_ledger.writer_epoch > old_ledger.writer_epoch);
            drop(replacement);
            store
                .retire_scanner_pause_backlog_for_test(0, 0)
                .await
                .expect("the native commit supersedes the old source");
            store
                .retire_scanner_pause_backlog_for_test(0, 1)
                .await
                .expect("the remaining source set follows the same native proof");
            let after = load_scanner_pause_backlog(Arc::clone(&store))
                .await
                .expect("native restart selection after handoff");
            assert_eq!(after.ledger, new_ledger);
            assert!(after.durable && after.stable_matches_ledger);
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_preserves_exact_target_intent_without_blocking_another_source_set() {
        run_native_retirement_test(async || {
            let (_root, store) = native_retirement_store().await;
            let seeded = ScannerPauseBacklogController::claim(Arc::clone(&store), unix_now())
                .await
                .expect("seed the real native record on every set");
            drop(seeded);
            let (source_bytes, _) = native_replica_bytes(&store.pools[0].disk_set[0]).await;
            store.pools[0].disk_set[1]
                .put_object(
                    RUSTFS_META_BUCKET,
                    &SCANNER_PAUSE_BACKLOG_PATH,
                    &mut crate::ScannerPutObjReader::from_vec(source_bytes.clone()),
                    &ScannerObjectOptions {
                        max_parity: true,
                        mod_time: Some(time::OffsetDateTime::now_utc() + time::Duration::seconds(1)),
                        ..Default::default()
                    },
                )
                .await
                .expect("the second set has the same native payload with a distinct physical revision");
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, source_bytes.len() * 2)
                .await
                .expect("activate native retirement");
            store
                .stage_scanner_pause_backlog_retirement_intent_for_test(0, 0)
                .await
                .expect("retain a real target intent after failure in the admitted operation");
            let before = {
                let meta = store.pool_meta.read().await;
                let reservation = meta.pools[0]
                    .decommission
                    .as_ref()
                    .unwrap()
                    .capacity_reservation
                    .as_ref()
                    .unwrap();
                assert!(reservation.pending_target_physical_bytes > 0);
                serde_json::to_value(reservation).expect("durable target intent snapshot")
            };
            let blocked = store
                .retire_scanner_pause_backlog_for_test(0, 0)
                .await
                .expect_err("native authority does not discharge a target mutation");
            assert!(blocked.to_string().contains("unresolved target capacity intent"), "{blocked}");
            assert_eq!(native_replica_bytes(&store.pools[0].disk_set[0]).await.0, source_bytes);
            store
                .retire_scanner_pause_backlog_for_test(0, 1)
                .await
                .expect("a different source-set revision has no responsibility for the pending mutation");
            assert_native_source_missing(&store, 1).await;
            let after = {
                let meta = store.pool_meta.read().await;
                serde_json::to_value(
                    meta.pools[0]
                        .decommission
                        .as_ref()
                        .unwrap()
                        .capacity_reservation
                        .as_ref()
                        .unwrap(),
                )
                .expect("retained target intent snapshot")
            };
            assert_eq!(after, before, "native cleanup never clears or estimates a target mutation intent");
            shutdown_native_retirement_store(store).await;
        });
    }

    #[test]
    #[serial_test::serial]
    fn native_retirement_waits_for_an_adopted_target_intent() {
        run_native_retirement_test(async || {
            let (_root, store) = native_retirement_store().await;
            let seeded = ScannerPauseBacklogController::claim(Arc::clone(&store), unix_now())
                .await
                .expect("seed the real native record on every set");
            drop(seeded);
            let (source_bytes, _) = native_replica_bytes(&store.pools[0].disk_set[0]).await;
            store
                .prepare_scanner_pause_backlog_retirement_for_test(0, source_bytes.len() * 2)
                .await
                .expect("activate native retirement");
            store
                .stage_scanner_pause_backlog_retirement_intent_for_test(0, 0)
                .await
                .expect("retain a real target intent after failure in the admitted operation");
            // A resumed decommission routine moves the leftover intent into
            // the mutation's adopted marker.
            store
                .adopt_previous_incarnation_decommission_capacity_intents_for_test(0)
                .await
                .expect("adopt the leftover retirement intent");
            {
                let meta = store.pool_meta.read().await;
                let reservation = meta.pools[0]
                    .decommission
                    .as_ref()
                    .unwrap()
                    .capacity_reservation
                    .as_ref()
                    .unwrap();
                assert_eq!(reservation.pending_target_physical_bytes, 0);
                assert!(reservation.inflight_target_physical_bytes > 0);
            }
            let blocked = store
                .retire_scanner_pause_backlog_for_test(0, 0)
                .await
                .expect_err("an adopted target intent still blocks retirement");
            assert!(blocked.to_string().contains("unresolved target capacity intent"), "{blocked}");
            assert_eq!(native_replica_bytes(&store.pools[0].disk_set[0]).await.0, source_bytes);
            shutdown_native_retirement_store(store).await;
        });
    }

    fn observation(now: u64, paused: bool, pending: u64) -> ScannerPauseBacklogObservation {
        ScannerPauseBacklogObservation {
            now_unix_secs: now,
            paused,
            movement_generation: 7,
            movement_work_items: if paused { 1 } else { 0 },
            pause_started_at_unix_secs: if paused { now } else { 0 },
            dirty_usage_buckets: pending,
            discovered_expiry_items: 0,
            discovered_transition_items: 0,
        }
    }

    fn durable_ledger(now: u64) -> ScannerPauseBacklogLedger {
        let mut ledger = ScannerPauseBacklogLedger::default();
        ledger.claim_writer(now).expect("writer epoch should be available");
        prepare_scanner_pause_backlog_persist(&mut ledger, now).expect("ledger should become durable");
        ledger
    }

    fn decode_valid_ledger(ledger: &ScannerPauseBacklogLedger) -> ScannerPauseBacklogLedger {
        let encoded = serde_json::to_vec(ledger).expect("ledger should encode");
        let ScannerPauseBacklogReplicaState::Valid(decoded) = decode_scanner_pause_backlog_ledger(&encoded) else {
            panic!("ledger should decode");
        };
        decoded.stable.expect("legacy ledger should become a stable replica")
    }

    fn retry_exhausted_ledger() -> ScannerPauseBacklogLedger {
        let mut ledger = durable_ledger(100);
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        for now in [120, 420, 720, 1020, 3720] {
            let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(now) else {
                panic!("failure attempt at {now} should be admitted");
            };
            ledger.finish_attempt(serial, ScannerPauseBacklogCycleOutcome::RetryableFailure, observation(now + 1, false, 0));
        }
        ledger
    }

    fn replica_id(pool_index: usize, set_index: usize) -> ScannerPauseBacklogReplicaId {
        ScannerPauseBacklogReplicaId {
            pool_index,
            set_index,
            set_id: None,
        }
    }

    fn native_replica_id(store: &ECStore, pool_index: usize, set_index: usize) -> ScannerPauseBacklogReplicaId {
        ScannerPauseBacklogReplicaId::from_set(&store.pools[pool_index].disk_set[set_index])
            .expect("native replica has an immutable format identity")
    }

    fn native_replica_ids(store: &ECStore) -> Vec<ScannerPauseBacklogReplicaId> {
        store
            .pools
            .iter()
            .flat_map(|pool| pool.disk_set.iter())
            .map(|set| ScannerPauseBacklogReplicaId::from_set(set).expect("native replica format identity"))
            .collect()
    }

    fn bound_replica_id(pool_index: usize, identity: u128) -> ScannerPauseBacklogReplicaId {
        ScannerPauseBacklogReplicaId {
            pool_index,
            set_index: 0,
            set_id: Some(uuid::Uuid::from_u128(identity)),
        }
    }

    fn missing_replica(id: ScannerPauseBacklogReplicaId) -> ScannerPauseBacklogReplica {
        ScannerPauseBacklogReplica {
            id,
            revision: Some(DataUsageCacheRevision::Missing),
            state: ScannerPauseBacklogReplicaState::Missing,
        }
    }

    #[test]
    fn bound_membership_survives_pool_reindexing() {
        let ledger = durable_ledger(50);
        let previous = bound_replica_id(2, 22);
        let current = bound_replica_id(1, 22);
        let added = bound_replica_id(2, 33);
        let record = replica_record_for_members(&ledger, &ledger, &[previous]);
        assert_eq!(record.replica_schema_version, 1);
        let loaded = select_scanner_pause_backlog_replicas(vec![
            missing_replica(bound_replica_id(0, 11)),
            decoded_replica(current, &record),
            missing_replica(added),
        ])
        .expect("a surviving set keeps its commit proof after its routing index changes");
        assert_eq!(loaded.ledger, ledger);
        assert!(loaded.durable);
        assert_eq!(loaded.authoritative_commit.expect("surviving native proof").replicas, vec![current]);

        let mut replicas = vec![retirement_replica(current, &record)];
        for id in [bound_replica_id(0, 11), added] {
            replicas.push(ScannerPauseBacklogRetirementReplica {
                pool_index: id.pool_index,
                set_index: id.set_index,
                set_id: id.set_id,
                writable: true,
                data: None,
            });
        }
        let plan = plan_scanner_pause_backlog_retirement(1, &replicas)
            .expect("reindexed native authority permits safe retirement")
            .expect("new survivors need the existing ledger");
        assert_eq!(planned_stable_ledger(&plan), ledger);
    }

    #[test]
    fn bound_membership_does_not_rebind_a_missing_set_to_its_reused_index() {
        let ledger = durable_ledger(50);
        let missing = bound_replica_id(2, 22);
        let replacement = bound_replica_id(2, 33);
        let record = replica_record_for_members(&ledger, &ledger, &[missing]);
        assert!(
            select_scanner_pause_backlog_replicas(vec![
                missing_replica(bound_replica_id(0, 11)),
                decoded_replica(replacement, &record),
            ])
            .is_err(),
            "copied bytes on a new set cannot impersonate the missing commit member"
        );
    }

    #[test]
    fn legacy_membership_binds_only_after_its_existing_proof_is_verified() {
        let ledger = durable_ledger(50);
        let legacy = replica_record_for_members(&ledger, &ledger, &[replica_id(2, 0)]);
        assert_eq!(legacy.replica_schema_version, 1);
        let current = bound_replica_id(2, 22);
        let loaded = select_scanner_pause_backlog_replicas(vec![decoded_replica(current, &legacy)])
            .expect("unchanged legacy membership remains readable");
        let upgraded = stable_scanner_pause_backlog_record(
            &loaded.ledger,
            loaded.authoritative_commit.as_ref(),
            &scanner_pause_backlog_replica_ids(&loaded.replicas),
        );
        upgraded
            .validate()
            .expect("the replacement record binds every committed member");
        assert_eq!(upgraded.replica_schema_version, 1);
        assert_eq!(upgraded.committed.expect("bound membership").replicas, vec![current]);

        assert!(
            select_scanner_pause_backlog_replicas(vec![
                decoded_replica(bound_replica_id(1, 22), &legacy),
                missing_replica(bound_replica_id(2, 33)),
            ])
            .is_err(),
            "an already stranded legacy proof must not guess its old member's identity"
        );
    }

    #[test]
    fn bound_membership_rejects_nil_duplicate_and_mixed_identities() {
        let ledger = durable_ledger(50);
        for members in [
            vec![bound_replica_id(0, 0)],
            vec![bound_replica_id(0, 11), bound_replica_id(1, 11)],
            vec![bound_replica_id(0, 11), bound_replica_id(0, 22)],
            vec![bound_replica_id(0, 11), replica_id(1, 0)],
        ] {
            let record = replica_record_for_members(&ledger, &ledger, &members);
            assert_eq!(record.replica_schema_version, 1);
            assert!(record.validate().is_err());
        }
    }

    fn decoded_replica(
        id: ScannerPauseBacklogReplicaId,
        record: &ScannerPauseBacklogReplicaRecord,
    ) -> ScannerPauseBacklogReplica {
        let encoded = serde_json::to_vec(record).expect("replica should encode");
        ScannerPauseBacklogReplica {
            id,
            revision: Some(DataUsageCacheRevision::Etag(format!("revision-{}-{}", id.pool_index, id.set_index))),
            state: decode_scanner_pause_backlog_ledger(&encoded),
        }
    }

    fn crash_reload_replicas(replicas: Vec<ScannerPauseBacklogReplica>) -> LoadedScannerPauseBacklog {
        select_scanner_pause_backlog_replicas(replicas).expect("replicas should have an authoritative rollback point")
    }

    fn crash_reload(records: &[ScannerPauseBacklogReplicaRecord]) -> LoadedScannerPauseBacklog {
        let replicas = records
            .iter()
            .enumerate()
            .map(|(set_index, record)| decoded_replica(replica_id(0, set_index), record))
            .collect();
        crash_reload_replicas(replicas)
    }

    fn replica_record_for_members(
        stable: &ScannerPauseBacklogLedger,
        committed: &ScannerPauseBacklogLedger,
        replicas: &[ScannerPauseBacklogReplicaId],
    ) -> ScannerPauseBacklogReplicaRecord {
        ScannerPauseBacklogReplicaRecord::new(
            Some(stable.clone()),
            Some(ScannerPauseBacklogCommitRecord::new(committed.clone(), replicas.to_vec())),
        )
    }

    fn planned_stable_ledger(plan: &ScannerPauseBacklogRetirementPlan) -> ScannerPauseBacklogLedger {
        let ScannerPauseBacklogReplicaState::Valid(record) = decode_scanner_pause_backlog_ledger(&plan.stable_record) else {
            panic!("the planned stable record must decode");
        };
        record.stable.expect("the planned stable record carries its ledger")
    }

    /// With no valid commit anywhere (every record names all three members),
    /// retirement resolves a rolled-forward
    /// ledger by (writer epoch, generation) over every read member, before the
    /// source-authority check. Survivors that select a ledger on their own still
    /// get that check, and a tie at the newest key still refuses.
    #[test]
    fn native_retirement_rolled_forward_precedence_over_source_stable() {
        let source = replica_id(0, 0);
        let targets = [replica_id(1, 0), replica_id(1, 1)];
        let all = [source, targets[0], targets[1]];
        let base = durable_ledger(50);
        let unrelated = durable_ledger(60);
        let mut middle = base;
        middle.claim_writer(100).expect("middle epoch");
        prepare_scanner_pause_backlog_persist(&mut middle, 100).expect("middle generation");
        let mut newest = middle.clone();
        newest.claim_writer(200).expect("newest epoch");
        prepare_scanner_pause_backlog_persist(&mut newest, 200).expect("newest generation");
        let mut fork = middle.clone();
        fork.claim_writer(300).expect("fork epoch");
        prepare_scanner_pause_backlog_persist(&mut fork, 300).expect("fork generation");
        assert_eq!(scanner_pause_backlog_ledger_key(&fork), scanner_pause_backlog_ledger_key(&newest));
        let mut beyond = newest.clone();
        beyond.claim_writer(400).expect("beyond epoch");
        prepare_scanner_pause_backlog_persist(&mut beyond, 400).expect("beyond generation");

        let plan = |source_record: &ScannerPauseBacklogReplicaRecord,
                    first: &ScannerPauseBacklogReplicaRecord,
                    second: &ScannerPauseBacklogReplicaRecord| {
            plan_scanner_pause_backlog_retirement(
                0,
                &[
                    retirement_replica(source, source_record),
                    retirement_replica(targets[0], first),
                    retirement_replica(targets[1], second),
                ],
            )
        };
        let divergent_first = replica_record_for_members(&middle, &middle, &all);
        let divergent_second = replica_record_for_members(&newest, &newest, &all);

        // An older, unrelated source stable: the survivors' newest ledger wins.
        let older_source = replica_record_for_members(&unrelated, &unrelated, &all);
        let planned = plan(&older_source, &divergent_first, &divergent_second)
            .expect("an older source stable is resolved by its key")
            .expect("survivors need the rolled-forward commit");
        assert_eq!(planned_stable_ledger(&planned), newest);
        assert!(planned.seed_record.is_none());

        // The source holds the newest stable: retirement keeps it.
        let newer_source = replica_record_for_members(&beyond, &beyond, &all);
        let planned = plan(&newer_source, &divergent_first, &divergent_second)
            .expect("a newer source stable is the proven ledger")
            .expect("survivors need the rolled-forward commit");
        assert_eq!(planned_stable_ledger(&planned), beyond);

        // A different source stable at the newest key is a fork.
        let forked_source = replica_record_for_members(&fork, &fork, &all);
        assert!(matches!(
            plan(&forked_source, &divergent_first, &divergent_second),
            Err(ScannerPauseBacklogRetirementError::AuthorityConflict { .. })
        ));

        // Survivors that agree on their own keep #8807's source-authority check:
        // a newer, unrelated source stable still refuses.
        let agreed = replica_record_for_members(&middle, &middle, &all);
        let unrelated_newer_source = replica_record_for_members(&beyond, &beyond, &all);
        let error = plan(&unrelated_newer_source, &agreed, &agreed)
            .err()
            .expect("an independent source proof must not replace agreed survivors");
        let ScannerPauseBacklogRetirementError::AuthorityConflict { reason } = &error else {
            panic!("a source that disagrees with agreed survivors is an authority conflict: {error}");
        };
        assert!(reason.contains("unrelated source stable authority"), "{reason}");

        // Agreed survivors with an older source stable now resolve to the
        // survivors' ledger rather than refusing.
        let planned = plan(&older_source, &agreed, &agreed)
            .expect("an older source stable no longer blocks agreed survivors")
            .expect("survivors need a current-membership commit");
        assert_eq!(planned_stable_ledger(&planned), middle);
    }

    #[test]
    fn new_missing_pool_does_not_erase_a_stable_old_membership() {
        let old = durable_ledger(100);
        let next = claim_scanner_pause_backlog_writer(&old, 110).expect("next writer");
        let first = replica_id(0, 0);
        let second = replica_id(1, 0);
        let added = replica_id(2, 0);
        let old_record = replica_record_for_members(&old, &old, &[first]);
        let partial = replica_record_for_members(&old, &next, &[first, second]);
        let loaded = crash_reload_replicas(vec![
            decoded_replica(first, &partial),
            decoded_replica(second, &old_record),
            ScannerPauseBacklogReplica {
                id: added,
                revision: Some(DataUsageCacheRevision::Missing),
                state: ScannerPauseBacklogReplicaState::Missing,
            },
        ]);
        assert_eq!(loaded.ledger, old, "the unacknowledged next generation must not win");
        assert_eq!(
            loaded
                .authoritative_commit
                .as_ref()
                .expect("old stable membership proof")
                .replicas,
            vec![first]
        );
        assert!(!loaded.all_current_replicas_stable());
    }

    #[test]
    fn stable_membership_recovery_still_requires_every_old_member() {
        let old = durable_ledger(100);
        let first = replica_id(0, 0);
        let second = replica_id(1, 0);
        let record = replica_record_for_members(&old, &old, &[first, second]);
        let replicas = vec![
            decoded_replica(first, &record),
            ScannerPauseBacklogReplica {
                id: second,
                revision: Some(DataUsageCacheRevision::Missing),
                state: ScannerPauseBacklogReplicaState::Missing,
            },
        ];
        assert!(
            select_scanner_pause_backlog_replicas(replicas).is_err(),
            "a lost old member is not an unseeded new pool"
        );
    }

    #[test]
    fn stable_membership_recovery_rejects_competing_rollback_proofs() {
        let first = replica_id(0, 0);
        let second = replica_id(1, 0);
        let first_ledger = durable_ledger(100);
        let second_ledger = durable_ledger(101);
        let next = claim_scanner_pause_backlog_writer(&first_ledger, 110).expect("unacknowledged claim");
        let second_next = claim_scanner_pause_backlog_writer(&second_ledger, 111).expect("competing unacknowledged claim");
        let records = vec![
            decoded_replica(first, &replica_record_for_members(&first_ledger, &next, &[first, second])),
            decoded_replica(second, &replica_record_for_members(&second_ledger, &second_next, &[first, second])),
            decoded_replica(replica_id(2, 0), &replica_record_for_members(&first_ledger, &first_ledger, &[first])),
            decoded_replica(replica_id(3, 0), &replica_record_for_members(&second_ledger, &second_ledger, &[second])),
            ScannerPauseBacklogReplica {
                id: replica_id(4, 0),
                revision: Some(DataUsageCacheRevision::Missing),
                state: ScannerPauseBacklogReplicaState::Missing,
            },
        ];
        assert!(
            select_scanner_pause_backlog_replicas(records).is_err(),
            "a new pool cannot reconcile divergent rollback proofs"
        );
    }

    #[test]
    fn current_replica_stability_requires_every_member_to_be_seeded() {
        let source = replica_id(0, 0);
        let target = replica_id(1, 0);
        let ledger = durable_ledger(100);
        let old_record = replica_record_for_members(&ledger, &ledger, &[source]);
        let old_only = crash_reload_replicas(vec![decoded_replica(source, &old_record)]);
        assert!(old_only.all_current_replicas_stable());

        let missing = ScannerPauseBacklogReplica {
            id: target,
            revision: Some(DataUsageCacheRevision::Missing),
            state: ScannerPauseBacklogReplicaState::Missing,
        };
        let stale_record = ScannerPauseBacklogReplicaRecord::new(Some(durable_ledger(10)), None);
        for extra in [missing, decoded_replica(target, &stale_record)] {
            let loaded = crash_reload_replicas(vec![decoded_replica(source, &old_record), extra]);
            assert!(loaded.durable && loaded.stable_matches_ledger);
            assert_eq!(loaded.persistence_state, "membership_repair_pending");
            assert!(!loaded.all_current_replicas_stable());
        }

        let seeded = crash_reload_replicas(vec![decoded_replica(source, &old_record), decoded_replica(target, &old_record)]);
        assert_eq!(seeded.persistence_state, "membership_repair_pending");
        assert!(
            seeded.all_current_replicas_stable(),
            "the old proof can seed new members without claiming them"
        );
        let pending = committed_scanner_pause_backlog_pending_reload(ledger, 2);
        assert!(!pending.all_current_replicas_stable(), "an empty cached view cannot prove readiness");
    }

    fn replica_record(
        stable: &ScannerPauseBacklogLedger,
        committed: &ScannerPauseBacklogLedger,
    ) -> ScannerPauseBacklogReplicaRecord {
        let replicas = (0..3)
            .map(|set_index| ScannerPauseBacklogReplicaId {
                pool_index: 0,
                set_index,
                set_id: None,
            })
            .collect::<Vec<_>>();
        replica_record_for_members(stable, committed, &replicas)
    }

    fn retirement_replica(
        id: ScannerPauseBacklogReplicaId,
        record: &ScannerPauseBacklogReplicaRecord,
    ) -> ScannerPauseBacklogRetirementReplica {
        ScannerPauseBacklogRetirementReplica {
            pool_index: id.pool_index,
            set_index: id.set_index,
            set_id: id.set_id,
            writable: true,
            data: Some(serde_json::to_vec(record).expect("native record bytes")),
        }
    }

    #[test]
    fn native_retirement_read_only_members_cannot_hide_authority_conflicts() {
        let source = replica_id(0, 0);
        let queued = replica_id(1, 0);
        let target = replica_id(2, 0);
        let old = durable_ledger(50);
        let mut newer = old.clone();
        newer.claim_writer(100).expect("newer source authority");
        prepare_scanner_pause_backlog_persist(&mut newer, 100).expect("persist newer source authority");
        let old_record = replica_record_for_members(&old, &old, &[target]);
        let new_record = replica_record_for_members(&newer, &newer, &[source, queued]);
        let mut replicas = vec![
            retirement_replica(source, &new_record),
            retirement_replica(queued, &new_record),
            retirement_replica(target, &old_record),
        ];
        replicas[1].writable = false;
        assert!(
            matches!(
                plan_scanner_pause_backlog_retirement(0, &replicas),
                Err(ScannerPauseBacklogRetirementError::AuthorityConflict { .. })
            ),
            "a queued member's proof must prevent replacing surviving authority"
        );
        assert!(verify_scanner_pause_backlog_retirement(0, &replicas).is_err());
        replicas[1].data = Some(b"invalid native authority".to_vec());
        assert!(
            matches!(
                plan_scanner_pause_backlog_retirement(0, &replicas),
                Err(ScannerPauseBacklogRetirementError::InvalidRecord { .. })
            ),
            "read-only members must still be decoded and validated"
        );
        replicas[1].data = None;
        replicas[2].data = None;
        assert!(
            plan_scanner_pause_backlog_retirement(0, &replicas).is_err(),
            "missing old and surviving members cannot fabricate a complete commit"
        );
    }

    #[test]
    fn native_retirement_requires_stabilization_and_valid_source_records() {
        let source = replica_id(0, 0);
        let targets = [replica_id(1, 0), replica_id(1, 1)];
        let old = durable_ledger(50);
        let mut new = old.clone();
        new.claim_writer(100).unwrap();
        prepare_scanner_pause_backlog_persist(&mut new, 100).unwrap();
        let source_record = replica_record_for_members(&old, &old, &[source]);
        let committed = replica_record_for_members(&old, &new, &targets);
        let mut replicas = vec![
            retirement_replica(source, &source_record),
            retirement_replica(targets[0], &committed),
            retirement_replica(targets[1], &committed),
        ];
        let blocked = verify_scanner_pause_backlog_retirement(0, &replicas)
            .expect_err("a complete commit still needs its native stabilization barrier");
        assert!(
            matches!(blocked, ScannerPauseBacklogRetirementError::AuthorityConflict { .. }),
            "a commit without the native stabilization barrier is an authority conflict: {blocked}"
        );

        let stable = replica_record_for_members(&new, &new, &targets);
        replicas[1] = retirement_replica(targets[0], &stable);
        replicas[2] = retirement_replica(targets[1], &stable);
        verify_scanner_pause_backlog_retirement(0, &replicas).expect("stabilized surviving native proof");
        for invalid in [b"invalid source JSON".to_vec(), br#"{"replica_schema_version":999}"#.to_vec()] {
            replicas[0].data = Some(invalid);
            verify_scanner_pause_backlog_retirement(0, &replicas)
                .expect_err("a source with unreadable authority cannot be discarded");
            assert!(plan_scanner_pause_backlog_retirement(0, &replicas).is_err());
        }
    }

    #[test]
    fn native_retirement_rejects_competing_or_larger_source_commit_proofs() {
        let targets = [replica_id(1, 0), replica_id(1, 1)];
        let old = durable_ledger(50);
        let mut new = old.clone();
        new.claim_writer(100).unwrap();
        prepare_scanner_pause_backlog_persist(&mut new, 100).unwrap();
        let stable = replica_record_for_members(&new, &new, &targets);
        // Equal-size competing source proofs are a transient handoff conflict
        // the native writer can still resolve. A strictly larger source proof
        // is durable authority that must never be discarded.
        for (source_sets, authority_conflict) in [(2, false), (3, true)] {
            let sources = (0..source_sets).map(|set| replica_id(0, set)).collect::<Vec<_>>();
            let source_record = replica_record_for_members(&old, &old, &sources);
            let mut replicas = sources
                .iter()
                .map(|id| retirement_replica(*id, &source_record))
                .collect::<Vec<_>>();
            replicas.extend(targets.iter().map(|id| retirement_replica(*id, &stable)));
            let error = verify_scanner_pause_backlog_retirement(0, &replicas)
                .expect_err("all source sets must be consulted before discarding a competing or larger native proof");
            match (authority_conflict, &error) {
                (true, ScannerPauseBacklogRetirementError::AuthorityConflict { .. })
                | (false, ScannerPauseBacklogRetirementError::HandoffConflict { .. }) => {}
                _ => panic!("competing source proofs must keep their typed classification: {error}"),
            }
            assert!(plan_scanner_pause_backlog_retirement(0, &replicas).is_err());
        }
    }

    #[test]
    fn native_retirement_bootstrap_rejects_unread_members_and_independent_stable_authority() {
        let source = replica_id(0, 0);
        let targets = [replica_id(1, 0), replica_id(1, 1)];
        let old = durable_ledger(50);
        let unread = replica_id(9, 0);
        let candidate = ScannerPauseBacklogReplicaRecord::new(
            None,
            Some(ScannerPauseBacklogCommitRecord::new(
                old.clone(),
                vec![source, targets[0], targets[1], unread],
            )),
        );
        let mut replicas = vec![retirement_replica(source, &candidate)];
        replicas.extend(targets.iter().map(|id| ScannerPauseBacklogRetirementReplica {
            pool_index: id.pool_index,
            set_index: id.set_index,
            set_id: id.set_id,
            writable: true,
            data: None,
        }));
        let error = plan_scanner_pause_backlog_retirement(0, &replicas)
            .err()
            .expect("bootstrap must not turn an unread old cohort into a missing member");
        let ScannerPauseBacklogRetirementError::InvalidRecord { reason } = &error else {
            panic!("an unread old cohort member is an invalid record, not a missing member: {error}");
        };
        assert!(reason.contains("unread"), "{reason}");

        let new = durable_ledger(100);
        let source_record = replica_record_for_members(&old, &old, &[source]);
        let stable = ScannerPauseBacklogReplicaRecord::new(Some(new), None);
        replicas[0] = retirement_replica(source, &source_record);
        replicas[1] = retirement_replica(targets[0], &stable);
        replicas[2] = retirement_replica(targets[1], &stable);
        let error = plan_scanner_pause_backlog_retirement(0, &replicas)
            .err()
            .expect("an independent source-only proof must not overwrite stable surviving authority");
        assert!(
            matches!(error, ScannerPauseBacklogRetirementError::AuthorityConflict { .. }),
            "an independent source-only proof must be an authority conflict: {error}"
        );
    }

    #[derive(Clone, Copy)]
    enum RejoinedSourceState {
        Missing,
        OlderCommit,
        NewerSmallCommit,
        NewerUnprovenCommit,
        StaleStable,
    }

    fn assert_rejoined_source_is_safely_seeded(source_state: RejoinedSourceState) {
        let source_id = replica_id(0, 0);
        let target_ids = [replica_id(1, 0), replica_id(1, 1)];
        let full_ids = [source_id, target_ids[0], target_ids[1]];
        let old = durable_ledger(50);
        let mut target = old.clone();
        target.claim_writer(100).expect("target membership epoch should advance");
        prepare_scanner_pause_backlog_persist(&mut target, 100).expect("target membership should persist");
        let target_record = replica_record_for_members(&target, &target, &target_ids);
        let source = match source_state {
            RejoinedSourceState::Missing => ScannerPauseBacklogReplica {
                id: source_id,
                revision: Some(DataUsageCacheRevision::Missing),
                state: ScannerPauseBacklogReplicaState::Missing,
            },
            RejoinedSourceState::OlderCommit => {
                let stale_record = replica_record_for_members(&old, &old, &[source_id]);
                decoded_replica(source_id, &stale_record)
            }
            RejoinedSourceState::NewerSmallCommit => {
                let mut stale = target.clone();
                stale.claim_writer(110).expect("stale source epoch should advance");
                prepare_scanner_pause_backlog_persist(&mut stale, 110).expect("stale source should persist");
                stale.claim_writer(120).expect("stale source epoch should advance again");
                prepare_scanner_pause_backlog_persist(&mut stale, 120).expect("stale source should persist again");
                assert!(stale.writer_epoch > target.writer_epoch);
                let stale_record = replica_record_for_members(&stale, &stale, &[source_id]);
                decoded_replica(source_id, &stale_record)
            }
            RejoinedSourceState::NewerUnprovenCommit => {
                let mut stale = target.clone();
                stale.claim_writer(110).expect("stale source epoch should advance");
                prepare_scanner_pause_backlog_persist(&mut stale, 110).expect("stale source should persist");
                stale.claim_writer(120).expect("stale source epoch should advance again");
                prepare_scanner_pause_backlog_persist(&mut stale, 120).expect("stale source should persist again");
                assert!(stale.writer_epoch > target.writer_epoch);
                let stale_record = replica_record_for_members(&stale, &stale, &full_ids);
                decoded_replica(source_id, &stale_record)
            }
            RejoinedSourceState::StaleStable => {
                let stale_record = ScannerPauseBacklogReplicaRecord::new(Some(old), None);
                decoded_replica(source_id, &stale_record)
            }
        };

        let active = crash_reload_replicas(target_ids.iter().map(|id| decoded_replica(*id, &target_record)).collect());
        assert_eq!(active.ledger, target);
        assert_eq!(active.persistence_state, "healthy");

        let rejoined = crash_reload_replicas(vec![
            source,
            decoded_replica(target_ids[0], &target_record),
            decoded_replica(target_ids[1], &target_record),
        ]);
        assert_eq!(rejoined.ledger, target);
        assert_eq!(rejoined.persistence_state, "membership_repair_pending");
        assert_eq!(rejoined.healthy_replicas, target_ids.len());
        assert_eq!(rejoined.stale_or_unavailable_replicas, 1);
        assert_eq!(
            rejoined
                .authoritative_commit
                .as_ref()
                .expect("surviving target proof should remain authoritative")
                .replicas
                .as_slice(),
            target_ids.as_slice()
        );

        let seeded_record = replica_record_for_members(&target, &target, &target_ids);
        let seeded = crash_reload_replicas(full_ids.iter().map(|id| decoded_replica(*id, &seeded_record)).collect());
        assert_eq!(seeded.ledger, target);
        assert!(seeded.stable_matches_ledger);
        assert_eq!(seeded.persistence_state, "membership_repair_pending");

        let mut replacement = seeded.ledger;
        replacement
            .claim_writer(200)
            .expect("replacement node should claim the surviving ledger");
        prepare_scanner_pause_backlog_persist(&mut replacement, 200).expect("replacement node should persist");
        assert_eq!(replacement.writer_epoch, target.writer_epoch + 1);
        let full_commit = replica_record_for_members(&target, &replacement, &full_ids);

        let source_first = crash_reload_replicas(vec![
            decoded_replica(source_id, &full_commit),
            decoded_replica(target_ids[0], &seeded_record),
            decoded_replica(target_ids[1], &seeded_record),
        ]);
        assert_eq!(source_first.ledger, target);
        assert_eq!(source_first.persistence_state, "membership_repair_pending");

        let target_first = crash_reload_replicas(vec![
            decoded_replica(source_id, &seeded_record),
            decoded_replica(target_ids[0], &full_commit),
            decoded_replica(target_ids[1], &seeded_record),
        ]);
        assert_eq!(target_first.ledger, target);
        assert_eq!(target_first.persistence_state, "rolled_back_partial_commit");

        let committed = crash_reload_replicas(full_ids.iter().map(|id| decoded_replica(*id, &full_commit)).collect());
        assert_eq!(committed.ledger, replacement);
        assert_eq!(committed.persistence_state, "committed_pending_stabilization");

        let stable_full_commit = replica_record_for_members(&replacement, &replacement, &full_ids);
        let stable = crash_reload_replicas(full_ids.iter().map(|id| decoded_replica(*id, &stable_full_commit)).collect());
        assert_eq!(stable.ledger, replacement);
        assert_eq!(stable.persistence_state, "healthy");
        assert_eq!(stable.healthy_replicas, full_ids.len());
    }

    #[test]
    fn restart_recovers_paused_backlog_and_requires_one_full_catch_up_scan() {
        let mut ledger = durable_ledger(100);
        ledger.apply_observation(observation(110, true, 3));
        prepare_scanner_pause_backlog_persist(&mut ledger, 110).expect("paused ledger should persist");
        let mut restarted = decode_valid_ledger(&ledger);

        restarted.claim_writer(120).expect("new process should claim a writer epoch");
        restarted.apply_observation(observation(120, false, 3));
        assert_eq!(restarted.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(restarted.pending_full_scan);
        assert_eq!(restarted.next_attempt_at_unix_secs, 120);
    }

    #[test]
    fn resume_after_clock_rollback_keeps_pause_timestamps_monotonic() {
        let mut ledger = durable_ledger(100);
        ledger.apply_observation(ScannerPauseBacklogObservation {
            now_unix_secs: 200,
            pause_started_at_unix_secs: 200,
            paused: true,
            ..observation(200, true, 0)
        });

        ledger.apply_observation(observation(150, false, 0));

        assert_eq!(ledger.pause_started_at_unix_secs, 200);
        assert_eq!(ledger.pause_ended_at_unix_secs, 200);
        prepare_scanner_pause_backlog_persist(&mut ledger, 150).expect("clock rollback should remain persistable");
    }

    #[test]
    fn movement_that_starts_and_ends_inside_a_cycle_still_creates_catch_up_work() {
        let mut ledger = durable_ledger(100);
        ledger.observe_cycle_outcome(
            ScannerPauseBacklogCycleOutcome::DataMovementDeferred,
            ScannerPauseBacklogObservation {
                movement_generation: 8,
                ..observation(120, false, 0)
            },
        );

        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(ledger.pending_full_scan);
        assert_eq!(ledger.pause_started_at_unix_secs, 120);
        assert_eq!(ledger.pause_ended_at_unix_secs, 120);
    }

    #[test]
    fn restart_recovers_movement_that_completed_before_pause_was_persisted() {
        let ledger = durable_ledger(100);
        let mut restarted = decode_valid_ledger(&ledger);

        restarted.apply_observation(ScannerPauseBacklogObservation {
            movement_generation: 8,
            ..observation(120, false, 0)
        });

        assert_eq!(restarted.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(restarted.pending_full_scan);
        assert_eq!(restarted.pause_started_at_unix_secs, 120);
        assert_eq!(restarted.pause_ended_at_unix_secs, 120);
    }

    #[test]
    fn generation_advance_reopens_full_scan_while_catch_up_has_only_known_work() {
        let mut ledger = durable_ledger(100);
        ledger.movement_generation = 7;
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(120) else {
            panic!("catch-up attempt should begin");
        };
        ledger.finish_attempt(serial, ScannerPauseBacklogCycleOutcome::Completed, observation(130, false, 1));
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(!ledger.pending_full_scan);

        ledger.apply_observation(ScannerPauseBacklogObservation {
            movement_generation: 8,
            ..observation(140, false, 0)
        });

        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(ledger.pending_full_scan);
        assert_eq!(ledger.movement_generation, 8);
        assert_eq!(ledger.pause_started_at_unix_secs, 140);
        assert_eq!(ledger.pause_ended_at_unix_secs, 140);
        assert_eq!(ledger.next_attempt_at_unix_secs, 430);
    }

    #[test]
    fn completed_attempt_observing_generation_advance_keeps_full_scan_debt() {
        let mut ledger = durable_ledger(100);
        ledger.movement_generation = 7;
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(120) else {
            panic!("catch-up attempt should begin");
        };

        ledger.finish_attempt(
            serial,
            ScannerPauseBacklogCycleOutcome::Completed,
            ScannerPauseBacklogObservation {
                movement_generation: 8,
                ..observation(130, false, 0)
            },
        );

        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(ledger.pending_full_scan);
        assert_eq!(ledger.movement_generation, 8);
        assert_eq!(ledger.next_attempt_at_unix_secs, 430);
        prepare_scanner_pause_backlog_persist(&mut ledger, 130).expect("generation advance should remain persistable");
        let restarted = decode_valid_ledger(&ledger);
        assert_eq!(restarted.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(restarted.pending_full_scan);
        assert_eq!(restarted.movement_generation, 8);
    }

    #[test]
    fn generation_advance_preserves_attempt_rate_fence_for_deferred_and_progressed_cycles() {
        for outcome in [
            ScannerPauseBacklogCycleOutcome::DataMovementDeferred,
            ScannerPauseBacklogCycleOutcome::Progressed,
        ] {
            let mut ledger = durable_ledger(100);
            ledger.movement_generation = 7;
            ledger.apply_observation(observation(110, true, 0));
            ledger.apply_observation(observation(120, false, 0));
            let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(120) else {
                panic!("catch-up attempt should begin");
            };
            assert_eq!(ledger.next_attempt_at_unix_secs, 420);

            ledger.finish_attempt(
                serial,
                outcome,
                ScannerPauseBacklogObservation {
                    movement_generation: 8,
                    ..observation(130, false, 0)
                },
            );

            assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
            assert!(ledger.pending_full_scan);
            assert_eq!(ledger.next_attempt_at_unix_secs, 430);
            assert_eq!(ledger.current_window_started_at_unix_secs, 120);
            assert_eq!(ledger.attempts_in_current_window, 1);
            assert_eq!(ledger.last_attempt_at_unix_secs, 120);
            prepare_scanner_pause_backlog_persist(&mut ledger, 130).expect("rate fence should remain persistable");
            let mut restarted = decode_valid_ledger(&ledger);
            assert_eq!(restarted.next_attempt_at_unix_secs, 430);
            assert_eq!(restarted.current_window_started_at_unix_secs, 120);
            assert_eq!(restarted.attempts_in_current_window, 1);
            assert_eq!(restarted.last_attempt_at_unix_secs, 120);
            assert_eq!(restarted.begin_attempt(429), ScannerPauseBacklogAttemptDecision::RateLimited);
            assert!(matches!(restarted.begin_attempt(430), ScannerPauseBacklogAttemptDecision::Tracked(_)));
        }
    }

    #[test]
    fn remote_deferred_cycle_without_generation_change_keeps_durable_rate_state() {
        let mut ledger = durable_ledger(100);
        ledger.movement_generation = 7;
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(120) else {
            panic!("catch-up attempt should begin");
        };
        assert_eq!(ledger.next_attempt_at_unix_secs, 420);

        ledger.finish_attempt(serial, ScannerPauseBacklogCycleOutcome::DataMovementDeferred, observation(130, false, 0));

        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(ledger.pending_full_scan);
        assert_eq!(ledger.movement_generation, 7);
        assert_eq!(ledger.current_window_started_at_unix_secs, 120);
        assert_eq!(ledger.attempts_in_current_window, 1);
        assert_eq!(ledger.last_attempt_at_unix_secs, 120);
        assert_eq!(ledger.next_attempt_at_unix_secs, 430);
        prepare_scanner_pause_backlog_persist(&mut ledger, 130).expect("remote defer fence should persist");
        let restarted = decode_valid_ledger(&ledger);
        assert_eq!(restarted.current_window_started_at_unix_secs, 120);
        assert_eq!(restarted.attempts_in_current_window, 1);
        assert_eq!(restarted.last_attempt_at_unix_secs, 120);
        assert_eq!(restarted.next_attempt_at_unix_secs, 430);
    }

    #[test]
    fn repeated_short_movements_cannot_reset_the_four_attempt_window() {
        let mut ledger = durable_ledger(100);
        ledger.movement_generation = 7;
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        let ScannerPauseBacklogAttemptDecision::Tracked(first) = ledger.begin_attempt(120) else {
            panic!("first catch-up attempt should begin");
        };

        for (serial, attempt_at, finished_at, movement_generation) in
            [(first, 120, 130, 8), (0, 430, 440, 9), (0, 740, 750, 10), (0, 1050, 1060, 11)]
        {
            let serial = if serial == 0 {
                let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(attempt_at) else {
                    panic!("short-movement attempt at {attempt_at} should be admitted");
                };
                serial
            } else {
                serial
            };
            ledger.finish_attempt(
                serial,
                ScannerPauseBacklogCycleOutcome::Progressed,
                ScannerPauseBacklogObservation {
                    movement_generation,
                    ..observation(finished_at, false, 0)
                },
            );
        }

        assert_eq!(ledger.current_window_started_at_unix_secs, 120);
        assert_eq!(ledger.attempts_in_current_window, SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW);
        assert_eq!(ledger.last_attempt_at_unix_secs, 1050);
        assert_eq!(ledger.next_attempt_at_unix_secs, 3720);
        assert_eq!(ledger.begin_attempt(1360), ScannerPauseBacklogAttemptDecision::RateLimited);
        prepare_scanner_pause_backlog_persist(&mut ledger, 1360).expect("movement rate window should persist");
        let restarted = decode_valid_ledger(&ledger);
        assert_eq!(restarted.current_window_started_at_unix_secs, 120);
        assert_eq!(restarted.attempts_in_current_window, SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW);
        assert_eq!(restarted.next_attempt_at_unix_secs, 3720);
    }

    #[test]
    fn node_offline_for_the_whole_movement_epoch_detects_generation_advance() {
        let mut ledger = durable_ledger(100);
        ledger.movement_generation = 7;
        ledger.apply_observation(ScannerPauseBacklogObservation {
            movement_generation: 9,
            ..observation(120, false, 0)
        });

        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(ledger.pending_full_scan);
    }

    #[test]
    fn node_switch_selects_only_an_all_replica_writer_epoch() {
        let old = durable_ledger(100);
        let mut current = old.clone();
        current.claim_writer(110).expect("new node should claim a higher epoch");
        prepare_scanner_pause_backlog_persist(&mut current, 110).expect("new node claim should persist");
        let committed = crash_reload(&[
            replica_record(&old, &current),
            replica_record(&old, &current),
            replica_record(&old, &current),
        ]);
        assert_eq!(committed.ledger, current);

        let mut divergent = current.clone();
        divergent.deferred_cycles = 9;
        let rolled_back = crash_reload(&[
            replica_record(&old, &current),
            replica_record(&old, &divergent),
            replica_record(&old, &old),
        ]);
        assert_eq!(rolled_back.ledger, old);
        assert_eq!(rolled_back.persistence_state, "rolled_back_partial_commit");
    }

    #[test]
    fn active_to_failed_rejoins_and_seeds_a_missing_source() {
        assert_rejoined_source_is_safely_seeded(RejoinedSourceState::Missing);
    }

    #[test]
    fn active_to_canceled_rejoins_from_an_older_source_commit() {
        assert_rejoined_source_is_safely_seeded(RejoinedSourceState::OlderCommit);
    }

    #[test]
    fn cleared_decommission_rejoins_and_repairs_a_stale_source_after_restart() {
        assert_rejoined_source_is_safely_seeded(RejoinedSourceState::StaleStable);
    }

    #[test]
    fn rejoined_source_cannot_reverse_overwrite_a_surviving_commit() {
        assert_rejoined_source_is_safely_seeded(RejoinedSourceState::NewerUnprovenCommit);
    }

    #[test]
    fn one_replica_high_epoch_commit_cannot_override_a_larger_surviving_commit() {
        assert_rejoined_source_is_safely_seeded(RejoinedSourceState::NewerSmallCommit);
    }

    #[test]
    fn partial_begin_attempt_commit_is_not_authoritative_after_crash() {
        let mut stable = durable_ledger(100);
        stable.apply_observation(observation(110, true, 0));
        stable.apply_observation(observation(120, false, 0));
        prepare_scanner_pause_backlog_persist(&mut stable, 120).expect("catch-up state should persist");

        let mut begun = stable.clone();
        assert!(matches!(begun.begin_attempt(120), ScannerPauseBacklogAttemptDecision::Tracked(_)));
        prepare_scanner_pause_backlog_persist(&mut begun, 120).expect("begun attempt should persist");
        let partial = crash_reload(&[
            replica_record(&stable, &begun),
            replica_record(&stable, &stable),
            replica_record(&stable, &stable),
        ]);

        assert_eq!(partial.ledger, stable);
        assert!(!partial.ledger.has_unfinished_attempt());
        let failed_member_absent = crash_reload(&[replica_record(&stable, &begun), replica_record(&stable, &begun)]);
        assert_eq!(failed_member_absent.ledger, stable);
        assert!(!failed_member_absent.ledger.has_unfinished_attempt());
        let committed = crash_reload(&[
            replica_record(&stable, &begun),
            replica_record(&stable, &begun),
            replica_record(&stable, &begun),
        ]);
        assert_eq!(committed.ledger, begun);
        assert!(committed.ledger.has_unfinished_attempt());
    }

    #[test]
    fn partial_idle_finish_is_rolled_back_and_interrupted_attempt_fails_closed() {
        let mut stable = durable_ledger(100);
        stable.apply_observation(observation(110, true, 0));
        stable.apply_observation(observation(120, false, 0));
        let ScannerPauseBacklogAttemptDecision::Tracked(serial) = stable.begin_attempt(120) else {
            panic!("catch-up attempt should begin");
        };
        prepare_scanner_pause_backlog_persist(&mut stable, 120).expect("begun attempt should persist");

        let mut finished = stable.clone();
        finished.finish_attempt(serial, ScannerPauseBacklogCycleOutcome::Completed, observation(130, false, 0));
        prepare_scanner_pause_backlog_persist(&mut finished, 130).expect("finished attempt should persist");
        assert_eq!(finished.phase, ScannerPauseBacklogPhase::Idle);

        let partial = crash_reload(&[
            replica_record(&stable, &finished),
            replica_record(&stable, &stable),
            replica_record(&stable, &stable),
        ]);
        assert_eq!(partial.ledger, stable);
        assert_ne!(partial.ledger.phase, ScannerPauseBacklogPhase::Idle);
        assert!(partial.ledger.has_unfinished_attempt());
        let mut replacement = partial.ledger;
        replacement
            .claim_writer(140)
            .expect("replacement node should claim the interrupted attempt");
        assert_eq!(replacement.consecutive_failures, 1);
        assert_ne!(replacement.phase, ScannerPauseBacklogPhase::Idle);

        let failed_member_absent = crash_reload(&[replica_record(&stable, &finished), replica_record(&stable, &finished)]);
        assert_ne!(failed_member_absent.ledger.phase, ScannerPauseBacklogPhase::Idle);
        assert!(failed_member_absent.ledger.has_unfinished_attempt());

        let committed = crash_reload(&[
            replica_record(&stable, &finished),
            replica_record(&stable, &finished),
            replica_record(&stable, &finished),
        ]);
        assert_eq!(committed.ledger.phase, ScannerPauseBacklogPhase::Idle);
    }

    #[test]
    fn backlog_converges_only_after_full_scan_and_known_ilm_work_clear() {
        let mut ledger = durable_ledger(100);
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        let ScannerPauseBacklogAttemptDecision::Tracked(first) = ledger.begin_attempt(120) else {
            panic!("first catch-up attempt should be admitted");
        };
        let mut pending = observation(130, false, 0);
        pending.discovered_expiry_items = 2;
        ledger.finish_attempt(first, ScannerPauseBacklogCycleOutcome::Completed, pending);
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(!ledger.pending_full_scan);

        ledger.apply_observation(observation(420, false, 0));
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::Idle);
        assert_eq!(ledger.pending_work_items(), 0);
        prepare_scanner_pause_backlog_persist(&mut ledger, 430).expect("converged ledger should persist");
        assert_eq!(decode_valid_ledger(&ledger).phase, ScannerPauseBacklogPhase::Idle);
    }

    #[test]
    fn usage_bootstrap_rebuild_bypasses_empty_catch_up_backlog() {
        let mut empty_catch_up = durable_ledger(100);
        empty_catch_up.phase = ScannerPauseBacklogPhase::CatchingUp;
        empty_catch_up.pending_full_scan = false;
        empty_catch_up.next_attempt_at_unix_secs = 420;

        assert!(!empty_catch_up.blocks_usage_bootstrap_rebuild());
        assert_eq!(
            empty_catch_up.begin_usage_bootstrap_rebuild_attempt(120),
            ScannerPauseBacklogAttemptDecision::Untracked
        );
        assert_eq!(
            empty_catch_up.next_attempt_at_unix_secs, 420,
            "usage bootstrap rebuild must not rewrite an unrelated empty catch-up ledger"
        );

        let mut movement_full_scan = empty_catch_up.clone();
        movement_full_scan.pending_full_scan = true;
        assert!(movement_full_scan.blocks_usage_bootstrap_rebuild());
        assert_eq!(
            movement_full_scan.begin_usage_bootstrap_rebuild_attempt(120),
            ScannerPauseBacklogAttemptDecision::RateLimited
        );

        let mut known_work = empty_catch_up;
        known_work.discovered_expiry_items = 1;
        assert!(known_work.blocks_usage_bootstrap_rebuild());
        assert_eq!(
            known_work.begin_usage_bootstrap_rebuild_attempt(120),
            ScannerPauseBacklogAttemptDecision::RateLimited
        );
    }

    #[test]
    fn fourth_completed_known_work_attempt_preserves_window_end_before_convergence() {
        let mut ledger = durable_ledger(100);
        ledger.movement_generation = 7;
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        let ScannerPauseBacklogAttemptDecision::Tracked(full_scan) = ledger.begin_attempt(120) else {
            panic!("required full scan should begin");
        };
        let known_work = ScannerPauseBacklogObservation {
            dirty_usage_buckets: 1,
            discovered_expiry_items: 2,
            discovered_transition_items: 3,
            ..observation(130, false, 0)
        };
        ledger.finish_attempt(full_scan, ScannerPauseBacklogCycleOutcome::Completed, known_work);
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(!ledger.pending_full_scan);
        assert_eq!(ledger.pending_work_items(), 6);
        assert_eq!(ledger.begin_attempt(429), ScannerPauseBacklogAttemptDecision::RateLimited);

        for (attempt_at, finished_at, outcome) in [
            (430, 431, ScannerPauseBacklogCycleOutcome::Progressed),
            (730, 731, ScannerPauseBacklogCycleOutcome::Progressed),
            (1030, 1031, ScannerPauseBacklogCycleOutcome::Completed),
        ] {
            let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(attempt_at) else {
                panic!("known-work attempt at {attempt_at} should be admitted");
            };
            ledger.finish_attempt(
                serial,
                outcome,
                ScannerPauseBacklogObservation {
                    now_unix_secs: finished_at,
                    ..known_work
                },
            );
        }
        assert_eq!(ledger.attempts_in_current_window, SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW);
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert_eq!(ledger.pending_work_items(), 6);
        assert_eq!(ledger.next_attempt_at_unix_secs, 3720);
        assert_eq!(ledger.begin_attempt(1320), ScannerPauseBacklogAttemptDecision::RateLimited);
        assert_eq!(ledger.next_attempt_at_unix_secs, 3720);

        let ScannerPauseBacklogAttemptDecision::Tracked(final_attempt) = ledger.begin_attempt(3720) else {
            panic!("next bounded window should admit known work");
        };
        ledger.finish_attempt(final_attempt, ScannerPauseBacklogCycleOutcome::Completed, observation(3721, false, 0));
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::Idle);
        assert_eq!(ledger.pending_work_items(), 0);
        prepare_scanner_pause_backlog_persist(&mut ledger, 3721).expect("converged known work should persist");
        assert_eq!(decode_valid_ledger(&ledger).phase, ScannerPauseBacklogPhase::Idle);
    }

    #[test]
    fn catch_up_rate_window_survives_restart() {
        let mut ledger = durable_ledger(100);
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        for now in [120, 420, 720, 1020] {
            let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(now) else {
                panic!("attempt at {now} should be admitted");
            };
            ledger.finish_attempt(serial, ScannerPauseBacklogCycleOutcome::RetryableFailure, observation(now + 1, false, 0));
        }
        prepare_scanner_pause_backlog_persist(&mut ledger, 1021).expect("rate window should persist");
        let mut restarted = decode_valid_ledger(&ledger);
        assert_eq!(restarted.begin_attempt(1320), ScannerPauseBacklogAttemptDecision::RateLimited);
        assert_eq!(restarted.next_attempt_at_unix_secs, 3720);
    }

    #[test]
    fn bounded_partial_catch_up_progress_does_not_exhaust_the_retry_budget() {
        let mut ledger = durable_ledger(100);
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        for now in [120, 420, 720, 1020, 3720] {
            let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(now) else {
                panic!("partial attempt at {now} should be admitted");
            };
            ledger.finish_attempt(serial, ScannerPauseBacklogCycleOutcome::Progressed, observation(now + 1, false, 0));
        }

        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(ledger.pending_full_scan);
        assert_eq!(ledger.consecutive_failures, 0);
        assert_eq!(ledger.next_attempt_at_unix_secs, 4020);
    }

    #[test]
    fn completed_usage_with_pending_maintenance_stays_durable_until_convergence() {
        let mut ledger = durable_ledger(100);
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));

        let ScannerPauseBacklogAttemptDecision::Tracked(full_scan) = ledger.begin_attempt(120) else {
            panic!("full catch-up scan should be admitted");
        };
        ledger.finish_attempt(full_scan, ScannerCycleOutcome::Completed.into(), observation(121, false, 1));
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert!(!ledger.pending_full_scan);
        assert_eq!(ledger.pending_work_items(), 1);
        assert_eq!(ledger.next_attempt_at_unix_secs, 421);

        for (index, now) in [421, 721, 1021].into_iter().enumerate() {
            let ScannerPauseBacklogAttemptDecision::Tracked(serial) = ledger.begin_attempt(now) else {
                panic!("pending-maintenance attempt at {now} should be admitted");
            };
            ledger.finish_attempt(
                serial,
                ScannerCycleOutcome::CompletedWithPendingMaintenance.into(),
                observation(now + 1, false, 0),
            );
            assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
            assert!(ledger.pending_full_scan);
            assert_eq!(ledger.pending_work_items(), 1);
            if index == 0 {
                assert_eq!(ledger.next_attempt_at_unix_secs, 721);
                prepare_scanner_pause_backlog_persist(&mut ledger, 422).expect("pending maintenance should remain durable");
                ledger = decode_valid_ledger(&ledger);
                assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
                assert!(ledger.pending_full_scan);
                assert_eq!(ledger.next_attempt_at_unix_secs, 721);
                let status = status_from_ledger(&ledger, 422, "healthy".to_string(), true, 1, 1, 0, false, false, None, None);
                assert_eq!(status.phase, ScannerPauseBacklogPhase::CatchingUp);
                assert!(status.pending_full_scan);
                assert_eq!(status.pending_work_items, 1);
                assert!(status.rate_limited);
                let status_json = serde_json::to_value(status).expect("healthy status should encode");
                assert!(status_json.get("replica_diagnostics").is_none());
            }
        }

        assert_eq!(ledger.attempts_in_current_window, SCANNER_CATCH_UP_MAX_ATTEMPTS_PER_WINDOW);
        assert_eq!(ledger.next_attempt_at_unix_secs, 3720);
        assert_eq!(ledger.begin_attempt(1320), ScannerPauseBacklogAttemptDecision::RateLimited);

        let ScannerPauseBacklogAttemptDecision::Tracked(final_attempt) = ledger.begin_attempt(3720) else {
            panic!("converged maintenance attempt should be admitted in the next window");
        };
        ledger.finish_attempt(final_attempt, ScannerCycleOutcome::Completed.into(), observation(3721, false, 0));
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::Idle);
        assert!(!ledger.pending_full_scan);
        assert_eq!(ledger.pending_work_items(), 0);
    }

    #[test]
    fn retry_budget_exhaustion_uses_sparse_probe_and_alerts() {
        let mut ledger = retry_exhausted_ledger();
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::RetryExhausted);
        assert_eq!(ledger.next_attempt_at_unix_secs, 7321);
        assert_eq!(ledger.begin_attempt(7000), ScannerPauseBacklogAttemptDecision::RateLimited);
        assert!(
            ledger
                .alert_reasons(7000, false, false)
                .contains(&ScannerPauseBacklogAlertReason::RetryBudgetExhausted)
        );

        let ScannerPauseBacklogAttemptDecision::Tracked(probe) = ledger.begin_attempt(7321) else {
            panic!("hourly recovery probe should be admitted");
        };
        ledger.finish_attempt(probe, ScannerPauseBacklogCycleOutcome::Progressed, observation(7322, false, 0));
        assert_eq!(ledger.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert_eq!(ledger.consecutive_failures, 0);
        assert_eq!(ledger.next_attempt_at_unix_secs, 7622);
        prepare_scanner_pause_backlog_persist(&mut ledger, 7322).expect("recovered retry cadence should persist");
        let restarted = decode_valid_ledger(&ledger);
        assert_eq!(restarted.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert_eq!(restarted.current_window_started_at_unix_secs, 7322);
        assert_eq!(restarted.attempts_in_current_window, 0);
        assert_eq!(restarted.next_attempt_at_unix_secs, 7622);
    }

    #[test]
    fn retry_exhausted_probe_releases_hourly_floor_only_after_success() {
        let exhausted = retry_exhausted_ledger();

        let mut completed_with_work = exhausted.clone();
        let ScannerPauseBacklogAttemptDecision::Tracked(probe) = completed_with_work.begin_attempt(7321) else {
            panic!("completed recovery probe should be admitted");
        };
        completed_with_work.finish_attempt(probe, ScannerPauseBacklogCycleOutcome::Completed, observation(7322, false, 1));
        assert_eq!(completed_with_work.phase, ScannerPauseBacklogPhase::CatchingUp);
        assert_eq!(completed_with_work.current_window_started_at_unix_secs, 7322);
        assert_eq!(completed_with_work.attempts_in_current_window, 0);
        assert_eq!(completed_with_work.next_attempt_at_unix_secs, 7622);

        let mut completed = exhausted.clone();
        let ScannerPauseBacklogAttemptDecision::Tracked(probe) = completed.begin_attempt(7321) else {
            panic!("final recovery probe should be admitted");
        };
        completed.finish_attempt(probe, ScannerPauseBacklogCycleOutcome::Completed, observation(7322, false, 0));
        assert_eq!(completed.phase, ScannerPauseBacklogPhase::Idle);
        assert_eq!(completed.next_attempt_at_unix_secs, 0);

        let mut deferred = exhausted.clone();
        let ScannerPauseBacklogAttemptDecision::Tracked(probe) = deferred.begin_attempt(7321) else {
            panic!("deferred probe should be admitted");
        };
        deferred.finish_attempt(probe, ScannerPauseBacklogCycleOutcome::DataMovementDeferred, observation(7322, false, 0));
        assert_eq!(deferred.phase, ScannerPauseBacklogPhase::RetryExhausted);
        assert_eq!(deferred.next_attempt_at_unix_secs, 10921);

        let mut failed = exhausted;
        let ScannerPauseBacklogAttemptDecision::Tracked(probe) = failed.begin_attempt(7321) else {
            panic!("failed probe should be admitted");
        };
        failed.finish_attempt(probe, ScannerPauseBacklogCycleOutcome::RetryableFailure, observation(7322, false, 0));
        assert_eq!(failed.phase, ScannerPauseBacklogPhase::RetryExhausted);
        assert_eq!(failed.next_attempt_at_unix_secs, 10922);

        let mut counter_exhausted = retry_exhausted_ledger();
        counter_exhausted.counter_exhausted = true;
        let ScannerPauseBacklogAttemptDecision::Tracked(probe) = counter_exhausted.begin_attempt(7321) else {
            panic!("counter-exhausted probe should be admitted");
        };
        counter_exhausted.finish_attempt(probe, ScannerPauseBacklogCycleOutcome::Progressed, observation(7322, false, 0));
        assert_eq!(counter_exhausted.phase, ScannerPauseBacklogPhase::RetryExhausted);
        assert_eq!(counter_exhausted.next_attempt_at_unix_secs, 10921);
    }

    #[test]
    fn node_switch_counts_an_interrupted_attempt_and_keeps_the_rate_fence() {
        let mut ledger = durable_ledger(100);
        ledger.apply_observation(observation(110, true, 0));
        ledger.apply_observation(observation(120, false, 0));
        assert!(matches!(ledger.begin_attempt(120), ScannerPauseBacklogAttemptDecision::Tracked(_)));
        ledger.claim_writer(130).expect("replacement node should claim the ledger");

        assert_eq!(ledger.current_attempt_serial, ledger.last_finished_attempt_serial);
        assert_eq!(ledger.consecutive_failures, 1);
        assert_eq!(ledger.begin_attempt(130), ScannerPauseBacklogAttemptDecision::RateLimited);
    }

    #[test]
    fn pause_and_backlog_thresholds_are_visible() {
        let mut ledger = durable_ledger(100);
        ledger.apply_observation(ScannerPauseBacklogObservation {
            now_unix_secs: 110,
            paused: true,
            movement_generation: 7,
            movement_work_items: 1,
            pause_started_at_unix_secs: 100,
            dirty_usage_buckets: SCANNER_PAUSE_BACKLOG_ITEMS_ALERT,
            discovered_expiry_items: 0,
            discovered_transition_items: 0,
        });
        ledger.deferred_cycles = SCANNER_PAUSE_DEFERRED_CYCLES_ALERT;
        let alerts = ledger.alert_reasons(100 + SCANNER_PAUSE_DURATION_ALERT_SECONDS, true, false);
        assert!(alerts.contains(&ScannerPauseBacklogAlertReason::PauseDurationThreshold));
        assert!(alerts.contains(&ScannerPauseBacklogAlertReason::DeferredCyclesThreshold));
        assert!(alerts.contains(&ScannerPauseBacklogAlertReason::BacklogItemsThreshold));
        assert!(alerts.contains(&ScannerPauseBacklogAlertReason::ReplicaDegraded));
    }
}
