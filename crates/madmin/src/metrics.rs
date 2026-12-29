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

use std::collections::HashMap;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};

use crate::health::MemInfo;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TimedAction {
    #[serde(rename = "count")]
    pub count: u64,
    #[serde(rename = "acc_time_ns")]
    pub acc_time: u64,
    #[serde(rename = "bytes")]
    pub bytes: u64,
}

impl TimedAction {
    pub fn merge(&mut self, other: &TimedAction) {
        self.count += other.count;
        self.acc_time += other.acc_time;
        self.bytes += other.bytes;
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DiskIOStats {
    #[serde(rename = "read_ios")]
    pub read_ios: u64,
    #[serde(rename = "read_merges")]
    pub read_merges: u64,
    #[serde(rename = "read_sectors")]
    pub read_sectors: u64,
    #[serde(rename = "read_ticks")]
    pub read_ticks: u64,
    #[serde(rename = "write_ios")]
    pub write_ios: u64,
    #[serde(rename = "write_merges")]
    pub write_merges: u64,
    #[serde(rename = "write_sectors")]
    pub write_sectors: u64,
    #[serde(rename = "write_ticks")]
    pub write_ticks: u64,
    #[serde(rename = "current_ios")]
    pub current_ios: u64,
    #[serde(rename = "total_ticks")]
    pub total_ticks: u64,
    #[serde(rename = "req_ticks")]
    pub req_ticks: u64,
    #[serde(rename = "discard_ios")]
    pub discard_ios: u64,
    #[serde(rename = "discard_merges")]
    pub discard_merges: u64,
    #[serde(rename = "discard_secotrs")]
    pub discard_sectors: u64,
    #[serde(rename = "discard_ticks")]
    pub discard_ticks: u64,
    #[serde(rename = "flush_ios")]
    pub flush_ios: u64,
    #[serde(rename = "flush_ticks")]
    pub flush_ticks: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DiskMetric {
    #[serde(rename = "collected")]
    pub collected_at: Timestamp,
    #[serde(rename = "n_disks")]
    pub n_disks: usize,
    #[serde(rename = "offline")]
    pub offline: usize,
    #[serde(rename = "healing")]
    pub healing: usize,
    #[serde(rename = "life_time_ops")]
    pub life_time_ops: HashMap<String, u64>,
    #[serde(rename = "last_minute")]
    pub last_minute: Operations,
    #[serde(rename = "iostats")]
    pub io_stats: DiskIOStats,
}

impl DiskMetric {
    pub fn merge(&mut self, other: &DiskMetric) {
        if self.collected_at < other.collected_at {
            self.collected_at = other.collected_at;
        }
        self.n_disks += other.n_disks;
        self.offline += other.offline;
        self.healing += other.healing;

        for (k, v) in other.life_time_ops.iter() {
            if let Some(existing) = self.life_time_ops.get_mut(k.as_str()) {
                *existing += v;
            } else {
                self.life_time_ops.insert(k.clone(), *v);
            }
        }

        for (k, v) in other.last_minute.operations.iter() {
            if let Some(existing) = self.last_minute.operations.get_mut(k.as_str()) {
                existing.merge(v);
            } else {
                self.last_minute.operations.insert(k.clone(), v.clone());
            }
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LastMinute {
    #[serde(rename = "actions")]
    pub actions: HashMap<String, TimedAction>,
    #[serde(rename = "ilm")]
    pub ilm: HashMap<String, TimedAction>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerSourceCycleSnapshot {
    #[serde(rename = "source", default)]
    pub source: String,
    #[serde(rename = "cycles", default)]
    pub cycles: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerCheckpointReport {
    #[serde(rename = "version", default)]
    pub version: u16,
    #[serde(rename = "resume_after", default)]
    pub resume_after: String,
    #[serde(rename = "reason", default)]
    pub reason: String,
    #[serde(rename = "last_event", default)]
    pub last_event: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerSourceWorkSnapshot {
    #[serde(rename = "source", default)]
    pub source: String,
    #[serde(rename = "checked", default)]
    pub checked: u64,
    #[serde(rename = "queued", default)]
    pub queued: u64,
    #[serde(rename = "executed", default)]
    pub executed: u64,
    #[serde(rename = "failed", default)]
    pub failed: u64,
    #[serde(rename = "skipped", default)]
    pub skipped: u64,
    #[serde(rename = "missed", default)]
    pub missed: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerReplicationRepairSnapshot {
    #[serde(rename = "source", default)]
    pub source: String,
    #[serde(rename = "kind", default)]
    pub kind: String,
    #[serde(rename = "scanner_role", default)]
    pub scanner_role: String,
    #[serde(rename = "execution_owner", default)]
    pub execution_owner: String,
    #[serde(rename = "checked", default)]
    pub checked: u64,
    #[serde(rename = "queued", default)]
    pub queued: u64,
    #[serde(rename = "executed", default)]
    pub executed: u64,
    #[serde(rename = "failed", default)]
    pub failed: u64,
    #[serde(rename = "skipped", default)]
    pub skipped: u64,
    #[serde(rename = "missed", default)]
    pub missed: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerMaintenanceSourceSnapshot {
    #[serde(rename = "source", default)]
    pub source: String,
    #[serde(rename = "state", default)]
    pub state: String,
    #[serde(rename = "reason", default)]
    pub reason: String,
    #[serde(rename = "backlog", default)]
    pub backlog: u64,
    #[serde(rename = "current_checked", default)]
    pub current_checked: u64,
    #[serde(rename = "current_queued", default)]
    pub current_queued: u64,
    #[serde(rename = "current_missed", default)]
    pub current_missed: u64,
    #[serde(rename = "lifetime_missed", default)]
    pub lifetime_missed: u64,
    #[serde(rename = "partial_cycles", default)]
    pub partial_cycles: u64,
}

impl ScannerMaintenanceSourceSnapshot {
    fn merge(&mut self, other: &Self) {
        if scanner_maintenance_state_priority(&other.state) > scanner_maintenance_state_priority(&self.state) {
            self.state = other.state.clone();
            self.reason = other.reason.clone();
        } else if self.reason.is_empty() || self.reason == SCANNER_MAINTENANCE_REASON_IDLE {
            self.reason = other.reason.clone();
        }

        self.backlog = self.backlog.saturating_add(other.backlog);
        self.current_checked = self.current_checked.saturating_add(other.current_checked);
        self.current_queued = self.current_queued.saturating_add(other.current_queued);
        self.current_missed = self.current_missed.saturating_add(other.current_missed);
        self.lifetime_missed = self.lifetime_missed.saturating_add(other.lifetime_missed);
        self.partial_cycles = self.partial_cycles.saturating_add(other.partial_cycles);
    }
}

const SCANNER_MAINTENANCE_CONTROL_NONE: &str = "none";
const SCANNER_MAINTENANCE_REASON_IDLE: &str = "idle";

fn scanner_maintenance_state_priority(state: &str) -> u8 {
    match state {
        "blocked" => 3,
        "deferred" => 2,
        "active" => 1,
        _ => 0,
    }
}

fn scanner_maintenance_control_priority(control: &str) -> u8 {
    match control {
        "blocked_source" => 4,
        "deferred_source" => 3,
        "active_source" => 2,
        "pacing_pressure" => 1,
        _ => 0,
    }
}

fn default_scanner_maintenance_control() -> String {
    SCANNER_MAINTENANCE_CONTROL_NONE.to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerMaintenanceControlSnapshot {
    #[serde(rename = "primary_control", default = "default_scanner_maintenance_control")]
    pub primary_control: String,
    #[serde(rename = "sources", default)]
    pub sources: Vec<ScannerMaintenanceSourceSnapshot>,
}

impl Default for ScannerMaintenanceControlSnapshot {
    fn default() -> Self {
        Self {
            primary_control: default_scanner_maintenance_control(),
            sources: Vec::new(),
        }
    }
}

impl ScannerMaintenanceControlSnapshot {
    fn merge(&mut self, other: &Self) {
        if scanner_maintenance_control_priority(&other.primary_control)
            > scanner_maintenance_control_priority(&self.primary_control)
        {
            self.primary_control = other.primary_control.clone();
        }

        for source in other.sources.iter() {
            if let Some(existing) = self.sources.iter_mut().find(|existing| existing.source == source.source) {
                existing.merge(source);
            } else {
                self.sources.push(source.clone());
            }
        }
        self.sources.sort_by(|left, right| left.source.cmp(&right.source));
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerUsageFreshnessSnapshot {
    #[serde(rename = "dirty_pending_buckets", default)]
    pub dirty_pending_buckets: u64,
    #[serde(rename = "last_dirty_mark_unix_secs", default)]
    pub last_dirty_mark_unix_secs: u64,
    #[serde(rename = "last_dirty_clear_unix_secs", default)]
    pub last_dirty_clear_unix_secs: u64,
    #[serde(rename = "last_cycle_dirty_buckets", default)]
    pub last_cycle_dirty_buckets: u64,
    #[serde(rename = "last_cycle_cleared_dirty_buckets", default)]
    pub last_cycle_cleared_dirty_buckets: u64,
    #[serde(rename = "last_usage_save_unix_secs", default)]
    pub last_usage_save_unix_secs: u64,
    #[serde(rename = "last_usage_save_result", default)]
    pub last_usage_save_result: String,
    #[serde(rename = "last_usage_save_result_code", default)]
    pub last_usage_save_result_code: u64,
    #[serde(rename = "last_durable_success_unix_secs", default)]
    pub last_durable_success_unix_secs: u64,
    #[serde(rename = "last_publication_unix_secs", default)]
    pub last_publication_unix_secs: u64,
    #[serde(rename = "last_publication_state", default)]
    pub last_publication_state: String,
    #[serde(rename = "last_publication_reason", default)]
    pub last_publication_reason: String,
    #[serde(rename = "deferred_pending", default)]
    pub deferred_pending: bool,
    #[serde(rename = "deferred_total", default)]
    pub deferred_total: u64,
    #[serde(rename = "last_deferred_unix_secs", default)]
    pub last_deferred_unix_secs: u64,
    #[serde(rename = "last_deferred_reason", default)]
    pub last_deferred_reason: String,
    /// Cluster-activity guardrail vetoes, attributed as `<field>@<host>`.
    #[serde(rename = "guardrail_veto_total", default)]
    pub guardrail_veto_total: u64,
    #[serde(rename = "last_guardrail_veto_unix_secs", default)]
    pub last_guardrail_veto_unix_secs: u64,
    #[serde(rename = "last_guardrail_veto_reason", default)]
    pub last_guardrail_veto_reason: String,
    /// Cycles eligible for a dirty-bucket scope that walked the whole
    /// namespace instead; the reason names the scope precondition that failed.
    #[serde(rename = "scope_fallback_total", default)]
    pub scope_fallback_total: u64,
    #[serde(rename = "last_scope_fallback_unix_secs", default)]
    pub last_scope_fallback_unix_secs: u64,
    #[serde(rename = "last_scope_fallback_reason", default)]
    pub last_scope_fallback_reason: String,
    #[serde(rename = "disk_io_budget_wait_events", default)]
    pub disk_io_budget_wait_events: u64,
    #[serde(rename = "disk_io_budget_wait_millis", default)]
    pub disk_io_budget_wait_millis: u64,
    #[serde(rename = "last_disk_io_budget_wait_unix_secs", default)]
    pub last_disk_io_budget_wait_unix_secs: u64,
}

impl ScannerUsageFreshnessSnapshot {
    fn merge(&mut self, other: &Self) {
        let self_deferred_state_at = self.last_deferred_unix_secs.max(self.last_durable_success_unix_secs);
        let other_deferred_state_at = other.last_deferred_unix_secs.max(other.last_durable_success_unix_secs);
        self.dirty_pending_buckets = self.dirty_pending_buckets.saturating_add(other.dirty_pending_buckets);
        self.last_dirty_mark_unix_secs = self.last_dirty_mark_unix_secs.max(other.last_dirty_mark_unix_secs);
        self.last_dirty_clear_unix_secs = self.last_dirty_clear_unix_secs.max(other.last_dirty_clear_unix_secs);
        self.last_cycle_dirty_buckets = self.last_cycle_dirty_buckets.saturating_add(other.last_cycle_dirty_buckets);
        self.last_cycle_cleared_dirty_buckets = self
            .last_cycle_cleared_dirty_buckets
            .saturating_add(other.last_cycle_cleared_dirty_buckets);
        if other.last_usage_save_unix_secs > self.last_usage_save_unix_secs {
            self.last_usage_save_unix_secs = other.last_usage_save_unix_secs;
            self.last_usage_save_result = other.last_usage_save_result.clone();
            self.last_usage_save_result_code = other.last_usage_save_result_code;
        }
        self.last_durable_success_unix_secs = self.last_durable_success_unix_secs.max(other.last_durable_success_unix_secs);
        if other.last_publication_unix_secs > self.last_publication_unix_secs {
            self.last_publication_unix_secs = other.last_publication_unix_secs;
            self.last_publication_state = other.last_publication_state.clone();
            self.last_publication_reason = other.last_publication_reason.clone();
        }
        self.deferred_total = self.deferred_total.saturating_add(other.deferred_total);
        self.guardrail_veto_total = self.guardrail_veto_total.saturating_add(other.guardrail_veto_total);
        self.disk_io_budget_wait_events = self
            .disk_io_budget_wait_events
            .saturating_add(other.disk_io_budget_wait_events);
        self.disk_io_budget_wait_millis = self
            .disk_io_budget_wait_millis
            .saturating_add(other.disk_io_budget_wait_millis);
        self.last_disk_io_budget_wait_unix_secs = self
            .last_disk_io_budget_wait_unix_secs
            .max(other.last_disk_io_budget_wait_unix_secs);
        if other.last_guardrail_veto_unix_secs > self.last_guardrail_veto_unix_secs {
            self.last_guardrail_veto_unix_secs = other.last_guardrail_veto_unix_secs;
            self.last_guardrail_veto_reason = other.last_guardrail_veto_reason.clone();
        }
        self.scope_fallback_total = self.scope_fallback_total.saturating_add(other.scope_fallback_total);
        if other.last_scope_fallback_unix_secs > self.last_scope_fallback_unix_secs {
            self.last_scope_fallback_unix_secs = other.last_scope_fallback_unix_secs;
            self.last_scope_fallback_reason = other.last_scope_fallback_reason.clone();
        }
        if other_deferred_state_at > self_deferred_state_at {
            self.deferred_pending = other.deferred_pending;
        } else if other_deferred_state_at == self_deferred_state_at {
            self.deferred_pending |= other.deferred_pending;
        }
        if other.last_deferred_unix_secs > self.last_deferred_unix_secs {
            self.last_deferred_unix_secs = other.last_deferred_unix_secs;
            self.last_deferred_reason = other.last_deferred_reason.clone();
        }
    }
}

impl ScannerSourceWorkSnapshot {
    fn merge(&mut self, other: &Self) {
        self.checked = self.checked.saturating_add(other.checked);
        self.queued = self.queued.saturating_add(other.queued);
        self.executed = self.executed.saturating_add(other.executed);
        self.failed = self.failed.saturating_add(other.failed);
        self.skipped = self.skipped.saturating_add(other.skipped);
        self.missed = self.missed.saturating_add(other.missed);
    }
}

impl ScannerReplicationRepairSnapshot {
    fn merge(&mut self, other: &Self) {
        if self.scanner_role.is_empty() && !other.scanner_role.is_empty() {
            self.scanner_role = other.scanner_role.clone();
        }
        if self.execution_owner.is_empty() && !other.execution_owner.is_empty() {
            self.execution_owner = other.execution_owner.clone();
        }
        self.checked = self.checked.saturating_add(other.checked);
        self.queued = self.queued.saturating_add(other.queued);
        self.executed = self.executed.saturating_add(other.executed);
        self.failed = self.failed.saturating_add(other.failed);
        self.skipped = self.skipped.saturating_add(other.skipped);
        self.missed = self.missed.saturating_add(other.missed);
    }
}

fn merge_source_work_snapshots(target: &mut Vec<ScannerSourceWorkSnapshot>, source: &[ScannerSourceWorkSnapshot]) {
    for work in source {
        if let Some(existing) = target.iter_mut().find(|existing| existing.source == work.source) {
            existing.merge(work);
        } else {
            target.push(work.clone());
        }
    }
    target.sort_by(|left, right| left.source.cmp(&right.source));
}

fn merge_replication_repair_snapshots(
    target: &mut Vec<ScannerReplicationRepairSnapshot>,
    source: &[ScannerReplicationRepairSnapshot],
) {
    for repair in source {
        if let Some(existing) = target
            .iter_mut()
            .find(|existing| existing.source == repair.source && existing.kind == repair.kind)
        {
            existing.merge(repair);
        } else {
            target.push(repair.clone());
        }
    }
    target.sort_by(|left, right| left.source.cmp(&right.source).then_with(|| left.kind.cmp(&right.kind)));
}

const SCANNER_PRIMARY_PRESSURE_NONE: &str = "none";

fn default_scanner_primary_pressure() -> String {
    SCANNER_PRIMARY_PRESSURE_NONE.to_string()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ScannerPacingPressureSnapshot {
    #[serde(rename = "primary_pressure", default = "default_scanner_primary_pressure")]
    pub primary_pressure: String,
    #[serde(rename = "current_queued_scans", default)]
    pub current_queued_scans: u64,
    #[serde(rename = "current_active_scans", default)]
    pub current_active_scans: u64,
    #[serde(rename = "last_cycle_budget_limited", default)]
    pub last_cycle_budget_limited: bool,
    #[serde(rename = "last_cycle_pause_observed", default)]
    pub last_cycle_pause_observed: bool,
    #[serde(rename = "last_cycle_throttle_sleep_ratio", default)]
    pub last_cycle_throttle_sleep_ratio: f64,
    #[serde(rename = "last_cycle_disk_io_budget_wait_ratio", default)]
    pub last_cycle_disk_io_budget_wait_ratio: f64,
    #[serde(rename = "last_cycle_yield_ratio", default)]
    pub last_cycle_yield_ratio: f64,
    #[serde(rename = "last_cycle_total_pause_ratio", default)]
    pub last_cycle_total_pause_ratio: f64,
}

impl Default for ScannerPacingPressureSnapshot {
    fn default() -> Self {
        Self {
            primary_pressure: default_scanner_primary_pressure(),
            current_queued_scans: 0,
            current_active_scans: 0,
            last_cycle_budget_limited: false,
            last_cycle_pause_observed: false,
            last_cycle_throttle_sleep_ratio: 0.0,
            last_cycle_disk_io_budget_wait_ratio: 0.0,
            last_cycle_yield_ratio: 0.0,
            last_cycle_total_pause_ratio: 0.0,
        }
    }
}

impl ScannerPacingPressureSnapshot {
    fn refresh_primary_pressure(&mut self) {
        self.primary_pressure = if self.current_queued_scans > 0 {
            "queued_scans"
        } else if self.last_cycle_budget_limited {
            "cycle_budget"
        } else if self.last_cycle_disk_io_budget_wait_ratio > 0.0 {
            "disk_io_budget"
        } else if self.last_cycle_pause_observed {
            "throttle_pause"
        } else if self.current_active_scans > 0 {
            "active_scans"
        } else {
            SCANNER_PRIMARY_PRESSURE_NONE
        }
        .to_string();
    }

    fn merge(&mut self, other: &Self) {
        let pause_observed = self.last_cycle_pause_observed
            || self.primary_pressure == "throttle_pause"
            || other.last_cycle_pause_observed
            || other.primary_pressure == "throttle_pause";
        self.current_queued_scans = self.current_queued_scans.saturating_add(other.current_queued_scans);
        self.current_active_scans = self.current_active_scans.saturating_add(other.current_active_scans);
        self.last_cycle_budget_limited |= other.last_cycle_budget_limited;
        self.last_cycle_pause_observed = pause_observed;
        self.last_cycle_throttle_sleep_ratio = self
            .last_cycle_throttle_sleep_ratio
            .max(other.last_cycle_throttle_sleep_ratio);
        self.last_cycle_disk_io_budget_wait_ratio = self
            .last_cycle_disk_io_budget_wait_ratio
            .max(other.last_cycle_disk_io_budget_wait_ratio);
        self.last_cycle_yield_ratio = self.last_cycle_yield_ratio.max(other.last_cycle_yield_ratio);
        self.last_cycle_total_pause_ratio = self.last_cycle_total_pause_ratio.max(other.last_cycle_total_pause_ratio);
        self.refresh_primary_pressure();
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerLifecycleExpirySnapshot {
    #[serde(rename = "current_queue_capacity", default)]
    pub current_queue_capacity: u64,
    #[serde(rename = "current_queued", default)]
    pub current_queued: u64,
    #[serde(rename = "current_active", default)]
    pub current_active: u64,
    #[serde(rename = "current_workers", default)]
    pub current_workers: u64,
    #[serde(rename = "queue_missed", default)]
    pub queue_missed: u64,
    #[serde(rename = "scanner_queued", default)]
    pub scanner_queued: u64,
    #[serde(rename = "scanner_missed", default)]
    pub scanner_missed: u64,
    #[serde(rename = "scanner_blocked", default)]
    pub scanner_blocked: u64,
    #[serde(rename = "scanner_not_enqueued", default)]
    pub scanner_not_enqueued: u64,
    #[serde(rename = "delete_failed", default)]
    pub delete_failed: u64,
}

impl ScannerLifecycleExpirySnapshot {
    fn merge(&mut self, other: &Self) {
        self.current_queue_capacity = self.current_queue_capacity.saturating_add(other.current_queue_capacity);
        self.current_queued = self.current_queued.saturating_add(other.current_queued);
        self.current_active = self.current_active.saturating_add(other.current_active);
        self.current_workers = self.current_workers.saturating_add(other.current_workers);
        self.queue_missed = self.queue_missed.saturating_add(other.queue_missed);
        self.scanner_queued = self.scanner_queued.saturating_add(other.scanner_queued);
        self.scanner_missed = self.scanner_missed.saturating_add(other.scanner_missed);
        self.scanner_blocked = self.scanner_blocked.saturating_add(other.scanner_blocked);
        self.scanner_not_enqueued = self.scanner_not_enqueued.saturating_add(other.scanner_not_enqueued);
        self.delete_failed = self.delete_failed.saturating_add(other.delete_failed);
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerLifecycleTransitionSnapshot {
    #[serde(rename = "current_queue_capacity", default)]
    pub current_queue_capacity: u64,
    #[serde(rename = "current_queued", default)]
    pub current_queued: u64,
    #[serde(rename = "current_active", default)]
    pub current_active: u64,
    #[serde(rename = "current_workers", default)]
    pub current_workers: u64,
    #[serde(rename = "queue_full", default)]
    pub queue_full: u64,
    #[serde(rename = "queue_send_timeout", default)]
    pub queue_send_timeout: u64,
    #[serde(rename = "compensation_scheduled", default)]
    pub compensation_scheduled: u64,
    #[serde(rename = "compensation_pending", default)]
    pub compensation_pending: u64,
    #[serde(rename = "compensation_running", default)]
    pub compensation_running: u64,
    #[serde(rename = "scanner_queued", default)]
    pub scanner_queued: u64,
    #[serde(rename = "scanner_missed", default)]
    pub scanner_missed: u64,
    #[serde(rename = "completed", default)]
    pub completed: u64,
    #[serde(rename = "failed", default)]
    pub failed: u64,
}

impl ScannerLifecycleTransitionSnapshot {
    fn merge(&mut self, other: &Self) {
        self.current_queue_capacity = self.current_queue_capacity.saturating_add(other.current_queue_capacity);
        self.current_queued = self.current_queued.saturating_add(other.current_queued);
        self.current_active = self.current_active.saturating_add(other.current_active);
        self.current_workers = self.current_workers.saturating_add(other.current_workers);
        self.queue_full = self.queue_full.saturating_add(other.queue_full);
        self.queue_send_timeout = self.queue_send_timeout.saturating_add(other.queue_send_timeout);
        self.compensation_scheduled = self.compensation_scheduled.saturating_add(other.compensation_scheduled);
        self.compensation_pending = self.compensation_pending.saturating_add(other.compensation_pending);
        self.compensation_running = self.compensation_running.saturating_add(other.compensation_running);
        self.scanner_queued = self.scanner_queued.saturating_add(other.scanner_queued);
        self.scanner_missed = self.scanner_missed.saturating_add(other.scanner_missed);
        self.completed = self.completed.saturating_add(other.completed);
        self.failed = self.failed.saturating_add(other.failed);
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ScannerMetrics {
    #[serde(rename = "collected")]
    pub collected_at: Timestamp,
    #[serde(rename = "current_cycle")]
    pub current_cycle: u64,
    #[serde(rename = "current_cycle_active", default, skip_serializing_if = "Option::is_none")]
    pub current_cycle_active: Option<bool>,
    #[serde(rename = "current_started")]
    pub current_started: Timestamp,
    #[serde(rename = "cycle_complete_times")]
    pub cycles_completed_at: Vec<Timestamp>,
    #[serde(rename = "ongoing_buckets")]
    pub ongoing_buckets: usize,
    #[serde(rename = "active_scan_paths", default)]
    pub active_scan_paths: usize,
    #[serde(rename = "oldest_active_path_age_seconds", default)]
    pub oldest_active_path_age_seconds: u64,
    #[serde(rename = "life_time_ops")]
    pub life_time_ops: HashMap<String, u64>,
    #[serde(rename = "ilm_ops")]
    pub life_time_ilm: HashMap<String, u64>,
    #[serde(rename = "last_minute")]
    pub last_minute: LastMinute,
    #[serde(rename = "active")]
    pub active_paths: Vec<String>,
    #[serde(rename = "current_scan_mode", default)]
    pub current_scan_mode: String,
    #[serde(rename = "current_set_scan_concurrency_limit", default)]
    pub current_set_scan_concurrency_limit: u64,
    #[serde(rename = "current_set_scans_queued", default)]
    pub current_set_scans_queued: u64,
    #[serde(rename = "current_set_scans_active", default)]
    pub current_set_scans_active: u64,
    #[serde(rename = "current_disk_scan_concurrency_limit", default)]
    pub current_disk_scan_concurrency_limit: u64,
    #[serde(rename = "current_disk_bucket_scans_queued", default)]
    pub current_disk_bucket_scans_queued: u64,
    #[serde(rename = "current_disk_bucket_scans_active", default)]
    pub current_disk_bucket_scans_active: u64,
    #[serde(rename = "current_cycle_objects_scanned", default)]
    pub current_cycle_objects_scanned: u64,
    #[serde(rename = "current_cycle_directories_scanned", default)]
    pub current_cycle_directories_scanned: u64,
    #[serde(rename = "current_cycle_bucket_drive_scans", default)]
    pub current_cycle_bucket_drive_scans: u64,
    #[serde(rename = "current_cycle_bucket_drive_failures", default)]
    pub current_cycle_bucket_drive_failures: u64,
    #[serde(rename = "current_cycle_yield_events", default)]
    pub current_cycle_yield_events: u64,
    #[serde(rename = "current_cycle_yield_duration_seconds", default)]
    pub current_cycle_yield_duration_seconds: f64,
    #[serde(rename = "current_cycle_throttle_sleep_events", default)]
    pub current_cycle_throttle_sleep_events: u64,
    #[serde(rename = "current_cycle_throttle_sleep_duration_seconds", default)]
    pub current_cycle_throttle_sleep_duration_seconds: f64,
    #[serde(rename = "current_cycle_disk_io_budget_wait_events", default)]
    pub current_cycle_disk_io_budget_wait_events: u64,
    #[serde(rename = "current_cycle_disk_io_budget_wait_duration_seconds", default)]
    pub current_cycle_disk_io_budget_wait_duration_seconds: f64,
    #[serde(rename = "current_cycle_ilm_actions", default)]
    pub current_cycle_ilm_actions: u64,
    #[serde(rename = "current_cycle_lifecycle_expiry_actions", default)]
    pub current_cycle_lifecycle_expiry_actions: u64,
    #[serde(rename = "current_cycle_lifecycle_transition_actions", default)]
    pub current_cycle_lifecycle_transition_actions: u64,
    #[serde(rename = "current_cycle_heal_objects", default)]
    pub current_cycle_heal_objects: u64,
    #[serde(rename = "current_cycle_replication_checks", default)]
    pub current_cycle_replication_checks: u64,
    #[serde(rename = "current_cycle_usage_saves", default)]
    pub current_cycle_usage_saves: u64,
    #[serde(rename = "last_cycle_result", default)]
    pub last_cycle_result: String,
    #[serde(rename = "last_cycle_result_code", default)]
    pub last_cycle_result_code: u64,
    #[serde(rename = "last_cycle_partial_reason", default)]
    pub last_cycle_partial_reason: String,
    #[serde(rename = "last_cycle_partial_reason_code", default)]
    pub last_cycle_partial_reason_code: u64,
    #[serde(rename = "last_cycle_lifecycle_expiry_actions", default)]
    pub last_cycle_lifecycle_expiry_actions: u64,
    #[serde(rename = "last_cycle_lifecycle_transition_actions", default)]
    pub last_cycle_lifecycle_transition_actions: u64,
    #[serde(rename = "last_cycle_partial_source", default)]
    pub last_cycle_partial_source: String,
    #[serde(rename = "last_cycle_partial_source_code", default)]
    pub last_cycle_partial_source_code: u64,
    #[serde(rename = "last_cycle_partial_stage", default, skip_serializing_if = "Option::is_none")]
    pub last_cycle_partial_stage: Option<String>,
    #[serde(rename = "last_cycle_duration_seconds", default)]
    pub last_cycle_duration_seconds: f64,
    #[serde(rename = "last_cycle_objects_scanned", default)]
    pub last_cycle_objects_scanned: u64,
    #[serde(rename = "last_cycle_directories_scanned", default)]
    pub last_cycle_directories_scanned: u64,
    #[serde(rename = "last_cycle_bucket_drive_scans", default)]
    pub last_cycle_bucket_drive_scans: u64,
    #[serde(rename = "last_cycle_bucket_drive_failures", default)]
    pub last_cycle_bucket_drive_failures: u64,
    #[serde(rename = "last_cycle_yield_events", default)]
    pub last_cycle_yield_events: u64,
    #[serde(rename = "last_cycle_yield_duration_seconds", default)]
    pub last_cycle_yield_duration_seconds: f64,
    #[serde(rename = "last_cycle_throttle_sleep_events", default)]
    pub last_cycle_throttle_sleep_events: u64,
    #[serde(rename = "last_cycle_throttle_sleep_duration_seconds", default)]
    pub last_cycle_throttle_sleep_duration_seconds: f64,
    #[serde(rename = "last_cycle_disk_io_budget_wait_events", default)]
    pub last_cycle_disk_io_budget_wait_events: u64,
    #[serde(rename = "last_cycle_disk_io_budget_wait_duration_seconds", default)]
    pub last_cycle_disk_io_budget_wait_duration_seconds: f64,
    #[serde(rename = "last_cycle_ilm_actions", default)]
    pub last_cycle_ilm_actions: u64,
    #[serde(rename = "last_cycle_heal_objects", default)]
    pub last_cycle_heal_objects: u64,
    #[serde(rename = "last_cycle_replication_checks", default)]
    pub last_cycle_replication_checks: u64,
    #[serde(rename = "last_cycle_usage_saves", default)]
    pub last_cycle_usage_saves: u64,
    #[serde(rename = "failed_cycles", default)]
    pub failed_cycles: u64,
    #[serde(rename = "superseded_cycles", default)]
    pub superseded_cycles: u64,
    #[serde(rename = "partial_cycles_unknown", default)]
    pub partial_cycles_unknown: u64,
    #[serde(rename = "partial_cycles_runtime", default)]
    pub partial_cycles_runtime: u64,
    #[serde(rename = "partial_cycles_objects", default)]
    pub partial_cycles_objects: u64,
    #[serde(rename = "partial_cycles_directories", default)]
    pub partial_cycles_directories: u64,
    #[serde(rename = "partial_cycles_cache_cycle_ahead", default)]
    pub partial_cycles_cache_cycle_ahead: u64,
    #[serde(rename = "partial_cycles_activity_unverified", default)]
    pub partial_cycles_activity_unverified: u64,
    #[serde(rename = "partial_cycles_incomplete_coverage", default)]
    pub partial_cycles_incomplete_coverage: u64,
    #[serde(rename = "partial_cycles_cancelled", default)]
    pub partial_cycles_cancelled: u64,
    #[serde(rename = "partial_cycles_by_source", default)]
    pub partial_cycles_by_source: Vec<ScannerSourceCycleSnapshot>,
    #[serde(rename = "pacing_pressure", default)]
    pub pacing_pressure: ScannerPacingPressureSnapshot,
    #[serde(rename = "lifecycle_expiry", default)]
    pub lifecycle_expiry: ScannerLifecycleExpirySnapshot,
    #[serde(rename = "lifecycle_transition", default)]
    pub lifecycle_transition: ScannerLifecycleTransitionSnapshot,
    #[serde(rename = "usage_freshness", default)]
    pub usage_freshness: ScannerUsageFreshnessSnapshot,
    #[serde(rename = "maintenance_control", default)]
    pub maintenance_control: ScannerMaintenanceControlSnapshot,
    #[serde(rename = "throttle_idle_mode_enabled", default)]
    pub throttle_idle_mode_enabled: bool,
    #[serde(rename = "throttle_sleep_factor", default)]
    pub throttle_sleep_factor: f64,
    #[serde(rename = "throttle_max_sleep_seconds", default)]
    pub throttle_max_sleep_seconds: f64,
    #[serde(rename = "yield_every_n_objects", default)]
    pub yield_every_n_objects: u64,
    #[serde(rename = "cycle_interval_seconds", default)]
    pub cycle_interval_seconds: f64,
    #[serde(rename = "cycle_max_duration_seconds", default)]
    pub cycle_max_duration_seconds: f64,
    #[serde(rename = "cycle_max_objects", default)]
    pub cycle_max_objects: u64,
    #[serde(rename = "cycle_max_directories", default)]
    pub cycle_max_directories: u64,
    #[serde(rename = "cycle_timeout_total", default)]
    pub cycle_timeout_total: u64,
    #[serde(rename = "cycle_recovery_required_total", default)]
    pub cycle_recovery_required_total: u64,
    #[serde(rename = "cycle_last_progress_age", default)]
    pub cycle_last_progress_age: u64,
    #[serde(rename = "leader_lease_without_progress", default)]
    pub leader_lease_without_progress: bool,
    #[serde(rename = "bitrot_cycle_enabled", default)]
    pub bitrot_cycle_enabled: bool,
    #[serde(rename = "bitrot_cycle_seconds", default)]
    pub bitrot_cycle_seconds: f64,
    #[serde(rename = "scan_checkpoint", default, skip_serializing_if = "Option::is_none")]
    pub scan_checkpoint: Option<ScannerCheckpointReport>,
    #[serde(rename = "scan_checkpoint_used", default)]
    pub scan_checkpoint_used: u64,
    #[serde(rename = "scan_checkpoint_cleared", default)]
    pub scan_checkpoint_cleared: u64,
    #[serde(rename = "scan_checkpoint_ignored", default)]
    pub scan_checkpoint_ignored: u64,
    #[serde(rename = "scan_checkpoint_stale", default)]
    pub scan_checkpoint_stale: u64,
    #[serde(rename = "source_work", default)]
    pub source_work: Vec<ScannerSourceWorkSnapshot>,
    #[serde(rename = "current_cycle_source_work", default)]
    pub current_cycle_source_work: Vec<ScannerSourceWorkSnapshot>,
    #[serde(rename = "last_cycle_source_work", default)]
    pub last_cycle_source_work: Vec<ScannerSourceWorkSnapshot>,
    #[serde(rename = "replication_repair", default)]
    pub replication_repair: Vec<ScannerReplicationRepairSnapshot>,
    #[serde(rename = "current_cycle_replication_repair", default)]
    pub current_cycle_replication_repair: Vec<ScannerReplicationRepairSnapshot>,
    #[serde(rename = "last_cycle_replication_repair", default)]
    pub last_cycle_replication_repair: Vec<ScannerReplicationRepairSnapshot>,
    #[serde(rename = "partial_cycles", default)]
    pub partial_cycles: u64,
}

impl ScannerMetrics {
    pub fn is_current_cycle_active(&self) -> bool {
        self.current_cycle_active.unwrap_or(self.current_cycle > 0)
    }

    pub fn merge(&mut self, other: &Self) {
        // Legacy nodes omit the activity field and use a non-zero cycle as
        // their active signal. New nodes publish explicit first-cycle and idle
        // states, including cycle zero.
        let self_cycle_active = self.is_current_cycle_active();
        let other_cycle_active = other.is_current_cycle_active();
        let self_cycle_authority = (
            self_cycle_active,
            self.current_cycle,
            self.cycles_completed_at.len(),
            self.cycles_completed_at.as_slice(),
            self.current_started,
        );
        let other_cycle_authority = (
            other_cycle_active,
            other.current_cycle,
            other.cycles_completed_at.len(),
            other.cycles_completed_at.as_slice(),
            other.current_started,
        );
        let other_cycle_is_authoritative = self_cycle_authority < other_cycle_authority;
        let self_cycle_is_authoritative = other_cycle_authority < self_cycle_authority;
        let other_is_newer = self.collected_at < other.collected_at;
        let self_has_last_cycle = self.last_cycle_result_code != 0
            || self.last_cycle_partial_reason_code != 0
            || self.last_cycle_partial_source_code != 0
            || self.last_cycle_partial_stage.is_some();
        let other_has_last_cycle = other.last_cycle_result_code != 0
            || other.last_cycle_partial_reason_code != 0
            || other.last_cycle_partial_source_code != 0
            || other.last_cycle_partial_stage.is_some();
        let adopt_other_last_cycle = (other_has_last_cycle
            && (!self_has_last_cycle || other_cycle_is_authoritative || (!self_cycle_is_authoritative && other_is_newer)))
            || (!self_has_last_cycle && !other_has_last_cycle && other_is_newer);
        if other_is_newer {
            self.collected_at = other.collected_at;
            self.current_scan_mode = other.current_scan_mode.clone();
            self.throttle_idle_mode_enabled = other.throttle_idle_mode_enabled;
            self.throttle_sleep_factor = other.throttle_sleep_factor;
            self.throttle_max_sleep_seconds = other.throttle_max_sleep_seconds;
            self.yield_every_n_objects = other.yield_every_n_objects;
            self.cycle_interval_seconds = other.cycle_interval_seconds;
            self.cycle_max_duration_seconds = other.cycle_max_duration_seconds;
            self.cycle_max_objects = other.cycle_max_objects;
            self.cycle_max_directories = other.cycle_max_directories;
            self.cycle_last_progress_age = other.cycle_last_progress_age;
            self.leader_lease_without_progress = other.leader_lease_without_progress;
            self.bitrot_cycle_enabled = other.bitrot_cycle_enabled;
            self.bitrot_cycle_seconds = other.bitrot_cycle_seconds;
        }
        if adopt_other_last_cycle {
            self.last_cycle_result = other.last_cycle_result.clone();
            self.last_cycle_result_code = other.last_cycle_result_code;
            self.last_cycle_partial_reason = other.last_cycle_partial_reason.clone();
            self.last_cycle_partial_reason_code = other.last_cycle_partial_reason_code;
            self.last_cycle_partial_source = other.last_cycle_partial_source.clone();
            self.last_cycle_partial_source_code = other.last_cycle_partial_source_code;
            self.last_cycle_partial_stage.clone_from(&other.last_cycle_partial_stage);
            self.last_cycle_duration_seconds = other.last_cycle_duration_seconds;
        }
        if other.scan_checkpoint.is_some() && (other_is_newer || self.scan_checkpoint.is_none()) {
            self.scan_checkpoint = other.scan_checkpoint.clone();
        }

        self.active_scan_paths = self.active_scan_paths.saturating_add(other.active_scan_paths);
        self.oldest_active_path_age_seconds = self.oldest_active_path_age_seconds.max(other.oldest_active_path_age_seconds);
        self.pacing_pressure.merge(&other.pacing_pressure);
        self.lifecycle_expiry.merge(&other.lifecycle_expiry);
        self.lifecycle_transition.merge(&other.lifecycle_transition);
        self.usage_freshness.merge(&other.usage_freshness);
        self.maintenance_control.merge(&other.maintenance_control);
        self.current_set_scan_concurrency_limit = self
            .current_set_scan_concurrency_limit
            .saturating_add(other.current_set_scan_concurrency_limit);
        self.current_set_scans_queued = self.current_set_scans_queued.saturating_add(other.current_set_scans_queued);
        self.current_set_scans_active = self.current_set_scans_active.saturating_add(other.current_set_scans_active);
        self.current_disk_scan_concurrency_limit = self
            .current_disk_scan_concurrency_limit
            .saturating_add(other.current_disk_scan_concurrency_limit);
        self.current_disk_bucket_scans_queued = self
            .current_disk_bucket_scans_queued
            .saturating_add(other.current_disk_bucket_scans_queued);
        self.current_disk_bucket_scans_active = self
            .current_disk_bucket_scans_active
            .saturating_add(other.current_disk_bucket_scans_active);
        self.current_cycle_objects_scanned = self
            .current_cycle_objects_scanned
            .saturating_add(other.current_cycle_objects_scanned);
        self.current_cycle_directories_scanned = self
            .current_cycle_directories_scanned
            .saturating_add(other.current_cycle_directories_scanned);
        self.current_cycle_bucket_drive_scans = self
            .current_cycle_bucket_drive_scans
            .saturating_add(other.current_cycle_bucket_drive_scans);
        self.current_cycle_bucket_drive_failures = self
            .current_cycle_bucket_drive_failures
            .saturating_add(other.current_cycle_bucket_drive_failures);
        self.current_cycle_yield_events = self
            .current_cycle_yield_events
            .saturating_add(other.current_cycle_yield_events);
        self.current_cycle_yield_duration_seconds += other.current_cycle_yield_duration_seconds;
        self.current_cycle_throttle_sleep_events = self
            .current_cycle_throttle_sleep_events
            .saturating_add(other.current_cycle_throttle_sleep_events);
        self.current_cycle_throttle_sleep_duration_seconds += other.current_cycle_throttle_sleep_duration_seconds;
        self.current_cycle_disk_io_budget_wait_events = self
            .current_cycle_disk_io_budget_wait_events
            .saturating_add(other.current_cycle_disk_io_budget_wait_events);
        self.current_cycle_disk_io_budget_wait_duration_seconds += other.current_cycle_disk_io_budget_wait_duration_seconds;
        self.current_cycle_ilm_actions = self.current_cycle_ilm_actions.saturating_add(other.current_cycle_ilm_actions);
        self.current_cycle_lifecycle_expiry_actions = self
            .current_cycle_lifecycle_expiry_actions
            .saturating_add(other.current_cycle_lifecycle_expiry_actions);
        self.current_cycle_lifecycle_transition_actions = self
            .current_cycle_lifecycle_transition_actions
            .saturating_add(other.current_cycle_lifecycle_transition_actions);
        self.current_cycle_heal_objects = self
            .current_cycle_heal_objects
            .saturating_add(other.current_cycle_heal_objects);
        self.current_cycle_replication_checks = self
            .current_cycle_replication_checks
            .saturating_add(other.current_cycle_replication_checks);
        self.current_cycle_usage_saves = self.current_cycle_usage_saves.saturating_add(other.current_cycle_usage_saves);
        self.last_cycle_objects_scanned = self
            .last_cycle_objects_scanned
            .saturating_add(other.last_cycle_objects_scanned);
        self.last_cycle_directories_scanned = self
            .last_cycle_directories_scanned
            .saturating_add(other.last_cycle_directories_scanned);
        self.last_cycle_bucket_drive_scans = self
            .last_cycle_bucket_drive_scans
            .saturating_add(other.last_cycle_bucket_drive_scans);
        self.last_cycle_bucket_drive_failures = self
            .last_cycle_bucket_drive_failures
            .saturating_add(other.last_cycle_bucket_drive_failures);
        self.last_cycle_yield_events = self.last_cycle_yield_events.saturating_add(other.last_cycle_yield_events);
        self.last_cycle_yield_duration_seconds += other.last_cycle_yield_duration_seconds;
        self.last_cycle_throttle_sleep_events = self
            .last_cycle_throttle_sleep_events
            .saturating_add(other.last_cycle_throttle_sleep_events);
        self.last_cycle_throttle_sleep_duration_seconds += other.last_cycle_throttle_sleep_duration_seconds;
        self.last_cycle_disk_io_budget_wait_events = self
            .last_cycle_disk_io_budget_wait_events
            .saturating_add(other.last_cycle_disk_io_budget_wait_events);
        self.last_cycle_disk_io_budget_wait_duration_seconds += other.last_cycle_disk_io_budget_wait_duration_seconds;
        self.last_cycle_ilm_actions = self.last_cycle_ilm_actions.saturating_add(other.last_cycle_ilm_actions);
        self.last_cycle_lifecycle_expiry_actions = self
            .last_cycle_lifecycle_expiry_actions
            .saturating_add(other.last_cycle_lifecycle_expiry_actions);
        self.last_cycle_lifecycle_transition_actions = self
            .last_cycle_lifecycle_transition_actions
            .saturating_add(other.last_cycle_lifecycle_transition_actions);
        self.last_cycle_heal_objects = self.last_cycle_heal_objects.saturating_add(other.last_cycle_heal_objects);
        self.last_cycle_replication_checks = self
            .last_cycle_replication_checks
            .saturating_add(other.last_cycle_replication_checks);
        self.last_cycle_usage_saves = self.last_cycle_usage_saves.saturating_add(other.last_cycle_usage_saves);
        self.failed_cycles = self.failed_cycles.saturating_add(other.failed_cycles);
        self.cycle_timeout_total = self.cycle_timeout_total.saturating_add(other.cycle_timeout_total);
        self.cycle_recovery_required_total = self
            .cycle_recovery_required_total
            .saturating_add(other.cycle_recovery_required_total);
        self.cycle_last_progress_age = self.cycle_last_progress_age.max(other.cycle_last_progress_age);
        self.leader_lease_without_progress |= other.leader_lease_without_progress;
        self.superseded_cycles = self.superseded_cycles.saturating_add(other.superseded_cycles);
        self.partial_cycles_unknown = self.partial_cycles_unknown.saturating_add(other.partial_cycles_unknown);
        self.partial_cycles_runtime = self.partial_cycles_runtime.saturating_add(other.partial_cycles_runtime);
        self.partial_cycles_objects = self.partial_cycles_objects.saturating_add(other.partial_cycles_objects);
        self.partial_cycles_directories = self
            .partial_cycles_directories
            .saturating_add(other.partial_cycles_directories);
        self.partial_cycles_cache_cycle_ahead = self
            .partial_cycles_cache_cycle_ahead
            .saturating_add(other.partial_cycles_cache_cycle_ahead);
        self.partial_cycles_activity_unverified = self
            .partial_cycles_activity_unverified
            .saturating_add(other.partial_cycles_activity_unverified);
        self.partial_cycles_incomplete_coverage = self
            .partial_cycles_incomplete_coverage
            .saturating_add(other.partial_cycles_incomplete_coverage);
        self.partial_cycles_cancelled = self.partial_cycles_cancelled.saturating_add(other.partial_cycles_cancelled);
        self.scan_checkpoint_used = self.scan_checkpoint_used.saturating_add(other.scan_checkpoint_used);
        self.scan_checkpoint_cleared = self.scan_checkpoint_cleared.saturating_add(other.scan_checkpoint_cleared);
        self.scan_checkpoint_ignored = self.scan_checkpoint_ignored.saturating_add(other.scan_checkpoint_ignored);
        self.scan_checkpoint_stale = self.scan_checkpoint_stale.saturating_add(other.scan_checkpoint_stale);
        self.partial_cycles = self.partial_cycles.saturating_add(other.partial_cycles);
        merge_source_work_snapshots(&mut self.source_work, &other.source_work);
        merge_source_work_snapshots(&mut self.current_cycle_source_work, &other.current_cycle_source_work);
        merge_source_work_snapshots(&mut self.last_cycle_source_work, &other.last_cycle_source_work);
        merge_replication_repair_snapshots(&mut self.replication_repair, &other.replication_repair);
        merge_replication_repair_snapshots(&mut self.current_cycle_replication_repair, &other.current_cycle_replication_repair);
        merge_replication_repair_snapshots(&mut self.last_cycle_replication_repair, &other.last_cycle_replication_repair);

        if self.ongoing_buckets < other.ongoing_buckets {
            self.ongoing_buckets = other.ongoing_buckets;
        }

        if other_cycle_is_authoritative {
            self.current_cycle = other.current_cycle;
            self.cycles_completed_at = other.cycles_completed_at.clone();
            self.current_started = other.current_started;
        }
        self.current_cycle_active = Some(self_cycle_active || other_cycle_active);

        if !other.life_time_ops.is_empty() && self.life_time_ops.is_empty() {
            self.life_time_ops = other.life_time_ops.clone();
        }

        for (k, v) in other.life_time_ops.iter() {
            if let Some(existing) = self.life_time_ops.get_mut(k.as_str()) {
                *existing += v;
            } else {
                self.life_time_ops.insert(k.clone(), *v);
            }
        }

        for (k, v) in other.last_minute.actions.iter() {
            if let Some(existing) = self.last_minute.actions.get_mut(k.as_str()) {
                existing.merge(v);
            } else {
                self.last_minute.actions.insert(k.clone(), v.clone());
            }
        }

        for (k, v) in other.life_time_ilm.iter() {
            if let Some(existing) = self.life_time_ilm.get_mut(k.as_str()) {
                *existing += v;
            } else {
                self.life_time_ilm.insert(k.clone(), *v);
            }
        }

        for (k, v) in other.last_minute.ilm.iter() {
            if let Some(existing) = self.last_minute.ilm.get_mut(k.as_str()) {
                existing.merge(v);
            } else {
                self.last_minute.ilm.insert(k.clone(), v.clone());
            }
        }

        for source in other.partial_cycles_by_source.iter() {
            if let Some(existing) = self
                .partial_cycles_by_source
                .iter_mut()
                .find(|existing| existing.source == source.source)
            {
                existing.cycles += source.cycles;
            } else {
                self.partial_cycles_by_source.push(source.clone());
            }
        }
        self.partial_cycles_by_source
            .sort_by(|left, right| left.source.cmp(&right.source));

        self.active_paths.extend(other.active_paths.iter().cloned());

        self.active_paths.sort();
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Metrics {
    #[serde(rename = "scanner", skip_serializing_if = "Option::is_none")]
    pub scanner: Option<ScannerMetrics>,
    #[serde(rename = "disk", skip_serializing_if = "Option::is_none")]
    pub disk: Option<DiskMetric>,
    #[serde(rename = "os", skip_serializing_if = "Option::is_none")]
    pub os: Option<OsMetrics>,
    #[serde(rename = "batchJobs", skip_serializing_if = "Option::is_none")]
    pub batch_jobs: Option<BatchJobMetrics>,
    #[serde(rename = "siteResync", skip_serializing_if = "Option::is_none")]
    pub site_resync: Option<SiteResyncMetrics>,
    #[serde(rename = "net", skip_serializing_if = "Option::is_none")]
    pub net: Option<NetMetrics>,
    #[serde(rename = "mem", skip_serializing_if = "Option::is_none")]
    pub mem: Option<MemMetrics>,
    #[serde(rename = "cpu", skip_serializing_if = "Option::is_none")]
    pub cpu: Option<CPUMetrics>,
    #[serde(rename = "rpc", skip_serializing_if = "Option::is_none")]
    pub rpc: Option<RPCMetrics>,
    /// Absent means this node did not report HTTP outcomes, not zero traffic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpMetrics>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HttpMetrics {
    #[serde(rename = "collected")]
    pub collected_at: Timestamp,
    pub requests: Vec<HttpRequestMetric>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct HttpRequestMetric {
    pub method: String,
    pub operation: String,
    pub outcome: String,
    pub total: u64,
}

impl HttpMetrics {
    fn merge(&mut self, other: &Self) {
        self.collected_at = self.collected_at.max(other.collected_at);
        let mut totals = std::collections::BTreeMap::new();
        for series in self.requests.drain(..).chain(other.requests.iter().cloned()) {
            let total = totals
                .entry((series.method, series.operation, series.outcome))
                .or_insert(0_u64);
            *total = total.saturating_add(series.total);
        }
        self.requests = totals
            .into_iter()
            .map(|((method, operation, outcome), total)| HttpRequestMetric {
                method,
                operation,
                outcome,
                total,
            })
            .collect();
    }
}

impl Metrics {
    pub fn merge(&mut self, other: &Self) {
        if let Some(http) = &other.http {
            match &mut self.http {
                Some(existing) => existing.merge(http),
                None => self.http = Some(http.clone()),
            }
        }
        if let Some(scanner) = other.scanner.as_ref() {
            match self.scanner {
                Some(ref mut s_scanner) => s_scanner.merge(scanner),
                None => {
                    let mut scanner = scanner.clone();
                    if scanner.current_cycle_active.is_none() {
                        scanner.current_cycle_active = Some(scanner.is_current_cycle_active());
                    }
                    self.scanner = Some(scanner);
                }
            }
        }

        if let Some(disk) = other.disk.as_ref() {
            match self.disk {
                Some(ref mut s_disk) => s_disk.merge(disk),
                None => self.disk = Some(disk.clone()),
            }
        }

        if let Some(os) = other.os.as_ref() {
            match self.os {
                Some(ref mut s_os) => s_os.merge(os),
                None => self.os = Some(os.clone()),
            }
        }

        if let Some(batch_jobs) = other.batch_jobs.as_ref() {
            match self.batch_jobs {
                Some(ref mut s_batch_jobs) => s_batch_jobs.merge(batch_jobs),
                None => self.batch_jobs = Some(batch_jobs.clone()),
            }
        }

        if let Some(site_resync) = other.site_resync.as_ref() {
            match self.site_resync {
                Some(ref mut s_site_resync) => s_site_resync.merge(site_resync),
                None => self.site_resync = Some(site_resync.clone()),
            }
        }

        if let Some(net) = other.net.as_ref() {
            match self.net {
                Some(ref mut s_net) => s_net.merge(net),
                None => self.net = Some(net.clone()),
            }
        }

        if let Some(rpc) = other.rpc.as_ref() {
            match self.rpc {
                Some(ref mut s_rpc) => s_rpc.merge(rpc),
                None => self.rpc = Some(rpc.clone()),
            }
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RPCMetrics {
    #[serde(rename = "collectedAt")]
    pub collected_at: Timestamp,

    pub connected: i32,

    #[serde(rename = "reconnectCount")]
    pub reconnect_count: i32,

    pub disconnected: i32,

    #[serde(rename = "outgoingStreams")]
    pub outgoing_streams: i32,

    #[serde(rename = "incomingStreams")]
    pub incoming_streams: i32,

    #[serde(rename = "outgoingBytes")]
    pub outgoing_bytes: i64,

    #[serde(rename = "incomingBytes")]
    pub incoming_bytes: i64,

    #[serde(rename = "outgoingMessages")]
    pub outgoing_messages: i64,

    #[serde(rename = "incomingMessages")]
    pub incoming_messages: i64,

    pub out_queue: i32,

    #[serde(rename = "lastPongTime")]
    pub last_pong_time: Timestamp,

    #[serde(rename = "lastPingMS")]
    pub last_ping_ms: f64,

    #[serde(rename = "maxPingDurMS")]
    pub max_ping_dur_ms: f64, // Maximum across all merged entries.

    #[serde(rename = "lastConnectTime")]
    pub last_connect_time: Timestamp,

    #[serde(rename = "byDestination", skip_serializing_if = "Option::is_none")]
    pub by_destination: Option<HashMap<String, RPCMetrics>>,

    #[serde(rename = "byCaller", skip_serializing_if = "Option::is_none")]
    pub by_caller: Option<HashMap<String, RPCMetrics>>,
}

impl RPCMetrics {
    pub fn merge(&mut self, other: &Self) {
        if self.collected_at < other.collected_at {
            self.collected_at = other.collected_at;
        }

        if self.last_connect_time < other.last_connect_time {
            self.last_connect_time = other.last_connect_time;
        }

        self.connected += other.connected;
        self.disconnected += other.disconnected;
        self.reconnect_count += other.reconnect_count;
        self.outgoing_streams += other.outgoing_streams;
        self.incoming_streams += other.incoming_streams;
        self.outgoing_bytes += other.outgoing_bytes;
        self.incoming_bytes += other.incoming_bytes;
        self.outgoing_messages += other.outgoing_messages;
        self.incoming_messages += other.incoming_messages;
        self.out_queue += other.out_queue;

        if self.last_pong_time < other.last_pong_time {
            self.last_pong_time = other.last_pong_time;
            self.last_ping_ms = other.last_ping_ms;
        }

        if self.max_ping_dur_ms < other.max_ping_dur_ms {
            self.max_ping_dur_ms = other.max_ping_dur_ms;
        }

        if let Some(by_destination) = other.by_destination.as_ref() {
            match self.by_destination.as_mut() {
                Some(s_by_de) => {
                    for (key, value) in by_destination {
                        if let Some(existing) = s_by_de.get_mut(key.as_str()) {
                            existing.merge(value);
                        } else {
                            s_by_de.insert(key.clone(), value.clone());
                        }
                    }
                }
                None => self.by_destination = Some(by_destination.clone()),
            }
        }

        if let Some(by_caller) = other.by_caller.as_ref() {
            match self.by_caller.as_mut() {
                Some(s_by_caller) => {
                    for (key, value) in by_caller {
                        if let Some(existing) = s_by_caller.get_mut(key.as_str()) {
                            existing.merge(value);
                        } else {
                            s_by_caller.insert(key.clone(), value.clone());
                        }
                    }
                }
                None => self.by_caller = Some(by_caller.clone()),
            }
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CPUMetrics {}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NetMetrics {
    #[serde(rename = "collected")]
    pub collected_at: Timestamp,
    #[serde(rename = "interfaceName")]
    pub interface_name: String,
    #[serde(rename = "netstats")]
    pub net_stats: NetDevLine,
}

impl NetMetrics {
    pub fn merge(&mut self, other: &Self) {
        if self.collected_at < other.collected_at {
            self.collected_at = other.collected_at;
        }

        self.net_stats.rx_bytes += other.net_stats.rx_bytes;
        self.net_stats.rx_packets += other.net_stats.rx_packets;
        self.net_stats.rx_errors += other.net_stats.rx_errors;
        self.net_stats.rx_dropped += other.net_stats.rx_dropped;
        self.net_stats.rx_fifo += other.net_stats.rx_fifo;
        self.net_stats.rx_frame += other.net_stats.rx_frame;
        self.net_stats.rx_compressed += other.net_stats.rx_compressed;
        self.net_stats.rx_multicast += other.net_stats.rx_multicast;
        self.net_stats.tx_bytes += other.net_stats.tx_bytes;
        self.net_stats.tx_packets += other.net_stats.tx_packets;
        self.net_stats.tx_errors += other.net_stats.tx_errors;
        self.net_stats.tx_dropped += other.net_stats.tx_dropped;
        self.net_stats.tx_fifo += other.net_stats.tx_fifo;
        self.net_stats.tx_collisions += other.net_stats.tx_collisions;
        self.net_stats.tx_carrier += other.net_stats.tx_carrier;
        self.net_stats.tx_compressed += other.net_stats.tx_compressed;
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NetDevLine {
    #[serde(rename = "name")]
    pub name: String, // The name of the interface.

    #[serde(rename = "rx_bytes")]
    pub rx_bytes: u64, // Cumulative count of bytes received.

    #[serde(rename = "rx_packets")]
    pub rx_packets: u64, // Cumulative count of packets received.

    #[serde(rename = "rx_errors")]
    pub rx_errors: u64, // Cumulative count of receive errors encountered.

    #[serde(rename = "rx_dropped")]
    pub rx_dropped: u64, // Cumulative count of packets dropped while receiving.

    #[serde(rename = "rx_fifo")]
    pub rx_fifo: u64, // Cumulative count of FIFO buffer errors.

    #[serde(rename = "rx_frame")]
    pub rx_frame: u64, // Cumulative count of packet framing errors.

    #[serde(rename = "rx_compressed")]
    pub rx_compressed: u64, // Cumulative count of compressed packets received by the device driver.

    #[serde(rename = "rx_multicast")]
    pub rx_multicast: u64, // Cumulative count of multicast frames received by the device driver.

    #[serde(rename = "tx_bytes")]
    pub tx_bytes: u64, // Cumulative count of bytes transmitted.

    #[serde(rename = "tx_packets")]
    pub tx_packets: u64, // Cumulative count of packets transmitted.

    #[serde(rename = "tx_errors")]
    pub tx_errors: u64, // Cumulative count of transmit errors encountered.

    #[serde(rename = "tx_dropped")]
    pub tx_dropped: u64, // Cumulative count of packets dropped while transmitting.

    #[serde(rename = "tx_fifo")]
    pub tx_fifo: u64, // Cumulative count of FIFO buffer errors.

    #[serde(rename = "tx_collisions")]
    pub tx_collisions: u64, // Cumulative count of collisions detected on the interface.

    #[serde(rename = "tx_carrier")]
    pub tx_carrier: u64, // Cumulative count of carrier losses detected by the device driver.

    #[serde(rename = "tx_compressed")]
    pub tx_compressed: u64, // Cumulative count of compressed packets transmitted by the device driver.
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MemMetrics {
    #[serde(rename = "collected")]
    pub collected_at: Timestamp,
    #[serde(rename = "memInfo")]
    pub info: MemInfo,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SiteResyncMetrics {
    #[serde(rename = "collected")]
    pub collected_at: Timestamp,
    #[serde(rename = "resyncStatus", skip_serializing_if = "Option::is_none")]
    pub resync_status: Option<String>,
    #[serde(rename = "startTime")]
    pub start_time: Timestamp,
    #[serde(rename = "lastUpdate")]
    pub last_update: Timestamp,
    #[serde(rename = "numBuckets")]
    pub num_buckets: i64,
    #[serde(rename = "resyncID")]
    pub resync_id: String,
    #[serde(rename = "deplID")]
    pub depl_id: String,
    #[serde(rename = "completedReplicationSize")]
    pub replicated_size: i64,
    #[serde(rename = "replicationCount")]
    pub replicated_count: i64,
    #[serde(rename = "failedReplicationSize")]
    pub failed_size: i64,
    #[serde(rename = "failedReplicationCount")]
    pub failed_count: i64,
    #[serde(rename = "failedBuckets")]
    pub failed_buckets: Vec<String>,
    #[serde(rename = "bucket", skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    #[serde(rename = "object", skip_serializing_if = "Option::is_none")]
    pub object: Option<String>,
}

impl SiteResyncMetrics {
    pub fn merge(&mut self, other: &Self) {
        if self.collected_at < other.collected_at {
            *self = other.clone();
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct BatchJobMetrics {
    #[serde(rename = "collected")]
    pub collected_at: Timestamp,
    #[serde(rename = "Jobs")]
    pub jobs: HashMap<String, JobMetric>,
}

impl BatchJobMetrics {
    pub fn merge(&mut self, other: &BatchJobMetrics) {
        if other.jobs.is_empty() {
            return;
        }

        if self.collected_at < other.collected_at {
            self.collected_at = other.collected_at;
        }

        for (k, v) in &other.jobs {
            self.jobs.insert(k.clone(), v.clone());
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct JobMetric {
    #[serde(rename = "jobID")]
    pub job_id: String,
    #[serde(rename = "jobType")]
    pub job_type: String,
    #[serde(rename = "startTime")]
    pub start_time: Timestamp,
    #[serde(rename = "lastUpdate")]
    pub last_update: Timestamp,
    #[serde(rename = "retryAttempts")]
    pub retry_attempts: i32,
    pub complete: bool,
    pub failed: bool,
    // Specific job type data
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replicate: Option<ReplicateInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_rotate: Option<KeyRotationInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expired: Option<ExpirationInfo>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ReplicateInfo {
    #[serde(rename = "lastBucket")]
    pub bucket: String,
    #[serde(rename = "lastObject")]
    pub object: String,
    #[serde(rename = "objects")]
    pub objects: i64,
    #[serde(rename = "objectsFailed")]
    pub objects_failed: i64,
    #[serde(rename = "bytesTransferred")]
    pub bytes_transferred: i64,
    #[serde(rename = "bytesFailed")]
    pub bytes_failed: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ExpirationInfo {
    #[serde(rename = "lastBucket")]
    pub bucket: String,
    #[serde(rename = "lastObject")]
    pub object: String,
    #[serde(rename = "objects")]
    pub objects: i64,
    #[serde(rename = "objectsFailed")]
    pub objects_failed: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct KeyRotationInfo {
    #[serde(rename = "lastBucket")]
    pub bucket: String,
    #[serde(rename = "lastObject")]
    pub object: String,
    #[serde(rename = "objects")]
    pub objects: i64,
    #[serde(rename = "objectsFailed")]
    pub objects_failed: i64,
}

/// A single configured node's scanner observation. The epoch fences concurrent coordinator samples.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ScannerNodeSample {
    pub active: bool,
    pub leader: bool,
    pub cycle: u64,
    pub epoch: Option<u64>,
    pub started_at: Option<Timestamp>,
    pub objects_scanned: u64,
    pub last_attempt: Option<ScannerAttemptSample>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<ScannerCheckpointSample>,
    /// None until initialization, or when an older peer cannot report overrides.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_managed_config: Option<Vec<String>>,
    /// Whether this node's scanner module is enabled. Older peers omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scanner_enabled: Option<bool>,
}

/// Checkpoint progress and reuse counters reported by the current scanner coordinator.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScannerCheckpointSample {
    #[serde(default)]
    pub resume_after: String,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub last_event: String,
    #[serde(default)]
    pub persisted_sets: u64,
    #[serde(default)]
    pub used: u64,
    #[serde(default)]
    pub ignored: u64,
    #[serde(default)]
    pub stale: u64,
    #[serde(default)]
    pub cleared: u64,
    #[serde(default)]
    pub save_failures: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScannerAttemptSample {
    pub epoch: u64,
    pub cycle: u64,
    pub result: String,
    pub partial_reason: Option<String>,
    pub duration_seconds: f64,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct RealtimeMetrics {
    #[serde(rename = "errors")]
    pub errors: Vec<String>,
    #[serde(rename = "hosts")]
    pub hosts: Vec<String>,
    #[serde(rename = "aggregated")]
    pub aggregated: Metrics,
    #[serde(rename = "by_host")]
    pub by_host: HashMap<String, Metrics>,
    #[serde(rename = "by_disk")]
    pub by_disk: HashMap<String, DiskMetric>,
    #[serde(rename = "final")]
    pub finally: bool,
    /// Internal GetMetrics reply to a scanner summary probe. Absent on older peers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scanner_node: Option<ScannerNodeSample>,
}

impl RealtimeMetrics {
    pub fn merge(&mut self, other: Self) {
        if !other.errors.is_empty() {
            self.errors.extend(other.errors);
        }

        for (k, v) in other.by_host.into_iter() {
            *self.by_host.entry(k).or_default() = v;
        }

        self.hosts.extend(other.hosts);
        self.aggregated.merge(&other.aggregated);
        self.hosts.sort();

        for (k, v) in other.by_disk.into_iter() {
            self.by_disk.entry(k).and_modify(|h| *h = v.clone()).or_insert(v);
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct OsMetrics {
    #[serde(rename = "collected")]
    pub collected_at: Timestamp,
    #[serde(rename = "life_time_ops")]
    pub life_time_ops: HashMap<String, u64>,
    #[serde(rename = "last_minute")]
    pub last_minute: Operations,
}

impl OsMetrics {
    pub fn merge(&mut self, other: &Self) {
        if self.collected_at < other.collected_at {
            self.collected_at = other.collected_at;
        }

        for (k, v) in other.life_time_ops.iter() {
            *self.life_time_ops.entry(k.clone()).or_default() += v;
        }

        for (k, v) in other.last_minute.operations.iter() {
            self.last_minute.operations.entry(k.clone()).or_default().merge(v);
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Operations {
    #[serde(rename = "operations")]
    pub operations: HashMap<String, TimedAction>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::SignedDuration;

    fn fixed_timestamp() -> Timestamp {
        Timestamp::constant(1_700_000_000, 123_456_000)
    }

    #[test]
    fn cluster_scanner_node_sample_is_additive_on_the_peer_metrics_wire() {
        let ordinary = serde_json::to_value(RealtimeMetrics::default()).expect("ordinary response");
        assert!(ordinary.get("scanner_node").is_none());
        let old = rmp_serde::to_vec_named(&ordinary).expect("previous map reply");
        assert!(
            rmp_serde::from_slice::<RealtimeMetrics>(&old)
                .expect("old peers remain readable")
                .scanner_node
                .is_none()
        );
        let reply = RealtimeMetrics {
            scanner_node: Some(ScannerNodeSample {
                active: true,
                leader: true,
                epoch: Some(8),
                cycle: 40,
                ..Default::default()
            }),
            ..Default::default()
        };
        let encoded = rmp_serde::to_vec_named(&reply).expect("scoped peer sample");
        let sample = rmp_serde::from_slice::<RealtimeMetrics>(&encoded)
            .expect("round trip")
            .scanner_node
            .expect("new capability field");
        assert_eq!((sample.active, sample.leader, sample.epoch, sample.cycle), (true, true, Some(8), 40));
        assert!(sample.checkpoint.is_none());

        let legacy: ScannerNodeSample = serde_json::from_value(serde_json::json!({
            "active": true,
            "leader": true,
            "cycle": 40,
            "epoch": 8,
            "started_at": null,
            "objects_scanned": 12,
            "last_attempt": null
        }))
        .expect("older peers omit checkpoint");
        assert!(legacy.checkpoint.is_none());
        assert!(legacy.env_managed_config.is_none());
        assert!(legacy.scanner_enabled.is_none());

        let checkpoint = ScannerCheckpointSample {
            resume_after: "bucket/prefix".to_owned(),
            reason: "objects".to_owned(),
            last_event: "used".to_owned(),
            persisted_sets: 2,
            used: 1,
            ignored: 0,
            stale: 1,
            cleared: 1,
            save_failures: 1,
        };
        let encoded = rmp_serde::to_vec_named(&ScannerNodeSample {
            active: true,
            leader: true,
            epoch: Some(8),
            cycle: 40,
            checkpoint: Some(checkpoint.clone()),
            env_managed_config: Some(vec!["speed".to_owned(), "walkers_per_disk".to_owned()]),
            scanner_enabled: Some(true),
            ..Default::default()
        })
        .expect("checkpoint sample");
        let decoded = rmp_serde::from_slice::<ScannerNodeSample>(&encoded).expect("checkpoint round trip");
        assert_eq!(decoded.checkpoint, Some(checkpoint));
        assert_eq!(decoded.env_managed_config.expect("reported overrides"), ["speed", "walkers_per_disk"]);
        assert_eq!(decoded.scanner_enabled, Some(true));

        #[derive(Deserialize)]
        struct LegacyScannerNodeSample {
            active: bool,
            leader: bool,
            cycle: u64,
            epoch: Option<u64>,
            started_at: Option<Timestamp>,
            objects_scanned: u64,
            last_attempt: Option<ScannerAttemptSample>,
        }
        let legacy =
            rmp_serde::from_slice::<LegacyScannerNodeSample>(&encoded).expect("older peers ignore additive scanner fields");
        assert_eq!((legacy.active, legacy.leader, legacy.cycle, legacy.epoch), (true, true, 40, Some(8)));
        assert!(legacy.started_at.is_none());
        assert_eq!(legacy.objects_scanned, 0);
        assert!(legacy.last_attempt.is_none());
    }

    #[test]
    fn http_metrics_merge_preserves_outcomes_and_missing_node_support() {
        #[derive(Serialize, Deserialize, Default)]
        #[serde(default)]
        struct LegacyMetrics {
            rpc: Option<RPCMetrics>,
        }
        let old_map = rmp_serde::to_vec_named(&LegacyMetrics::default()).expect("legacy map");
        assert!(rmp_serde::from_slice::<Metrics>(&old_map).expect("new reader").http.is_none());
        let missing: Metrics = serde_json::from_str("{}").expect("old node metrics");
        assert!(missing.http.is_none());
        let mut combined = RealtimeMetrics::default();
        for (host, successes, failures) in [("node1", 99, 1), ("node2", 0, 100)] {
            let metrics = Metrics {
                http: Some(HttpMetrics {
                    collected_at: fixed_timestamp(),
                    requests: [("2xx", successes), ("5xx", failures)]
                        .into_iter()
                        .map(|(outcome, total)| HttpRequestMetric {
                            method: "PUT".into(),
                            operation: "s3:PutObject".into(),
                            outcome: outcome.into(),
                            total,
                        })
                        .collect(),
                }),
                ..Default::default()
            };
            let encoded = rmp_serde::to_vec_named(&metrics).expect("peer metric map");
            let old_reader: LegacyMetrics = rmp_serde::from_slice(&encoded).expect("old reader ignores HTTP field");
            assert!(old_reader.rpc.is_none());
            let decoded: Metrics = rmp_serde::from_slice(&encoded).expect("peer metric roundtrip");
            combined.merge(RealtimeMetrics {
                aggregated: decoded,
                by_host: HashMap::from([(host.into(), metrics)]),
                hosts: vec![host.into()],
                ..Default::default()
            });
        }
        let aggregate = combined.aggregated.http.as_ref().expect("HTTP support");
        assert_eq!(
            aggregate
                .requests
                .iter()
                .find(|s| s.outcome == "5xx")
                .expect("failures")
                .total,
            101
        );
        assert_eq!(aggregate.requests.iter().map(|s| s.total).sum::<u64>(), 200);
        assert_eq!(combined.by_host["node2"].http.as_ref().expect("node2").requests[1].total, 100);
        combined.aggregated.merge(&missing);
        assert_eq!(
            combined
                .aggregated
                .http
                .as_ref()
                .expect("supported peers remain")
                .requests
                .len(),
            2
        );
    }

    #[test]
    fn admin_metrics_timestamps_serialize_as_rfc3339_utc() {
        let timestamp = fixed_timestamp();

        let disk = serde_json::to_value(DiskMetric {
            collected_at: timestamp,
            ..Default::default()
        })
        .expect("disk metrics should serialize");
        assert_eq!(disk["collected"], "2023-11-14T22:13:20.123456Z");
        let disk: DiskMetric = serde_json::from_value(disk).expect("disk metrics should deserialize");
        assert_eq!(disk.collected_at, timestamp);

        let scanner = serde_json::to_value(ScannerMetrics {
            collected_at: timestamp,
            current_started: timestamp,
            cycles_completed_at: vec![timestamp],
            ..Default::default()
        })
        .expect("scanner metrics should serialize");
        assert_eq!(scanner["collected"], "2023-11-14T22:13:20.123456Z");
        assert_eq!(scanner["current_started"], "2023-11-14T22:13:20.123456Z");
        assert_eq!(scanner["cycle_complete_times"][0], "2023-11-14T22:13:20.123456Z");
        let scanner: ScannerMetrics = serde_json::from_value(scanner).expect("scanner metrics should deserialize");
        assert_eq!(scanner.collected_at, timestamp);
        assert_eq!(scanner.current_started, timestamp);
        assert_eq!(scanner.cycles_completed_at, vec![timestamp]);

        let rpc = serde_json::to_value(RPCMetrics {
            collected_at: timestamp,
            last_pong_time: timestamp,
            last_connect_time: timestamp,
            ..Default::default()
        })
        .expect("rpc metrics should serialize");
        assert_eq!(rpc["collectedAt"], "2023-11-14T22:13:20.123456Z");
        assert_eq!(rpc["lastPongTime"], "2023-11-14T22:13:20.123456Z");
        assert_eq!(rpc["lastConnectTime"], "2023-11-14T22:13:20.123456Z");
        let rpc: RPCMetrics = serde_json::from_value(rpc).expect("rpc metrics should deserialize");
        assert_eq!(rpc.collected_at, timestamp);
        assert_eq!(rpc.last_pong_time, timestamp);
        assert_eq!(rpc.last_connect_time, timestamp);

        let batch = serde_json::to_value(BatchJobMetrics {
            collected_at: timestamp,
            jobs: HashMap::from([(
                "job-a".to_string(),
                JobMetric {
                    job_id: "job-a".to_string(),
                    start_time: timestamp,
                    last_update: timestamp,
                    ..Default::default()
                },
            )]),
        })
        .expect("batch metrics should serialize");
        assert_eq!(batch["collected"], "2023-11-14T22:13:20.123456Z");
        assert_eq!(batch["Jobs"]["job-a"]["startTime"], "2023-11-14T22:13:20.123456Z");
        assert_eq!(batch["Jobs"]["job-a"]["lastUpdate"], "2023-11-14T22:13:20.123456Z");
        let batch: BatchJobMetrics = serde_json::from_value(batch).expect("batch metrics should deserialize");
        assert_eq!(batch.collected_at, timestamp);
        let job = batch.jobs.get("job-a").expect("job should deserialize");
        assert_eq!(job.start_time, timestamp);
        assert_eq!(job.last_update, timestamp);

        let net = serde_json::to_value(NetMetrics {
            collected_at: timestamp,
            ..Default::default()
        })
        .expect("net metrics should serialize");
        assert_eq!(net["collected"], "2023-11-14T22:13:20.123456Z");
        let net: NetMetrics = serde_json::from_value(net).expect("net metrics should deserialize");
        assert_eq!(net.collected_at, timestamp);

        let mem = serde_json::to_value(MemMetrics {
            collected_at: timestamp,
            ..Default::default()
        })
        .expect("mem metrics should serialize");
        assert_eq!(mem["collected"], "2023-11-14T22:13:20.123456Z");
        let mem: MemMetrics = serde_json::from_value(mem).expect("mem metrics should deserialize");
        assert_eq!(mem.collected_at, timestamp);

        let site_resync = serde_json::to_value(SiteResyncMetrics {
            collected_at: timestamp,
            start_time: timestamp,
            last_update: timestamp,
            ..Default::default()
        })
        .expect("site resync metrics should serialize");
        assert_eq!(site_resync["collected"], "2023-11-14T22:13:20.123456Z");
        assert_eq!(site_resync["startTime"], "2023-11-14T22:13:20.123456Z");
        assert_eq!(site_resync["lastUpdate"], "2023-11-14T22:13:20.123456Z");
        let site_resync: SiteResyncMetrics = serde_json::from_value(site_resync).expect("site resync metrics should deserialize");
        assert_eq!(site_resync.collected_at, timestamp);
        assert_eq!(site_resync.start_time, timestamp);
        assert_eq!(site_resync.last_update, timestamp);

        let os = serde_json::to_value(OsMetrics {
            collected_at: timestamp,
            ..Default::default()
        })
        .expect("os metrics should serialize");
        assert_eq!(os["collected"], "2023-11-14T22:13:20.123456Z");
        let os: OsMetrics = serde_json::from_value(os).expect("os metrics should deserialize");
        assert_eq!(os.collected_at, timestamp);
    }

    #[test]
    fn scanner_metrics_serializes_cycle_active_presence() {
        let missing_value = serde_json::to_value(ScannerMetrics::default()).expect("scanner metrics should serialize");
        assert!(missing_value.get("current_cycle_active").is_none());
        let missing: ScannerMetrics =
            serde_json::from_value(missing_value).expect("older scanner metrics without cycle-active should decode");
        assert_eq!(missing.current_cycle_active, None);

        let explicit_false_value = serde_json::to_value(ScannerMetrics {
            current_cycle_active: Some(false),
            ..Default::default()
        })
        .expect("scanner metrics with explicit cycle-active should serialize");
        assert_eq!(explicit_false_value["current_cycle_active"], serde_json::Value::Bool(false));
        let explicit_false: ScannerMetrics =
            serde_json::from_value(explicit_false_value).expect("explicit cycle-active should decode");
        assert_eq!(explicit_false.current_cycle_active, Some(false));
    }

    #[test]
    fn usage_freshness_deferred_fields_are_backward_compatible_and_merge() {
        let legacy: ScannerUsageFreshnessSnapshot = serde_json::from_value(serde_json::json!({
            "dirty_pending_buckets": 2,
            "last_usage_save_result": "success"
        }))
        .expect("legacy usage freshness should decode");
        assert!(!legacy.deferred_pending);
        assert_eq!(legacy.deferred_total, 0);
        assert_eq!(legacy.guardrail_veto_total, 0);
        assert_eq!(legacy.last_guardrail_veto_unix_secs, 0);
        assert!(legacy.last_guardrail_veto_reason.is_empty());
        assert_eq!(legacy.scope_fallback_total, 0);
        assert_eq!(legacy.last_scope_fallback_unix_secs, 0);
        assert!(legacy.last_scope_fallback_reason.is_empty());

        let mut fallbacks = ScannerUsageFreshnessSnapshot::default();
        fallbacks.merge(&ScannerUsageFreshnessSnapshot {
            scope_fallback_total: 3,
            last_scope_fallback_unix_secs: 40,
            last_scope_fallback_reason: "dirty_bucket_overflow".to_string(),
            ..Default::default()
        });
        fallbacks.merge(&ScannerUsageFreshnessSnapshot {
            scope_fallback_total: 1,
            last_scope_fallback_unix_secs: 25,
            last_scope_fallback_reason: "baseline_unavailable".to_string(),
            ..Default::default()
        });
        assert_eq!(fallbacks.scope_fallback_total, 4);
        assert_eq!(fallbacks.last_scope_fallback_unix_secs, 40);
        assert_eq!(fallbacks.last_scope_fallback_reason, "dirty_bucket_overflow");

        let mut vetoes = ScannerUsageFreshnessSnapshot::default();
        vetoes.merge(&ScannerUsageFreshnessSnapshot {
            guardrail_veto_total: 2,
            last_guardrail_veto_unix_secs: 30,
            last_guardrail_veto_reason: "publication_blocked@<local>".to_string(),
            ..Default::default()
        });
        vetoes.merge(&ScannerUsageFreshnessSnapshot {
            guardrail_veto_total: 1,
            last_guardrail_veto_unix_secs: 20,
            last_guardrail_veto_reason: "movement_generation@node-2".to_string(),
            ..Default::default()
        });
        assert_eq!(vetoes.guardrail_veto_total, 3);
        assert_eq!(vetoes.last_guardrail_veto_unix_secs, 30);
        assert_eq!(vetoes.last_guardrail_veto_reason, "publication_blocked@<local>");

        let mut merged = ScannerUsageFreshnessSnapshot::default();
        merged.merge(&ScannerUsageFreshnessSnapshot {
            deferred_pending: true,
            deferred_total: 2,
            last_deferred_unix_secs: 20,
            last_deferred_reason: "data_movement".to_string(),
            ..Default::default()
        });
        merged.merge(&ScannerUsageFreshnessSnapshot {
            deferred_total: 1,
            last_deferred_unix_secs: 10,
            last_deferred_reason: "older".to_string(),
            ..Default::default()
        });
        assert!(merged.deferred_pending);
        assert_eq!(merged.deferred_total, 3);
        assert_eq!(merged.last_deferred_unix_secs, 20);
        assert_eq!(merged.last_deferred_reason, "data_movement");

        merged.merge(&ScannerUsageFreshnessSnapshot {
            deferred_pending: false,
            last_durable_success_unix_secs: 30,
            last_publication_unix_secs: 30,
            last_publication_state: "success".to_string(),
            ..Default::default()
        });
        assert!(!merged.deferred_pending);
        assert_eq!(merged.last_durable_success_unix_secs, 30);
        assert_eq!(merged.last_publication_state, "success");
    }

    #[test]
    fn scanner_metrics_merge_prefers_an_active_first_cycle() {
        let collected_at = Timestamp::now();
        let idle_started = collected_at - SignedDuration::from_hours(1);
        let active_started = collected_at - SignedDuration::from_secs(5);
        let mut scanner = ScannerMetrics {
            collected_at,
            current_cycle: 0,
            current_cycle_active: Some(false),
            current_started: idle_started,
            ..Default::default()
        };

        scanner.merge(&ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            current_cycle: 0,
            current_cycle_active: Some(true),
            current_started: active_started,
            ..Default::default()
        });

        assert_eq!(scanner.current_cycle_active, Some(true));
        assert_eq!(scanner.current_cycle, 0);
        assert_eq!(scanner.current_started, active_started);
    }

    #[test]
    fn metrics_merge_preserves_explicit_active_first_cycle() {
        let mut aggregated = Metrics::default();
        aggregated.merge(&Metrics {
            scanner: Some(ScannerMetrics {
                current_cycle_active: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        });

        let scanner = aggregated.scanner.expect("aggregated scanner metrics");
        assert_eq!(scanner.current_cycle_active, Some(true));
        assert_eq!(scanner.current_cycle, 0);
    }

    #[test]
    fn scanner_metrics_merge_preserves_legacy_nonzero_active_signal() {
        let collected_at = Timestamp::now();
        let mut scanner = ScannerMetrics {
            collected_at,
            ..Default::default()
        };

        scanner.merge(&ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            current_cycle: 7,
            ..Default::default()
        });

        assert_eq!(scanner.current_cycle_active, Some(true));
        assert_eq!(scanner.current_cycle, 7);
    }

    #[test]
    fn metrics_merge_normalizes_first_legacy_scanner_snapshot() {
        let legacy = Metrics {
            scanner: Some(ScannerMetrics {
                current_cycle: 7,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut aggregated = Metrics::default();

        aggregated.merge(&legacy);

        let scanner = aggregated.scanner.expect("aggregated scanner metrics");
        assert_eq!(scanner.current_cycle_active, Some(true));
        assert_eq!(scanner.current_cycle, 7);
    }

    #[test]
    fn scanner_metrics_merge_preserves_explicit_inactive_nonzero_cycle() {
        let collected_at = Timestamp::now();
        let mut scanner = ScannerMetrics::default();

        scanner.merge(&ScannerMetrics {
            collected_at,
            current_cycle: 7,
            current_cycle_active: Some(false),
            ..Default::default()
        });

        assert_eq!(scanner.current_cycle_active, Some(false));
        assert_eq!(scanner.current_cycle, 7);
    }

    #[test]
    fn scanner_metrics_merge_cycle_active_is_order_independent() {
        let collected_at = Timestamp::now();
        let legacy_active = ScannerMetrics {
            collected_at,
            current_cycle: 7,
            current_started: collected_at - SignedDuration::from_secs(10),
            ..Default::default()
        };
        let explicit_idle = ScannerMetrics {
            collected_at,
            current_cycle: 0,
            current_cycle_active: Some(false),
            current_started: collected_at - SignedDuration::from_hours(1),
            ..Default::default()
        };

        let mut legacy_first = legacy_active.clone();
        legacy_first.merge(&explicit_idle);
        let mut legacy_second = explicit_idle.clone();
        legacy_second.merge(&legacy_active);
        assert_eq!(legacy_first.current_cycle_active, Some(true));
        assert_eq!(legacy_second.current_cycle_active, Some(true));
        assert_eq!(legacy_first.current_cycle, 7);
        assert_eq!(legacy_second.current_cycle, 7);

        let explicit_inactive_nonzero = ScannerMetrics {
            collected_at,
            current_cycle: 7,
            current_cycle_active: Some(false),
            ..Default::default()
        };
        let mut inactive_first = explicit_inactive_nonzero.clone();
        inactive_first.merge(&explicit_idle);
        let mut inactive_second = explicit_idle;
        inactive_second.merge(&explicit_inactive_nonzero);
        assert_eq!(inactive_first.current_cycle_active, Some(false));
        assert_eq!(inactive_second.current_cycle_active, Some(false));
        assert_eq!(inactive_first.current_cycle, 7);
        assert_eq!(inactive_second.current_cycle, 7);
    }

    #[test]
    fn scanner_metrics_merge_cycle_authority_is_order_independent() {
        let collected_at = Timestamp::now();
        let completion = collected_at - SignedDuration::from_mins(1);
        let earlier_active = ScannerMetrics {
            collected_at,
            current_cycle: 7,
            current_cycle_active: Some(true),
            current_started: collected_at - SignedDuration::from_secs(10),
            cycles_completed_at: vec![completion],
            ..Default::default()
        };
        let later_active = ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            current_cycle: 7,
            current_cycle_active: Some(true),
            current_started: collected_at - SignedDuration::from_secs(5),
            cycles_completed_at: vec![completion],
            ..Default::default()
        };

        let mut earlier_first = earlier_active.clone();
        earlier_first.merge(&later_active);
        let mut later_first = later_active.clone();
        later_first.merge(&earlier_active);

        assert_eq!(earlier_first.current_started, later_active.current_started);
        assert_eq!(later_first.current_started, later_active.current_started);
        assert_eq!(earlier_first.cycles_completed_at, later_active.cycles_completed_at);
        assert_eq!(later_first.cycles_completed_at, later_active.cycles_completed_at);

        let stale_idle = ScannerMetrics {
            collected_at,
            current_cycle_active: Some(false),
            current_started: collected_at - SignedDuration::from_hours(1),
            ..Default::default()
        };
        let completed_idle = ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            current_cycle_active: Some(false),
            current_started: collected_at - SignedDuration::from_secs(5),
            cycles_completed_at: vec![completion],
            ..Default::default()
        };

        let mut stale_first = stale_idle.clone();
        stale_first.merge(&completed_idle);
        let mut completed_first = completed_idle.clone();
        completed_first.merge(&stale_idle);

        assert_eq!(stale_first.current_started, completed_idle.current_started);
        assert_eq!(completed_first.current_started, completed_idle.current_started);
        assert_eq!(stale_first.cycles_completed_at, completed_idle.cycles_completed_at);
        assert_eq!(completed_first.cycles_completed_at, completed_idle.cycles_completed_at);
    }

    #[test]
    fn scanner_metrics_merge_cycle_authority_is_associative() {
        let collected_at = Timestamp::now();
        let older_completion = collected_at - SignedDuration::from_mins(3);
        let last_completion = collected_at - SignedDuration::from_mins(1);
        let cycle_seven = ScannerMetrics {
            collected_at,
            current_cycle: 7,
            current_cycle_active: Some(true),
            current_started: collected_at - SignedDuration::from_secs(10),
            cycles_completed_at: vec![older_completion, last_completion],
            ..Default::default()
        };
        let cycle_eight = ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            current_cycle: 8,
            current_cycle_active: Some(true),
            current_started: collected_at - SignedDuration::from_secs(5),
            cycles_completed_at: vec![last_completion],
            ..Default::default()
        };
        let newer_idle = ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_hours(1),
            current_cycle_active: Some(false),
            current_started: collected_at - SignedDuration::from_hours(1),
            ..Default::default()
        };

        let mut left_associative = cycle_seven.clone();
        left_associative.merge(&cycle_eight);
        left_associative.merge(&newer_idle);

        let mut right_group = cycle_eight.clone();
        right_group.merge(&newer_idle);
        let mut right_associative = cycle_seven.clone();
        right_associative.merge(&right_group);

        assert_eq!(left_associative.current_cycle, 8);
        assert_eq!(right_associative.current_cycle, 8);
        assert_eq!(left_associative.current_started, cycle_eight.current_started);
        assert_eq!(right_associative.current_started, cycle_eight.current_started);
        assert_eq!(left_associative.cycles_completed_at, cycle_eight.cycles_completed_at);
        assert_eq!(right_associative.cycles_completed_at, cycle_eight.cycles_completed_at);

        for order in [
            [&cycle_seven, &cycle_eight, &newer_idle],
            [&cycle_seven, &newer_idle, &cycle_eight],
            [&cycle_eight, &cycle_seven, &newer_idle],
            [&cycle_eight, &newer_idle, &cycle_seven],
            [&newer_idle, &cycle_seven, &cycle_eight],
            [&newer_idle, &cycle_eight, &cycle_seven],
        ] {
            let mut merged = ScannerMetrics::default();
            for scanner in order {
                merged.merge(scanner);
            }
            assert_eq!(merged.current_cycle_active, Some(true));
            assert_eq!(merged.current_cycle, 8);
            assert_eq!(merged.current_started, cycle_eight.current_started);
            assert_eq!(merged.cycles_completed_at, cycle_eight.cycles_completed_at);
        }
    }

    #[test]
    fn scanner_metrics_merge_aggregates_partial_cycles_by_source() {
        let collected_at = Timestamp::now();
        let mut scanner = ScannerMetrics {
            collected_at,
            last_cycle_partial_source: "usage".to_string(),
            last_cycle_partial_source_code: 1,
            pacing_pressure: ScannerPacingPressureSnapshot {
                primary_pressure: "cycle_budget".to_string(),
                current_active_scans: 1,
                last_cycle_budget_limited: true,
                last_cycle_pause_observed: true,
                last_cycle_throttle_sleep_ratio: 0.1,
                last_cycle_yield_ratio: 0.2,
                last_cycle_total_pause_ratio: 0.3,
                ..Default::default()
            },
            partial_cycles_by_source: vec![ScannerSourceCycleSnapshot {
                source: "usage".to_string(),
                cycles: 1,
            }],
            ..Default::default()
        };

        scanner.merge(&ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            last_cycle_partial_source: "lifecycle".to_string(),
            last_cycle_partial_source_code: 2,
            last_cycle_partial_stage: Some("object_budget".into()),
            pacing_pressure: ScannerPacingPressureSnapshot {
                primary_pressure: "queued_scans".to_string(),
                current_queued_scans: 4,
                current_active_scans: 2,
                last_cycle_throttle_sleep_ratio: 0.4,
                last_cycle_yield_ratio: 0.1,
                last_cycle_total_pause_ratio: 0.5,
                ..Default::default()
            },
            partial_cycles_by_source: vec![
                ScannerSourceCycleSnapshot {
                    source: "usage".to_string(),
                    cycles: 2,
                },
                ScannerSourceCycleSnapshot {
                    source: "lifecycle".to_string(),
                    cycles: 1,
                },
            ],
            ..Default::default()
        });

        assert_eq!(scanner.last_cycle_partial_source, "lifecycle");
        assert_eq!(scanner.last_cycle_partial_source_code, 2);
        assert_eq!(scanner.last_cycle_partial_stage.as_deref(), Some("object_budget"));
        assert_eq!(scanner.pacing_pressure.primary_pressure, "queued_scans");
        assert_eq!(scanner.pacing_pressure.current_queued_scans, 4);
        assert_eq!(scanner.pacing_pressure.current_active_scans, 3);
        assert!(scanner.pacing_pressure.last_cycle_budget_limited);
        assert!(scanner.pacing_pressure.last_cycle_pause_observed);
        assert_eq!(scanner.pacing_pressure.last_cycle_throttle_sleep_ratio, 0.4);
        assert_eq!(scanner.pacing_pressure.last_cycle_yield_ratio, 0.2);
        assert_eq!(scanner.pacing_pressure.last_cycle_total_pause_ratio, 0.5);
        assert_eq!(
            scanner.partial_cycles_by_source,
            vec![
                ScannerSourceCycleSnapshot {
                    source: "lifecycle".to_string(),
                    cycles: 1,
                },
                ScannerSourceCycleSnapshot {
                    source: "usage".to_string(),
                    cycles: 3,
                },
            ]
        );

        let mut enum_order = ScannerMetrics {
            collected_at,
            partial_cycles_by_source: vec![
                ScannerSourceCycleSnapshot {
                    source: "usage".to_string(),
                    cycles: 2,
                },
                ScannerSourceCycleSnapshot {
                    source: "lifecycle".to_string(),
                    cycles: 1,
                },
            ],
            ..Default::default()
        };
        enum_order.merge(&ScannerMetrics::default());
        assert_eq!(
            enum_order.partial_cycles_by_source,
            vec![
                ScannerSourceCycleSnapshot {
                    source: "lifecycle".to_string(),
                    cycles: 1,
                },
                ScannerSourceCycleSnapshot {
                    source: "usage".to_string(),
                    cycles: 2,
                },
            ]
        );
    }

    #[test]
    fn issue_9629_merge_preserves_leader_last_cycle_over_newer_follower_unknown() {
        let collected_at = Timestamp::now();
        let mut leader = ScannerMetrics {
            collected_at,
            current_cycle: 1623,
            last_cycle_result: "partial".to_string(),
            last_cycle_result_code: 3,
            last_cycle_partial_reason: "runtime".to_string(),
            last_cycle_partial_reason_code: 1,
            last_cycle_partial_source: "usage".to_string(),
            last_cycle_partial_source_code: 1,
            last_cycle_partial_stage: Some("runtime_budget".to_string()),
            last_cycle_duration_seconds: 120.0,
            ..Default::default()
        };
        let follower = ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(2),
            current_cycle: 0,
            last_cycle_result: "unknown".to_string(),
            last_cycle_result_code: 0,
            last_cycle_partial_reason: "unknown".to_string(),
            last_cycle_partial_reason_code: 0,
            last_cycle_partial_source: "unknown".to_string(),
            last_cycle_partial_source_code: 0,
            last_cycle_partial_stage: None,
            last_cycle_duration_seconds: 0.0,
            ..Default::default()
        };

        leader.merge(&follower);
        assert_eq!(leader.last_cycle_result, "partial");
        assert_eq!(leader.last_cycle_result_code, 3);
        assert_eq!(leader.last_cycle_partial_reason, "runtime");
        assert_eq!(leader.last_cycle_partial_reason_code, 1);
        assert_eq!(leader.last_cycle_partial_source, "usage");
        assert_eq!(leader.last_cycle_partial_source_code, 1);
        assert_eq!(leader.last_cycle_partial_stage.as_deref(), Some("runtime_budget"));
        assert_eq!(leader.last_cycle_duration_seconds, 120.0);
    }

    #[test]
    fn scanner_metrics_merge_preserves_pause_pressure_without_duration() {
        let collected_at = Timestamp::now();
        let mut scanner = ScannerMetrics {
            collected_at,
            pacing_pressure: ScannerPacingPressureSnapshot {
                primary_pressure: "throttle_pause".to_string(),
                ..Default::default()
            },
            ..Default::default()
        };

        scanner.merge(&ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            pacing_pressure: ScannerPacingPressureSnapshot::default(),
            ..Default::default()
        });

        assert_eq!(scanner.pacing_pressure.primary_pressure, "throttle_pause");
        assert!(scanner.pacing_pressure.last_cycle_pause_observed);
        assert_eq!(scanner.pacing_pressure.last_cycle_total_pause_ratio, 0.0);
    }

    #[test]
    fn scanner_metrics_deserializes_missing_primary_pressure_as_none() {
        let pacing_pressure: ScannerPacingPressureSnapshot = serde_json::from_str(
            r#"{
                "current_active_scans": 1
            }"#,
        )
        .expect("deserialize partial scanner pacing pressure");

        assert_eq!(pacing_pressure.primary_pressure, "none");
        assert_eq!(pacing_pressure.current_active_scans, 1);
    }

    #[test]
    fn scanner_metrics_merge_aggregates_lifecycle_transition_status() {
        let collected_at = Timestamp::now();
        let mut scanner = ScannerMetrics {
            collected_at,
            current_cycle_lifecycle_expiry_actions: 2,
            current_cycle_lifecycle_transition_actions: 3,
            last_cycle_lifecycle_expiry_actions: 5,
            last_cycle_lifecycle_transition_actions: 7,
            lifecycle_expiry: ScannerLifecycleExpirySnapshot {
                current_queue_capacity: 8,
                current_queued: 2,
                current_active: 1,
                current_workers: 2,
                queue_missed: 3,
                scanner_queued: 5,
                scanner_missed: 2,
                scanner_blocked: 4,
                scanner_not_enqueued: 1,
                delete_failed: 1,
            },
            lifecycle_transition: ScannerLifecycleTransitionSnapshot {
                current_queue_capacity: 8,
                current_queued: 2,
                current_active: 1,
                current_workers: 2,
                queue_full: 3,
                queue_send_timeout: 1,
                compensation_scheduled: 1,
                compensation_pending: 2,
                compensation_running: 1,
                scanner_queued: 5,
                scanner_missed: 2,
                completed: 7,
                failed: 1,
            },
            ..Default::default()
        };

        scanner.merge(&ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            current_cycle_lifecycle_expiry_actions: 11,
            current_cycle_lifecycle_transition_actions: 13,
            last_cycle_lifecycle_expiry_actions: 17,
            last_cycle_lifecycle_transition_actions: 19,
            lifecycle_expiry: ScannerLifecycleExpirySnapshot {
                current_queue_capacity: 4,
                current_queued: 3,
                current_active: 2,
                current_workers: 1,
                queue_missed: 2,
                scanner_queued: 6,
                scanner_missed: 4,
                scanner_blocked: 7,
                scanner_not_enqueued: 5,
                delete_failed: 2,
            },
            lifecycle_transition: ScannerLifecycleTransitionSnapshot {
                current_queue_capacity: 4,
                current_queued: 3,
                current_active: 2,
                current_workers: 1,
                queue_full: 2,
                queue_send_timeout: 3,
                compensation_scheduled: 4,
                compensation_pending: 3,
                compensation_running: 0,
                scanner_queued: 6,
                scanner_missed: 4,
                completed: 8,
                failed: 2,
            },
            ..Default::default()
        });

        assert_eq!(scanner.lifecycle_expiry.current_queue_capacity, 12);
        assert_eq!(scanner.lifecycle_expiry.current_queued, 5);
        assert_eq!(scanner.lifecycle_expiry.current_active, 3);
        assert_eq!(scanner.lifecycle_expiry.current_workers, 3);
        assert_eq!(scanner.lifecycle_expiry.queue_missed, 5);
        assert_eq!(scanner.lifecycle_expiry.scanner_queued, 11);
        assert_eq!(scanner.lifecycle_expiry.scanner_missed, 6);
        assert_eq!(scanner.lifecycle_expiry.scanner_blocked, 11);
        assert_eq!(scanner.lifecycle_expiry.scanner_not_enqueued, 6);
        assert_eq!(scanner.lifecycle_expiry.delete_failed, 3);
        assert_eq!(scanner.lifecycle_transition.current_queue_capacity, 12);
        assert_eq!(scanner.lifecycle_transition.current_queued, 5);
        assert_eq!(scanner.lifecycle_transition.current_active, 3);
        assert_eq!(scanner.lifecycle_transition.current_workers, 3);
        assert_eq!(scanner.lifecycle_transition.queue_full, 5);
        assert_eq!(scanner.lifecycle_transition.queue_send_timeout, 4);
        assert_eq!(scanner.lifecycle_transition.compensation_scheduled, 5);
        assert_eq!(scanner.lifecycle_transition.compensation_pending, 5);
        assert_eq!(scanner.lifecycle_transition.compensation_running, 1);
        assert_eq!(scanner.lifecycle_transition.scanner_queued, 11);
        assert_eq!(scanner.lifecycle_transition.scanner_missed, 6);
        assert_eq!(scanner.lifecycle_transition.completed, 15);
        assert_eq!(scanner.lifecycle_transition.failed, 3);
        assert_eq!(scanner.current_cycle_lifecycle_expiry_actions, 13);
        assert_eq!(scanner.current_cycle_lifecycle_transition_actions, 16);
        assert_eq!(scanner.last_cycle_lifecycle_expiry_actions, 22);
        assert_eq!(scanner.last_cycle_lifecycle_transition_actions, 26);
    }

    #[test]
    fn scanner_metrics_merge_aggregates_maintenance_control_status() {
        let collected_at = Timestamp::now();
        let mut scanner = ScannerMetrics {
            collected_at,
            maintenance_control: ScannerMaintenanceControlSnapshot {
                primary_control: "active_source".to_string(),
                sources: vec![ScannerMaintenanceSourceSnapshot {
                    source: "usage".to_string(),
                    state: "active".to_string(),
                    reason: "active_work".to_string(),
                    backlog: 1,
                    current_checked: 2,
                    current_queued: 0,
                    current_missed: 0,
                    lifetime_missed: 0,
                    partial_cycles: 0,
                }],
            },
            ..Default::default()
        };

        scanner.merge(&ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            maintenance_control: ScannerMaintenanceControlSnapshot {
                primary_control: "blocked_source".to_string(),
                sources: vec![
                    ScannerMaintenanceSourceSnapshot {
                        source: "usage".to_string(),
                        state: "deferred".to_string(),
                        reason: "partial_cycle".to_string(),
                        backlog: 3,
                        current_checked: 5,
                        current_queued: 1,
                        current_missed: 0,
                        lifetime_missed: 0,
                        partial_cycles: 2,
                    },
                    ScannerMaintenanceSourceSnapshot {
                        source: "lifecycle".to_string(),
                        state: "blocked".to_string(),
                        reason: "missed_work".to_string(),
                        backlog: 4,
                        current_checked: 0,
                        current_queued: 0,
                        current_missed: 4,
                        lifetime_missed: 9,
                        partial_cycles: 1,
                    },
                ],
            },
            ..Default::default()
        });

        assert_eq!(scanner.maintenance_control.primary_control, "blocked_source");
        let lifecycle = scanner
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == "lifecycle")
            .expect("lifecycle maintenance control should be present");
        assert_eq!(lifecycle.state, "blocked");
        assert_eq!(lifecycle.reason, "missed_work");
        assert_eq!(lifecycle.backlog, 4);
        assert_eq!(lifecycle.current_missed, 4);
        assert_eq!(lifecycle.lifetime_missed, 9);

        let usage = scanner
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == "usage")
            .expect("usage maintenance control should be present");
        assert_eq!(usage.state, "deferred");
        assert_eq!(usage.reason, "partial_cycle");
        assert_eq!(usage.backlog, 4);
        assert_eq!(usage.current_checked, 7);
        assert_eq!(usage.current_queued, 1);
        assert_eq!(usage.partial_cycles, 2);
    }

    #[test]
    fn scanner_metrics_merge_aggregates_replication_repair_status() {
        let collected_at = Timestamp::now();
        let mut scanner = ScannerMetrics {
            collected_at,
            replication_repair: vec![ScannerReplicationRepairSnapshot {
                source: "bucket_replication".to_string(),
                kind: "object".to_string(),
                scanner_role: "repair_admission".to_string(),
                execution_owner: "bucket_replication_queue".to_string(),
                queued: 2,
                ..Default::default()
            }],
            ..Default::default()
        };

        scanner.merge(&ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            replication_repair: vec![
                ScannerReplicationRepairSnapshot {
                    source: "bucket_replication".to_string(),
                    kind: "object".to_string(),
                    scanner_role: "repair_admission".to_string(),
                    execution_owner: "bucket_replication_queue".to_string(),
                    missed: 3,
                    ..Default::default()
                },
                ScannerReplicationRepairSnapshot {
                    source: "bucket_replication".to_string(),
                    kind: "delete_marker".to_string(),
                    scanner_role: "repair_admission".to_string(),
                    execution_owner: "bucket_replication_queue".to_string(),
                    skipped: 4,
                    ..Default::default()
                },
                ScannerReplicationRepairSnapshot {
                    source: "site_replication".to_string(),
                    kind: "active_resync".to_string(),
                    scanner_role: "boundary_signal".to_string(),
                    execution_owner: "site_replication_runtime".to_string(),
                    queued: 5,
                    ..Default::default()
                },
            ],
            ..Default::default()
        });

        let object = scanner
            .replication_repair
            .iter()
            .find(|repair| repair.source == "bucket_replication" && repair.kind == "object")
            .expect("bucket object repair snapshot should be merged");
        assert_eq!(object.scanner_role, "repair_admission");
        assert_eq!(object.execution_owner, "bucket_replication_queue");
        assert_eq!(object.queued, 2);
        assert_eq!(object.missed, 3);

        let delete_marker = scanner
            .replication_repair
            .iter()
            .find(|repair| repair.source == "bucket_replication" && repair.kind == "delete_marker")
            .expect("bucket delete-marker repair snapshot should be merged");
        assert_eq!(delete_marker.scanner_role, "repair_admission");
        assert_eq!(delete_marker.execution_owner, "bucket_replication_queue");
        assert_eq!(delete_marker.skipped, 4);

        let site_resync = scanner
            .replication_repair
            .iter()
            .find(|repair| repair.source == "site_replication" && repair.kind == "active_resync")
            .expect("site active resync snapshot should remain separate");
        assert_eq!(site_resync.scanner_role, "boundary_signal");
        assert_eq!(site_resync.execution_owner, "site_replication_runtime");
        assert_eq!(site_resync.queued, 5);
    }

    #[test]
    fn scanner_metrics_merge_preserves_replication_repair_metadata_from_newer_nodes() {
        let collected_at = Timestamp::now();
        let mut scanner = ScannerMetrics {
            collected_at,
            replication_repair: vec![ScannerReplicationRepairSnapshot {
                source: "bucket_replication".to_string(),
                kind: "object".to_string(),
                checked: 2,
                ..Default::default()
            }],
            current_cycle_replication_repair: vec![ScannerReplicationRepairSnapshot {
                source: "bucket_replication".to_string(),
                kind: "delete_marker".to_string(),
                queued: 3,
                ..Default::default()
            }],
            last_cycle_replication_repair: vec![ScannerReplicationRepairSnapshot {
                source: "site_replication".to_string(),
                kind: "active_resync".to_string(),
                missed: 4,
                ..Default::default()
            }],
            ..Default::default()
        };

        scanner.merge(&ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            replication_repair: vec![ScannerReplicationRepairSnapshot {
                source: "bucket_replication".to_string(),
                kind: "object".to_string(),
                scanner_role: "repair_admission".to_string(),
                execution_owner: "bucket_replication_queue".to_string(),
                checked: 5,
                ..Default::default()
            }],
            current_cycle_replication_repair: vec![ScannerReplicationRepairSnapshot {
                source: "bucket_replication".to_string(),
                kind: "delete_marker".to_string(),
                scanner_role: "repair_admission".to_string(),
                execution_owner: "bucket_replication_queue".to_string(),
                queued: 7,
                ..Default::default()
            }],
            last_cycle_replication_repair: vec![ScannerReplicationRepairSnapshot {
                source: "site_replication".to_string(),
                kind: "active_resync".to_string(),
                scanner_role: "boundary_signal".to_string(),
                execution_owner: "site_replication_runtime".to_string(),
                missed: 11,
                ..Default::default()
            }],
            ..Default::default()
        });

        let object = scanner
            .replication_repair
            .iter()
            .find(|repair| repair.source == "bucket_replication" && repair.kind == "object")
            .expect("mixed-version object repair snapshot should be merged");
        assert_eq!(object.scanner_role, "repair_admission");
        assert_eq!(object.execution_owner, "bucket_replication_queue");
        assert_eq!(object.checked, 7);

        let delete_marker = scanner
            .current_cycle_replication_repair
            .iter()
            .find(|repair| repair.source == "bucket_replication" && repair.kind == "delete_marker")
            .expect("mixed-version current-cycle repair snapshot should be merged");
        assert_eq!(delete_marker.scanner_role, "repair_admission");
        assert_eq!(delete_marker.execution_owner, "bucket_replication_queue");
        assert_eq!(delete_marker.queued, 10);

        let active_resync = scanner
            .last_cycle_replication_repair
            .iter()
            .find(|repair| repair.source == "site_replication" && repair.kind == "active_resync")
            .expect("mixed-version last-cycle repair snapshot should be merged");
        assert_eq!(active_resync.scanner_role, "boundary_signal");
        assert_eq!(active_resync.execution_owner, "site_replication_runtime");
        assert_eq!(active_resync.missed, 15);
    }

    #[test]
    fn scanner_metrics_merge_preserves_distributed_status_fields() {
        let collected_at = Timestamp::now();
        let mut scanner = ScannerMetrics {
            collected_at,
            active_scan_paths: 1,
            oldest_active_path_age_seconds: 15,
            active_paths: vec!["node-a/disk-a/bucket-a".to_string()],
            current_set_scan_concurrency_limit: 1,
            current_set_scans_queued: 2,
            current_set_scans_active: 3,
            current_disk_scan_concurrency_limit: 4,
            current_disk_bucket_scans_queued: 5,
            current_disk_bucket_scans_active: 6,
            current_cycle_objects_scanned: 7,
            current_cycle_directories_scanned: 8,
            current_cycle_bucket_drive_scans: 9,
            current_cycle_bucket_drive_failures: 1,
            current_cycle_yield_events: 2,
            current_cycle_yield_duration_seconds: 0.5,
            current_cycle_throttle_sleep_events: 3,
            current_cycle_throttle_sleep_duration_seconds: 1.5,
            current_cycle_ilm_actions: 4,
            current_cycle_heal_objects: 5,
            current_cycle_replication_checks: 6,
            current_cycle_usage_saves: 7,
            last_cycle_objects_scanned: 8,
            last_cycle_directories_scanned: 9,
            last_cycle_bucket_drive_scans: 10,
            last_cycle_bucket_drive_failures: 2,
            last_cycle_yield_events: 3,
            last_cycle_yield_duration_seconds: 0.75,
            last_cycle_throttle_sleep_events: 4,
            last_cycle_throttle_sleep_duration_seconds: 1.75,
            last_cycle_ilm_actions: 5,
            last_cycle_heal_objects: 6,
            last_cycle_replication_checks: 7,
            last_cycle_usage_saves: 8,
            failed_cycles: 1,
            superseded_cycles: 2,
            partial_cycles_unknown: 2,
            partial_cycles_runtime: 3,
            partial_cycles_objects: 4,
            partial_cycles_directories: 5,
            partial_cycles_cache_cycle_ahead: 1,
            partial_cycles_activity_unverified: 2,
            partial_cycles_incomplete_coverage: 3,
            partial_cycles_cancelled: 4,
            scan_checkpoint: Some(ScannerCheckpointReport {
                version: 1,
                resume_after: "bucket-a/prefix-a".to_string(),
                reason: "directories".to_string(),
                last_event: "used".to_string(),
            }),
            scan_checkpoint_used: 1,
            scan_checkpoint_cleared: 2,
            scan_checkpoint_ignored: 3,
            scan_checkpoint_stale: 4,
            source_work: vec![ScannerSourceWorkSnapshot {
                source: "usage".to_string(),
                checked: 10,
                executed: 1,
                ..Default::default()
            }],
            current_cycle_source_work: vec![ScannerSourceWorkSnapshot {
                source: "lifecycle".to_string(),
                queued: 2,
                missed: 1,
                ..Default::default()
            }],
            last_cycle_source_work: vec![ScannerSourceWorkSnapshot {
                source: "heal".to_string(),
                skipped: 3,
                ..Default::default()
            }],
            partial_cycles: 6,
            ..Default::default()
        };

        scanner.merge(&ScannerMetrics {
            collected_at: collected_at + SignedDuration::from_secs(1),
            active_scan_paths: 2,
            oldest_active_path_age_seconds: 45,
            active_paths: vec!["node-b/disk-b/bucket-b".to_string()],
            current_set_scan_concurrency_limit: 10,
            current_set_scans_queued: 20,
            current_set_scans_active: 30,
            current_disk_scan_concurrency_limit: 40,
            current_disk_bucket_scans_queued: 50,
            current_disk_bucket_scans_active: 60,
            current_cycle_objects_scanned: 70,
            current_cycle_directories_scanned: 80,
            current_cycle_bucket_drive_scans: 90,
            current_cycle_bucket_drive_failures: 10,
            current_cycle_yield_events: 20,
            current_cycle_yield_duration_seconds: 2.5,
            current_cycle_throttle_sleep_events: 30,
            current_cycle_throttle_sleep_duration_seconds: 3.5,
            current_cycle_ilm_actions: 40,
            current_cycle_heal_objects: 50,
            current_cycle_replication_checks: 60,
            current_cycle_usage_saves: 70,
            last_cycle_objects_scanned: 80,
            last_cycle_directories_scanned: 90,
            last_cycle_bucket_drive_scans: 100,
            last_cycle_bucket_drive_failures: 20,
            last_cycle_yield_events: 30,
            last_cycle_yield_duration_seconds: 2.75,
            last_cycle_throttle_sleep_events: 40,
            last_cycle_throttle_sleep_duration_seconds: 3.75,
            last_cycle_ilm_actions: 50,
            last_cycle_heal_objects: 60,
            last_cycle_replication_checks: 70,
            last_cycle_usage_saves: 80,
            failed_cycles: 10,
            superseded_cycles: 20,
            partial_cycles_unknown: 20,
            partial_cycles_runtime: 30,
            partial_cycles_objects: 40,
            partial_cycles_directories: 50,
            partial_cycles_cache_cycle_ahead: 10,
            partial_cycles_activity_unverified: 20,
            partial_cycles_incomplete_coverage: 30,
            partial_cycles_cancelled: 40,
            scan_checkpoint: Some(ScannerCheckpointReport {
                version: 1,
                resume_after: "bucket-b/prefix-b".to_string(),
                reason: "objects".to_string(),
                last_event: "set".to_string(),
            }),
            scan_checkpoint_used: 10,
            scan_checkpoint_cleared: 20,
            scan_checkpoint_ignored: 30,
            scan_checkpoint_stale: 40,
            source_work: vec![
                ScannerSourceWorkSnapshot {
                    source: "usage".to_string(),
                    checked: 5,
                    executed: 2,
                    ..Default::default()
                },
                ScannerSourceWorkSnapshot {
                    source: "replication".to_string(),
                    queued: 7,
                    missed: 2,
                    ..Default::default()
                },
            ],
            current_cycle_source_work: vec![ScannerSourceWorkSnapshot {
                source: "lifecycle".to_string(),
                queued: 3,
                missed: 4,
                ..Default::default()
            }],
            last_cycle_source_work: vec![ScannerSourceWorkSnapshot {
                source: "heal".to_string(),
                skipped: 4,
                missed: 5,
                ..Default::default()
            }],
            partial_cycles: 60,
            ..Default::default()
        });

        assert_eq!(scanner.active_scan_paths, 3);
        assert_eq!(scanner.oldest_active_path_age_seconds, 45);
        assert_eq!(
            scanner.active_paths,
            vec!["node-a/disk-a/bucket-a".to_string(), "node-b/disk-b/bucket-b".to_string()]
        );
        assert_eq!(scanner.current_set_scan_concurrency_limit, 11);
        assert_eq!(scanner.current_set_scans_queued, 22);
        assert_eq!(scanner.current_set_scans_active, 33);
        assert_eq!(scanner.current_disk_scan_concurrency_limit, 44);
        assert_eq!(scanner.current_disk_bucket_scans_queued, 55);
        assert_eq!(scanner.current_disk_bucket_scans_active, 66);
        assert_eq!(scanner.current_cycle_objects_scanned, 77);
        assert_eq!(scanner.current_cycle_directories_scanned, 88);
        assert_eq!(scanner.current_cycle_bucket_drive_scans, 99);
        assert_eq!(scanner.current_cycle_bucket_drive_failures, 11);
        assert_eq!(scanner.current_cycle_yield_events, 22);
        assert_eq!(scanner.current_cycle_yield_duration_seconds, 3.0);
        assert_eq!(scanner.current_cycle_throttle_sleep_events, 33);
        assert_eq!(scanner.current_cycle_throttle_sleep_duration_seconds, 5.0);
        assert_eq!(scanner.current_cycle_ilm_actions, 44);
        assert_eq!(scanner.current_cycle_heal_objects, 55);
        assert_eq!(scanner.current_cycle_replication_checks, 66);
        assert_eq!(scanner.current_cycle_usage_saves, 77);
        assert_eq!(scanner.last_cycle_objects_scanned, 88);
        assert_eq!(scanner.last_cycle_directories_scanned, 99);
        assert_eq!(scanner.last_cycle_bucket_drive_scans, 110);
        assert_eq!(scanner.last_cycle_bucket_drive_failures, 22);
        assert_eq!(scanner.last_cycle_yield_events, 33);
        assert_eq!(scanner.last_cycle_yield_duration_seconds, 3.5);
        assert_eq!(scanner.last_cycle_throttle_sleep_events, 44);
        assert_eq!(scanner.last_cycle_throttle_sleep_duration_seconds, 5.5);
        assert_eq!(scanner.last_cycle_ilm_actions, 55);
        assert_eq!(scanner.last_cycle_heal_objects, 66);
        assert_eq!(scanner.last_cycle_replication_checks, 77);
        assert_eq!(scanner.last_cycle_usage_saves, 88);
        assert_eq!(scanner.failed_cycles, 11);
        assert_eq!(scanner.superseded_cycles, 22);
        assert_eq!(scanner.partial_cycles_unknown, 22);
        assert_eq!(scanner.partial_cycles_runtime, 33);
        assert_eq!(scanner.partial_cycles_objects, 44);
        assert_eq!(scanner.partial_cycles_directories, 55);
        assert_eq!(scanner.partial_cycles_cache_cycle_ahead, 11);
        assert_eq!(scanner.partial_cycles_activity_unverified, 22);
        assert_eq!(scanner.partial_cycles_incomplete_coverage, 33);
        assert_eq!(scanner.partial_cycles_cancelled, 44);
        let checkpoint = scanner.scan_checkpoint.expect("newest checkpoint should be preserved");
        assert_eq!(checkpoint.resume_after, "bucket-b/prefix-b");
        assert_eq!(scanner.scan_checkpoint_used, 11);
        assert_eq!(scanner.scan_checkpoint_cleared, 22);
        assert_eq!(scanner.scan_checkpoint_ignored, 33);
        assert_eq!(scanner.scan_checkpoint_stale, 44);
        assert_eq!(scanner.partial_cycles, 66);

        let usage = scanner
            .source_work
            .iter()
            .find(|work| work.source == "usage")
            .expect("usage work should be merged");
        assert_eq!(usage.checked, 15);
        assert_eq!(usage.executed, 3);
        let replication = scanner
            .source_work
            .iter()
            .find(|work| work.source == "replication")
            .expect("replication work should be preserved");
        assert_eq!(replication.queued, 7);
        assert_eq!(replication.missed, 2);
        let lifecycle = scanner
            .current_cycle_source_work
            .iter()
            .find(|work| work.source == "lifecycle")
            .expect("current cycle lifecycle work should be merged");
        assert_eq!(lifecycle.queued, 5);
        assert_eq!(lifecycle.missed, 5);
        let heal = scanner
            .last_cycle_source_work
            .iter()
            .find(|work| work.source == "heal")
            .expect("last cycle heal work should be merged");
        assert_eq!(heal.skipped, 7);
        assert_eq!(heal.missed, 5);
    }
}
