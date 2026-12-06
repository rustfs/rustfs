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

//! Split stage, rejection-reason, post-admission failure, and completed-byte
//! accounting across Large `PutObject`, `UploadPart`, `UploadPartCopy`, and
//! `CompleteMultipartUpload`.
//!
//! Each operation has distinct admission and lock ordering:
//! - `PutObjectLarge`: bounded wait queue ahead of body ingest (`5s` default wait).
//! - `UploadPart`: bounded multipart wait queue ahead of body ingest (`10s` default wait).
//! - `UploadPartCopy`: bounded pre-lock permit reservation ahead of bucket fences
//!   and source namespace read locks (`5s` default wait), with in-lock source
//!   version, range, and precondition revalidation.
//! - `CompleteMultipartUpload`: enters the commit pipeline directly under
//!   lifecycle -> metadata -> object namespace -> upload lock order.
//!
//! Every admitted request is tracked by a RAII [`ForegroundWriteStageGuard`] so
//! raw counts reconcile across `(op, node, stage, outcome)`:
//! `admitted == completed_ok + post_admission_shard_io_error + commit_quorum_insufficient
//!            + transport_error + client_or_other_error + cancelled + in_flight`.

use crate::internode_metrics::current_server_label;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, Ordering};

pub const FOREGROUND_WRITE_STAGE_TOTAL_METRIC: &str = "rustfs_foreground_write_stage_total";
pub const FOREGROUND_WRITE_COMPLETED_BYTES_TOTAL_METRIC: &str = "rustfs_foreground_write_completed_bytes_total";

/// Bounded foreground write / multipart operations tracked separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ForegroundWriteOp {
    PutObjectLarge,
    UploadPart,
    UploadPartCopy,
    CompleteMultipartUpload,
}

impl ForegroundWriteOp {
    pub const ALL: [Self; 4] = [
        Self::PutObjectLarge,
        Self::UploadPart,
        Self::UploadPartCopy,
        Self::CompleteMultipartUpload,
    ];

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PutObjectLarge => "put_object_large",
            Self::UploadPart => "upload_part",
            Self::UploadPartCopy => "upload_part_copy",
            Self::CompleteMultipartUpload => "complete_multipart_upload",
        }
    }

    #[inline]
    pub const fn index(self) -> usize {
        match self {
            Self::PutObjectLarge => 0,
            Self::UploadPart => 1,
            Self::UploadPartCopy => 2,
            Self::CompleteMultipartUpload => 3,
        }
    }
}

/// Bounded stage and outcome classifications for foreground write accounting.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ForegroundWriteStageOutcome {
    /// Request passed admission (or bypassed disabled gate / entered completion).
    Admitted,
    /// Rejected immediately because the operation's bounded wait queue was full (`队满`).
    RejectedQueueFull,
    /// Rejected because the foreground write permit pool stayed full past the wait budget (`等待超时`).
    RejectedWaitTimeout,
    /// Failed after admission during shard writer setup, erasure encode, remote shard RPC, or disk I/O (`准入后分片 RPC/落盘`).
    PostAdmissionShardIoError,
    /// Failed during final commit / part-read / namespace-lock quorum verification (`提交法定人数不足`).
    CommitQuorumInsufficient,
    /// Failed due to client upload stream disconnect/timeout, copy source read transport, or internode transport (`传输失败`).
    TransportError,
    /// Failed after admission due to deterministic client 4xx validation (e.g. `PreconditionFailed`, `InvalidRange`, `BadDigest`).
    ClientOrOtherError,
    /// Admitted request future was dropped/cancelled before reaching a terminal response.
    Cancelled,
    /// Request committed durably and succeeded (`completed_ok`).
    CompletedOk,
}

impl ForegroundWriteStageOutcome {
    pub const ALL: [Self; 9] = [
        Self::Admitted,
        Self::RejectedQueueFull,
        Self::RejectedWaitTimeout,
        Self::PostAdmissionShardIoError,
        Self::CommitQuorumInsufficient,
        Self::TransportError,
        Self::ClientOrOtherError,
        Self::Cancelled,
        Self::CompletedOk,
    ];

    #[inline]
    pub const fn stage_str(self) -> &'static str {
        match self {
            Self::Admitted | Self::RejectedQueueFull | Self::RejectedWaitTimeout => "admission",
            Self::PostAdmissionShardIoError => "shard_io",
            Self::CommitQuorumInsufficient => "commit",
            Self::TransportError | Self::Cancelled => "transport",
            Self::ClientOrOtherError => "other",
            Self::CompletedOk => "complete",
        }
    }

    #[inline]
    pub const fn outcome_str(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::RejectedQueueFull => "rejected_queue_full",
            Self::RejectedWaitTimeout => "rejected_wait_timeout",
            Self::PostAdmissionShardIoError => "post_admission_shard_io_error",
            Self::CommitQuorumInsufficient => "commit_quorum_insufficient",
            Self::TransportError => "transport_error",
            Self::ClientOrOtherError => "client_or_other_error",
            Self::Cancelled => "cancelled",
            Self::CompletedOk => "completed_ok",
        }
    }

    #[inline]
    pub const fn index(self) -> usize {
        match self {
            Self::Admitted => 0,
            Self::RejectedQueueFull => 1,
            Self::RejectedWaitTimeout => 2,
            Self::PostAdmissionShardIoError => 3,
            Self::CommitQuorumInsufficient => 4,
            Self::TransportError => 5,
            Self::ClientOrOtherError => 6,
            Self::Cancelled => 7,
            Self::CompletedOk => 8,
        }
    }
}

struct OpCounters {
    outcomes: [AtomicU64; ForegroundWriteStageOutcome::ALL.len()],
    completed_bytes_total: AtomicU64,
    in_flight: AtomicU64,
}

impl OpCounters {
    fn new() -> Self {
        Self {
            outcomes: std::array::from_fn(|_| AtomicU64::new(0)),
            completed_bytes_total: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
        }
    }
}

struct ForegroundWriteCounters {
    ops: [OpCounters; ForegroundWriteOp::ALL.len()],
}

impl ForegroundWriteCounters {
    fn new() -> Self {
        Self {
            ops: std::array::from_fn(|_| OpCounters::new()),
        }
    }
}

static COUNTERS: LazyLock<ForegroundWriteCounters> = LazyLock::new(ForegroundWriteCounters::new);

/// Per-operation atomic snapshot of stage counts and succeeded bytes on this node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForegroundWriteOpSnapshot {
    pub op: ForegroundWriteOp,
    pub node: &'static str,
    pub admitted: u64,
    pub rejected_queue_full: u64,
    pub rejected_wait_timeout: u64,
    pub post_admission_shard_io_error: u64,
    pub commit_quorum_insufficient: u64,
    pub transport_error: u64,
    pub client_or_other_error: u64,
    pub cancelled: u64,
    pub completed_ok: u64,
    pub completed_bytes_total: u64,
    pub in_flight: u64,
}

impl ForegroundWriteOpSnapshot {
    /// Sum of all post-admission terminal outcomes recorded so far.
    pub fn terminal_post_admission_total(&self) -> u64 {
        self.completed_ok
            .saturating_add(self.post_admission_shard_io_error)
            .saturating_add(self.commit_quorum_insufficient)
            .saturating_add(self.transport_error)
            .saturating_add(self.client_or_other_error)
            .saturating_add(self.cancelled)
    }
}

#[inline]
fn record_stage_outcome(op: ForegroundWriteOp, outcome: ForegroundWriteStageOutcome) {
    let node = current_server_label();
    COUNTERS.ops[op.index()].outcomes[outcome.index()].fetch_add(1, Ordering::Relaxed);
    metrics::counter!(
        FOREGROUND_WRITE_STAGE_TOTAL_METRIC,
        "op" => op.as_str(),
        "node" => node,
        "stage" => outcome.stage_str(),
        "outcome" => outcome.outcome_str()
    )
    .increment(1);
}

#[inline]
fn record_completed_bytes(op: ForegroundWriteOp, bytes: u64) {
    let node = current_server_label();
    COUNTERS.ops[op.index()]
        .completed_bytes_total
        .fetch_add(bytes, Ordering::Relaxed);
    metrics::counter!(
        FOREGROUND_WRITE_COMPLETED_BYTES_TOTAL_METRIC,
        "op" => op.as_str(),
        "node" => node
    )
    .increment(bytes);
}

/// Record a pre-admission rejection (`QueueFull` or `WaitTimeout`) for `op`.
pub fn record_foreground_write_rejected(op: ForegroundWriteOp, queue_full: bool) {
    let outcome = if queue_full {
        ForegroundWriteStageOutcome::RejectedQueueFull
    } else {
        ForegroundWriteStageOutcome::RejectedWaitTimeout
    };
    record_stage_outcome(op, outcome);
}

/// Record that `op` passed admission (or entered `CompleteMultipartUpload`) and
/// return a RAII guard that guarantees exactly one post-admission terminal outcome.
pub fn record_foreground_write_admitted(op: ForegroundWriteOp) -> ForegroundWriteStageGuard {
    COUNTERS.ops[op.index()].in_flight.fetch_add(1, Ordering::AcqRel);
    record_stage_outcome(op, ForegroundWriteStageOutcome::Admitted);
    ForegroundWriteStageGuard { op, finished: false }
}

/// RAII guard for an admitted foreground write or multipart completion.
///
/// Dropping without calling [`Self::complete_ok`] or [`Self::fail`] records
/// [`ForegroundWriteStageOutcome::Cancelled`] so `admitted` always reconciles
/// with post-admission outcomes once `in_flight` drains to zero.
#[derive(Debug)]
pub struct ForegroundWriteStageGuard {
    op: ForegroundWriteOp,
    finished: bool,
}

impl ForegroundWriteStageGuard {
    /// Record successful completion and accumulate `bytes` into `completed_bytes_total`.
    pub fn complete_ok(mut self, bytes: u64) {
        if !self.finished {
            self.finished = true;
            record_stage_outcome(self.op, ForegroundWriteStageOutcome::CompletedOk);
            record_completed_bytes(self.op, bytes);
            COUNTERS.ops[self.op.index()].in_flight.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Record a classified post-admission failure outcome.
    pub fn fail(mut self, outcome: ForegroundWriteStageOutcome) {
        if !self.finished {
            self.finished = true;
            let mapped = match outcome {
                ForegroundWriteStageOutcome::PostAdmissionShardIoError
                | ForegroundWriteStageOutcome::CommitQuorumInsufficient
                | ForegroundWriteStageOutcome::TransportError
                | ForegroundWriteStageOutcome::ClientOrOtherError
                | ForegroundWriteStageOutcome::Cancelled => outcome,
                _ => ForegroundWriteStageOutcome::ClientOrOtherError,
            };
            record_stage_outcome(self.op, mapped);
            COUNTERS.ops[self.op.index()].in_flight.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for ForegroundWriteStageGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.finished = true;
            record_stage_outcome(self.op, ForegroundWriteStageOutcome::Cancelled);
            COUNTERS.ops[self.op.index()].in_flight.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Read the current per-operation snapshot for `op` on this node.
pub fn foreground_write_op_snapshot(op: ForegroundWriteOp) -> ForegroundWriteOpSnapshot {
    let c = &COUNTERS.ops[op.index()];
    let load = |o: ForegroundWriteStageOutcome| c.outcomes[o.index()].load(Ordering::Relaxed);
    ForegroundWriteOpSnapshot {
        op,
        node: current_server_label(),
        admitted: load(ForegroundWriteStageOutcome::Admitted),
        rejected_queue_full: load(ForegroundWriteStageOutcome::RejectedQueueFull),
        rejected_wait_timeout: load(ForegroundWriteStageOutcome::RejectedWaitTimeout),
        post_admission_shard_io_error: load(ForegroundWriteStageOutcome::PostAdmissionShardIoError),
        commit_quorum_insufficient: load(ForegroundWriteStageOutcome::CommitQuorumInsufficient),
        transport_error: load(ForegroundWriteStageOutcome::TransportError),
        client_or_other_error: load(ForegroundWriteStageOutcome::ClientOrOtherError),
        cancelled: load(ForegroundWriteStageOutcome::Cancelled),
        completed_ok: load(ForegroundWriteStageOutcome::CompletedOk),
        completed_bytes_total: c.completed_bytes_total.load(Ordering::Relaxed),
        in_flight: c.in_flight.load(Ordering::Acquire),
    }
}

/// Read snapshots for all four foreground write / multipart operations.
pub fn foreground_write_metrics_snapshot() -> [ForegroundWriteOpSnapshot; ForegroundWriteOp::ALL.len()] {
    ForegroundWriteOp::ALL.map(foreground_write_op_snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics::with_local_recorder;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use std::collections::BTreeMap;

    #[test]
    fn split_stage_metrics_reconcile_counts_and_bytes_across_all_four_ops() {
        let recorder = DebuggingRecorder::new();
        let before = foreground_write_metrics_snapshot();

        with_local_recorder(&recorder, || {
            // 1. PutObjectLarge: 1 queue_full, 1 wait_timeout, 1 ok (32 MiB), 1 shard_io error
            record_foreground_write_rejected(ForegroundWriteOp::PutObjectLarge, true);
            record_foreground_write_rejected(ForegroundWriteOp::PutObjectLarge, false);
            record_foreground_write_admitted(ForegroundWriteOp::PutObjectLarge).complete_ok(33_554_432);
            record_foreground_write_admitted(ForegroundWriteOp::PutObjectLarge)
                .fail(ForegroundWriteStageOutcome::PostAdmissionShardIoError);

            // 2. UploadPart: 1 ok (5 MiB), 1 transport error, 1 cancelled on drop
            record_foreground_write_admitted(ForegroundWriteOp::UploadPart).complete_ok(5_242_880);
            record_foreground_write_admitted(ForegroundWriteOp::UploadPart).fail(ForegroundWriteStageOutcome::TransportError);
            drop(record_foreground_write_admitted(ForegroundWriteOp::UploadPart));

            // 3. UploadPartCopy: 1 wait_timeout, 1 ok (5 MiB)
            record_foreground_write_rejected(ForegroundWriteOp::UploadPartCopy, false);
            record_foreground_write_admitted(ForegroundWriteOp::UploadPartCopy).complete_ok(5_242_880);

            // 4. CompleteMultipartUpload: 1 commit_quorum_insufficient, 1 ok (15 MiB)
            record_foreground_write_admitted(ForegroundWriteOp::CompleteMultipartUpload)
                .fail(ForegroundWriteStageOutcome::CommitQuorumInsufficient);
            record_foreground_write_admitted(ForegroundWriteOp::CompleteMultipartUpload).complete_ok(15_728_640);
        });

        let after = foreground_write_metrics_snapshot();
        for (b, a) in before.iter().zip(after.iter()) {
            let delta_admitted = a.admitted - b.admitted;
            let delta_terminal = a.terminal_post_admission_total() - b.terminal_post_admission_total();
            assert_eq!(delta_admitted, delta_terminal, "conservation failed for {:?}", a.op);
        }

        let snapshot = recorder.snapshotter().snapshot().into_vec();
        let mut stage_counts: BTreeMap<(String, String, String), u64> = BTreeMap::new();
        let mut byte_counts: BTreeMap<String, u64> = BTreeMap::new();
        for (key, _, _, value) in snapshot {
            let labels: BTreeMap<_, _> = key.key().labels().map(|l| (l.key(), l.value())).collect();
            let DebugValue::Counter(val) = value else {
                continue;
            };
            assert!(labels.contains_key("node"), "node label must be present");
            if key.key().name() == FOREGROUND_WRITE_STAGE_TOTAL_METRIC {
                stage_counts.insert((labels["op"].to_owned(), labels["stage"].to_owned(), labels["outcome"].to_owned()), val);
            } else if key.key().name() == FOREGROUND_WRITE_COMPLETED_BYTES_TOTAL_METRIC {
                byte_counts.insert(labels["op"].to_owned(), val);
            }
        }

        assert_eq!(
            stage_counts[&("put_object_large".into(), "admission".into(), "rejected_queue_full".into())],
            1
        );
        assert_eq!(
            stage_counts[&("put_object_large".into(), "admission".into(), "rejected_wait_timeout".into())],
            1
        );
        assert_eq!(
            stage_counts[&("put_object_large".into(), "shard_io".into(), "post_admission_shard_io_error".into())],
            1
        );
        assert_eq!(stage_counts[&("upload_part".into(), "transport".into(), "transport_error".into())], 1);
        assert_eq!(stage_counts[&("upload_part".into(), "transport".into(), "cancelled".into())], 1);
        assert_eq!(
            stage_counts[&("upload_part_copy".into(), "admission".into(), "rejected_wait_timeout".into())],
            1
        );
        assert_eq!(
            stage_counts[&("complete_multipart_upload".into(), "commit".into(), "commit_quorum_insufficient".into())],
            1
        );
        assert_eq!(byte_counts["put_object_large"], 33_554_432);
        assert_eq!(byte_counts["upload_part"], 5_242_880);
        assert_eq!(byte_counts["upload_part_copy"], 5_242_880);
        assert_eq!(byte_counts["complete_multipart_upload"], 15_728_640);
    }
}
