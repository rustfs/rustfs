// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Unified S3 Vectors query and maintenance observability primitives.
//!
//! All metrics emitted by this module use closed, fixed-cardinality `&'static str` label enums so
//! series cardinality never grows with bucket, index, or job count. Resource instance and snapshot
//! version correlation is carried exclusively in bounded, FIFO-evicting diagnostic ring buffers
//! (`VectorDiagnostics`) whose typed fields exclude query text, vector float values, metadata
//! payloads, vector keys, and credentials by construction.

use crate::CatalogResourceIdentity;
use crate::maintenance::VectorMaintenanceLane;
use crate::vector_maintenance_model::{
    VectorMaintenanceFailureCode, VectorMaintenanceJobState, VectorMaintenanceKind, VectorMaintenanceResourceV1,
};
use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};
use parking_lot::Mutex;
use serde::{Serialize, Serializer};
use std::collections::VecDeque;
use std::sync::{Arc, LazyLock, OnceLock};
use time::OffsetDateTime;
use uuid::Uuid;

/// Fixed capacity of the per-instance query execution diagnostic ring buffer.
pub const MAX_VECTOR_QUERY_DIAGNOSTIC_RECORDS: usize = 256;

/// Fixed capacity of the per-instance maintenance execution diagnostic ring buffer.
pub const MAX_VECTOR_MAINTENANCE_DIAGNOSTIC_RECORDS: usize = 256;

/// Maximum bounded byte length retained for internal physical storage bucket and table IDs.
const MAX_PHYSICAL_RESOURCE_ID_BYTES: usize = 128;

// ── Metric Name Constants ────────────────────────────────────────────────────

pub const METRIC_VECTOR_QUERIES_TOTAL: &str = "rustfs_vector_queries_total";
pub const METRIC_VECTOR_QUERY_FALLBACKS_TOTAL: &str = "rustfs_vector_query_fallbacks_total";
pub const METRIC_VECTOR_QUERY_DURATION_SECONDS: &str = "rustfs_vector_query_duration_seconds";
/// Monotonic counter of base dataset storage rows examined, exact-reranked, and metadata-hydrated
/// across successful `QueryVectors` executions (labeled by `mode` and `index_used`).
///
/// ### Exact Per-Mode Row Accounting Contract (`N` = live snapshot rows, `H` = `returned_count` when `returnMetadata=true` else `0`)
/// - **`exact_scan` (`fallback_reason="none"`)**: `N + H`. Counts scanner-level dataset rows
///   examined from storage fragments (including rows rejected by selective or zero-match metadata
///   filter predicates, without double-counting late-materialized projected columns) plus `H`.
/// - **`ann` (`index_used="true"`)**: `P + R + H`, where `P` is base dataset rows examined across
///   ANN scan passes (`C <= candidate_k` candidate rows fetched when unfiltered on a fully covered
///   index, or `N_indexed` prefilter rows + `N_unindexed` delta rows when evaluating a metadata
///   predicate or unindexed delta fragments) and `R` is `take_rows` exact float64 rerank rows (`C`).
/// - **ANN fallback (`mode="exact_scan", fallback_reason!="none"`)**:
///   - Pre-probe fallbacks (`dataset_numeric_ineligible`, `query_numeric_ineligible`,
///     `invalid_index_partitions`, `index_uncovered`) skip the ANN probe (`0` probe rows) and
///     report `N + H`.
///   - Mid-probe fallbacks (`ann_candidate_invalid`, `insufficient_candidates`,
///     `candidate_boundary_tie`, `rerank_verification_failed`) sum all dataset rows examined by
///     attempted ANN probes and partial rerank `take_rows` chunks before fallback triggered, **plus**
///     the subsequent `N` fallback exact-scan rows and `H` hydrated metadata rows.
/// - **`full_text`**: statistics and scoring scans of uncovered fragments, candidate key and
///   filter lookups for indexed fragments, and `H`. Fully scanned queries read `2 * N + H`
///   rows. Queries without searchable terms examine zero rows.
/// - **`hybrid`**: sum of the vector leg (`ann` or `exact_scan`/fallback) dataset rows examined +
///   the `full_text` leg dataset rows examined + `H` fused top-K metadata hydration rows.
/// - **`pagination` (`.session` continuation resume)**: `H` (`0` when `returnMetadata=false`, or
///   `returned_count` hydrated via `take_rows` when `returnMetadata=true`). Pre-ranked candidate
///   keys, locators, distances, and scores are deserialized from the persisted `.session` object
///   without re-scanning dataset fragments, while `rustfs_vector_query_bytes_read_total` /
///   `rustfs_vector_query_read_bytes` still record the `.session` and manifest storage reads.
pub const METRIC_VECTOR_QUERY_ROWS_READ_TOTAL: &str = "rustfs_vector_query_rows_read_total";
/// Per-query histogram of base dataset storage rows examined, exact-reranked, and
/// metadata-hydrated; obeys the exact same accounting contract as
/// [`METRIC_VECTOR_QUERY_ROWS_READ_TOTAL`].
pub const METRIC_VECTOR_QUERY_ROWS: &str = "rustfs_vector_query_rows";
pub const METRIC_VECTOR_QUERY_BYTES_READ_TOTAL: &str = "rustfs_vector_query_bytes_read_total";
pub const METRIC_VECTOR_QUERY_READ_BYTES: &str = "rustfs_vector_query_read_bytes";
pub const METRIC_VECTOR_QUERY_TEXT_TOTAL: &str = "rustfs_vector_query_text_total";
pub const METRIC_VECTOR_QUERY_TEXT_ROWS_SCANNED_TOTAL: &str = "rustfs_vector_query_text_rows_scanned_total";
pub const METRIC_VECTOR_QUERY_TEXT_FRAGMENTS_TOTAL: &str = "rustfs_vector_query_text_fragments_total";
pub const METRIC_VECTOR_KEY_LOOKUPS_TOTAL: &str = "rustfs_vector_key_lookups_total";

pub const METRIC_VECTOR_INDEX_THRESHOLD_REACHED_TOTAL: &str = "rustfs_vector_index_threshold_reached_total";
pub const METRIC_VECTOR_INDEX_BUILD_ELIGIBILITY_TOTAL: &str = "rustfs_vector_index_build_eligibility_total";
pub const METRIC_VECTOR_INDEX_BUILDS_COMPLETED_TOTAL: &str = "rustfs_vector_index_builds_completed_total";
pub const METRIC_VECTOR_INDEX_BUILD_DURATION_SECONDS: &str = "rustfs_vector_index_build_duration_seconds";

pub const METRIC_VECTOR_MAINTENANCE_QUEUE_DEPTH: &str = "rustfs_vector_maintenance_queue_depth";
pub const METRIC_VECTOR_MAINTENANCE_QUEUE_BYTES: &str = "rustfs_vector_maintenance_queue_bytes";
pub const METRIC_VECTOR_MAINTENANCE_QUEUE_EVENTS_TOTAL: &str = "rustfs_vector_maintenance_queue_events_total";
pub const METRIC_VECTOR_MAINTENANCE_QUEUE_WAIT_DURATION_SECONDS: &str = "rustfs_vector_maintenance_queue_wait_duration_seconds";
pub const METRIC_VECTOR_MAINTENANCE_TASKS_TOTAL: &str = "rustfs_vector_maintenance_tasks_total";
pub const METRIC_VECTOR_MAINTENANCE_TASK_DURATION_SECONDS: &str = "rustfs_vector_maintenance_task_duration_seconds";
pub const METRIC_VECTOR_MAINTENANCE_COMPLETED_BATCHES_TOTAL: &str = "rustfs_vector_maintenance_completed_batches_total";
pub const METRIC_VECTOR_MAINTENANCE_RETRIES_TOTAL: &str = "rustfs_vector_maintenance_retries_total";
pub const METRIC_VECTOR_MAINTENANCE_FAILURES_TOTAL: &str = "rustfs_vector_maintenance_failures_total";
pub const METRIC_VECTOR_MAINTENANCE_MEMORY_RESERVED_BYTES: &str = "rustfs_vector_maintenance_memory_reserved_bytes";
pub const METRIC_VECTOR_MAINTENANCE_MEMORY_PEAK_BYTES: &str = "rustfs_vector_maintenance_memory_peak_bytes";
pub const METRIC_VECTOR_MAINTENANCE_MEMORY_REJECTIONS_TOTAL: &str = "rustfs_vector_maintenance_memory_rejections_total";
pub const METRIC_VECTOR_MAINTENANCE_IO_IN_FLIGHT: &str = "rustfs_vector_maintenance_io_in_flight";
pub const METRIC_VECTOR_MAINTENANCE_IO_WAIT_DURATION_SECONDS: &str = "rustfs_vector_maintenance_io_wait_duration_seconds";
pub const METRIC_VECTOR_MAINTENANCE_IO_OPERATIONS_TOTAL: &str = "rustfs_vector_maintenance_io_operations_total";
pub const METRIC_VECTOR_MAINTENANCE_IO_BYTES_TOTAL: &str = "rustfs_vector_maintenance_io_bytes_total";

/// Register help descriptions once with the active `metrics::Recorder`.
pub fn describe_vector_metrics_once() {
    static DESCRIBED: OnceLock<()> = OnceLock::new();
    let _ = DESCRIBED.get_or_init(|| {
        describe_counter!(
            METRIC_VECTOR_QUERIES_TOTAL,
            "Total S3 Vectors QueryVectors executions by query mode, outcome, index usage, index lifecycle state, and fallback reason."
        );
        describe_counter!(
            METRIC_VECTOR_QUERY_FALLBACKS_TOTAL,
            "Total S3 Vectors query fallbacks from an acceleration index to scan execution by query mode and fallback reason."
        );
        describe_histogram!(
            METRIC_VECTOR_QUERY_DURATION_SECONDS,
            "S3 Vectors QueryVectors execution duration in seconds by query mode, outcome, and index usage."
        );
        describe_counter!(
            METRIC_VECTOR_QUERY_ROWS_READ_TOTAL,
            "Total base dataset storage rows examined by scanner/prefilter passes (including rows rejected by selective or zero-match filters), exact-rerank takes, ANN fallback probes + scans, and metadata hydration across successful S3 Vectors queries (0 on pagination session resume without metadata hydration)."
        );
        describe_histogram!(
            METRIC_VECTOR_QUERY_ROWS,
            "Base dataset storage rows examined by scanner/prefilter passes (including rows rejected by selective or zero-match filters), exact-rerank takes, ANN fallback probes + scans, and metadata hydration per successful S3 Vectors query (0 on pagination session resume without metadata hydration)."
        );
        describe_counter!(
            METRIC_VECTOR_QUERY_BYTES_READ_TOTAL,
            "Total storage object bytes read across S3 Vectors queries."
        );
        describe_histogram!(
            METRIC_VECTOR_QUERY_READ_BYTES,
            "Storage object bytes read per S3 Vectors query."
        );
        describe_counter!(
            METRIC_VECTOR_QUERY_TEXT_TOTAL,
            "Successful S3 Vectors full-text and hybrid queries by mode and text execution path."
        );
        describe_counter!(
            METRIC_VECTOR_QUERY_TEXT_ROWS_SCANNED_TOTAL,
            "Rows scanned in the text column for BM25 statistics and scoring across successful S3 Vectors queries."
        );
        describe_counter!(
            METRIC_VECTOR_QUERY_TEXT_FRAGMENTS_TOTAL,
            "Dataset fragments searched by inverted index or text scan across successful S3 Vectors queries."
        );
        describe_counter!(
            METRIC_VECTOR_KEY_LOOKUPS_TOTAL,
            "Total S3 Vectors GetVectors key lookups by outcome and key BTree index usage."
        );
        describe_counter!(
            METRIC_VECTOR_INDEX_THRESHOLD_REACHED_TOTAL,
            "Total committed mutations where an index newly reached a build eligibility threshold."
        );
        describe_counter!(
            METRIC_VECTOR_INDEX_BUILD_ELIGIBILITY_TOTAL,
            "Total index build eligibility evaluations by index kind and eligibility status."
        );
        describe_counter!(
            METRIC_VECTOR_INDEX_BUILDS_COMPLETED_TOTAL,
            "Total index builds durably committed and activated by index kind."
        );
        describe_histogram!(
            METRIC_VECTOR_INDEX_BUILD_DURATION_SECONDS,
            "Index build execution duration in seconds by index kind and outcome."
        );
        describe_gauge!(
            METRIC_VECTOR_MAINTENANCE_QUEUE_DEPTH,
            "Current number of queued S3 Vectors maintenance targets by scheduling lane."
        );
        describe_gauge!(
            METRIC_VECTOR_MAINTENANCE_QUEUE_BYTES,
            "Current heap bytes held by queued S3 Vectors maintenance targets by scheduling lane."
        );
        describe_counter!(
            METRIC_VECTOR_MAINTENANCE_QUEUE_EVENTS_TOTAL,
            "Total S3 Vectors maintenance queue submission outcomes by scheduling lane."
        );
        describe_histogram!(
            METRIC_VECTOR_MAINTENANCE_QUEUE_WAIT_DURATION_SECONDS,
            "Time spent waiting in the S3 Vectors maintenance queue before worker dispatch, in seconds."
        );
        describe_counter!(
            METRIC_VECTOR_MAINTENANCE_TASKS_TOTAL,
            "Total S3 Vectors maintenance worker executions by task kind and terminal outcome."
        );
        describe_histogram!(
            METRIC_VECTOR_MAINTENANCE_TASK_DURATION_SECONDS,
            "S3 Vectors maintenance worker execution duration in seconds by task kind and outcome."
        );
        describe_counter!(
            METRIC_VECTOR_MAINTENANCE_COMPLETED_BATCHES_TOTAL,
            "Total completed S3 Vectors maintenance batches by task kind."
        );
        describe_counter!(
            METRIC_VECTOR_MAINTENANCE_RETRIES_TOTAL,
            "Total S3 Vectors maintenance retry attempts claimed by task kind."
        );
        describe_counter!(
            METRIC_VECTOR_MAINTENANCE_FAILURES_TOTAL,
            "Total S3 Vectors maintenance failures and interruptions by task kind and typed failure code."
        );
        describe_gauge!(
            METRIC_VECTOR_MAINTENANCE_MEMORY_RESERVED_BYTES,
            "Current memory bytes reserved from the S3 Vectors maintenance budget."
        );
        describe_gauge!(
            METRIC_VECTOR_MAINTENANCE_MEMORY_PEAK_BYTES,
            "High-water mark of memory bytes reserved from the S3 Vectors maintenance budget."
        );
        describe_counter!(
            METRIC_VECTOR_MAINTENANCE_MEMORY_REJECTIONS_TOTAL,
            "Total S3 Vectors maintenance memory reservation rejections by reason."
        );
        describe_gauge!(
            METRIC_VECTOR_MAINTENANCE_IO_IN_FLIGHT,
            "Current number of in-flight S3 Vectors maintenance storage I/O permits."
        );
        describe_histogram!(
            METRIC_VECTOR_MAINTENANCE_IO_WAIT_DURATION_SECONDS,
            "Time spent waiting to acquire an S3 Vectors maintenance storage I/O permit, in seconds."
        );
        describe_counter!(
            METRIC_VECTOR_MAINTENANCE_IO_OPERATIONS_TOTAL,
            "Total S3 Vectors maintenance storage I/O operations by direction."
        );
        describe_counter!(
            METRIC_VECTOR_MAINTENANCE_IO_BYTES_TOTAL,
            "Total S3 Vectors maintenance storage I/O bytes transferred by direction."
        );
    });
}

// ── Fixed-Cardinality Label Enums ────────────────────────────────────────────

/// Actual query execution mode observed for `QueryVectors`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorQueryMode {
    ExactScan,
    Ann,
    FullText,
    Hybrid,
    Pagination,
}

impl VectorQueryMode {
    pub const ALL: [Self; 5] = [Self::ExactScan, Self::Ann, Self::FullText, Self::Hybrid, Self::Pagination];

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::ExactScan => "exact_scan",
            Self::Ann => "ann",
            Self::FullText => "full_text",
            Self::Hybrid => "hybrid",
            Self::Pagination => "pagination",
        }
    }
}

/// Text search work measured independently of the vector search in a hybrid query.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct VectorTextQueryStats {
    /// Rows examined in the text column across statistics and scoring passes.
    pub text_rows_scanned: u64,
    /// Fragments searched by inverted index for all requested fields.
    pub indexed_fragments: u64,
    /// Fragments scanned because at least one requested field lacked coverage.
    pub scanned_fragments: u64,
}

impl VectorTextQueryStats {
    /// Fixed metric label for the actual search path. Empty snapshots and queries
    /// without searchable terms visit no fragments.
    pub const fn path(self) -> &'static str {
        match (self.indexed_fragments, self.scanned_fragments) {
            (0, 0) => "none",
            (0, _) => "scan",
            (_, 0) => "inverted",
            _ => "partial",
        }
    }
}

/// Terminal outcome of a `QueryVectors` execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorQueryOutcome {
    Success,
    ValidationError,
    ExecutionError,
}

impl VectorQueryOutcome {
    pub const ALL: [Self; 3] = [Self::Success, Self::ValidationError, Self::ExecutionError];

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::ValidationError => "validation_error",
            Self::ExecutionError => "execution_error",
        }
    }
}

/// Closed reason set for why a query fell back from an acceleration index to scan execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorQueryFallbackReason {
    #[default]
    None,
    DatasetNumericIneligible,
    QueryNumericIneligible,
    InvalidIndexPartitions,
    IndexUncovered,
    AnnCandidateInvalid,
    InsufficientCandidates,
    CandidateBoundaryTie,
    RerankVerificationFailed,
}

impl VectorQueryFallbackReason {
    pub const ALL: [Self; 9] = [
        Self::None,
        Self::DatasetNumericIneligible,
        Self::QueryNumericIneligible,
        Self::InvalidIndexPartitions,
        Self::IndexUncovered,
        Self::AnnCandidateInvalid,
        Self::InsufficientCandidates,
        Self::CandidateBoundaryTie,
        Self::RerankVerificationFailed,
    ];

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::DatasetNumericIneligible => "dataset_numeric_ineligible",
            Self::QueryNumericIneligible => "query_numeric_ineligible",
            Self::InvalidIndexPartitions => "invalid_index_partitions",
            Self::IndexUncovered => "index_uncovered",
            Self::AnnCandidateInvalid => "ann_candidate_invalid",
            Self::InsufficientCandidates => "insufficient_candidates",
            Self::CandidateBoundaryTie => "candidate_boundary_tie",
            Self::RerankVerificationFailed => "rerank_verification_failed",
        }
    }

    pub const fn is_fallback(self) -> bool {
        !matches!(self, Self::None)
    }
}

/// Logical acceleration index families managed for S3 Vectors datasets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorIndexKind {
    IvfFlat,
    IvfSq,
    KeyBtree,
    FullText,
}

impl VectorIndexKind {
    pub const ALL: [Self; 4] = [Self::IvfFlat, Self::IvfSq, Self::KeyBtree, Self::FullText];

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::IvfFlat => "ivf_flat",
            Self::IvfSq => "ivf_sq",
            Self::KeyBtree => "key_btree",
            Self::FullText => "full_text",
        }
    }
}

/// Build eligibility evaluation outcome when checking whether an index should be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorIndexBuildEligibility {
    Eligible,
    BelowThreshold,
    NumericIneligible,
    AlreadyCovered,
}

impl VectorIndexBuildEligibility {
    pub const ALL: [Self; 4] = [
        Self::Eligible,
        Self::BelowThreshold,
        Self::NumericIneligible,
        Self::AlreadyCovered,
    ];

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Eligible => "eligible",
            Self::BelowThreshold => "below_threshold",
            Self::NumericIneligible => "numeric_ineligible",
            Self::AlreadyCovered => "already_covered",
        }
    }
}

/// Explicitly distinguishes the three index lifecycle/execution states on a queried snapshot:
/// 1. `BuildEligible` — build threshold/eligibility reached (`达到构建条件`), not yet built;
/// 2. `BuildCompletedUnused` — index build completed (`索引构建完成`), but query did not use it;
/// 3. `QueryUsedIndex` — index build completed AND query actually used the index (`查询实际使用索引`);
///
/// Plus `NotEligible` when below build thresholds or unconfigured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorQueryIndexState {
    NotEligible,
    BuildEligible,
    BuildCompletedUnused,
    QueryUsedIndex,
}

impl VectorQueryIndexState {
    pub const ALL: [Self; 4] = [
        Self::NotEligible,
        Self::BuildEligible,
        Self::BuildCompletedUnused,
        Self::QueryUsedIndex,
    ];

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::NotEligible => "not_eligible",
            Self::BuildEligible => "build_eligible",
            Self::BuildCompletedUnused => "build_completed_unused",
            Self::QueryUsedIndex => "query_used_index",
        }
    }
}

/// Fixed maintenance task type label set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorMaintenanceTaskType {
    TextBuild,
    AnnBuild,
    Compaction,
    CommitRecovery,
    CreateRecovery,
    DeleteRecovery,
    HistoryGc,
    OrphanGc,
    Preparation,
}

impl VectorMaintenanceTaskType {
    pub const ALL: [Self; 9] = [
        Self::TextBuild,
        Self::AnnBuild,
        Self::Compaction,
        Self::CommitRecovery,
        Self::CreateRecovery,
        Self::DeleteRecovery,
        Self::HistoryGc,
        Self::OrphanGc,
        Self::Preparation,
    ];

    pub const fn from_kind(kind: Option<VectorMaintenanceKind>) -> Self {
        match kind {
            Some(VectorMaintenanceKind::TextBuild) => Self::TextBuild,
            Some(VectorMaintenanceKind::AnnBuild) => Self::AnnBuild,
            Some(VectorMaintenanceKind::Compaction) => Self::Compaction,
            Some(VectorMaintenanceKind::CommitRecovery) => Self::CommitRecovery,
            Some(VectorMaintenanceKind::CreateRecovery) => Self::CreateRecovery,
            Some(VectorMaintenanceKind::DeleteRecovery) => Self::DeleteRecovery,
            Some(VectorMaintenanceKind::HistoryGc) => Self::HistoryGc,
            Some(VectorMaintenanceKind::OrphanGc) => Self::OrphanGc,
            None => Self::Preparation,
        }
    }

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::TextBuild => "text_build",
            Self::AnnBuild => "ann_build",
            Self::Compaction => "compaction",
            Self::CommitRecovery => "commit_recovery",
            Self::CreateRecovery => "create_recovery",
            Self::DeleteRecovery => "delete_recovery",
            Self::HistoryGc => "history_gc",
            Self::OrphanGc => "orphan_gc",
            Self::Preparation => "preparation",
        }
    }
}

/// Fixed maintenance worker execution outcome label set, explicitly distinguishing completion,
/// no-op, interruption, retry scheduling, terminal failure, and eligibility skips.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorMaintenanceTaskOutcome {
    Completed,
    NoWork,
    Interrupted,
    RetryScheduled,
    Failed,
    Skipped,
}

impl VectorMaintenanceTaskOutcome {
    pub const ALL: [Self; 6] = [
        Self::Completed,
        Self::NoWork,
        Self::Interrupted,
        Self::RetryScheduled,
        Self::Failed,
        Self::Skipped,
    ];

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::NoWork => "no_work",
            Self::Interrupted => "interrupted",
            Self::RetryScheduled => "retry_scheduled",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        }
    }
}

/// Fixed queue submission event outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorMaintenanceQueueEvent {
    Enqueued,
    Deduplicated,
    RejectedFull,
    RejectedMemory,
}

impl VectorMaintenanceQueueEvent {
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Enqueued => "enqueued",
            Self::Deduplicated => "deduplicated",
            Self::RejectedFull => "rejected_full",
            Self::RejectedMemory => "rejected_memory",
        }
    }
}

/// Fixed maintenance memory rejection reasons.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorMaintenanceMemoryRejection {
    Unavailable,
    Exceeded,
    Stopped,
}

impl VectorMaintenanceMemoryRejection {
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::Exceeded => "exceeded",
            Self::Stopped => "stopped",
        }
    }
}

/// Fixed storage I/O direction label set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorIoDirection {
    Read,
    Write,
}

impl VectorIoDirection {
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

pub const fn lane_metric_label(lane: VectorMaintenanceLane) -> &'static str {
    match lane {
        VectorMaintenanceLane::Compute => "compute",
        VectorMaintenanceLane::Control => "control",
    }
}

pub const fn failure_code_metric_label(code: VectorMaintenanceFailureCode) -> &'static str {
    match code {
        VectorMaintenanceFailureCode::ResourceChanged => "resource_changed",
        VectorMaintenanceFailureCode::IdentityDenied => "identity_denied",
        VectorMaintenanceFailureCode::CapacityExceeded => "capacity_exceeded",
        VectorMaintenanceFailureCode::StorageUnavailable => "storage_unavailable",
        VectorMaintenanceFailureCode::Conflict => "conflict",
        VectorMaintenanceFailureCode::CorruptRecord => "corrupt_record",
        VectorMaintenanceFailureCode::UnknownOutcome => "unknown_outcome",
        VectorMaintenanceFailureCode::RetryExhausted => "retry_exhausted",
        VectorMaintenanceFailureCode::PartialPublication => "partial_publication",
        VectorMaintenanceFailureCode::Interrupted => "interrupted",
    }
}

const fn bool_metric_label(value: bool) -> &'static str {
    if value { "true" } else { "false" }
}

// ── Metric Emission Helpers ──────────────────────────────────────────────────

pub fn record_vector_key_lookup(success: bool, key_btree_used: bool) {
    describe_vector_metrics_once();
    counter!(
        METRIC_VECTOR_KEY_LOOKUPS_TOTAL,
        "outcome" => if success { "success" } else { "error" },
        "index_used" => bool_metric_label(key_btree_used),
    )
    .increment(1);
}

pub fn record_vector_index_threshold_reached(index_kind: VectorIndexKind) {
    describe_vector_metrics_once();
    counter!(
        METRIC_VECTOR_INDEX_THRESHOLD_REACHED_TOTAL,
        "index_kind" => index_kind.as_label(),
    )
    .increment(1);
}

pub fn record_vector_index_build_eligibility(index_kind: VectorIndexKind, status: VectorIndexBuildEligibility) {
    describe_vector_metrics_once();
    counter!(
        METRIC_VECTOR_INDEX_BUILD_ELIGIBILITY_TOTAL,
        "index_kind" => index_kind.as_label(),
        "status" => status.as_label(),
    )
    .increment(1);
}

pub fn record_vector_index_build_completed(index_kind: VectorIndexKind) {
    describe_vector_metrics_once();
    counter!(
        METRIC_VECTOR_INDEX_BUILDS_COMPLETED_TOTAL,
        "index_kind" => index_kind.as_label(),
    )
    .increment(1);
}

pub fn record_vector_index_build_duration(
    index_kind: VectorIndexKind,
    outcome: VectorMaintenanceTaskOutcome,
    duration_seconds: f64,
) {
    describe_vector_metrics_once();
    histogram!(
        METRIC_VECTOR_INDEX_BUILD_DURATION_SECONDS,
        "index_kind" => index_kind.as_label(),
        "outcome" => outcome.as_label(),
    )
    .record(duration_seconds);
}

pub fn publish_vector_maintenance_queue_backlog(lane: VectorMaintenanceLane, depth: usize, payload_bytes: usize) {
    describe_vector_metrics_once();
    let lane_label = lane_metric_label(lane);
    gauge!(METRIC_VECTOR_MAINTENANCE_QUEUE_DEPTH, "lane" => lane_label).set(depth as f64);
    gauge!(METRIC_VECTOR_MAINTENANCE_QUEUE_BYTES, "lane" => lane_label).set(payload_bytes as f64);
}

pub fn record_vector_maintenance_queue_event(lane: VectorMaintenanceLane, event: VectorMaintenanceQueueEvent) {
    describe_vector_metrics_once();
    counter!(
        METRIC_VECTOR_MAINTENANCE_QUEUE_EVENTS_TOTAL,
        "lane" => lane_metric_label(lane),
        "outcome" => event.as_label(),
    )
    .increment(1);
}

pub fn record_vector_maintenance_queue_wait(
    lane: VectorMaintenanceLane,
    task_kind: VectorMaintenanceTaskType,
    wait_seconds: f64,
) {
    describe_vector_metrics_once();
    histogram!(
        METRIC_VECTOR_MAINTENANCE_QUEUE_WAIT_DURATION_SECONDS,
        "lane" => lane_metric_label(lane),
        "task_kind" => task_kind.as_label(),
    )
    .record(wait_seconds);
}

pub fn record_vector_maintenance_completed_batch(task_kind: VectorMaintenanceTaskType) {
    describe_vector_metrics_once();
    counter!(
        METRIC_VECTOR_MAINTENANCE_COMPLETED_BATCHES_TOTAL,
        "task_kind" => task_kind.as_label(),
    )
    .increment(1);
}

pub fn record_vector_maintenance_retry(task_kind: VectorMaintenanceTaskType) {
    describe_vector_metrics_once();
    counter!(
        METRIC_VECTOR_MAINTENANCE_RETRIES_TOTAL,
        "task_kind" => task_kind.as_label(),
    )
    .increment(1);
}

pub fn publish_vector_maintenance_memory_gauges(reserved_bytes: u64, peak_bytes: u64) {
    describe_vector_metrics_once();
    gauge!(METRIC_VECTOR_MAINTENANCE_MEMORY_RESERVED_BYTES).set(reserved_bytes as f64);
    gauge!(METRIC_VECTOR_MAINTENANCE_MEMORY_PEAK_BYTES).set(peak_bytes as f64);
}

pub fn record_vector_maintenance_memory_rejection(reason: VectorMaintenanceMemoryRejection) {
    describe_vector_metrics_once();
    counter!(
        METRIC_VECTOR_MAINTENANCE_MEMORY_REJECTIONS_TOTAL,
        "reason" => reason.as_label(),
    )
    .increment(1);
}

pub fn publish_vector_maintenance_io_in_flight(in_flight: u64) {
    describe_vector_metrics_once();
    gauge!(METRIC_VECTOR_MAINTENANCE_IO_IN_FLIGHT).set(in_flight as f64);
}

pub fn record_vector_maintenance_io_wait(wait_seconds: f64) {
    describe_vector_metrics_once();
    histogram!(METRIC_VECTOR_MAINTENANCE_IO_WAIT_DURATION_SECONDS).record(wait_seconds);
}

pub fn record_vector_maintenance_io_transfer(direction: VectorIoDirection, bytes: u64) {
    describe_vector_metrics_once();
    let dir = direction.as_label();
    counter!(METRIC_VECTOR_MAINTENANCE_IO_OPERATIONS_TOTAL, "direction" => dir).increment(1);
    if bytes > 0 {
        counter!(METRIC_VECTOR_MAINTENANCE_IO_BYTES_TOTAL, "direction" => dir).increment(bytes);
    }
}

fn emit_query_metrics(record: &VectorQueryDiagnosticRecord) {
    describe_vector_metrics_once();
    let mode = record.mode.as_label();
    let outcome = record.outcome.as_label();
    let index_used = bool_metric_label(record.index_used);
    let index_state = record.index_state.as_label();
    let fallback = record.fallback_reason.as_label();
    let duration_secs = record.duration_ns as f64 / 1_000_000_000.0;

    counter!(
        METRIC_VECTOR_QUERIES_TOTAL,
        "mode" => mode,
        "outcome" => outcome,
        "index_used" => index_used,
        "index_state" => index_state,
        "fallback_reason" => fallback,
    )
    .increment(1);

    if record.fallback_reason.is_fallback() {
        counter!(
            METRIC_VECTOR_QUERY_FALLBACKS_TOTAL,
            "mode" => mode,
            "fallback_reason" => fallback,
        )
        .increment(1);
    }

    histogram!(
        METRIC_VECTOR_QUERY_DURATION_SECONDS,
        "mode" => mode,
        "outcome" => outcome,
        "index_used" => index_used,
    )
    .record(duration_secs);

    if record.outcome == VectorQueryOutcome::Success {
        if matches!(record.mode, VectorQueryMode::FullText | VectorQueryMode::Hybrid) {
            let text_path = record.text.path();
            counter!(METRIC_VECTOR_QUERY_TEXT_TOTAL, "mode" => mode, "text_path" => text_path).increment(1);
            counter!(METRIC_VECTOR_QUERY_TEXT_ROWS_SCANNED_TOTAL, "mode" => mode, "text_path" => text_path)
                .increment(record.text.text_rows_scanned);
            for (source, count) in [
                ("indexed", record.text.indexed_fragments),
                ("scanned", record.text.scanned_fragments),
            ] {
                counter!(
                    METRIC_VECTOR_QUERY_TEXT_FRAGMENTS_TOTAL,
                    "mode" => mode,
                    "text_path" => text_path,
                    "source" => source,
                )
                .increment(count);
            }
        }
        if record.rows_read > 0 {
            counter!(
                METRIC_VECTOR_QUERY_ROWS_READ_TOTAL,
                "mode" => mode,
                "index_used" => index_used,
            )
            .increment(record.rows_read);
        }
        histogram!(
            METRIC_VECTOR_QUERY_ROWS,
            "mode" => mode,
            "index_used" => index_used,
        )
        .record(record.rows_read as f64);

        if record.bytes_read > 0 {
            counter!(
                METRIC_VECTOR_QUERY_BYTES_READ_TOTAL,
                "mode" => mode,
                "index_used" => index_used,
            )
            .increment(record.bytes_read);
        }
        histogram!(
            METRIC_VECTOR_QUERY_READ_BYTES,
            "mode" => mode,
            "index_used" => index_used,
        )
        .record(record.bytes_read as f64);
    }
}

fn emit_maintenance_task_metrics(record: &VectorMaintenanceDiagnosticRecord) {
    describe_vector_metrics_once();
    let kind = record.task_kind.as_label();
    let outcome = record.outcome.as_label();
    let duration_secs = record.duration_ns as f64 / 1_000_000_000.0;

    counter!(
        METRIC_VECTOR_MAINTENANCE_TASKS_TOTAL,
        "task_kind" => kind,
        "outcome" => outcome,
    )
    .increment(1);

    histogram!(
        METRIC_VECTOR_MAINTENANCE_TASK_DURATION_SECONDS,
        "task_kind" => kind,
        "outcome" => outcome,
    )
    .record(duration_secs);

    if let Some(code) = record.failure_code {
        counter!(
            METRIC_VECTOR_MAINTENANCE_FAILURES_TOTAL,
            "task_kind" => kind,
            "failure_code" => failure_code_metric_label(code),
        )
        .increment(1);
    }

    for &index_kind in &record.completed_index_kinds {
        record_vector_index_build_duration(index_kind, record.outcome, duration_secs);
    }
    if record.completed_index_kinds.is_empty()
        && matches!(
            record.outcome,
            VectorMaintenanceTaskOutcome::Interrupted
                | VectorMaintenanceTaskOutcome::RetryScheduled
                | VectorMaintenanceTaskOutcome::Failed
        )
        && let Some((index_kind, VectorIndexBuildEligibility::Eligible)) = record.index_build_eligibility
    {
        record_vector_index_build_duration(index_kind, record.outcome, duration_secs);
    }
}

// ── Bounded, PII-Free Diagnostic Records ─────────────────────────────────────

fn sanitize_physical_id(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(MAX_PHYSICAL_RESOURCE_ID_BYTES));
    for ch in raw.chars() {
        if out.len() + ch.len_utf8() > MAX_PHYSICAL_RESOURCE_ID_BYTES {
            break;
        }
        if !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

fn serialize_optional_sha256_hex<S: Serializer>(digest: &Option<[u8; 32]>, serializer: S) -> Result<S::Ok, S::Error> {
    match digest {
        Some(bytes) => serializer.serialize_some(&hex_simd::encode_to_string(bytes, hex_simd::AsciiCase::Lower)),
        None => serializer.serialize_none(),
    }
}

/// Physical instance and resource incarnation binding for diagnostic records.
///
/// Intentionally omits user-chosen public bucket names, index names, IAM account names,
/// access keys, and free-form strings so credentials or sensitive names never leak.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VectorDiagnosticResourceRef {
    pub instance_id: Option<Uuid>,
    pub storage_bucket_id: String,
    pub bucket_incarnation: Uuid,
    pub table_id: String,
}

impl VectorDiagnosticResourceRef {
    pub fn from_identity(instance_id: Option<Uuid>, resource: &CatalogResourceIdentity) -> Self {
        Self {
            instance_id,
            storage_bucket_id: sanitize_physical_id(resource.storage_bucket_id()),
            bucket_incarnation: resource.incarnation(),
            table_id: sanitize_physical_id(resource.table_id().as_str()),
        }
    }

    pub fn from_maintenance_resource(instance_id: Option<Uuid>, resource: &VectorMaintenanceResourceV1) -> Self {
        let bucket = resource.bucket();
        Self {
            instance_id,
            storage_bucket_id: sanitize_physical_id(&bucket.storage_bucket_id),
            bucket_incarnation: bucket.bucket_incarnation,
            table_id: sanitize_physical_id(resource.table_id()),
        }
    }
}

/// Input parameters for recording one `QueryVectors` execution in `VectorDiagnostics`.
#[derive(Debug, Clone)]
pub struct VectorQueryDiagnosticInput {
    pub resource: VectorDiagnosticResourceRef,
    pub catalog_generation: Option<u64>,
    pub manifest_version: Option<u64>,
    pub snapshot_digest_sha256: Option<[u8; 32]>,
    pub mode: VectorQueryMode,
    pub outcome: VectorQueryOutcome,
    pub index_state: VectorQueryIndexState,
    pub ann_index_kind: Option<VectorIndexKind>,
    pub index_built: bool,
    pub index_used: bool,
    pub fallback_reason: VectorQueryFallbackReason,
    pub top_k: u32,
    pub returned_count: u32,
    /// Base dataset storage rows examined across scanner/prefilter passes, exact-rerank `take_rows`,
    /// ANN probe + fallback passes, and metadata hydration (`0` on `.session` pagination resume
    /// without `returnMetadata`); see [`METRIC_VECTOR_QUERY_ROWS_READ_TOTAL`].
    pub rows_read: u64,
    pub text: VectorTextQueryStats,
    pub bytes_read: u64,
    pub io_read_ops: u64,
    pub duration_ns: u64,
}

/// Immutable, bounded diagnostic record for one `QueryVectors` execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VectorQueryDiagnosticRecord {
    pub sequence: u64,
    pub observed_at_unix_ms: i64,
    pub resource: VectorDiagnosticResourceRef,
    pub catalog_generation: Option<u64>,
    pub manifest_version: Option<u64>,
    #[serde(serialize_with = "serialize_optional_sha256_hex")]
    pub snapshot_digest_sha256: Option<[u8; 32]>,
    pub mode: VectorQueryMode,
    pub outcome: VectorQueryOutcome,
    pub index_state: VectorQueryIndexState,
    pub ann_index_kind: Option<VectorIndexKind>,
    pub index_built: bool,
    pub index_used: bool,
    pub fallback_reason: VectorQueryFallbackReason,
    pub top_k: u32,
    pub returned_count: u32,
    /// Base dataset storage rows examined across scanner/prefilter passes, exact-rerank `take_rows`,
    /// ANN probe + fallback passes, and metadata hydration (`0` on `.session` pagination resume
    /// without `returnMetadata`); see [`METRIC_VECTOR_QUERY_ROWS_READ_TOTAL`].
    pub rows_read: u64,
    pub text: VectorTextQueryStats,
    pub bytes_read: u64,
    pub io_read_ops: u64,
    pub duration_ns: u64,
}

/// Input parameters for recording one maintenance worker execution in `VectorDiagnostics`.
#[derive(Debug, Clone)]
pub struct VectorMaintenanceDiagnosticInput {
    pub resource: VectorDiagnosticResourceRef,
    pub worker_boot_id: Option<Uuid>,
    pub job_id: Option<Uuid>,
    pub attempt: Option<u16>,
    pub is_retry: bool,
    pub base_generation: Option<u64>,
    pub published_generation: Option<u64>,
    pub manifest_version: Option<u64>,
    pub task_kind: VectorMaintenanceTaskType,
    pub lane: VectorMaintenanceLane,
    pub outcome: VectorMaintenanceTaskOutcome,
    pub durable_state: Option<VectorMaintenanceJobState>,
    pub failure_code: Option<VectorMaintenanceFailureCode>,
    pub index_build_eligibility: Option<(VectorIndexKind, VectorIndexBuildEligibility)>,
    pub completed_index_kinds: Vec<VectorIndexKind>,
    pub completed_batches: u64,
    pub queue_wait_ns: u64,
    pub duration_ns: u64,
    pub peak_memory_bytes: u64,
    pub io_read_ops: u64,
    pub io_read_bytes: u64,
    pub io_write_ops: u64,
    pub io_write_bytes: u64,
}

/// Immutable, bounded diagnostic record for one S3 Vectors maintenance worker execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VectorMaintenanceDiagnosticRecord {
    pub sequence: u64,
    pub observed_at_unix_ms: i64,
    pub resource: VectorDiagnosticResourceRef,
    pub worker_boot_id: Option<Uuid>,
    pub job_id: Option<Uuid>,
    pub attempt: Option<u16>,
    pub is_retry: bool,
    pub base_generation: Option<u64>,
    pub published_generation: Option<u64>,
    pub manifest_version: Option<u64>,
    pub task_kind: VectorMaintenanceTaskType,
    pub lane: &'static str,
    pub outcome: VectorMaintenanceTaskOutcome,
    pub durable_state: Option<VectorMaintenanceJobState>,
    pub failure_code: Option<VectorMaintenanceFailureCode>,
    pub index_build_eligibility: Option<(VectorIndexKind, VectorIndexBuildEligibility)>,
    pub completed_index_kinds: Vec<VectorIndexKind>,
    pub completed_batches: u64,
    pub queue_wait_ns: u64,
    pub duration_ns: u64,
    pub peak_memory_bytes: u64,
    pub io_read_ops: u64,
    pub io_read_bytes: u64,
    pub io_write_ops: u64,
    pub io_write_bytes: u64,
}

/// Point-in-time snapshot of both bounded diagnostic ring buffers for a server instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VectorDiagnosticsSnapshot {
    pub instance_id: Option<Uuid>,
    pub query_capacity: usize,
    pub maintenance_capacity: usize,
    pub total_queries_recorded: u64,
    pub evicted_query_records: u64,
    pub total_maintenance_recorded: u64,
    pub evicted_maintenance_records: u64,
    pub queries: Vec<VectorQueryDiagnosticRecord>,
    pub maintenance: Vec<VectorMaintenanceDiagnosticRecord>,
}

struct BoundedRing<T> {
    capacity: usize,
    next_sequence: u64,
    evicted: u64,
    entries: VecDeque<T>,
}

impl<T: Clone> BoundedRing<T> {
    fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            next_sequence: 1,
            evicted: 0,
            entries: VecDeque::with_capacity(capacity),
        }
    }

    fn push_with_sequence(&mut self, build: impl FnOnce(u64) -> T) -> T {
        let seq = self.next_sequence;
        self.next_sequence = self.next_sequence.saturating_add(1);
        if self.entries.len() == self.capacity {
            self.entries.pop_front();
            self.evicted = self.evicted.saturating_add(1);
        }
        let item = build(seq);
        self.entries.push_back(item.clone());
        item
    }
}

/// Bounded, thread-safe diagnostic ring buffers for S3 Vectors query and maintenance execution.
pub struct VectorDiagnostics {
    instance_id: Option<Uuid>,
    queries: Mutex<BoundedRing<VectorQueryDiagnosticRecord>>,
    maintenance: Mutex<BoundedRing<VectorMaintenanceDiagnosticRecord>>,
}

impl std::fmt::Debug for VectorDiagnostics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VectorDiagnostics")
            .field("instance_id", &self.instance_id)
            .finish_non_exhaustive()
    }
}

impl Default for VectorDiagnostics {
    fn default() -> Self {
        Self::new(None)
    }
}

impl VectorDiagnostics {
    pub fn new(instance_id: Option<Uuid>) -> Self {
        Self::with_capacities(
            instance_id,
            MAX_VECTOR_QUERY_DIAGNOSTIC_RECORDS,
            MAX_VECTOR_MAINTENANCE_DIAGNOSTIC_RECORDS,
        )
    }

    pub fn with_capacities(instance_id: Option<Uuid>, query_capacity: usize, maintenance_capacity: usize) -> Self {
        Self {
            instance_id,
            queries: Mutex::new(BoundedRing::new(query_capacity)),
            maintenance: Mutex::new(BoundedRing::new(maintenance_capacity)),
        }
    }

    pub fn instance_id(&self) -> Option<Uuid> {
        self.instance_id
    }

    /// Append a query diagnostic record (applying this instance's ID if unset) and emit the
    /// corresponding fixed-cardinality metrics.
    pub fn record_query(&self, mut input: VectorQueryDiagnosticInput) -> VectorQueryDiagnosticRecord {
        if input.resource.instance_id.is_none() {
            input.resource.instance_id = self.instance_id;
        }
        let observed_at_unix_ms = now_unix_millis();
        let record = self
            .queries
            .lock()
            .push_with_sequence(|sequence| VectorQueryDiagnosticRecord {
                sequence,
                observed_at_unix_ms,
                resource: input.resource,
                catalog_generation: input.catalog_generation,
                manifest_version: input.manifest_version,
                snapshot_digest_sha256: input.snapshot_digest_sha256,
                mode: input.mode,
                outcome: input.outcome,
                index_state: input.index_state,
                ann_index_kind: input.ann_index_kind,
                index_built: input.index_built,
                index_used: input.index_used,
                fallback_reason: input.fallback_reason,
                top_k: input.top_k,
                returned_count: input.returned_count,
                rows_read: input.rows_read,
                text: input.text,
                bytes_read: input.bytes_read,
                io_read_ops: input.io_read_ops,
                duration_ns: input.duration_ns,
            });
        emit_query_metrics(&record);
        record
    }

    /// Append a maintenance diagnostic record (applying this instance's ID if unset) and emit the
    /// corresponding fixed-cardinality metrics.
    pub fn record_maintenance(&self, mut input: VectorMaintenanceDiagnosticInput) -> VectorMaintenanceDiagnosticRecord {
        if input.resource.instance_id.is_none() {
            input.resource.instance_id = self.instance_id;
        }
        let mut completed_index_kinds = input.completed_index_kinds;
        completed_index_kinds.truncate(4);
        let observed_at_unix_ms = now_unix_millis();
        let record = self
            .maintenance
            .lock()
            .push_with_sequence(|sequence| VectorMaintenanceDiagnosticRecord {
                sequence,
                observed_at_unix_ms,
                resource: input.resource,
                worker_boot_id: input.worker_boot_id,
                job_id: input.job_id,
                attempt: input.attempt,
                is_retry: input.is_retry,
                base_generation: input.base_generation,
                published_generation: input.published_generation,
                manifest_version: input.manifest_version,
                task_kind: input.task_kind,
                lane: lane_metric_label(input.lane),
                outcome: input.outcome,
                durable_state: input.durable_state,
                failure_code: input.failure_code,
                index_build_eligibility: input.index_build_eligibility,
                completed_index_kinds,
                completed_batches: input.completed_batches,
                queue_wait_ns: input.queue_wait_ns,
                duration_ns: input.duration_ns,
                peak_memory_bytes: input.peak_memory_bytes,
                io_read_ops: input.io_read_ops,
                io_read_bytes: input.io_read_bytes,
                io_write_ops: input.io_write_ops,
                io_write_bytes: input.io_write_bytes,
            });
        emit_maintenance_task_metrics(&record);
        record
    }

    pub fn snapshot(&self) -> VectorDiagnosticsSnapshot {
        let (query_capacity, total_queries_recorded, evicted_query_records, queries) = {
            let guard = self.queries.lock();
            (
                guard.capacity,
                guard.next_sequence.saturating_sub(1),
                guard.evicted,
                guard.entries.iter().cloned().collect(),
            )
        };
        let (maintenance_capacity, total_maintenance_recorded, evicted_maintenance_records, maintenance) = {
            let guard = self.maintenance.lock();
            (
                guard.capacity,
                guard.next_sequence.saturating_sub(1),
                guard.evicted,
                guard.entries.iter().cloned().collect(),
            )
        };
        VectorDiagnosticsSnapshot {
            instance_id: self.instance_id,
            query_capacity,
            maintenance_capacity,
            total_queries_recorded,
            evicted_query_records,
            total_maintenance_recorded,
            evicted_maintenance_records,
            queries,
            maintenance,
        }
    }
}

static GLOBAL_VECTOR_DIAGNOSTICS: LazyLock<Arc<VectorDiagnostics>> = LazyLock::new(|| Arc::new(VectorDiagnostics::default()));

/// Default process-level bounded diagnostics handle used when no explicit per-instance
/// `VectorDiagnostics` is supplied.
pub fn global_vector_diagnostics() -> Arc<VectorDiagnostics> {
    GLOBAL_VECTOR_DIAGNOSTICS.clone()
}

fn now_unix_millis() -> i64 {
    let nanos = OffsetDateTime::now_utc().unix_timestamp_nanos();
    i64::try_from(nanos / 1_000_000).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    fn sample_resource(index: u64) -> VectorDiagnosticResourceRef {
        VectorDiagnosticResourceRef {
            instance_id: Some(Uuid::from_u128(0xAA00 + u128::from(index))),
            storage_bucket_id: format!("rustfs-v-{index:032x}"),
            bucket_incarnation: Uuid::from_u128(0xBB00 + u128::from(index)),
            table_id: Uuid::from_u128(0xCC00 + u128::from(index)).to_string(),
        }
    }

    #[test]
    fn hybrid_text_counters_distinguish_fragment_coverage_independently_of_ann() {
        let diagnostics = VectorDiagnostics::new(None);
        let recorder = DebuggingRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            for (indexed_fragments, scanned_fragments, path) in
                [(0, 0, "none"), (0, 3, "scan"), (2, 1, "partial"), (3, 0, "inverted")]
            {
                let text = VectorTextQueryStats {
                    text_rows_scanned: 20 * scanned_fragments,
                    indexed_fragments,
                    scanned_fragments,
                };
                let record = diagnostics.record_query(VectorQueryDiagnosticInput {
                    resource: sample_resource(indexed_fragments),
                    catalog_generation: None,
                    manifest_version: None,
                    snapshot_digest_sha256: None,
                    mode: VectorQueryMode::Hybrid,
                    outcome: VectorQueryOutcome::Success,
                    index_state: VectorQueryIndexState::NotEligible,
                    ann_index_kind: None,
                    index_built: false,
                    index_used: false,
                    fallback_reason: VectorQueryFallbackReason::None,
                    top_k: 5,
                    returned_count: 5,
                    rows_read: 30 + text.text_rows_scanned,
                    text,
                    bytes_read: 2048,
                    io_read_ops: 1,
                    duration_ns: 500_000,
                });
                assert_eq!(record.text.path(), path);
                assert!(!record.index_used);
            }
        });
        let exported = recorder.snapshotter().snapshot().into_vec();
        let counter = |metric: &str, path: &str, source: Option<&str>| {
            exported.iter().find_map(|(key, _, _, value)| {
                let key = key.key();
                let label = |name: &str| key.labels().find(|l| l.key() == name).map(|l| l.value());
                (key.name() == metric
                    && label("mode") == Some("hybrid")
                    && label("text_path") == Some(path)
                    && label("source") == source)
                    .then_some(value)
            })
        };
        assert_eq!(counter(METRIC_VECTOR_QUERY_TEXT_TOTAL, "partial", None), Some(&DebugValue::Counter(1)));
        assert_eq!(
            counter(METRIC_VECTOR_QUERY_TEXT_ROWS_SCANNED_TOTAL, "partial", None),
            Some(&DebugValue::Counter(20))
        );
        assert_eq!(
            counter(METRIC_VECTOR_QUERY_TEXT_ROWS_SCANNED_TOTAL, "inverted", None),
            Some(&DebugValue::Counter(0))
        );
        assert_eq!(
            counter(METRIC_VECTOR_QUERY_TEXT_FRAGMENTS_TOTAL, "partial", Some("indexed")),
            Some(&DebugValue::Counter(2))
        );
        assert_eq!(
            counter(METRIC_VECTOR_QUERY_TEXT_FRAGMENTS_TOTAL, "partial", Some("scanned")),
            Some(&DebugValue::Counter(1))
        );
    }

    #[test]
    fn diagnostic_rings_enforce_fixed_fifo_capacity_and_constant_metric_series() {
        let diagnostics = VectorDiagnostics::with_capacities(Some(Uuid::from_u128(1)), 4, 3);
        let recorder = DebuggingRecorder::new();

        metrics::with_local_recorder(&recorder, || {
            for i in 0..10 {
                diagnostics.record_query(VectorQueryDiagnosticInput {
                    resource: VectorDiagnosticResourceRef {
                        instance_id: None,
                        ..sample_resource(i)
                    },
                    catalog_generation: Some(i + 1),
                    manifest_version: Some(i + 1),
                    snapshot_digest_sha256: Some([0x42; 32]),
                    mode: VectorQueryMode::Ann,
                    outcome: VectorQueryOutcome::Success,
                    index_state: VectorQueryIndexState::QueryUsedIndex,
                    ann_index_kind: Some(VectorIndexKind::IvfFlat),
                    index_built: true,
                    index_used: true,
                    fallback_reason: VectorQueryFallbackReason::None,
                    top_k: 10,
                    returned_count: 10,
                    rows_read: 40,
                    text: VectorTextQueryStats::default(),
                    bytes_read: 4096,
                    io_read_ops: 2,
                    duration_ns: 2_500_000,
                });
            }
            for i in 0..8 {
                diagnostics.record_maintenance(VectorMaintenanceDiagnosticInput {
                    resource: sample_resource(i),
                    worker_boot_id: Some(Uuid::from_u128(9)),
                    job_id: Some(Uuid::from_u128(100 + u128::from(i))),
                    attempt: Some(1),
                    is_retry: false,
                    base_generation: Some(1),
                    published_generation: Some(2),
                    manifest_version: Some(2),
                    task_kind: VectorMaintenanceTaskType::AnnBuild,
                    lane: VectorMaintenanceLane::Compute,
                    outcome: VectorMaintenanceTaskOutcome::Completed,
                    durable_state: Some(VectorMaintenanceJobState::Succeeded),
                    failure_code: None,
                    index_build_eligibility: Some((VectorIndexKind::IvfFlat, VectorIndexBuildEligibility::Eligible)),
                    completed_index_kinds: vec![VectorIndexKind::IvfFlat],
                    completed_batches: 1,
                    queue_wait_ns: 100_000,
                    duration_ns: 10_000_000,
                    peak_memory_bytes: 65_536,
                    io_read_ops: 4,
                    io_read_bytes: 16_384,
                    io_write_ops: 2,
                    io_write_bytes: 8_192,
                });
            }
        });

        let snapshot = diagnostics.snapshot();
        assert_eq!(snapshot.total_queries_recorded, 10);
        assert_eq!(snapshot.evicted_query_records, 6);
        assert_eq!(snapshot.queries.len(), 4);
        assert_eq!(snapshot.queries.iter().map(|q| q.sequence).collect::<Vec<_>>(), vec![7, 8, 9, 10]);
        assert!(
            snapshot
                .queries
                .iter()
                .all(|q| q.resource.instance_id == Some(Uuid::from_u128(1)))
        );

        assert_eq!(snapshot.total_maintenance_recorded, 8);
        assert_eq!(snapshot.evicted_maintenance_records, 5);
        assert_eq!(snapshot.maintenance.len(), 3);
        assert_eq!(snapshot.maintenance.iter().map(|m| m.sequence).collect::<Vec<_>>(), vec![6, 7, 8]);

        // Even though 10 distinct buckets/indexes were recorded, exported metric series stay fixed!
        let exported = recorder.snapshotter().snapshot().into_vec();
        let query_counter_series: Vec<_> = exported
            .iter()
            .filter(|(k, _, _, _)| k.key().name() == METRIC_VECTOR_QUERIES_TOTAL)
            .collect();
        assert_eq!(query_counter_series.len(), 1);
        assert_eq!(query_counter_series[0].3, DebugValue::Counter(10));
    }
}
