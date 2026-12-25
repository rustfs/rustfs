// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use std::{
    cmp::Ordering,
    collections::{BTreeSet, BinaryHeap},
    num::{NonZeroU8, NonZeroUsize},
    sync::Arc,
};

use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream::BoxStream};
use lance::{
    Dataset,
    dataset::{
        ProjectionRequest,
        write::{
            CommitBuilder, DeleteBuilder,
            merge_insert::{MergeInsertBuilder, MergeInsertWriteMode, WhenMatched, WhenNotMatched},
        },
    },
    deps::{
        arrow_array::{
            Array, ArrayRef, BinaryArray, FixedSizeListArray, Float32Array, LargeBinaryArray, LargeStringArray, RecordBatch,
            StringArray, UInt64Array,
            builder::{LargeBinaryBuilder, StringBuilder},
        },
        arrow_schema::{ArrowError, DataType, Field},
        datafusion::{
            arrow::compute::concat_batches,
            logical_expr::Expr,
            prelude::{col, lit},
        },
    },
    index::DatasetIndexExt,
};
use lance_file::version::LanceFileVersion;
use lance_table::io::commit::CommitHandler;
use serde_json::{Map, Value};
use tokio::time::Instant;

use crate::{
    filter::ValidatedFilter,
    model::{
        MAX_FILTERABLE_METADATA_BYTES, MAX_TOTAL_METADATA_BYTES, VectorDistanceMetric, VectorInputError,
        validate_metadata_entries, validate_vector,
    },
    table_catalog::VECTOR_MAINTENANCE_MAX_BATCH_BYTES,
};

use super::{
    LanceManifestError, VectorIndexManifestSpec,
    files::KEY_BTREE_INDEX_NAME,
    filter::filter_expr,
    list_budget::{ArrowBatchAllocationGuard, ListVectorsMemoryBudget, guard_list_stream},
    schema::{
        FILTER_METADATA_COLUMN, KEY_COLUMN, PAYLOAD_METADATA_COLUMN, TEXT_TERMS_COLUMN, VECTOR_COLUMN, arrow_vector_schema,
    },
};

pub(super) const ANN_MIN_ROWS: u64 = 1_024;
pub(super) const KEY_BTREE_MIN_ROWS: u64 = 10_000;
pub(super) const IVF_SQ_MIN_ROWS: u64 = 25_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VectorSearchObservation {
    pub index_state: crate::table_catalog::VectorQueryIndexState,
    pub ann_index_kind: Option<crate::table_catalog::VectorIndexKind>,
    pub index_built: bool,
    pub index_used: bool,
    pub fallback_reason: crate::table_catalog::VectorQueryFallbackReason,
    pub rows_read: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AnnProofResolution {
    NoIndex {
        build_eligible: bool,
        eligible_kind: Option<crate::table_catalog::VectorIndexKind>,
    },
    Ready {
        partitions: usize,
        kind: crate::table_catalog::VectorIndexKind,
    },
    Fallback {
        kind: crate::table_catalog::VectorIndexKind,
        reason: crate::table_catalog::VectorQueryFallbackReason,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorRecord {
    pub key: String,
    pub data: Vec<f32>,
    pub metadata: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProjectedVector {
    pub key: String,
    pub data: Option<Vec<f32>>,
    pub metadata: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, Copy)]
pub struct VectorProjection {
    pub data: bool,
    pub metadata: bool,
}

impl VectorProjection {
    fn columns(self) -> Vec<&'static str> {
        let mut columns = vec![KEY_COLUMN];
        if self.data {
            columns.push(VECTOR_COLUMN);
        }
        if self.metadata {
            columns.push(FILTER_METADATA_COLUMN);
            columns.push(PAYLOAD_METADATA_COLUMN);
        }
        columns
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueryMatch {
    pub key: String,
    pub row_id: u64,
    pub distance_f64: f64,
}

struct RankedQueryMatch(QueryMatch);

impl Ord for RankedQueryMatch {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .distance_f64
            .total_cmp(&other.0.distance_f64)
            .then_with(|| self.0.key.as_bytes().cmp(other.0.key.as_bytes()))
            .then_with(|| self.0.row_id.cmp(&other.0.row_id))
    }
}

impl PartialOrd for RankedQueryMatch {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for RankedQueryMatch {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for RankedQueryMatch {}

#[derive(Debug, thiserror::Error)]
pub enum DatasetError {
    #[error("vector input is invalid")]
    InvalidVector(#[from] VectorInputError),
    #[error("Lance Dataset operation failed")]
    Engine(#[from] lance_core::Error),
    #[error("Lance Dataset Arrow value is invalid")]
    Arrow(#[from] ArrowError),
    #[error("Lance Dataset metadata is invalid JSON")]
    Json(#[from] serde_json::Error),
    #[error("Lance Dataset binding failed")]
    Manifest(#[from] LanceManifestError),
    #[error("Lance Dataset contains an invalid {column} value")]
    InvalidColumn { column: &'static str },
    #[error("text search requires an index created with a text terms column")]
    TextSearchRequiresNewIndex,
    #[error("Lance Dataset row offset exceeds the engine limit")]
    InvalidOffset,
    #[error("Lance Dataset query limit exceeds 10000")]
    InvalidQueryLimit,
    #[error("inverted query memory budget is exhausted")]
    TextQuerySaturated,
    #[error(transparent)]
    Budget(#[from] crate::table_catalog::VectorMaintenanceBudgetError),
    #[error("vector batch repeats a key at position {position}")]
    DuplicateInputKey { position: usize },
}

impl DatasetError {
    pub fn is_definite_conflict(&self) -> bool {
        let root: &(dyn std::error::Error + 'static) = self;
        matches!(
            self,
            Self::Engine(lance_core::Error::CommitConflict { .. } | lance_core::Error::RetryableCommitConflict { .. })
        ) || std::iter::successors(Some(root), |cause| cause.source()).any(|cause| {
            matches!(
                cause.downcast_ref::<LanceManifestError>(),
                Some(
                    LanceManifestError::ExpectedHeadConflict
                        | LanceManifestError::Catalog(crate::table_catalog::TableCatalogStoreError::Conflict(_))
                )
            )
        })
    }
}

pub fn validate_record_keys(records: &[VectorRecord]) -> Result<(), DatasetError> {
    validate_unique_keys(records.iter().map(|record| record.key.as_str()))
}

fn validate_unique_keys<'a>(values: impl Iterator<Item = &'a str>) -> Result<(), DatasetError> {
    let mut keys = BTreeSet::new();
    for (position, key) in values.enumerate() {
        if !keys.insert(key) {
            return Err(DatasetError::DuplicateInputKey { position });
        }
    }
    Ok(())
}

fn split_record_metadata(
    metadata: Option<&Map<String, Value>>,
    non_filterable_keys: &BTreeSet<String>,
) -> Result<(Option<String>, Option<Vec<u8>>), DatasetError> {
    let Some(metadata) = metadata else {
        return Ok((None, None));
    };
    validate_metadata_entries(metadata, non_filterable_keys)?;
    let full_json = serde_json::to_string(metadata)?;
    if full_json.len() > MAX_TOTAL_METADATA_BYTES {
        return Err(VectorInputError::MetadataTooLarge {
            size_bytes: full_json.len(),
        }
        .into());
    }
    if !metadata.keys().any(|key| non_filterable_keys.contains(key)) {
        if full_json.len() > MAX_FILTERABLE_METADATA_BYTES {
            return Err(VectorInputError::FilterableMetadataTooLarge {
                size_bytes: full_json.len(),
            }
            .into());
        }
        return Ok((Some(full_json), None));
    }

    let mut filter_map = Map::new();
    let mut payload_map = Map::new();
    for (key, value) in metadata {
        if non_filterable_keys.contains(key) {
            payload_map.insert(key.clone(), value.clone());
        } else {
            filter_map.insert(key.clone(), value.clone());
        }
    }
    let filter_json = serde_json::to_string(&filter_map)?;
    if filter_json.len() > MAX_FILTERABLE_METADATA_BYTES {
        return Err(VectorInputError::FilterableMetadataTooLarge {
            size_bytes: filter_json.len(),
        }
        .into());
    }
    let filter_col = (!filter_map.is_empty() || payload_map.is_empty()).then_some(filter_json);
    let payload_col = (!payload_map.is_empty())
        .then(|| serde_json::to_vec(&payload_map))
        .transpose()?;
    Ok((filter_col, payload_col))
}

pub(super) fn record_batch(records: &[VectorRecord], index: &VectorIndexManifestSpec) -> Result<RecordBatch, DatasetError> {
    validate_record_keys(records)?;
    let mut filter_builder = StringBuilder::with_capacity(records.len(), records.len() * 64);
    let mut payload_builder = LargeBinaryBuilder::with_capacity(records.len(), 0);
    for record in records {
        validate_vector(&record.data, index.dimension, index.distance_metric)?;
        let (filter_json, payload_bytes) = split_record_metadata(record.metadata.as_ref(), &index.non_filterable_metadata_keys)?;
        match filter_json {
            Some(json) => filter_builder.append_value(&json),
            None => filter_builder.append_null(),
        }
        match payload_bytes {
            Some(bytes) => payload_builder.append_value(&bytes),
            None => payload_builder.append_null(),
        }
    }
    let dimension = i32::try_from(index.dimension.get()).map_err(|_| DatasetError::InvalidColumn { column: VECTOR_COLUMN })?;
    let vector_field = Arc::new(Field::new("item", DataType::Float32, false));
    let data = Float32Array::from_iter_values(records.iter().flat_map(|record| record.data.iter().copied()));
    let vectors = FixedSizeListArray::try_new(vector_field, dimension, Arc::new(data), None)?;
    let schema = Arc::new(arrow_vector_schema(index.dimension)?);
    let terms = if index.search.fields.is_empty() {
        StringArray::new_null(records.len())
    } else {
        super::text::index_batch(records, &index.search)?
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(records.iter().map(|record| record.key.as_str()))),
        Arc::new(vectors),
        Arc::new(filter_builder.finish()),
        Arc::new(payload_builder.finish()),
        Arc::new(terms),
    ];
    Ok(RecordBatch::try_new(schema, columns)?)
}

type VectorBatchStream = BoxStream<'static, Result<Vec<ProjectedVector>, DatasetError>>;
type MeteredVectorBatchStream = BoxStream<'static, Result<MeteredVectorBatch, DatasetError>>;

const LIST_METADATA_BATCH_ROWS: usize = 16;
const LIST_DATA_BATCH_ROWS: usize = 64;
const LIST_KEY_BATCH_ROWS: usize = 256;
const LIST_METADATA_BATCH_SIZE_BYTES: u64 = 2 * 1024 * 1024;
const LIST_METADATA_IO_BUFFER_BYTES: u64 = 4 * 1024 * 1024;
const LIST_DATA_BATCH_SIZE_BYTES: u64 = 1024 * 1024;
const LIST_DATA_IO_BUFFER_BYTES: u64 = 2 * 1024 * 1024;
const LIST_KEY_BATCH_SIZE_BYTES: u64 = 256 * 1024;
const LIST_KEY_IO_BUFFER_BYTES: u64 = 512 * 1024;
const LIST_METADATA_TAKE_IO_PARALLELISM: u32 = 2;
const LIST_COMPACT_TAKE_IO_PARALLELISM: u32 = 1;

/// Bounded Arrow `RecordBatch` cursor supporting O(1) per-row processed-byte metering
/// and on-demand single-row decoding without upfront whole-batch JSON materialization.
pub struct MeteredVectorBatch {
    batch: RecordBatch,
    projection: VectorProjection,
    _allocation: Option<ArrowBatchAllocationGuard>,
}

impl MeteredVectorBatch {
    pub(super) fn try_new(
        batch: RecordBatch,
        projection: VectorProjection,
        budget: Option<&Arc<ListVectorsMemoryBudget>>,
    ) -> Result<Self, DatasetError> {
        let _ = required_array::<StringArray>(&batch, KEY_COLUMN)?;
        if projection.data {
            let vectors = required_array::<FixedSizeListArray>(&batch, VECTOR_COLUMN)?;
            if vectors
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .is_none_or(|values| values.null_count() != 0)
            {
                return Err(DatasetError::InvalidColumn { column: VECTOR_COLUMN });
            }
        }
        if projection.metadata {
            let _ = batch
                .column_by_name(FILTER_METADATA_COLUMN)
                .ok_or(DatasetError::InvalidColumn {
                    column: FILTER_METADATA_COLUMN,
                })?;
            let _ = batch
                .column_by_name(PAYLOAD_METADATA_COLUMN)
                .ok_or(DatasetError::InvalidColumn {
                    column: PAYLOAD_METADATA_COLUMN,
                })?;
        }
        let allocation = budget.map(|pool| pool.track_arrow_batch(batch.get_array_memory_size()));
        Ok(Self {
            batch,
            projection,
            _allocation: allocation,
        })
    }

    pub fn len(&self) -> usize {
        self.batch.num_rows()
    }

    pub fn is_empty(&self) -> bool {
        self.batch.num_rows() == 0
    }

    pub fn array_memory_size(&self) -> usize {
        self.batch.get_array_memory_size()
    }

    /// Computes the raw dataset bytes processed across the projected columns for `row`
    /// directly from Arrow buffers without JSON parsing or serialization.
    pub fn row_processed_bytes(&self, row: usize) -> Result<usize, DatasetError> {
        if row >= self.batch.num_rows() {
            return Err(DatasetError::InvalidOffset);
        }
        let keys = required_array::<StringArray>(&self.batch, KEY_COLUMN)?;
        let mut total = keys.value(row).len();
        if self.projection.data {
            let vectors = required_array::<FixedSizeListArray>(&self.batch, VECTOR_COLUMN)?;
            let values = vectors.value(row);
            let values = values
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or(DatasetError::InvalidColumn { column: VECTOR_COLUMN })?;
            if values.null_count() != 0 {
                return Err(DatasetError::InvalidColumn { column: VECTOR_COLUMN });
            }
            let vector_bytes = values
                .len()
                .checked_mul(std::mem::size_of::<f32>())
                .ok_or(DatasetError::InvalidOffset)?;
            total = total.checked_add(vector_bytes).ok_or(DatasetError::InvalidOffset)?;
        }
        if self.projection.metadata {
            let filter_col = self
                .batch
                .column_by_name(FILTER_METADATA_COLUMN)
                .ok_or(DatasetError::InvalidColumn {
                    column: FILTER_METADATA_COLUMN,
                })?;
            let payload_col = self
                .batch
                .column_by_name(PAYLOAD_METADATA_COLUMN)
                .ok_or(DatasetError::InvalidColumn {
                    column: PAYLOAD_METADATA_COLUMN,
                })?;
            if let Some(filter_bytes) = array_json_bytes(filter_col, row, FILTER_METADATA_COLUMN)? {
                total = total.checked_add(filter_bytes.len()).ok_or(DatasetError::InvalidOffset)?;
            }
            if let Some(payload_bytes) = array_json_bytes(payload_col, row, PAYLOAD_METADATA_COLUMN)? {
                total = total.checked_add(payload_bytes.len()).ok_or(DatasetError::InvalidOffset)?;
            }
        }
        Ok(total)
    }

    /// Decodes a single projected row after it has been admitted within the page budget.
    pub fn decode_row(&self, row: usize) -> Result<ProjectedVector, DatasetError> {
        decode_single_row(&self.batch, self.projection, row)
    }

    /// Decodes all rows in this batch.
    pub fn decode_all(&self) -> Result<Vec<ProjectedVector>, DatasetError> {
        decode_records(&self.batch, self.projection)
    }
}

pub(super) fn put(
    dataset: Arc<Dataset>,
    mut batch: RecordBatch,
    handler: Arc<dyn CommitHandler>,
) -> BoxFuture<'static, Result<Dataset, DatasetError>> {
    Box::pin(async move {
        // Match the validated base so older readers can reopen new fragments on rollback.
        if dataset.schema().field(TEXT_TERMS_COLUMN).is_none() {
            let terms = batch.schema().index_of(TEXT_TERMS_COLUMN)?;
            if batch.column(terms).null_count() != batch.num_rows() {
                return Err(DatasetError::InvalidColumn {
                    column: TEXT_TERMS_COLUMN,
                });
            }
            batch.remove_column(terms);
        }
        let uncommitted = MergeInsertBuilder::try_new(dataset.clone(), vec![KEY_COLUMN.to_string()])?
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .write_mode(MergeInsertWriteMode::RewriteRows)
            .use_index(true)
            .data_storage_version(LanceFileVersion::V2_2)
            .conflict_retries(0)
            .commit_retries(0)
            .skip_auto_cleanup(true)
            .try_build()?
            .execute_uncommitted_batches(vec![batch])
            .await?;
        let mut commit = commit_builder(dataset, handler);
        if let Some(affected_rows) = uncommitted.affected_rows {
            commit = commit.with_affected_rows(affected_rows);
        }
        Ok(commit.execute(uncommitted.transaction).await?)
    })
}

pub(super) fn delete<'a>(
    dataset: Arc<Dataset>,
    keys: &'a [String],
    handler: Arc<dyn CommitHandler>,
) -> BoxFuture<'a, Result<Option<Dataset>, DatasetError>> {
    Box::pin(async move {
        let uncommitted = DeleteBuilder::from_expr(dataset.clone(), key_filter(keys))
            .conflict_retries(0)
            .execute_uncommitted()
            .await?;
        if uncommitted.num_deleted_rows == 0 {
            return Ok(None);
        }
        let mut commit = commit_builder(dataset, handler);
        if let Some(affected_rows) = uncommitted.affected_rows {
            commit = commit.with_affected_rows(affected_rows);
        }
        Ok(Some(commit.execute(uncommitted.transaction).await?))
    })
}

/// Publish only the new table binding. All data files and existing index
/// coverage stay attached to their original fragments.
pub(super) async fn commit_search(
    dataset: Arc<Dataset>,
    metadata: std::collections::HashMap<String, String>,
    handler: Arc<dyn CommitHandler>,
) -> Result<(), DatasetError> {
    use lance::dataset::transaction::{Operation, Transaction, translate_config_updates};
    let operation = Operation::UpdateConfig {
        config_updates: None,
        table_metadata_updates: Some(translate_config_updates(&metadata, &[])),
        schema_metadata_updates: None,
        field_metadata_updates: Default::default(),
    };
    let transaction = Transaction::new(dataset.manifest().version, operation, None);
    commit_builder(dataset, handler).execute(transaction).await?;
    Ok(())
}

pub(super) const TEXT_BUILD_MAX_ROWS: usize = 4096;
const TEXT_BUILD_MAX_METADATA_BYTES: usize = 8 * 1024 * 1024;
// Bound transient JSON expansion independently of the amount committed. A
// single legal row fits even when its metadata is split across both columns.
const TEXT_BUILD_DECODE_BYTES: usize = 256 * 1024;
const TEXT_BUILD_SCAN_ROWS: usize = 128;

/// Select a prefix at the current scan position. Unselected rows stay in the
/// old fragments and are visible to the next worker, including after restart.
fn text_build_prefix(batch: &RecordBatch, start: usize, remaining: usize) -> Result<(usize, usize), DatasetError> {
    let limit = remaining.min(TEXT_BUILD_DECODE_BYTES);
    let mut bytes = 0usize;
    let mut rows = 0;
    for row in start..batch.num_rows() {
        let mut next = bytes;
        for column in [FILTER_METADATA_COLUMN, PAYLOAD_METADATA_COLUMN] {
            let array = batch.column_by_name(column).ok_or(DatasetError::InvalidColumn { column })?;
            if let Some(value) = array_json_bytes(array, row, column)? {
                next = next.checked_add(value.len()).ok_or(DatasetError::InvalidOffset)?;
            }
        }
        if next > limit {
            break;
        }
        bytes = next;
        rows += 1;
    }
    Ok((rows, bytes))
}

fn encode_text_chunk(batch: &RecordBatch, index: &VectorIndexManifestSpec) -> Result<RecordBatch, DatasetError> {
    let projection = VectorProjection {
        data: true,
        metadata: true,
    };
    let records = decode_records(batch, projection)?
        .into_iter()
        .map(|record| {
            Ok(VectorRecord {
                key: record.key,
                data: record.data.ok_or(DatasetError::InvalidColumn { column: VECTOR_COLUMN })?,
                metadata: record.metadata,
            })
        })
        .collect::<Result<Vec<_>, DatasetError>>()?;
    record_batch(&records, index)
}

/// Rewrite only live rows from fragments that predate the build. RewriteRows
/// allocates new fragment IDs, so a concurrent put or delete can only reduce
/// the remaining population. Compaction is excluded until activation.
pub(super) async fn text_build_batch(
    dataset: &Dataset,
    max_fragment_id: u64,
    index: &VectorIndexManifestSpec,
    deadline: Instant,
    check_admission: impl Fn() -> Result<(), LanceManifestError>,
) -> Result<Option<RecordBatch>, DatasetError> {
    let fragments = dataset
        .manifest()
        .fragments
        .iter()
        .filter(|fragment| fragment.id <= max_fragment_id && fragment.num_rows() != Some(0))
        .take(TEXT_BUILD_MAX_ROWS)
        .cloned()
        .collect::<Vec<_>>();
    if fragments.is_empty() {
        return Ok(None);
    }
    let projection = VectorProjection {
        data: true,
        metadata: true,
    };
    let mut scanner = dataset.scan();
    scanner
        .with_fragments(fragments)
        .project(&projection.columns())?
        .scan_in_order(true)
        .use_scalar_index(false)
        .batch_size(TEXT_BUILD_SCAN_ROWS)
        .batch_size_bytes(512 * 1024)
        .batch_readahead(1)
        .fragment_readahead(1)
        .io_buffer_size(8 * 1024 * 1024)
        .limit(Some(i64::try_from(TEXT_BUILD_MAX_ROWS).map_err(|_| DatasetError::InvalidOffset)?), None)?;
    let mut stream = scanner.try_into_stream().await?;
    let mut chunks = Vec::new();
    let mut remaining = TEXT_BUILD_MAX_METADATA_BYTES;
    let mut encoded_bytes = 0u64;
    // Always admit the first chunk for progress on slow storage. The deadline
    // stops admission of more rows, never an in-flight Catalog publication.
    'scan: while chunks.is_empty() || Instant::now() < deadline {
        check_admission()?;
        let Some(batch) = stream.try_next().await? else {
            break;
        };
        let mut start = 0;
        while start < batch.num_rows() {
            check_admission()?;
            if !chunks.is_empty() && Instant::now() >= deadline {
                break 'scan;
            }
            let (rows, bytes) = text_build_prefix(&batch, start, remaining)?;
            if rows == 0 {
                if chunks.is_empty() {
                    return Err(DatasetError::InvalidColumn {
                        column: PAYLOAD_METADATA_COLUMN,
                    });
                }
                break 'scan;
            }
            let source = batch.slice(start, rows);
            let spec = index.clone();
            let chunk = tokio::task::spawn_blocking(move || encode_text_chunk(&source, &spec))
                .await
                .map_err(|source| LanceManifestError::Storage {
                    operation: "compute historical text terms",
                    source: Box::new(source),
                })??;
            // Include the encoded terms and the actual vector and metadata
            // buffers. A chunk that would overflow remains entirely pending.
            let next = encoded_bytes
                .checked_add(chunk.get_array_memory_size() as u64)
                .ok_or(DatasetError::InvalidOffset)?;
            if next > VECTOR_MAINTENANCE_MAX_BATCH_BYTES {
                if chunks.is_empty() {
                    return Err(crate::table_catalog::VectorMaintenanceBudgetError::Exceeded {
                        requested_bytes: next,
                        limit_bytes: VECTOR_MAINTENANCE_MAX_BATCH_BYTES,
                    }
                    .into());
                }
                break 'scan;
            }
            encoded_bytes = next;
            remaining -= bytes;
            chunks.push(chunk);
            start += rows;
        }
    }
    drop(stream);
    check_admission()?;
    if chunks.is_empty() {
        return Ok(None);
    }
    if chunks.len() == 1 {
        return Ok(chunks.pop());
    }
    let batch = tokio::task::spawn_blocking(move || {
        let first = chunks.first().ok_or(LanceManifestError::CorruptManifest {
            reason: "pending text fragments contain no live rows",
        })?;
        let batch = concat_batches(&first.schema(), &chunks)?;
        // Reject duplicate keys spanning chunks before the merge.
        let keys = required_array::<StringArray>(&batch, KEY_COLUMN)?;
        validate_unique_keys((0..keys.len()).map(|i| keys.value(i)))?;
        Ok::<_, DatasetError>(batch)
    })
    .await
    .map_err(|source| LanceManifestError::Storage {
        operation: "combine historical text terms",
        source: Box::new(source),
    })??;
    Ok(Some(batch))
}

fn commit_builder(dataset: Arc<Dataset>, handler: Arc<dyn CommitHandler>) -> CommitBuilder<'static> {
    CommitBuilder::new(dataset)
        .with_commit_handler(handler)
        .with_storage_format(LanceFileVersion::V2_2)
        .with_max_retries(0)
        .with_skip_auto_cleanup(true)
}

fn key_filter(keys: &[String]) -> Expr {
    col(KEY_COLUMN).in_list(keys.iter().cloned().map(lit).collect(), false)
}

pub(super) fn get<'a>(
    dataset: &'a Dataset,
    keys: &'a [String],
    projection: VectorProjection,
) -> BoxFuture<'a, Result<Vec<ProjectedVector>, DatasetError>> {
    Box::pin(async move {
        get_with_observation(dataset, keys, projection)
            .await
            .map(|(records, _)| records)
    })
}

pub(super) fn get_with_observation<'a>(
    dataset: &'a Dataset,
    keys: &'a [String],
    projection: VectorProjection,
) -> BoxFuture<'a, Result<(Vec<ProjectedVector>, bool), DatasetError>> {
    Box::pin(async move {
        if keys.is_empty() || dataset.count_rows(None).await? == 0 {
            return Ok((Vec::new(), false));
        }
        let has_live_key_index = dataset
            .load_indices()
            .await?
            .iter()
            .any(|index| index.name == KEY_BTREE_INDEX_NAME && index_covers_live_fragments(dataset, index));
        let mut scanner = dataset.scan();
        scanner
            .project(&projection.columns())?
            .use_scalar_index(has_live_key_index)
            .filter_expr(key_filter(keys));
        let (plan, mut stream) = execute_scanner_with_plan(&scanner, None).await?;
        let mut records = Vec::new();
        while let Some(batch) = stream.try_next().await? {
            records.extend(decode_records(&batch, projection)?);
        }
        drop(stream);
        let used_key_index = has_live_key_index && plan_uses_scalar_index(plan.as_ref());
        Ok((records, used_key_index))
    })
}

fn list_batch_row_target(projection: VectorProjection, max_segment_rows: Option<usize>) -> usize {
    let base = if projection.metadata {
        LIST_METADATA_BATCH_ROWS
    } else if projection.data {
        LIST_DATA_BATCH_ROWS
    } else {
        LIST_KEY_BATCH_ROWS
    };
    max_segment_rows.map_or(base, |cap| base.min(cap)).max(1)
}

fn list_scan_buffer_limits(projection: VectorProjection) -> (u64, u64) {
    if projection.metadata {
        (LIST_METADATA_BATCH_SIZE_BYTES, LIST_METADATA_IO_BUFFER_BYTES)
    } else if projection.data {
        (LIST_DATA_BATCH_SIZE_BYTES, LIST_DATA_IO_BUFFER_BYTES)
    } else {
        (LIST_KEY_BATCH_SIZE_BYTES, LIST_KEY_IO_BUFFER_BYTES)
    }
}

pub(super) fn list_metered_stream<'a>(
    dataset: &'a Dataset,
    offset: u64,
    stride: NonZeroU8,
    projection: VectorProjection,
    max_rows: Option<NonZeroUsize>,
    budget: Option<Arc<ListVectorsMemoryBudget>>,
) -> BoxFuture<'a, Result<MeteredVectorBatchStream, DatasetError>> {
    Box::pin(async move {
        let offset = i64::try_from(offset).map_err(|_| DatasetError::InvalidOffset)?;
        let stride_usize = usize::from(stride.get());
        // Inspect at most `max_rows + 1` rows in this segment so `ListVectors` never scans
        // beyond the page boundary plus one lookahead row for `nextToken` detection.
        let max_segment_rows = max_rows
            .map(|limit| limit.get().checked_add(1).ok_or(DatasetError::InvalidOffset))
            .transpose()?;
        let scan_limit = match max_rows {
            Some(limit) => {
                let rows = limit
                    .get()
                    .checked_mul(stride_usize)
                    .and_then(|product| product.checked_add(1))
                    .ok_or(DatasetError::InvalidOffset)?;
                Some(i64::try_from(rows).map_err(|_| DatasetError::InvalidOffset)?)
            }
            None => None,
        };
        let target_rows = list_batch_row_target(projection, max_segment_rows);
        let (batch_size_bytes, io_buffer_bytes) = list_scan_buffer_limits(projection);

        let mut scanner = dataset.scan();
        scanner
            .scan_in_order(true)
            .use_scalar_index(false)
            .batch_size(target_rows)
            .batch_size_bytes(batch_size_bytes)
            .batch_readahead(1)
            .fragment_readahead(1)
            .io_buffer_size(io_buffer_bytes)
            .limit(scan_limit, Some(offset))?;
        if stride_usize > 1 {
            // Scan live row IDs in snapshot order with compact `_rowid` buffers, then fetch the
            // requested columns only for this segment in bounded chunks.
            let id_batch_rows = target_rows.saturating_mul(stride_usize).max(stride_usize);
            scanner
                .empty_project()?
                .with_row_id()
                .batch_size(id_batch_rows)
                .batch_size_bytes(LIST_KEY_BATCH_SIZE_BYTES)
                .io_buffer_size(LIST_KEY_IO_BUFFER_BYTES);
            let stream = scanner.try_into_stream().await?;
            let stream_guard = budget.as_ref().map(ListVectorsMemoryBudget::track_stream);
            let dataset = dataset.clone();
            let mut skip = 0;
            let mut batch_ordinal = 0_usize;
            let inner = stream
                .map(move |batch| {
                    let batch = batch?;
                    let ids = required_array::<UInt64Array>(&batch, "_rowid")?;
                    let selected: Vec<u64> = (skip..ids.len()).step_by(stride_usize).map(|row| ids.value(row)).collect();
                    skip = (skip + stride_usize - ids.len() % stride_usize) % stride_usize;
                    let chunks: Vec<Result<Vec<u64>, DatasetError>> =
                        selected.chunks(target_rows).map(|chunk| Ok(chunk.to_vec())).collect();
                    Ok::<_, DatasetError>(futures::stream::iter(chunks))
                })
                .try_flatten()
                .and_then(move |ids| {
                    let dataset = dataset.clone();
                    let budget = budget.clone();
                    let ordinal = batch_ordinal;
                    batch_ordinal = batch_ordinal.saturating_add(1);
                    async move {
                        let metered = take_metered_rows(&dataset, &ids, projection, budget.as_ref()).await?;
                        #[cfg(any(test, feature = "test-support"))]
                        if let Some(pool) = &budget {
                            pool.run_batch_hook(ordinal).await;
                        }
                        #[cfg(not(any(test, feature = "test-support")))]
                        let _ = ordinal;
                        Ok(metered)
                    }
                })
                .boxed();
            return Ok(guard_list_stream(inner, stream_guard));
        }
        scanner.project(&projection.columns())?;
        let stream = scanner.try_into_stream().await?;
        let stream_guard = budget.as_ref().map(ListVectorsMemoryBudget::track_stream);
        let mut batch_ordinal = 0_usize;
        let inner = stream
            .map_err(DatasetError::from)
            .and_then(move |batch| {
                let budget = budget.clone();
                let ordinal = batch_ordinal;
                batch_ordinal = batch_ordinal.saturating_add(1);
                async move {
                    let metered = MeteredVectorBatch::try_new(batch, projection, budget.as_ref())?;
                    #[cfg(any(test, feature = "test-support"))]
                    if let Some(pool) = &budget {
                        pool.run_batch_hook(ordinal).await;
                    }
                    #[cfg(not(any(test, feature = "test-support")))]
                    let _ = ordinal;
                    Ok(metered)
                }
            })
            .boxed();
        Ok(guard_list_stream(inner, stream_guard))
    })
}

pub(super) fn list_stream<'a>(
    dataset: &'a Dataset,
    offset: u64,
    stride: NonZeroU8,
    projection: VectorProjection,
) -> BoxFuture<'a, Result<VectorBatchStream, DatasetError>> {
    Box::pin(async move {
        let stream = list_metered_stream(dataset, offset, stride, projection, None, None).await?;
        Ok(stream.and_then(|batch| std::future::ready(batch.decode_all())).boxed())
    })
}

#[cfg(any(test, feature = "test-support"))]
pub(super) async fn list_batch(
    dataset: &Dataset,
    offset: u64,
    max_rows: NonZeroUsize,
    projection: VectorProjection,
) -> Result<Vec<ProjectedVector>, DatasetError> {
    let offset = i64::try_from(offset).map_err(|_| DatasetError::InvalidOffset)?;
    let limit = i64::try_from(max_rows.get()).map_err(|_| DatasetError::InvalidOffset)?;
    let mut scanner = dataset.scan();
    scanner
        .project(&projection.columns())?
        .scan_in_order(true)
        .use_scalar_index(false)
        .limit(Some(limit), Some(offset))?;
    let batch = scanner.try_into_batch().await?;
    decode_records(&batch, projection)
}

#[cfg(test)]
pub(super) fn query_matches<'a>(
    dataset: &'a Dataset,
    query: &'a [f32],
    index: &'a VectorIndexManifestSpec,
    top_k: NonZeroUsize,
    filter: Option<ValidatedFilter>,
    ann_partitions: Option<usize>,
    ann_completed: &'a std::sync::atomic::AtomicUsize,
) -> BoxFuture<'a, Result<Vec<QueryMatch>, DatasetError>> {
    let ann_proof = match ann_partitions {
        Some(partitions) => AnnProofResolution::Ready {
            partitions,
            kind: crate::table_catalog::VectorIndexKind::IvfFlat,
        },
        None => AnnProofResolution::NoIndex {
            build_eligible: false,
            eligible_kind: None,
        },
    };
    Box::pin(async move {
        query_matches_with_observation(dataset, query, index, top_k, filter, ann_proof, ann_completed)
            .await
            .map(|(matches, _)| matches)
    })
}

pub(super) fn query_matches_with_observation<'a>(
    dataset: &'a Dataset,
    query: &'a [f32],
    index: &'a VectorIndexManifestSpec,
    top_k: NonZeroUsize,
    filter: Option<ValidatedFilter>,
    ann_proof: AnnProofResolution,
    #[cfg(test)] ann_completed: &'a std::sync::atomic::AtomicUsize,
) -> BoxFuture<'a, Result<(Vec<QueryMatch>, VectorSearchObservation), DatasetError>> {
    Box::pin(async move {
        use crate::table_catalog::{VectorQueryFallbackReason, VectorQueryIndexState};

        validate_vector(query, index.dimension, index.distance_metric)?;
        if top_k.get() > 10_000 {
            return Err(DatasetError::InvalidQueryLimit);
        }
        let query_norm = if index.distance_metric == VectorDistanceMetric::Cosine {
            query.iter().map(|value| f64::from(*value).powi(2)).sum::<f64>().sqrt()
        } else {
            0.0
        };

        let mut rows_read: u64 = 0;
        let (index_state, ann_index_kind, index_built, fallback_reason) = match ann_proof {
            AnnProofResolution::NoIndex {
                build_eligible,
                eligible_kind,
            } => (
                if build_eligible {
                    VectorQueryIndexState::BuildEligible
                } else {
                    VectorQueryIndexState::NotEligible
                },
                eligible_kind,
                false,
                VectorQueryFallbackReason::None,
            ),
            AnnProofResolution::Fallback { kind, reason } => {
                (VectorQueryIndexState::BuildCompletedUnused, Some(kind), true, reason)
            }
            AnnProofResolution::Ready { partitions, kind } => {
                if !numeric_vector_eligible(query, index.distance_metric) {
                    (
                        VectorQueryIndexState::BuildCompletedUnused,
                        Some(kind),
                        true,
                        VectorQueryFallbackReason::QueryNumericIneligible,
                    )
                } else {
                    match ann_query_matches(dataset, query, index, top_k, filter.clone(), partitions).await? {
                        AnnExecutionOutcome::Hit {
                            matches,
                            rows_read: ann_rows,
                        } => {
                            #[cfg(test)]
                            ann_completed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            return Ok((
                                matches,
                                VectorSearchObservation {
                                    index_state: VectorQueryIndexState::QueryUsedIndex,
                                    ann_index_kind: Some(kind),
                                    index_built: true,
                                    index_used: true,
                                    fallback_reason: VectorQueryFallbackReason::None,
                                    rows_read: ann_rows,
                                },
                            ));
                        }
                        AnnExecutionOutcome::Fallback {
                            reason,
                            rows_read: probe_rows,
                        } => {
                            rows_read = rows_read.saturating_add(probe_rows);
                            (VectorQueryIndexState::BuildCompletedUnused, Some(kind), true, reason)
                        }
                    }
                }
            }
        };

        let mut scanner = dataset.scan();
        scanner
            .project(&[KEY_COLUMN, VECTOR_COLUMN])?
            .with_row_id()
            .prefilter(true)
            .use_scalar_index(false)
            .scan_in_order(true)
            .batch_size(256)
            .batch_size_bytes(4 * 1024 * 1024)
            .batch_readahead(1)
            .fragment_readahead(1)
            .io_buffer_size(8 * 1024 * 1024);
        if let Some(filter) = filter {
            scanner.filter_expr(filter_expr(filter));
        }
        let (plan, mut stream) = execute_scanner_with_plan(&scanner, Some(256)).await?;
        let mut matches = BinaryHeap::<RankedQueryMatch>::with_capacity(top_k.get());
        let mut yielded_rows: u64 = 0;
        while let Some(batch) = stream.try_next().await? {
            yielded_rows = yielded_rows.saturating_add(batch.num_rows() as u64);
            let keys = required_array::<StringArray>(&batch, KEY_COLUMN)?;
            let row_ids = required_array::<UInt64Array>(&batch, "_rowid")?;
            let vectors = required_array::<FixedSizeListArray>(&batch, VECTOR_COLUMN)?;
            for row in 0..batch.num_rows() {
                let values = vectors.value(row);
                let values = values
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or(DatasetError::InvalidColumn { column: VECTOR_COLUMN })?;
                if values.null_count() != 0 {
                    return Err(DatasetError::InvalidColumn { column: VECTOR_COLUMN });
                }
                validate_vector(values.values(), index.dimension, index.distance_metric)
                    .map_err(|_| DatasetError::InvalidColumn { column: VECTOR_COLUMN })?;
                let candidate = RankedQueryMatch(QueryMatch {
                    key: keys.value(row).to_string(),
                    row_id: row_ids.value(row),
                    distance_f64: distance_f64(query, values.values(), index.distance_metric, query_norm),
                });
                if matches.len() < top_k.get() {
                    matches.push(candidate);
                } else if let Some(mut farthest) = matches.peek_mut()
                    && candidate < *farthest
                {
                    *farthest = candidate;
                }
            }
            tokio::task::yield_now().await;
        }
        drop(stream);
        rows_read = rows_read.saturating_add(plan_dataset_rows_read(plan.as_ref()).max(yielded_rows));
        let results = matches.into_sorted_vec().into_iter().map(|value| value.0).collect();
        Ok((
            results,
            VectorSearchObservation {
                index_state,
                ann_index_kind,
                index_built,
                index_used: false,
                fallback_reason,
                rows_read,
            },
        ))
    })
}

fn distance_f64(query: &[f32], vector: &[f32], metric: VectorDistanceMetric, query_norm: f64) -> f64 {
    // At most 4096 finite float32 components keep all products and sums within
    // float64's finite range, including the smallest float32 subnormal norms.
    let distance = match metric {
        VectorDistanceMetric::Euclidean => query
            .iter()
            .zip(vector)
            .map(|(query_value, vector_value)| (f64::from(*query_value) - f64::from(*vector_value)).powi(2))
            .sum::<f64>()
            .sqrt(),
        VectorDistanceMetric::Cosine => {
            let (dot, norm_squared) = query.iter().zip(vector).fold((0.0, 0.0), |(dot, norm_squared), (q, v)| {
                let q = f64::from(*q);
                let v = f64::from(*v);
                (dot + q * v, norm_squared + v * v)
            });
            (1.0 - dot / (query_norm * norm_squared.sqrt())).clamp(0.0, 2.0)
        }
    };
    if distance == 0.0 { 0.0 } else { distance }
}

pub(super) fn take_rows<'a>(
    dataset: &'a Dataset,
    row_ids: &'a [u64],
    projection: VectorProjection,
) -> BoxFuture<'a, Result<Vec<ProjectedVector>, DatasetError>> {
    Box::pin(async move {
        let projection_request = ProjectionRequest::from_columns(projection.columns(), dataset.schema());
        let batch = dataset.take_rows(row_ids, projection_request).await?;
        decode_records(&batch, projection)
    })
}

fn take_metered_rows<'a>(
    dataset: &'a Dataset,
    row_ids: &'a [u64],
    projection: VectorProjection,
    budget: Option<&'a Arc<ListVectorsMemoryBudget>>,
) -> BoxFuture<'a, Result<MeteredVectorBatch, DatasetError>> {
    Box::pin(async move {
        let projection_request = ProjectionRequest::from_columns(projection.columns(), dataset.schema());
        let io_parallelism = if projection.metadata {
            LIST_METADATA_TAKE_IO_PARALLELISM
        } else {
            LIST_COMPACT_TAKE_IO_PARALLELISM
        };
        let batch = Arc::new(dataset.clone())
            .take_builder(row_ids, projection_request)?
            .with_io_parallelism(io_parallelism)
            .execute()
            .await?;
        MeteredVectorBatch::try_new(batch, projection, budget)
    })
}

/// Build and execute a Lance `Scanner` physical plan while retaining the root `ExecutionPlan`
/// handle so [`plan_dataset_rows_read`] can read operator-level row counters even when a filter
/// discards rows before output or a caller stops consuming the stream early.
pub(super) async fn execute_scanner_with_plan(
    scanner: &lance::dataset::scanner::Scanner,
    batch_size: Option<usize>,
) -> Result<
    (
        Arc<dyn lance::deps::datafusion::physical_plan::ExecutionPlan>,
        lance::dataset::scanner::DatasetRecordBatchStream,
    ),
    DatasetError,
> {
    let plan = scanner.create_plan().await?;
    let stream = lance_datafusion::exec::execute_plan(
        plan.clone(),
        lance_datafusion::exec::LanceExecutionOptions {
            batch_size,
            ..Default::default()
        },
    )?;
    Ok((plan, lance::dataset::scanner::DatasetRecordBatchStream::new(stream)))
}

/// Count base dataset rows examined by a Lance `Scanner` physical plan without double-counting
/// late column materialization (`FilteredReadExec` / `TakeExec`) on top of an already-counted
/// dataset scan subtree.
///
/// - Leaf/source dataset scans (`FilteredReadExec` / `OrderedIndexScanExec` via `"rows_scanned"`,
///   and `LanceScanExec` / `LancePushdownScanExec` via `output_rows`) report all live dataset rows
///   read from fragments, including rows later rejected by a metadata filter predicate.
/// - Disjoint branches (e.g. `UnionExec` combining ANN indexed candidates + unindexed delta
///   fragments, or `ANNSubIndexExec` combining IVF partitions + a `FilteredRowIds` prefilter scan)
///   are summed across children.
/// - Parent column-take operators (`FilteredReadExec` / `TakeExec`) only materialize remaining
///   projected columns for a subset of rows emitted by their child subtree (`own <= children` when
///   the child scanned dataset rows, or `children == 0` when the child searched only an auxiliary
///   index such as unfiltered `ANNSubIndexExec`), so `children_rows.max(own_dataset_rows)` counts
///   each examined dataset row once per scan pass.
pub(super) fn index_covers_live_fragments(dataset: &Dataset, index_metadata: &lance_table::format::IndexMetadata) -> bool {
    let Some(covered) = index_metadata.fragment_bitmap.as_ref() else {
        return false;
    };
    dataset.get_fragments().into_iter().any(|fragment| {
        fragment.metadata().num_rows() != Some(0) && u32::try_from(fragment.id()).is_ok_and(|id| covered.contains(id))
    })
}

pub(super) fn plan_uses_ann_index(node: &dyn lance::deps::datafusion::physical_plan::ExecutionPlan) -> bool {
    matches!(node.name(), "ANNSubIndexExec" | "ANNIVFPartitionExec" | "ANNIvfBatchExec")
        || node.children().iter().any(|child| plan_uses_ann_index(child.as_ref()))
}

pub(super) fn plan_uses_scalar_index(node: &dyn lance::deps::datafusion::physical_plan::ExecutionPlan) -> bool {
    matches!(node.name(), "ScalarIndexExec" | "MaterializeIndexExec")
        || node.children().iter().any(|child| plan_uses_scalar_index(child.as_ref()))
}

pub(super) fn plan_dataset_rows_read(node: &dyn lance::deps::datafusion::physical_plan::ExecutionPlan) -> u64 {
    let children_rows = node
        .children()
        .iter()
        .fold(0_u64, |acc, child| acc.saturating_add(plan_dataset_rows_read(child.as_ref())));
    let own_dataset_rows = match node.name() {
        "FilteredReadExec" | "OrderedIndexScanExec" => node
            .metrics()
            .and_then(|metrics| metrics.sum_by_name("rows_scanned"))
            .map_or(0, |value| u64::try_from(value.as_usize()).unwrap_or(u64::MAX)),
        "LanceScanExec" | "LancePushdownScanExec" | "TakeExec" => node
            .metrics()
            .and_then(|metrics| metrics.output_rows())
            .map_or(0, |rows| u64::try_from(rows).unwrap_or(u64::MAX)),
        _ => 0,
    };
    children_rows.max(own_dataset_rows)
}

pub(super) fn column_array<'a, T: Array + 'static>(batch: &'a RecordBatch, column: &'static str) -> Result<&'a T, DatasetError> {
    batch
        .column_by_name(column)
        .and_then(|values| values.as_any().downcast_ref::<T>())
        .ok_or(DatasetError::InvalidColumn { column })
}

pub(super) fn required_array<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    column: &'static str,
) -> Result<&'a T, DatasetError> {
    let values: &T = column_array(batch, column)?;
    if values.null_count() > 0 {
        return Err(DatasetError::InvalidColumn { column });
    }
    Ok(values)
}

fn decode_single_row(batch: &RecordBatch, projection: VectorProjection, row: usize) -> Result<ProjectedVector, DatasetError> {
    if row >= batch.num_rows() {
        return Err(DatasetError::InvalidOffset);
    }
    let keys = required_array::<StringArray>(batch, KEY_COLUMN)?;
    let data = if projection.data {
        let vectors = required_array::<FixedSizeListArray>(batch, VECTOR_COLUMN)?;
        let values = vectors.value(row);
        let values = values
            .as_any()
            .downcast_ref::<Float32Array>()
            .ok_or(DatasetError::InvalidColumn { column: VECTOR_COLUMN })?;
        if values.null_count() != 0 || values.values().iter().any(|value| !value.is_finite()) {
            return Err(DatasetError::InvalidColumn { column: VECTOR_COLUMN });
        }
        Some(values.values().to_vec())
    } else {
        None
    };
    let metadata = if projection.metadata {
        let filter_col = batch
            .column_by_name(FILTER_METADATA_COLUMN)
            .ok_or(DatasetError::InvalidColumn {
                column: FILTER_METADATA_COLUMN,
            })?;
        let payload_col = batch
            .column_by_name(PAYLOAD_METADATA_COLUMN)
            .ok_or(DatasetError::InvalidColumn {
                column: PAYLOAD_METADATA_COLUMN,
            })?;
        decode_record_metadata(filter_col, payload_col, row)?
    } else {
        None
    };
    Ok(ProjectedVector {
        key: keys.value(row).to_string(),
        data,
        metadata,
    })
}

fn decode_records(batch: &RecordBatch, projection: VectorProjection) -> Result<Vec<ProjectedVector>, DatasetError> {
    (0..batch.num_rows())
        .map(|row| decode_single_row(batch, projection, row))
        .collect()
}

fn array_json_bytes<'a>(values: &'a ArrayRef, row: usize, column: &'static str) -> Result<Option<&'a [u8]>, DatasetError> {
    if values.is_null(row) {
        return Ok(None);
    }
    if let Some(strings) = values.as_any().downcast_ref::<StringArray>() {
        Ok(Some(strings.value(row).as_bytes()))
    } else if let Some(strings) = values.as_any().downcast_ref::<LargeStringArray>() {
        Ok(Some(strings.value(row).as_bytes()))
    } else if let Some(binary) = values.as_any().downcast_ref::<LargeBinaryArray>() {
        Ok(Some(binary.value(row)))
    } else if let Some(binary) = values.as_any().downcast_ref::<BinaryArray>() {
        Ok(Some(binary.value(row)))
    } else {
        Err(DatasetError::InvalidColumn { column })
    }
}

fn shrink_oversized_json_containers(map: &mut Map<String, Value>) {
    const SHRINK_SLACK_ELEMENTS: usize = 64;

    let mut stack: Vec<&mut Value> = Vec::new();
    for value in map.values_mut() {
        if matches!(value, Value::Array(_) | Value::Object(_)) {
            stack.push(value);
        }
    }
    while let Some(node) = stack.pop() {
        match node {
            Value::Array(items) => {
                if items.capacity().saturating_sub(items.len()) >= SHRINK_SLACK_ELEMENTS {
                    items.shrink_to_fit();
                }
                for item in items.iter_mut() {
                    if matches!(item, Value::Array(_) | Value::Object(_)) {
                        stack.push(item);
                    }
                }
            }
            Value::Object(sub) => {
                for child in sub.values_mut() {
                    if matches!(child, Value::Array(_) | Value::Object(_)) {
                        stack.push(child);
                    }
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
    }
}

pub(super) fn decode_record_metadata(
    filter_col: &ArrayRef,
    payload_col: &ArrayRef,
    row: usize,
) -> Result<Option<Map<String, Value>>, DatasetError> {
    let filter_bytes = array_json_bytes(filter_col, row, FILTER_METADATA_COLUMN)?;
    let payload_bytes = array_json_bytes(payload_col, row, PAYLOAD_METADATA_COLUMN)?;
    let mut decoded = match (filter_bytes, payload_bytes) {
        (None, None) => return Ok(None),
        (Some(filter), None) => serde_json::from_slice::<Map<String, Value>>(filter)?,
        (None, Some(payload)) => serde_json::from_slice::<Map<String, Value>>(payload)?,
        (Some(filter), Some(payload)) => {
            let mut combined: Map<String, Value> = serde_json::from_slice(filter)?;
            let non_filterable: Map<String, Value> = serde_json::from_slice(payload)?;
            combined.extend(non_filterable);
            combined
        }
    };
    shrink_oversized_json_containers(&mut decoded);
    Ok(Some(decoded))
}

pub(super) fn numeric_vector_eligible(vector: &[f32], metric: VectorDistanceMetric) -> bool {
    vector.iter().all(|value| value.is_finite() && value.abs() <= 1_048_576.0)
        && (metric != VectorDistanceMetric::Cosine
            || vector.iter().map(|value| f64::from(*value).powi(2)).sum::<f64>() >= 2f64.powi(-40))
}

pub(super) fn numeric_eligibility<'a>(
    dataset: &'a Dataset,
    index: &'a VectorIndexManifestSpec,
    control: Option<&'a crate::table_catalog::VectorMaintenanceControl>,
) -> BoxFuture<'a, Result<Option<u64>, DatasetError>> {
    Box::pin(async move {
        let mut scanner = dataset.scan();
        scanner
            .project(&[VECTOR_COLUMN])?
            .use_scalar_index(false)
            .batch_size(128)
            .batch_size_bytes(4 * 1024 * 1024)
            .batch_readahead(1)
            .fragment_readahead(1)
            .io_buffer_size(8 * 1024 * 1024);
        let mut stream = scanner.try_into_stream().await?;
        let mut count = 0u64;
        while let Some(batch) = stream.try_next().await? {
            let _reservation = control
                .map(|control| control.reserve_batch(batch.get_array_memory_size() as u64))
                .transpose()?;
            let vectors = required_array::<FixedSizeListArray>(&batch, VECTOR_COLUMN)?;
            for row in 0..batch.num_rows() {
                let values = vectors.value(row);
                let values = values
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or(DatasetError::InvalidColumn { column: VECTOR_COLUMN })?;
                if values.null_count() != 0 || !numeric_vector_eligible(values.values(), index.distance_metric) {
                    return Ok(None);
                }
            }
            count = count
                .checked_add(batch.num_rows() as u64)
                .ok_or(DatasetError::InvalidOffset)?;
            tokio::task::yield_now().await;
        }
        Ok(Some(count))
    })
}

pub(super) fn numeric_eligibility_unindexed<'a>(
    dataset: &'a Dataset,
    index: &'a VectorIndexManifestSpec,
    index_metadata: &'a lance_table::format::IndexMetadata,
) -> BoxFuture<'a, Result<bool, DatasetError>> {
    Box::pin(async move {
        let Some(covered) = index_metadata.fragment_bitmap.as_ref() else {
            return Ok(false);
        };
        let unindexed: Vec<_> = dataset
            .get_fragments()
            .into_iter()
            .filter(|fragment| !covered.contains(fragment.id() as u32))
            .map(|fragment| fragment.metadata().clone())
            .collect();
        if unindexed.is_empty() {
            return Ok(true);
        }
        let mut scanner = dataset.scan();
        scanner
            .with_fragments(unindexed)
            .project(&[VECTOR_COLUMN])?
            .use_scalar_index(false)
            .batch_size(128)
            .batch_size_bytes(4 * 1024 * 1024)
            .batch_readahead(1)
            .fragment_readahead(1)
            .io_buffer_size(8 * 1024 * 1024);
        let mut stream = scanner.try_into_stream().await?;
        while let Some(batch) = stream.try_next().await? {
            let vectors = required_array::<FixedSizeListArray>(&batch, VECTOR_COLUMN)?;
            for row in 0..batch.num_rows() {
                let values = vectors.value(row);
                let values = values
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or(DatasetError::InvalidColumn { column: VECTOR_COLUMN })?;
                if values.null_count() != 0 || !numeric_vector_eligible(values.values(), index.distance_metric) {
                    return Ok(false);
                }
            }
            tokio::task::yield_now().await;
        }
        Ok(true)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AdaptiveIndexPlan {
    pub(super) index_type: lance_index::IndexType,
    pub(super) partitions: usize,
    pub(super) build_key_btree: bool,
}

impl AdaptiveIndexPlan {
    pub(super) const fn vector_index_kind(self) -> crate::table_catalog::VectorIndexKind {
        match self.index_type {
            lance_index::IndexType::IvfSq => crate::table_catalog::VectorIndexKind::IvfSq,
            _ => crate::table_catalog::VectorIndexKind::IvfFlat,
        }
    }
}

pub(super) fn plan_adaptive_index(rows: u64) -> Result<Option<AdaptiveIndexPlan>, DatasetError> {
    if rows < ANN_MIN_ROWS {
        return Ok(None);
    }
    let build_key_btree = rows >= KEY_BTREE_MIN_ROWS;
    if rows < IVF_SQ_MIN_ROWS {
        let partitions = usize::try_from((rows / 256).clamp(1, 64)).map_err(|_| DatasetError::InvalidOffset)?;
        return Ok(Some(AdaptiveIndexPlan {
            index_type: lance_index::IndexType::IvfFlat,
            partitions,
            build_key_btree,
        }));
    }
    let partitions = ((rows as f64).sqrt() as usize).clamp(16, 4096);
    Ok(Some(AdaptiveIndexPlan {
        index_type: lance_index::IndexType::IvfSq,
        partitions,
        build_key_btree,
    }))
}

fn build_probe_schedule(partitions: usize) -> Vec<usize> {
    if partitions == 0 {
        return Vec::new();
    }
    if partitions <= 8 {
        return vec![partitions];
    }
    if partitions <= 64 {
        return vec![8, partitions];
    }
    let mut schedule = Vec::with_capacity(3);
    for candidate in [8, 32, 128] {
        let clamped = candidate.min(partitions);
        if schedule.last().copied() != Some(clamped) {
            schedule.push(clamped);
        }
    }
    schedule
}

struct MaintenanceIndexProgress(crate::table_catalog::VectorMaintenanceControl);

impl std::fmt::Debug for MaintenanceIndexProgress {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("MaintenanceIndexProgress").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl lance_index::progress::IndexBuildProgress for MaintenanceIndexProgress {
    async fn stage_start(&self, _: &str, _: Option<u64>, _: &str) -> lance_core::Result<()> {
        self.stage_complete("").await
    }
    async fn stage_progress(&self, _: &str, _: u64) -> lance_core::Result<()> {
        self.stage_complete("").await
    }
    async fn stage_complete(&self, _: &str) -> lance_core::Result<()> {
        self.0
            .check_admission()
            .map_err(|error| lance_core::Error::wrapped(Box::new(DatasetError::Budget(error))))
    }
}

fn index_needs_refresh<'a>(
    dataset: &'a Dataset,
    indices: &'a [lance_table::format::IndexMetadata],
    name: &'a str,
    min_uncovered_rows: u64,
) -> BoxFuture<'a, Result<bool, DatasetError>> {
    Box::pin(async move {
        let Some(index) = indices.iter().find(|index| index.name == name) else {
            return Ok(true);
        };
        let covered = index.fragment_bitmap.as_ref().ok_or(DatasetError::InvalidColumn {
            column: "index coverage",
        })?;
        let mut uncovered = 0;
        for fragment in dataset.get_fragments() {
            let id = u32::try_from(fragment.id()).map_err(|_| DatasetError::InvalidOffset)?;
            if !covered.contains(id) {
                let rows = u64::try_from(fragment.count_rows(None).await?).map_err(|_| DatasetError::InvalidOffset)?;
                uncovered += rows;
                if uncovered >= min_uncovered_rows {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    })
}

#[cfg(test)]
pub(super) fn build_ann<'a>(
    dataset: Arc<Dataset>,
    index: &'a VectorIndexManifestSpec,
    handler: Arc<dyn CommitHandler>,
    control: &'a crate::table_catalog::VectorMaintenanceControl,
) -> BoxFuture<'a, Result<Option<Dataset>, DatasetError>> {
    Box::pin(async move {
        build_ann_with_kinds(dataset, index, handler, control)
            .await
            .map(|opt| opt.map(|(ds, _)| ds))
    })
}

pub(super) type BuiltAnnOutcome = Option<(Dataset, Vec<crate::table_catalog::VectorIndexKind>)>;

pub(super) fn build_ann_with_kinds<'a>(
    dataset: Arc<Dataset>,
    index: &'a VectorIndexManifestSpec,
    handler: Arc<dyn CommitHandler>,
    control: &'a crate::table_catalog::VectorMaintenanceControl,
) -> BoxFuture<'a, Result<BuiltAnnOutcome, DatasetError>> {
    Box::pin(async move {
        use crate::table_catalog::{VectorIndexBuildEligibility, VectorIndexKind};
        use lance::index::{CreateIndexBuilder, vector::VectorIndexParams};
        use lance_index::{
            IndexType,
            scalar::ScalarIndexParams,
            vector::{ivf::builder::IvfBuildParams, sq::builder::SQBuildParams},
        };
        use lance_table::transaction::{Operation, TransactionBuilder};
        control.check_admission()?;
        let rows = u64::try_from(dataset.count_rows(None).await?).map_err(|_| DatasetError::InvalidOffset)?;
        let Some(plan) = plan_adaptive_index(rows)? else {
            control.record_index_build_eligibility(VectorIndexKind::IvfFlat, VectorIndexBuildEligibility::BelowThreshold);
            return Ok(None);
        };
        let target_ann_kind = plan.vector_index_kind();
        let old_indices = dataset.load_indices().await?;
        let refresh_threshold = ANN_MIN_ROWS.max(rows.div_ceil(5));
        let ann_kind_upgrade = target_ann_kind == VectorIndexKind::IvfSq
            && old_indices
                .iter()
                .find(|existing| existing.name == super::files::ANN_INDEX_NAME)
                .is_some_and(|existing| super::files::classify_ann_index_kind(existing) != VectorIndexKind::IvfSq);
        let ann_needs_refresh = ann_kind_upgrade
            || index_needs_refresh(&dataset, &old_indices, super::files::ANN_INDEX_NAME, refresh_threshold).await?;
        let build_vectors = if !ann_needs_refresh {
            control.record_index_build_eligibility(target_ann_kind, VectorIndexBuildEligibility::AlreadyCovered);
            false
        } else if numeric_eligibility(&dataset, index, Some(control)).await?.is_none() {
            control.record_index_build_eligibility(target_ann_kind, VectorIndexBuildEligibility::NumericIneligible);
            false
        } else {
            control.record_index_build_eligibility(target_ann_kind, VectorIndexBuildEligibility::Eligible);
            true
        };
        let build_keys = if plan.build_key_btree {
            if index_needs_refresh(&dataset, &old_indices, KEY_BTREE_INDEX_NAME, refresh_threshold).await? {
                if !build_vectors {
                    control.record_index_build_eligibility(VectorIndexKind::KeyBtree, VectorIndexBuildEligibility::Eligible);
                } else {
                    crate::table_catalog::record_vector_index_build_eligibility(
                        VectorIndexKind::KeyBtree,
                        VectorIndexBuildEligibility::Eligible,
                    );
                }
                true
            } else {
                crate::table_catalog::record_vector_index_build_eligibility(
                    VectorIndexKind::KeyBtree,
                    VectorIndexBuildEligibility::AlreadyCovered,
                );
                false
            }
        } else {
            false
        };
        if !build_vectors && !build_keys {
            return Ok(None);
        }
        let mut new_indices = Vec::with_capacity(2);
        let mut built_kinds = Vec::with_capacity(2);
        if build_vectors {
            #[cfg(any(test, feature = "test-support"))]
            crate::fault_test::ann_input_opened(
                dataset
                    .get_fragments()
                    .iter()
                    .map(|fragment| fragment.metadata().id)
                    .collect(),
                rows,
            )
            .await;
            let metric_type = match index.distance_metric {
                VectorDistanceMetric::Cosine => "cosine",
                VectorDistanceMetric::Euclidean => "l2",
            }
            .try_into()?;
            let ivf_params = IvfBuildParams {
                max_iters: 20,
                sample_rate: 64,
                ..IvfBuildParams::new(plan.partitions)
            };
            let params = match plan.index_type {
                IndexType::IvfSq => VectorIndexParams::with_ivf_sq_params(metric_type, ivf_params, SQBuildParams::default()),
                _ => VectorIndexParams::with_ivf_flat_params(metric_type, ivf_params),
            };
            let mut working = dataset.as_ref().clone();
            let ann_metadata = CreateIndexBuilder::new(&mut working, &[VECTOR_COLUMN], plan.index_type, &params)
                .name(super::files::ANN_INDEX_NAME.to_owned())
                .replace(true)
                .train(true)
                .progress(Arc::new(MaintenanceIndexProgress(control.clone())))
                .execute_uncommitted()
                .await?;
            control.check_admission()?;
            new_indices.push(ann_metadata);
            built_kinds.push(target_ann_kind);
        }
        if build_keys {
            let mut key_working = dataset.as_ref().clone();
            let btree_metadata =
                CreateIndexBuilder::new(&mut key_working, &[KEY_COLUMN], IndexType::BTree, &ScalarIndexParams::default())
                    .name(KEY_BTREE_INDEX_NAME.to_owned())
                    .replace(true)
                    .train(true)
                    .progress(Arc::new(MaintenanceIndexProgress(control.clone())))
                    .execute_uncommitted()
                    .await?;
            control.check_admission()?;
            new_indices.push(btree_metadata);
            built_kinds.push(VectorIndexKind::KeyBtree);
        }
        let removed_indices = old_indices
            .iter()
            .filter(|old| new_indices.iter().any(|new| new.name == old.name))
            .cloned()
            .collect();
        let transaction = TransactionBuilder::new(
            dataset.version().version,
            Operation::CreateIndex {
                new_indices,
                removed_indices,
            },
        )
        .build();
        let committed = commit_builder(dataset, handler).execute(transaction).await?;
        Ok(Some((committed, built_kinds)))
    })
}

enum AnnExecutionOutcome {
    Hit {
        matches: Vec<QueryMatch>,
        rows_read: u64,
    },
    Fallback {
        reason: crate::table_catalog::VectorQueryFallbackReason,
        rows_read: u64,
    },
}

fn ann_query_matches<'a>(
    dataset: &'a Dataset,
    query: &'a [f32],
    index: &'a VectorIndexManifestSpec,
    top_k: NonZeroUsize,
    filter: Option<ValidatedFilter>,
    partitions: usize,
) -> BoxFuture<'a, Result<AnnExecutionOutcome, DatasetError>> {
    Box::pin(async move {
        use crate::table_catalog::VectorQueryFallbackReason;

        let rows = dataset.count_rows(None).await?;
        let base_candidate_k = top_k.get().checked_mul(4).ok_or(DatasetError::InvalidQueryLimit)?;
        let candidate_k = if partitions > 64 {
            base_candidate_k.max(64).min(rows)
        } else {
            base_candidate_k.min(rows)
        };
        if candidate_k == 0 {
            return Ok(AnnExecutionOutcome::Fallback {
                reason: VectorQueryFallbackReason::IndexUncovered,
                rows_read: 0,
            });
        }
        let mut rows_read: u64 = 0;
        let probe_schedule = build_probe_schedule(partitions);
        for &probes in &probe_schedule {
            let mut scanner = dataset.scan();
            scanner
                .nearest(VECTOR_COLUMN, &Float32Array::from(query.to_vec()), candidate_k)?
                .project(&[KEY_COLUMN, "_distance"])?
                .with_row_id()
                .disable_scoring_autoprojection()
                .distance_metric(
                    match index.distance_metric {
                        VectorDistanceMetric::Cosine => "cosine",
                        VectorDistanceMetric::Euclidean => "l2",
                    }
                    .try_into()?,
                )
                .prefilter(true)
                .use_index(true)
                .use_scalar_index(false)
                .nprobes(probes);
            if let Some(filter) = filter.clone() {
                scanner.filter_expr(filter_expr(filter));
            }
            let (plan, mut stream) = execute_scanner_with_plan(&scanner, None).await?;
            if !plan_uses_ann_index(plan.as_ref()) {
                drop(stream);
                rows_read = rows_read.saturating_add(plan_dataset_rows_read(plan.as_ref()));
                return Ok(AnnExecutionOutcome::Fallback {
                    reason: VectorQueryFallbackReason::IndexUncovered,
                    rows_read,
                });
            }
            let mut candidates = Vec::with_capacity(candidate_k);
            let mut ids = BTreeSet::new();
            let mut yielded_rows: u64 = 0;
            while let Some(batch) = stream.try_next().await? {
                yielded_rows = yielded_rows.saturating_add(batch.num_rows() as u64);
                let keys = required_array::<StringArray>(&batch, KEY_COLUMN)?;
                let row_ids = required_array::<UInt64Array>(&batch, "_rowid")?;
                let distances = required_array::<Float32Array>(&batch, "_distance")?;
                for row in 0..batch.num_rows() {
                    let distance = distances.value(row);
                    if !distance.is_finite() || !ids.insert(row_ids.value(row)) || candidates.len() == candidate_k {
                        drop(stream);
                        rows_read = rows_read.saturating_add(plan_dataset_rows_read(plan.as_ref()).max(yielded_rows));
                        return Ok(AnnExecutionOutcome::Fallback {
                            reason: VectorQueryFallbackReason::AnnCandidateInvalid,
                            rows_read,
                        });
                    }
                    candidates.push((row_ids.value(row), keys.value(row).to_owned(), distance));
                }
            }
            drop(stream);
            rows_read = rows_read.saturating_add(plan_dataset_rows_read(plan.as_ref()).max(yielded_rows));
            if candidates.len() < top_k.get() {
                continue;
            }
            candidates.sort_by(|left, right| left.2.total_cmp(&right.2));
            if candidates.len() == candidate_k
                && candidates.len() > 1
                && candidates
                    .last()
                    .is_some_and(|last| candidates[candidates.len() - 2].2 == last.2)
            {
                return Ok(AnnExecutionOutcome::Fallback {
                    reason: VectorQueryFallbackReason::CandidateBoundaryTie,
                    rows_read,
                });
            }
            let query_norm = query.iter().map(|value| f64::from(*value).powi(2)).sum::<f64>().sqrt();
            let mut matches = BinaryHeap::<RankedQueryMatch>::with_capacity(top_k.get());
            let bytes_per_vector = usize::try_from(index.dimension.get())
                .unwrap_or(4096)
                .saturating_mul(4)
                .max(1);
            let rows_per_chunk = ((4 * 1024 * 1024) / bytes_per_vector).clamp(128, 2048);
            for chunk in candidates.chunks(rows_per_chunk) {
                let row_ids = chunk.iter().map(|candidate| candidate.0).collect::<Vec<_>>();
                let originals = take_rows(
                    dataset,
                    &row_ids,
                    VectorProjection {
                        data: true,
                        metadata: false,
                    },
                )
                .await?;
                rows_read = rows_read.saturating_add(originals.len() as u64);
                if originals.len() != chunk.len() {
                    return Ok(AnnExecutionOutcome::Fallback {
                        reason: VectorQueryFallbackReason::RerankVerificationFailed,
                        rows_read,
                    });
                }
                for (original, (row_id, key, _)) in originals.into_iter().zip(chunk) {
                    let Some(vector) = original.data else {
                        return Ok(AnnExecutionOutcome::Fallback {
                            reason: VectorQueryFallbackReason::RerankVerificationFailed,
                            rows_read,
                        });
                    };
                    if &original.key != key || !numeric_vector_eligible(&vector, index.distance_metric) {
                        return Ok(AnnExecutionOutcome::Fallback {
                            reason: VectorQueryFallbackReason::RerankVerificationFailed,
                            rows_read,
                        });
                    }
                    let candidate = RankedQueryMatch(QueryMatch {
                        key: original.key,
                        row_id: *row_id,
                        distance_f64: distance_f64(query, &vector, index.distance_metric, query_norm),
                    });
                    if matches.len() < top_k.get() {
                        matches.push(candidate);
                    } else if let Some(mut farthest) = matches.peek_mut()
                        && candidate < *farthest
                    {
                        *farthest = candidate;
                    }
                }
            }
            return Ok(AnnExecutionOutcome::Hit {
                matches: matches.into_sorted_vec().into_iter().map(|value| value.0).collect(),
                rows_read,
            });
        }
        Ok(AnnExecutionOutcome::Fallback {
            reason: VectorQueryFallbackReason::InsufficientCandidates,
            rows_read,
        })
    })
}

pub(super) fn compaction_options() -> lance::dataset::optimize::CompactionOptions {
    use lance::dataset::optimize::{CompactionOptions, IndexRemapMode};
    CompactionOptions {
        target_rows_per_fragment: 65_536,
        max_rows_per_group: 128,
        max_bytes_per_file: Some(67_108_864),
        num_threads: Some(1),
        batch_size: Some(128),
        io_buffer_size: Some(8_388_608),
        max_source_fragments: Some(8),
        max_source_rows: Some(65_536),
        max_source_bytes: Some(67_108_864),
        index_remap_mode: IndexRemapMode::Compact,
        defer_index_remap: false,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..CompactionOptions::default()
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::table_catalog::CatalogContentSha256;
    use serde_json::json;
    use std::num::NonZeroU32;

    fn test_spec(non_filterable: &[&str]) -> VectorIndexManifestSpec {
        VectorIndexManifestSpec {
            search: Default::default(),
            schema_version: 1,
            dimension: NonZeroU32::new(3).unwrap(),
            distance_metric: VectorDistanceMetric::Euclidean,
            non_filterable_metadata_keys: non_filterable.iter().map(|key| (*key).to_owned()).collect(),
            encryption_descriptor_sha256: CatalogContentSha256::digest(b"test-encryption"),
        }
    }

    async fn text_source(
        spec: &mut VectorIndexManifestSpec,
        count: usize,
        metadata: Option<Map<String, Value>>,
    ) -> (tempfile::TempDir, Dataset) {
        use lance::deps::arrow_array::RecordBatchIterator;

        let rows = (0..count)
            .map(|i| VectorRecord {
                key: format!("source-{i}"),
                data: vec![i as f32; spec.dimension.get() as usize],
                metadata: metadata.clone(),
            })
            .collect::<Vec<_>>();
        let batch = record_batch(&rows, spec).unwrap();
        let schema = batch.schema();
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        let dir = tempfile::tempdir().unwrap();
        let params = lance::dataset::WriteParams {
            max_rows_per_file: 500,
            max_rows_per_group: 500,
            ..Default::default()
        };
        let dataset = Dataset::write(reader, dir.path().join("source.lance").to_str().unwrap(), Some(params))
            .await
            .unwrap();
        spec.search.fields.insert("body".into(), None);
        (dir, dataset)
    }

    async fn read_text_batch(dataset: &Dataset, spec: &VectorIndexManifestSpec) -> RecordBatch {
        let deadline = Instant::now() + std::time::Duration::from_secs(60);
        text_build_batch(dataset, u64::MAX, spec, deadline, || Ok(()))
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn text_build_aggregates_small_rows_across_fragments_and_yields_at_deadline() {
        let mut spec = test_spec(&["body"]);
        let metadata = json!({"body":"Amber", "category":"garden"}).as_object().cloned();
        let (_dir, dataset) = text_source(&mut spec, TEXT_BUILD_MAX_ROWS + 1, metadata.clone()).await;
        assert!(dataset.manifest().fragments.len() > 1);
        let batch = read_text_batch(&dataset, &spec).await;
        assert_eq!(batch.num_rows(), TEXT_BUILD_MAX_ROWS);
        let last = TEXT_BUILD_MAX_ROWS - 1;
        let expected = VectorRecord {
            key: format!("source-{last}"),
            data: vec![last as f32; 3],
            metadata,
        };
        assert_eq!(batch.slice(last, 1), record_batch(&[expected], &spec).unwrap());

        let partial = text_build_batch(&dataset, u64::MAX, &spec, Instant::now(), || Ok(()))
            .await
            .unwrap()
            .unwrap();
        assert!((1..=TEXT_BUILD_SCAN_ROWS).contains(&partial.num_rows()));
        assert_eq!(partial, batch.slice(0, partial.num_rows()));
    }

    #[tokio::test]
    async fn text_build_limits_combined_filter_and_payload_bytes() {
        let mut spec = test_spec(&["blob"]);
        // 120 payloads fit by themselves. Including the filter column leaves
        // the last row pending for the next publication.
        let payload_len = TEXT_BUILD_MAX_METADATA_BYTES / 120;
        let blob = "x".repeat(payload_len - r#"{"blob":""}"#.len());
        let metadata = json!({"body":"fern", "blob":blob}).as_object().cloned();
        let (filter, payload) = split_record_metadata(metadata.as_ref(), &spec.non_filterable_metadata_keys).unwrap();
        let per_row = filter.unwrap().len() + payload.unwrap().len();
        let expected = TEXT_BUILD_MAX_METADATA_BYTES / per_row;
        assert_eq!(expected, 119);
        let (_dir, dataset) = text_source(&mut spec, expected + 1, metadata).await;
        let batch = read_text_batch(&dataset, &spec).await;
        assert_eq!(batch.num_rows(), expected);
        assert!(batch.get_array_memory_size() as u64 <= VECTOR_MAINTENANCE_MAX_BATCH_BYTES);
    }

    #[tokio::test]
    async fn text_build_bounds_arrow_memory_for_high_dimensional_vectors() {
        let mut spec = test_spec(&[]);
        spec.dimension = NonZeroU32::new(4096).unwrap();
        let (_dir, dataset) = text_source(&mut spec, 1024, None).await;
        let batch = read_text_batch(&dataset, &spec).await;
        // The vectors alone would fill 16 MiB, excluding offsets, keys and terms.
        assert!((TEXT_BUILD_SCAN_ROWS..1024).contains(&batch.num_rows()));
        assert!(batch.get_array_memory_size() as u64 <= VECTOR_MAINTENANCE_MAX_BATCH_BYTES);
    }

    #[tokio::test]
    async fn segmented_list_reads_metadata_only_for_selected_live_rows() {
        use lance::deps::arrow_array::RecordBatchIterator;

        let spec = test_spec(&[]);
        let rows: Vec<_> = (0..64)
            .map(|i| VectorRecord {
                key: format!("key-{i}"),
                data: vec![1.0, 2.0, 3.0],
                metadata: None,
            })
            .collect();
        let batch = record_batch(&rows, &spec).unwrap();
        let mut columns = batch.columns().to_owned();
        let json = StringArray::from_iter_values((0..64).map(|i| if i % 3 == 2 { r#"{"selected":true}"# } else { "invalid" }));
        columns[batch.schema().index_of(FILTER_METADATA_COLUMN).unwrap()] = Arc::new(json);
        let batch = RecordBatch::try_new(batch.schema(), columns).unwrap();
        let schema = batch.schema();
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        let dir = tempfile::tempdir().unwrap();
        let params = lance::dataset::WriteParams {
            max_rows_per_file: 17,
            max_rows_per_group: 17,
            ..Default::default()
        };
        let mut dataset = Dataset::write(reader, dir.path().join("segment.lance").to_str().unwrap(), Some(params))
            .await
            .unwrap();
        dataset.delete("key = 'key-0'").await.unwrap();
        let projection = VectorProjection {
            data: true,
            metadata: true,
        };
        let stride = NonZeroU8::new(3).unwrap();
        let selected = list_stream(&dataset, 1, stride, projection)
            .await
            .unwrap()
            .try_concat()
            .await
            .unwrap();
        assert_eq!(
            selected.iter().map(|row| &row.key).collect::<Vec<_>>(),
            rows.iter().skip(2).step_by(3).map(|row| &row.key).collect::<Vec<_>>()
        );
        assert!(
            selected
                .iter()
                .all(|row| row.metadata.as_ref().unwrap()["selected"].as_bool() == Some(true))
        );
        let invalid = list_stream(&dataset, 0, stride, projection).await.unwrap().try_concat().await;
        assert!(matches!(invalid, Err(DatasetError::Json(_))));
    }

    #[test]
    fn five_column_metadata_split_and_merge_is_lossless_across_all_shapes() {
        let spec = test_spec(&["chunk_text", "raw_blob"]);
        let large_chunk = "x".repeat(60_000);
        let records = vec![
            VectorRecord {
                key: "none".into(),
                data: vec![1.0, 0.0, 0.0],
                metadata: None,
            },
            VectorRecord {
                key: "empty-obj".into(),
                data: vec![0.0, 1.0, 0.0],
                metadata: Some(Map::new()),
            },
            VectorRecord {
                key: "filter-only".into(),
                data: vec![0.0, 0.0, 1.0],
                metadata: Some(json!({"genre": "drama", "year": 2026}).as_object().unwrap().clone()),
            },
            VectorRecord {
                key: "payload-only".into(),
                data: vec![1.0, 1.0, 0.0],
                metadata: Some(json!({"chunk_text": large_chunk}).as_object().unwrap().clone()),
            },
            VectorRecord {
                key: "mixed".into(),
                data: vec![1.0, 2.0, 3.0],
                metadata: Some(
                    json!({
                        "genre": ["sci-fi", "thriller"],
                        "chunk_text": "cold payload",
                        "raw_blob": {"nested": [1, null, true]},
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                ),
            },
        ];

        let batch = record_batch(&records, &spec).unwrap();
        assert_eq!(batch.num_columns(), 5);
        let terms = column_array::<StringArray>(&batch, super::super::schema::TEXT_TERMS_COLUMN).unwrap();
        assert_eq!(terms.null_count(), records.len());

        let filter_col = batch
            .column_by_name(FILTER_METADATA_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let payload_col = batch
            .column_by_name(PAYLOAD_METADATA_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();

        // Row 0 (`None`) -> `(None, None)`
        assert!(filter_col.is_null(0));
        assert!(payload_col.is_null(0));
        // Row 1 (`Some({})`) -> `(Some("{}"), None)`
        assert_eq!(filter_col.value(1), "{}");
        assert!(payload_col.is_null(1));
        // Row 2 (filterable only) -> `(Some(...), None)`
        assert!(!filter_col.is_null(2));
        assert!(payload_col.is_null(2));
        // Row 3 (non-filterable 60KB only) -> `(None, Some(...))` so hot filter column stays null!
        assert!(filter_col.is_null(3));
        assert!(!payload_col.is_null(3));
        // Row 4 (mixed) -> `(Some(filter), Some(payload))` without leaking `chunk_text` into `filter_metadata`!
        assert!(!filter_col.value(4).contains("chunk_text"));
        assert!(!payload_col.is_null(4));

        // Round-trip decode with metadata=true recovers every input record losslessly.
        let decoded = decode_records(
            &batch,
            VectorProjection {
                data: true,
                metadata: true,
            },
        )
        .unwrap();
        for (expected, actual) in records.iter().zip(&decoded) {
            assert_eq!(actual.key, expected.key);
            assert_eq!(actual.data.as_ref(), Some(&expected.data));
            assert_eq!(&actual.metadata, &expected.metadata);
        }

        // Projection with metadata=false requires only `key` (and `vector` if requested).
        assert_eq!(
            VectorProjection {
                data: false,
                metadata: false
            }
            .columns(),
            vec![KEY_COLUMN]
        );
        assert_eq!(
            VectorProjection {
                data: true,
                metadata: false
            }
            .columns(),
            vec![KEY_COLUMN, VECTOR_COLUMN]
        );
    }

    #[test]
    fn zero_knob_adaptive_index_plan_transitions_cleanly_across_row_thresholds() {
        assert_eq!(plan_adaptive_index(0).unwrap(), None);
        assert_eq!(plan_adaptive_index(1_023).unwrap(), None);

        let small = plan_adaptive_index(1_024).unwrap().unwrap();
        assert_eq!(small.index_type, lance_index::IndexType::IvfFlat);
        assert_eq!(small.partitions, 4);
        assert!(!small.build_key_btree);

        let mid = plan_adaptive_index(10_000).unwrap().unwrap();
        assert_eq!(mid.index_type, lance_index::IndexType::IvfFlat);
        assert_eq!(mid.partitions, 39);
        assert!(mid.build_key_btree);

        let upper_flat = plan_adaptive_index(24_999).unwrap().unwrap();
        assert_eq!(upper_flat.index_type, lance_index::IndexType::IvfFlat);
        assert_eq!(upper_flat.partitions, 64);
        assert!(upper_flat.build_key_btree);

        let sq_start = plan_adaptive_index(25_000).unwrap().unwrap();
        assert_eq!(sq_start.index_type, lance_index::IndexType::IvfSq);
        assert_eq!(sq_start.partitions, 158);
        assert!(sq_start.build_key_btree);

        let million = plan_adaptive_index(1_000_000).unwrap().unwrap();
        assert_eq!(million.index_type, lance_index::IndexType::IvfSq);
        assert_eq!(million.partitions, 1_000);
        assert!(million.build_key_btree);

        let huge = plan_adaptive_index(50_000_000).unwrap().unwrap();
        assert_eq!(huge.index_type, lance_index::IndexType::IvfSq);
        assert_eq!(huge.partitions, 4_096);
        assert!(huge.build_key_btree);

        assert_eq!(build_probe_schedule(4), vec![4]);
        assert_eq!(build_probe_schedule(32), vec![8, 32]);
        assert_eq!(build_probe_schedule(1_000), vec![8, 32, 128]);
        assert_eq!(small.vector_index_kind(), crate::table_catalog::VectorIndexKind::IvfFlat);
        assert_eq!(sq_start.vector_index_kind(), crate::table_catalog::VectorIndexKind::IvfSq);
    }

    #[tokio::test]
    async fn query_matches_observation_distinguishes_ann_hit_boundary_tie_and_insufficient_candidates() {
        use crate::table_catalog::{VectorIndexKind, VectorQueryFallbackReason, VectorQueryIndexState};
        use lance::deps::arrow_array::RecordBatchIterator;
        use lance::index::{CreateIndexBuilder, vector::VectorIndexParams};
        use lance_index::{IndexType, vector::ivf::builder::IvfBuildParams};
        use std::sync::atomic::AtomicUsize;

        let spec = test_spec(&[]);
        // 32 rows: 10 identical distance-1 vectors create an exact tie at candidate_k = top_k(2) * 4 = 8!
        let rows: Vec<_> = (0..32)
            .map(|i| {
                let x = if i < 10 { 1.0 } else { 10.0 + (i as f32) };
                let group = if i == 0 { "singleton" } else { "common" };
                VectorRecord {
                    key: format!("row-{i:02}"),
                    data: vec![x, 0.0, 0.0],
                    metadata: json!({ "group": group }).as_object().cloned(),
                }
            })
            .collect();
        let batch = record_batch(&rows, &spec).unwrap();
        let schema = batch.schema();
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = Dataset::write(reader, dir.path().join("obs.lance").to_str().unwrap(), None)
            .await
            .unwrap();
        let params = VectorIndexParams::with_ivf_flat_params(
            "l2".try_into().unwrap(),
            IvfBuildParams {
                max_iters: 4,
                sample_rate: 4,
                ..IvfBuildParams::new(2)
            },
        );
        CreateIndexBuilder::new(&mut dataset, &[VECTOR_COLUMN], IndexType::IvfFlat, &params)
            .name(super::super::files::ANN_INDEX_NAME.to_owned())
            .replace(true)
            .train(true)
            .await
            .unwrap();

        let ann_completed = AtomicUsize::new(0);

        // 1. Boundary tie at candidate_k = 8 (top_k = 2) -> CandidateBoundaryTie fallback to exact scan!
        let (tie_matches, tie_obs) = query_matches_with_observation(
            &dataset,
            &[0.0, 0.0, 0.0],
            &spec,
            NonZeroUsize::new(2).unwrap(),
            None,
            AnnProofResolution::Ready {
                partitions: 2,
                kind: VectorIndexKind::IvfFlat,
            },
            &ann_completed,
        )
        .await
        .unwrap();
        assert_eq!(tie_matches.len(), 2);
        assert_eq!(tie_obs.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert!(tie_obs.index_built && !tie_obs.index_used);
        assert_eq!(tie_obs.fallback_reason, VectorQueryFallbackReason::CandidateBoundaryTie);
        assert_eq!(tie_obs.rows_read, 40, "8 ANN probe candidate rows + 32 fallback exact-scan rows");

        // 2. Selective filter leaving only 1 row when top_k = 2 -> InsufficientCandidates fallback!
        let filter = ValidatedFilter::parse(&json!({ "group": "singleton" }), &spec.non_filterable_metadata_keys).unwrap();
        let (filtered_matches, filtered_obs) = query_matches_with_observation(
            &dataset,
            &[0.0, 0.0, 0.0],
            &spec,
            NonZeroUsize::new(2).unwrap(),
            Some(filter),
            AnnProofResolution::Ready {
                partitions: 2,
                kind: VectorIndexKind::IvfFlat,
            },
            &ann_completed,
        )
        .await
        .unwrap();
        assert_eq!(filtered_matches.len(), 1);
        assert_eq!(filtered_obs.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(filtered_obs.fallback_reason, VectorQueryFallbackReason::InsufficientCandidates);
        assert_eq!(filtered_obs.rows_read, 64, "32 ANN prefilter scan rows + 32 fallback exact-scan rows");

        // 3. Distinct nearest neighbors (query near row-31 = [41.0, 0.0, 0.0], top_k = 2) -> ANN Hit!
        let (hit_matches, hit_obs) = query_matches_with_observation(
            &dataset,
            &[41.0, 0.0, 0.0],
            &spec,
            NonZeroUsize::new(2).unwrap(),
            None,
            AnnProofResolution::Ready {
                partitions: 2,
                kind: VectorIndexKind::IvfFlat,
            },
            &ann_completed,
        )
        .await
        .unwrap();
        assert_eq!(hit_matches.len(), 2);
        assert_eq!(hit_matches[0].key, "row-31");
        assert_eq!(hit_obs.index_state, VectorQueryIndexState::QueryUsedIndex);
        assert!(hit_obs.index_built && hit_obs.index_used);
        assert_eq!(hit_obs.fallback_reason, VectorQueryFallbackReason::None);
        assert_eq!(hit_obs.rows_read, 16, "8 ANN candidate key rows + 8 exact-rerank take_rows");
        assert_eq!(ann_completed.load(std::sync::atomic::Ordering::SeqCst), 1);

        // 4. InvalidIndexPartitions proof fallback -> BuildCompletedUnused + InvalidIndexPartitions!
        let (_, invalid_part_obs) = query_matches_with_observation(
            &dataset,
            &[41.0, 0.0, 0.0],
            &spec,
            NonZeroUsize::new(2).unwrap(),
            None,
            AnnProofResolution::Fallback {
                kind: VectorIndexKind::IvfFlat,
                reason: VectorQueryFallbackReason::InvalidIndexPartitions,
            },
            &ann_completed,
        )
        .await
        .unwrap();
        assert_eq!(invalid_part_obs.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(invalid_part_obs.fallback_reason, VectorQueryFallbackReason::InvalidIndexPartitions);
        assert_eq!(invalid_part_obs.rows_read, 32, "pre-probe fallback runs only the 32-row exact scan");
    }

    #[tokio::test]
    async fn exact_ann_and_text_scans_count_examined_storage_rows_under_selective_and_zero_match_filters() {
        use crate::table_catalog::{VectorIndexKind, VectorQueryFallbackReason, VectorQueryIndexState};
        use lance::deps::arrow_array::RecordBatchIterator;
        use lance::index::{CreateIndexBuilder, vector::VectorIndexParams};
        use lance_index::{IndexType, vector::ivf::builder::IvfBuildParams};
        use std::sync::atomic::AtomicUsize;

        let mut spec = test_spec(&[]);
        spec.search.fields.insert("body".to_owned(), Some("en".to_owned()));

        let rows: Vec<_> = (0..32)
            .map(|i| {
                let category = if i < 2 { "rare" } else { "common" };
                VectorRecord {
                    key: format!("row-{i:02}"),
                    data: vec![(i + 1) as f32, 0.25, 0.5],
                    metadata: Some(
                        json!({
                            "category": category,
                            "body": format!("aurora Borealis expedition sample {i}"),
                        })
                        .as_object()
                        .unwrap()
                        .clone(),
                    ),
                }
            })
            .collect();
        let batch = record_batch(&rows, &spec).unwrap();
        let schema = batch.schema();
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = Dataset::write(reader, dir.path().join("filter_rows_read.lance").to_str().unwrap(), None)
            .await
            .unwrap();
        let params = VectorIndexParams::with_ivf_flat_params(
            "l2".try_into().unwrap(),
            IvfBuildParams {
                max_iters: 4,
                sample_rate: 4,
                ..IvfBuildParams::new(2)
            },
        );
        CreateIndexBuilder::new(&mut dataset, &[VECTOR_COLUMN], IndexType::IvfFlat, &params)
            .name(super::super::files::ANN_INDEX_NAME.to_owned())
            .replace(true)
            .train(true)
            .await
            .unwrap();

        let ann_completed = AtomicUsize::new(0);
        let no_index = AnnProofResolution::NoIndex {
            build_eligible: false,
            eligible_kind: None,
        };
        let ann_ready = AnnProofResolution::Ready {
            partitions: 2,
            kind: VectorIndexKind::IvfFlat,
        };
        let selective_filter =
            ValidatedFilter::parse(&json!({ "category": "rare" }), &spec.non_filterable_metadata_keys).unwrap();
        let zero_match_filter =
            ValidatedFilter::parse(&json!({ "category": "nonexistent" }), &spec.non_filterable_metadata_keys).unwrap();

        // 1. ExactScan: unfiltered, selective filter (2 of 32), and zero-match filter (0 of 32) all examine 32 storage rows.
        let (unfiltered_matches, unfiltered_obs) = query_matches_with_observation(
            &dataset,
            &[1.0, 0.25, 0.5],
            &spec,
            NonZeroUsize::new(5).unwrap(),
            None,
            no_index,
            &ann_completed,
        )
        .await
        .unwrap();
        assert_eq!(unfiltered_matches.len(), 5);
        assert_eq!(unfiltered_obs.rows_read, 32);

        let (selective_matches, selective_obs) = query_matches_with_observation(
            &dataset,
            &[1.0, 0.25, 0.5],
            &spec,
            NonZeroUsize::new(5).unwrap(),
            Some(selective_filter.clone()),
            no_index,
            &ann_completed,
        )
        .await
        .unwrap();
        assert_eq!(selective_matches.len(), 2);
        assert_eq!(
            selective_obs.rows_read, 32,
            "selective-filter exact scan must report all 32 storage rows examined to evaluate the predicate"
        );

        let (zero_matches, zero_obs) = query_matches_with_observation(
            &dataset,
            &[1.0, 0.25, 0.5],
            &spec,
            NonZeroUsize::new(5).unwrap(),
            Some(zero_match_filter.clone()),
            no_index,
            &ann_completed,
        )
        .await
        .unwrap();
        assert!(zero_matches.is_empty());
        assert_eq!(
            zero_obs.rows_read, 32,
            "zero-match exact scan must report all 32 storage rows examined even when 0 rows pass the filter"
        );

        // 2. ANN: selective filter (top_k = 2, 2 matches -> Hit: 32 prefilter rows + 2 exact rerank take_rows = 34)
        //    and zero-match filter (top_k = 2, 0 matches -> InsufficientCandidates fallback: 32 prefilter + 32 exact scan = 64).
        let (ann_sel_matches, ann_sel_obs) = query_matches_with_observation(
            &dataset,
            &[1.0, 0.25, 0.5],
            &spec,
            NonZeroUsize::new(2).unwrap(),
            Some(selective_filter.clone()),
            ann_ready,
            &ann_completed,
        )
        .await
        .unwrap();
        assert_eq!(ann_sel_matches.len(), 2);
        assert_eq!(ann_sel_obs.index_state, VectorQueryIndexState::QueryUsedIndex);
        assert!(ann_sel_obs.index_used);
        assert_eq!(ann_sel_obs.rows_read, 34, "32 prefilter scan rows + 2 exact-rerank take_rows");

        let (ann_zero_matches, ann_zero_obs) = query_matches_with_observation(
            &dataset,
            &[1.0, 0.25, 0.5],
            &spec,
            NonZeroUsize::new(2).unwrap(),
            Some(zero_match_filter.clone()),
            ann_ready,
            &ann_completed,
        )
        .await
        .unwrap();
        assert!(ann_zero_matches.is_empty());
        assert_eq!(ann_zero_obs.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert!(!ann_zero_obs.index_used);
        assert_eq!(ann_zero_obs.fallback_reason, VectorQueryFallbackReason::InsufficientCandidates);
        assert_eq!(ann_zero_obs.rows_read, 64, "32 ANN prefilter scan rows + 32 fallback exact-scan rows");

        // 3. FullText BM25: corpus stats pass (32 rows) + filtered scoring pass (32 rows) = 64 under selective & zero-match filters.
        let (ft_sel_matches, ft_sel_rows) = super::super::text::search_with_rows_read(
            &dataset,
            &spec.search,
            &[("body", "aurora")],
            NonZeroUsize::new(5).unwrap(),
            Some(selective_filter),
        )
        .await
        .unwrap();
        assert_eq!(ft_sel_matches.len(), 2);
        assert_eq!(ft_sel_rows, 64);

        let (ft_zero_matches, ft_zero_rows) = super::super::text::search_with_rows_read(
            &dataset,
            &spec.search,
            &[("body", "aurora")],
            NonZeroUsize::new(5).unwrap(),
            Some(zero_match_filter),
        )
        .await
        .unwrap();
        assert!(ft_zero_matches.is_empty());
        assert_eq!(ft_zero_rows, 64);
    }

    #[tokio::test]
    async fn build_ann_with_kinds_emits_key_btree_eligibility_once_when_vectors_skipped() {
        use crate::table_catalog::{
            METRIC_VECTOR_INDEX_BUILD_ELIGIBILITY_TOTAL, VectorIndexBuildEligibility, VectorIndexKind, VectorMaintenanceBudgets,
            VectorMaintenanceControl, VectorMaintenanceRuntimeConfig,
        };
        use lance::deps::arrow_array::RecordBatchIterator;
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);

        let mut spec = test_spec(&[]);
        spec.distance_metric = VectorDistanceMetric::Cosine;

        // 10,000 rows (>= KEY_BTREE_MIN_ROWS) where row 0 is subnormal (norm^2 < 1e-30),
        // making cosine ANN numeric-ineligible (`!build_vectors`) while `build_keys` is true.
        let rows: Vec<_> = (0..KEY_BTREE_MIN_ROWS)
            .map(|i| VectorRecord {
                key: format!("key-{i:05}"),
                data: if i == 0 {
                    vec![1e-20, 0.0, 0.0]
                } else {
                    vec![1.0, (i % 17) as f32 * 0.01, 0.25]
                },
                metadata: None,
            })
            .collect();
        let batch = record_batch(&rows, &spec).unwrap();
        let schema = batch.schema();
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        let dir = tempfile::tempdir().unwrap();
        let dataset = Dataset::write(reader, dir.path().join("btree_only.lance").to_str().unwrap(), None)
            .await
            .unwrap();
        let handler = dataset.commit_handler().clone();

        let budgets = VectorMaintenanceBudgets::new(&VectorMaintenanceRuntimeConfig::default(), None).unwrap();
        let control = VectorMaintenanceControl::new(
            CancellationToken::new(),
            tokio::time::Instant::now() + Duration::from_secs(30),
            budgets.clone(),
        );

        let (committed, built_kinds) = build_ann_with_kinds(Arc::new(dataset), &spec, handler.clone(), &control)
            .await
            .unwrap()
            .expect("key_btree build must execute when >= 10,000 rows even if cosine ANN is skipped");
        assert_eq!(built_kinds, vec![VectorIndexKind::KeyBtree]);
        assert_eq!(
            control.telemetry().snapshot().index_eligibility,
            Some((VectorIndexKind::KeyBtree, VectorIndexBuildEligibility::Eligible)),
            "control diagnostic telemetry must record KeyBtree Eligible when !build_vectors && build_keys"
        );

        let counter_delta =
            |entries: &[(metrics_util::CompositeKey, Option<_>, Option<_>, DebugValue)], index_kind: &str, status: &str| -> u64 {
                entries
                    .iter()
                    .find_map(|(ck, _, _, val)| {
                        if ck.key().name() != METRIC_VECTOR_INDEX_BUILD_ELIGIBILITY_TOTAL {
                            return None;
                        }
                        let labels: Vec<(&str, &str)> = ck.key().labels().map(|l| (l.key(), l.value())).collect();
                        if labels.contains(&("index_kind", index_kind))
                            && labels.contains(&("status", status))
                            && let DebugValue::Counter(v) = val
                        {
                            return Some(*v);
                        }
                        None
                    })
                    .unwrap_or(0)
            };

        let first_pass_metrics = snapshotter.snapshot().into_vec();
        assert_eq!(
            counter_delta(&first_pass_metrics, "key_btree", "eligible"),
            1,
            "key_btree eligible counter must increment exactly once (no double-count)"
        );
        assert_eq!(counter_delta(&first_pass_metrics, "ivf_flat", "numeric_ineligible"), 1);

        // Second pass: key_btree is now covered (`!build_vectors && !build_keys`).
        let control_2 = VectorMaintenanceControl::new(
            CancellationToken::new(),
            tokio::time::Instant::now() + Duration::from_secs(30),
            budgets,
        );
        let second_outcome = build_ann_with_kinds(Arc::new(committed), &spec, handler, &control_2)
            .await
            .unwrap();
        assert!(second_outcome.is_none());
        assert_eq!(
            control_2.telemetry().snapshot().index_eligibility,
            Some((VectorIndexKind::IvfFlat, VectorIndexBuildEligibility::NumericIneligible))
        );
        let second_pass_metrics = snapshotter.snapshot().into_vec();
        assert_eq!(counter_delta(&second_pass_metrics, "key_btree", "eligible"), 0);
        assert_eq!(counter_delta(&second_pass_metrics, "key_btree", "already_covered"), 1);
        assert_eq!(counter_delta(&second_pass_metrics, "ivf_flat", "numeric_ineligible"), 1);
    }

    #[tokio::test]
    async fn stale_disjoint_and_empty_ann_and_key_btree_indexes_never_report_index_used() {
        use crate::table_catalog::{VectorIndexKind, VectorQueryFallbackReason, VectorQueryIndexState};
        use lance::deps::arrow_array::RecordBatchIterator;
        use lance::index::{CreateIndexBuilder, vector::VectorIndexParams};
        use lance_index::{IndexType, scalar::ScalarIndexParams, vector::ivf::builder::IvfBuildParams};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        let mut spec = test_spec(&[]);
        let rows: Vec<_> = (0..64)
            .map(|i| VectorRecord {
                key: format!("vec-{i:03}"),
                data: vec![(i + 1) as f32, 0.5, 0.25],
                metadata: Some(
                    json!({ "body": format!("backfill document {i}") })
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            })
            .collect();
        let batch = record_batch(&rows, &spec).unwrap();
        let schema = batch.schema();
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = Dataset::write(reader, dir.path().join("stale_indices.lance").to_str().unwrap(), None)
            .await
            .unwrap();
        let handler = dataset.commit_handler().clone();

        let ann_params = VectorIndexParams::with_ivf_flat_params(
            "l2".try_into().unwrap(),
            IvfBuildParams {
                max_iters: 4,
                sample_rate: 4,
                ..IvfBuildParams::new(2)
            },
        );
        CreateIndexBuilder::new(&mut dataset, &[VECTOR_COLUMN], IndexType::IvfFlat, &ann_params)
            .name(super::super::files::ANN_INDEX_NAME.to_owned())
            .replace(true)
            .train(true)
            .await
            .unwrap();
        CreateIndexBuilder::new(&mut dataset, &[KEY_COLUMN], IndexType::BTree, &ScalarIndexParams::default())
            .name(KEY_BTREE_INDEX_NAME.to_owned())
            .replace(true)
            .train(true)
            .await
            .unwrap();

        let indices = dataset.load_indices().await.unwrap();
        assert!(
            indices
                .iter()
                .any(|idx| idx.name == super::super::files::ANN_INDEX_NAME && index_covers_live_fragments(&dataset, idx))
        );
        assert!(
            indices
                .iter()
                .any(|idx| idx.name == KEY_BTREE_INDEX_NAME && index_covers_live_fragments(&dataset, idx))
        );

        // 1. Live covered snapshot: KeyBtree uses ScalarIndexExec, empty keys returns false, ANN uses ANNSubIndexExec/ANNIVFPartitionExec.
        let proj = VectorProjection {
            data: true,
            metadata: false,
        };
        let (empty_get, empty_key_used) = get_with_observation(&dataset, &[], proj).await.unwrap();
        assert!(empty_get.is_empty());
        assert!(!empty_key_used, "empty key lookup must never report key index used");

        let lookup_keys = vec!["vec-017".to_owned()];
        let (live_get, live_key_used) = get_with_observation(&dataset, &lookup_keys, proj).await.unwrap();
        assert_eq!(live_get.len(), 1);
        assert_eq!(live_get[0].key, "vec-017");
        assert!(live_key_used, "live covered KeyBtree lookup must execute ScalarIndexExec");

        let ann_completed = AtomicUsize::new(0);
        let ann_ready = AnnProofResolution::Ready {
            partitions: 2,
            kind: VectorIndexKind::IvfFlat,
        };
        let (live_matches, live_obs) = query_matches_with_observation(
            &dataset,
            &[64.0, 0.5, 0.25],
            &spec,
            NonZeroUsize::new(3).unwrap(),
            None,
            ann_ready,
            &ann_completed,
        )
        .await
        .unwrap();
        assert_eq!(live_matches.len(), 3);
        assert_eq!(live_matches[0].key, "vec-063");
        assert!(live_obs.index_used);
        assert_eq!(live_obs.index_state, VectorQueryIndexState::QueryUsedIndex);
        assert_eq!(ann_completed.load(Ordering::SeqCst), 1);

        // 2. Rewrite all live fragments via TextBuild backfill (`text_build_batch` + `put`) so `fragment_bitmap`
        //    on both ANN and KeyBtree becomes completely disjoint from `dataset.get_fragments()`.
        spec.search.fields.insert("body".to_owned(), Some("en".to_owned()));
        let max_frag_id = dataset.manifest().max_fragment_id().unwrap_or(0);
        let text_batch = text_build_batch(&dataset, max_frag_id, &spec, Instant::now() + Duration::from_secs(30), || Ok(()))
            .await
            .unwrap()
            .expect("text_build_batch must produce rewrite batch for all 64 rows");
        let rewritten = put(Arc::new(dataset), text_batch, handler.clone()).await.unwrap();

        let stale_indices = rewritten.load_indices().await.unwrap();
        assert!(
            stale_indices
                .iter()
                .any(|idx| idx.name == super::super::files::ANN_INDEX_NAME),
            "stale ANN index metadata still exists before rebuild"
        );
        assert!(
            stale_indices.iter().any(|idx| idx.name == KEY_BTREE_INDEX_NAME),
            "stale KeyBtree index metadata still exists before rebuild"
        );
        assert!(
            !stale_indices.iter().any(|idx| index_covers_live_fragments(&rewritten, idx)),
            "all live fragments were rewritten so neither index covers any live fragment"
        );

        let (rewritten_get, rewritten_key_used) = get_with_observation(&rewritten, &lookup_keys, proj).await.unwrap();
        assert_eq!(rewritten_get.len(), 1);
        assert_eq!(rewritten_get[0].key, "vec-017");
        assert!(
            !rewritten_key_used,
            "disjoint KeyBtree fragment_bitmap must report key_index_used = false"
        );

        // Even if `AnnProofResolution::Ready` is passed directly into `query_matches_with_observation`,
        // `ann_query_matches` inspects the physical `ExecutionPlan` (catching Lance's flat `KNNVectorDistanceExec`
        // fallback without `ANNSubIndexExec`/`ANNIVFPartitionExec`) and refuses to report `index_used = true`!
        let (stale_matches, stale_obs) = query_matches_with_observation(
            &rewritten,
            &[64.0, 0.5, 0.25],
            &spec,
            NonZeroUsize::new(3).unwrap(),
            None,
            ann_ready,
            &ann_completed,
        )
        .await
        .unwrap();
        assert_eq!(stale_matches.len(), 3);
        assert_eq!(stale_matches[0].key, "vec-063");
        assert!(!stale_obs.index_used, "stale non-covering ANN index must report index_used = false");
        assert!(stale_obs.index_built);
        assert_eq!(stale_obs.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(stale_obs.fallback_reason, VectorQueryFallbackReason::IndexUncovered);
        assert_eq!(
            ann_completed.load(Ordering::SeqCst),
            1,
            "ann_completed must not increment on flat brute-force fallback"
        );

        // 3. Delete all rows (`candidate_k == 0` while index metadata remains on the manifest):
        //    both QueryVectors and GetVectors must report `index_used = false`.
        let all_keys: Vec<String> = rows.iter().map(|r| r.key.clone()).collect();
        let emptied = delete(Arc::new(rewritten), &all_keys, handler)
            .await
            .unwrap()
            .expect("deleting all 64 rows must commit an empty dataset");
        assert_eq!(emptied.count_rows(None).await.unwrap(), 0);
        assert!(!emptied.load_indices().await.unwrap().is_empty());

        let (empty_matches, empty_obs) = query_matches_with_observation(
            &emptied,
            &[64.0, 0.5, 0.25],
            &spec,
            NonZeroUsize::new(3).unwrap(),
            None,
            ann_ready,
            &ann_completed,
        )
        .await
        .unwrap();
        assert!(empty_matches.is_empty());
        assert!(
            !empty_obs.index_used,
            "empty dataset with candidate_k == 0 must never report index_used = true"
        );
        assert!(empty_obs.index_built);
        assert_eq!(empty_obs.index_state, VectorQueryIndexState::BuildCompletedUnused);
        assert_eq!(empty_obs.fallback_reason, VectorQueryFallbackReason::IndexUncovered);
        assert_eq!(empty_obs.rows_read, 0);

        let (emptied_get, emptied_key_used) = get_with_observation(&emptied, &lookup_keys, proj).await.unwrap();
        assert!(emptied_get.is_empty());
        assert!(!emptied_key_used);
    }

    #[test]
    fn metered_vector_batch_matches_exact_projected_column_bytes_and_skips_unconsumed_rows() {
        let spec = test_spec(&["blob"]);
        let filter_only = json!({"genre": "sci-fi", "seq": 1}).as_object().expect("object").clone();
        let payload_only = json!({"blob": "p".repeat(1024)}).as_object().expect("object").clone();
        let mixed = json!({"genre": "drama", "blob": "m".repeat(2048)})
            .as_object()
            .expect("object")
            .clone();
        let records = vec![
            VectorRecord {
                key: "k-none".into(),
                data: vec![1.0, 0.0, 0.0],
                metadata: None,
            },
            VectorRecord {
                key: "k-empty".into(),
                data: vec![0.0, 1.0, 0.0],
                metadata: Some(Map::new()),
            },
            VectorRecord {
                key: "k-filter".into(),
                data: vec![0.0, 0.0, 1.0],
                metadata: Some(filter_only.clone()),
            },
            VectorRecord {
                key: "k-payload".into(),
                data: vec![1.0, 1.0, 0.0],
                metadata: Some(payload_only.clone()),
            },
            VectorRecord {
                key: "k-mixed".into(),
                data: vec![0.0, 1.0, 1.0],
                metadata: Some(mixed),
            },
        ];
        let batch = record_batch(&records, &spec).expect("encode batch");

        let expected_meta_bytes = [
            0_usize,
            2,
            serde_json::to_vec(&filter_only).expect("filter json").len(),
            serde_json::to_vec(&payload_only).expect("payload json").len(),
            serde_json::to_vec(&json!({"genre": "drama"})).expect("mixed filter").len()
                + serde_json::to_vec(&json!({"blob": "m".repeat(2048)}))
                    .expect("mixed payload")
                    .len(),
        ];

        for (return_data, return_metadata) in [(false, false), (true, false), (false, true), (true, true)] {
            let projection = VectorProjection {
                data: return_data,
                metadata: return_metadata,
            };
            let projected_cols: Vec<_> = projection
                .columns()
                .into_iter()
                .map(|col_name| batch.column_by_name(col_name).expect("column").clone())
                .collect();
            let projected_fields: Vec<_> = projection
                .columns()
                .into_iter()
                .map(|col_name| Arc::new(batch.schema().field_with_name(col_name).expect("field").clone()))
                .collect();
            let sub_batch =
                RecordBatch::try_new(Arc::new(lance::deps::arrow_schema::Schema::new(projected_fields)), projected_cols)
                    .expect("projected batch");
            let metered = MeteredVectorBatch::try_new(sub_batch, projection, None).expect("metered batch");
            for (idx, record) in records.iter().enumerate() {
                let expected = record.key.len()
                    + if return_data { 3 * std::mem::size_of::<f32>() } else { 0 }
                    + if return_metadata { expected_meta_bytes[idx] } else { 0 };
                assert_eq!(
                    metered.row_processed_bytes(idx).expect("row bytes"),
                    expected,
                    "mismatch at row {idx} for projection ({return_data}, {return_metadata})"
                );
            }
        }

        // Corrupting row 1's metadata JSON must not prevent metering row 1 or decoding row 0 lazily.
        let mut cols = batch.columns().to_owned();
        let filter_idx = batch.schema().index_of(FILTER_METADATA_COLUMN).expect("filter index");
        cols[filter_idx] = Arc::new(StringArray::from_iter_values([
            r#"{"ok":1}"#,
            "not-valid-json",
            r#"{"ok":2}"#,
            r#"{"ok":3}"#,
            r#"{"ok":4}"#,
        ]));
        let corrupted = RecordBatch::try_new(batch.schema(), cols).expect("corrupted batch");
        let metered = MeteredVectorBatch::try_new(
            corrupted,
            VectorProjection {
                data: false,
                metadata: true,
            },
            None,
        )
        .expect("metered corrupted batch");
        assert_eq!(metered.row_processed_bytes(0).expect("row 0 bytes"), "k-none".len() + 8);
        assert_eq!(
            metered.row_processed_bytes(1).expect("row 1 bytes"),
            "k-empty".len() + "not-valid-json".len()
        );
        assert_eq!(metered.decode_row(0).expect("decode row 0").key, "k-none");
        assert!(matches!(metered.decode_row(1), Err(DatasetError::Json(_))));

        // Sliced RecordBatches (`offset > 0`) and alternate Arrow string/binary metadata columns
        // (`LargeStringArray` + `BinaryArray`) must meter and decode at slice-relative indices.
        for (return_data, return_metadata) in [(false, false), (true, false), (false, true), (true, true)] {
            let projection = VectorProjection {
                data: return_data,
                metadata: return_metadata,
            };
            let projected_cols: Vec<_> = projection
                .columns()
                .into_iter()
                .map(|col_name| batch.column_by_name(col_name).expect("column").clone())
                .collect();
            let projected_fields: Vec<_> = projection
                .columns()
                .into_iter()
                .map(|col_name| Arc::new(batch.schema().field_with_name(col_name).expect("field").clone()))
                .collect();
            let sliced = RecordBatch::try_new(Arc::new(lance::deps::arrow_schema::Schema::new(projected_fields)), projected_cols)
                .expect("projected batch")
                .slice(2, 3);
            let metered_slice = MeteredVectorBatch::try_new(sliced, projection, None).expect("metered sliced batch");
            assert_eq!(metered_slice.len(), 3);
            for (slice_idx, orig_idx) in (2..5).enumerate() {
                let record = &records[orig_idx];
                let expected = record.key.len()
                    + if return_data { 3 * std::mem::size_of::<f32>() } else { 0 }
                    + if return_metadata { expected_meta_bytes[orig_idx] } else { 0 };
                assert_eq!(
                    metered_slice.row_processed_bytes(slice_idx).expect("sliced row bytes"),
                    expected,
                    "sliced mismatch at slice row {slice_idx} (orig {orig_idx}) for ({return_data}, {return_metadata})"
                );
                let decoded = metered_slice.decode_row(slice_idx).expect("decode sliced row");
                assert_eq!(decoded.key, record.key);
                assert_eq!(decoded.data.is_some(), return_data);
                assert_eq!(decoded.metadata.is_some(), return_metadata);
            }
            assert!(matches!(metered_slice.row_processed_bytes(3), Err(DatasetError::InvalidOffset)));
        }

        let alt_filter = LargeStringArray::from(vec![None, Some(r#"{"tag":"alt"}"#), Some("{}"), None]);
        let alt_payload = BinaryArray::from_opt_vec(vec![
            None,
            Some(br#"{"blob":"binary-payload"}"#.as_slice()),
            None,
            Some(br#"{"blob":[0,0,0]}"#.as_slice()),
        ]);
        let alt_schema = Arc::new(lance::deps::arrow_schema::Schema::new(vec![
            Field::new(KEY_COLUMN, DataType::Utf8, false),
            Field::new(FILTER_METADATA_COLUMN, DataType::LargeUtf8, true),
            Field::new(PAYLOAD_METADATA_COLUMN, DataType::Binary, true),
        ]));
        let alt_batch = RecordBatch::try_new(
            alt_schema,
            vec![
                Arc::new(StringArray::from_iter_values(["a0", "a1", "a2", "a3"])),
                Arc::new(alt_filter),
                Arc::new(alt_payload),
            ],
        )
        .expect("alt metadata batch")
        .slice(1, 3);
        let alt_metered = MeteredVectorBatch::try_new(
            alt_batch,
            VectorProjection {
                data: false,
                metadata: true,
            },
            None,
        )
        .expect("metered alt batch");
        assert_eq!(
            alt_metered.row_processed_bytes(0).expect("alt row 0"),
            "a1".len() + r#"{"tag":"alt"}"#.len() + br#"{"blob":"binary-payload"}"#.len()
        );
        assert_eq!(alt_metered.row_processed_bytes(1).expect("alt row 1"), "a2".len() + 2);
        assert_eq!(
            alt_metered.row_processed_bytes(2).expect("alt row 2"),
            "a3".len() + br#"{"blob":[0,0,0]}"#.len()
        );
        let alt_row0 = alt_metered.decode_row(0).expect("decode alt row 0");
        assert_eq!(alt_row0.key, "a1");
        assert_eq!(
            alt_row0.metadata,
            Some(
                json!({"tag": "alt", "blob": "binary-payload"})
                    .as_object()
                    .expect("obj")
                    .clone()
            )
        );
    }

    #[tokio::test]
    async fn list_metered_stream_and_memory_budget_release_immediately_on_drop_or_cancellation() {
        use lance::deps::arrow_array::RecordBatchIterator;
        use std::time::Duration;

        let spec = test_spec(&["blob"]);
        let rows: Vec<_> = (0..40)
            .map(|i| VectorRecord {
                key: format!("vec-{i:03}"),
                data: vec![1.0, 2.0, 3.0],
                metadata: Some(
                    json!({"blob": "x".repeat(16 * 1024), "seq": i})
                        .as_object()
                        .expect("object")
                        .clone(),
                ),
            })
            .collect();
        let batch = record_batch(&rows, &spec).expect("record batch");
        let schema = batch.schema();
        let dir = tempfile::tempdir().expect("tempdir");
        let params = lance::dataset::WriteParams {
            max_rows_per_file: 16,
            max_rows_per_group: 8,
            ..Default::default()
        };
        let dataset = Dataset::write(
            RecordBatchIterator::new([Ok(batch)], schema),
            dir.path().join("metered.lance").to_str().expect("utf8 path"),
            Some(params),
        )
        .await
        .expect("write dataset");

        let budget = Arc::new(
            ListVectorsMemoryBudget::new(NonZeroUsize::new(8 * 1024 * 1024).expect("nonzero"))
                .with_acquire_timeout(Duration::from_millis(80)),
        );
        let projection = VectorProjection {
            data: true,
            metadata: true,
        };

        // 1. Mid-stream cancellation immediately drops permit, active stream, and live Arrow batch buffers.
        let entered = Arc::new(tokio::sync::Notify::new());
        let hold = Arc::new(tokio::sync::Notify::new());
        {
            let entered = Arc::clone(&entered);
            let hold = Arc::clone(&hold);
            budget.set_batch_hook(move |ordinal| {
                let entered = Arc::clone(&entered);
                let hold = Arc::clone(&hold);
                Box::pin(async move {
                    if ordinal == 1 {
                        entered.notify_one();
                        hold.notified().await;
                    }
                })
            });
        }

        let scan_dataset = dataset.clone();
        let scan_budget = Arc::clone(&budget);
        let mut scan_fut = Box::pin(async move {
            let _permit = scan_budget
                .acquire_page(40, spec.dimension, projection)
                .await
                .expect("acquire permit");
            let mut stream = list_metered_stream(
                &scan_dataset,
                0,
                NonZeroU8::MIN,
                projection,
                NonZeroUsize::new(40),
                Some(Arc::clone(&scan_budget)),
            )
            .await
            .expect("open metered stream");
            let mut count = 0_usize;
            while let Some(chunk) = stream.try_next().await.expect("poll chunk") {
                assert!(chunk.len() <= LIST_METADATA_BATCH_ROWS);
                count += chunk.len();
            }
            count
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut scan_fut => panic!("scan must suspend on batch 1 hook"),
                _ = entered.notified() => {}
            }
        })
        .await
        .expect("reach batch 1 hook");

        assert_eq!(budget.active_requests(), 1);
        assert_eq!(budget.active_streams(), 1);
        assert!(budget.reserved_bytes() > 0);
        assert!(budget.live_arrow_batch_bytes() > 0);

        // Cancel in-flight scan by dropping its future.
        drop(scan_fut);
        budget.clear_batch_hook();

        assert_eq!(budget.active_requests(), 0);
        assert_eq!(budget.active_streams(), 0);
        assert_eq!(budget.reserved_bytes(), 0);
        assert_eq!(budget.live_arrow_batch_bytes(), 0);

        // 2. Segmented (`stride > 1`) mid-`take_metered_rows` cancellation also releases every gauge immediately.
        let seg_entered = Arc::new(tokio::sync::Notify::new());
        let seg_hold = Arc::new(tokio::sync::Notify::new());
        {
            let entered = Arc::clone(&seg_entered);
            let hold = Arc::clone(&seg_hold);
            budget.set_batch_hook(move |ordinal| {
                let entered = Arc::clone(&entered);
                let hold = Arc::clone(&hold);
                Box::pin(async move {
                    if ordinal == 0 {
                        entered.notify_one();
                        hold.notified().await;
                    }
                })
            });
        }
        let seg_dataset = dataset.clone();
        let seg_budget = Arc::clone(&budget);
        let mut seg_fut = Box::pin(async move {
            let _permit = seg_budget
                .acquire_page(8, spec.dimension, projection)
                .await
                .expect("acquire segmented permit");
            let mut stream = list_metered_stream(
                &seg_dataset,
                1,
                NonZeroU8::new(4).expect("stride 4"),
                projection,
                NonZeroUsize::new(8),
                Some(Arc::clone(&seg_budget)),
            )
            .await
            .expect("open segmented metered stream");
            let mut seen = 0_usize;
            while let Some(chunk) = stream.try_next().await.expect("poll segmented chunk") {
                seen += chunk.len();
            }
            seen
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                _ = &mut seg_fut => panic!("segmented scan must suspend on batch 0 hook"),
                _ = seg_entered.notified() => {}
            }
        })
        .await
        .expect("reach segmented batch 0 hook");
        assert_eq!(budget.active_requests(), 1);
        assert_eq!(budget.active_streams(), 1);
        assert!(budget.reserved_bytes() > 0);
        assert!(budget.live_arrow_batch_bytes() > 0);

        drop(seg_fut);
        budget.clear_batch_hook();
        assert_eq!(budget.active_requests(), 0);
        assert_eq!(budget.active_streams(), 0);
        assert_eq!(budget.reserved_bytes(), 0);
        assert_eq!(budget.live_arrow_batch_bytes(), 0);

        // 3. Acquire timeout fires cleanly when pool is saturated.
        let held = budget.acquire_bytes(budget.limit_bytes()).await.expect("saturate budget");
        let timed_out = tokio::time::timeout(Duration::from_secs(2), budget.acquire_bytes(4096))
            .await
            .expect("timeout must resolve");
        assert!(matches!(timed_out, Err(super::super::ListVectorsBudgetError::AcquireTimeout { .. })));
        drop(held);
        assert_eq!(budget.reserved_bytes(), 0);
    }
}
