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

mod deletes;

use self::deletes::{CompactionDeleteInput, DeleteIndex, InputSchema, TableProjection, compaction_data_schema, project_batch};
use crate::*;
use datafusion::arrow::array::{
    Array, BinaryArray, BinaryViewArray, FixedSizeListArray, LargeBinaryArray, LargeListArray, LargeListViewArray,
    LargeStringArray, ListArray, ListViewArray, MapArray, StringArray, StringViewArray, StructArray, downcast_dictionary_array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::parquet::arrow::{
    ArrowWriter, add_encoded_arrow_schema_to_metadata,
    arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder},
    arrow_writer::ArrowWriterOptions,
};
use datafusion::parquet::file::metadata::ColumnChunkMetaData;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use futures::future::BoxFuture;
use std::io::Write;
use std::sync::OnceLock;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const COMPACTION_WRITE_BYTES: usize = 8 * 1024 * 1024;
const COMPACTION_BATCH_ROWS: usize = 256;
const COMPACTION_ROW_GROUP_ROWS: usize = 65_536;
const COMPACTION_MAX_ROW_GROUPS: usize = 256;
const COMPACTION_MAX_COLUMN_CHUNKS: usize = 16_384;
const COMPACTION_SCHEMA_DEPTH: usize = 64;
const COMPACTION_SCHEMA_FIELDS: usize = 1024;

pub fn try_admit_compaction() -> TableCatalogStoreResult<Arc<OwnedSemaphorePermit>> {
    static ADMISSION: OnceLock<Arc<Semaphore>> = OnceLock::new();
    ADMISSION
        .get_or_init(|| Arc::new(Semaphore::new(1)))
        .clone()
        .try_acquire_owned()
        .map(Arc::new)
        .map_err(|_| TableCatalogStoreError::Unavailable("table compaction capacity is full".to_owned()))
}

fn budget_error() -> TableCatalogStoreError {
    TableCatalogStoreError::Invalid("table compaction exceeds the server memory or expanded-value budget".to_owned())
}

/// Stored-input ceiling failure for one rewrite group, naming the limit the
/// operator must stay under with `max-rewrite-bytes-per-job`.
pub fn compaction_stored_input_ceiling_error(group_id: &str) -> TableCatalogStoreError {
    TableCatalogStoreError::Invalid(format!(
        "compaction rewrite group {group_id} stored inputs exceed the {TABLE_COMPACTION_MAX_STORED_BYTES} byte server ceiling; lower max-rewrite-bytes-per-job to at most that value and replan"
    ))
}

/// The same ceiling, reached while reading a group's inputs (defence in depth
/// behind the planner cap and the commit pre-check).
fn compaction_stored_inputs_ceiling_error() -> TableCatalogStoreError {
    TableCatalogStoreError::Invalid(format!(
        "compaction stored inputs exceed the {TABLE_COMPACTION_MAX_STORED_BYTES} byte server ceiling; lower max-rewrite-bytes-per-job to at most that value and replan"
    ))
}

fn add_budget(total: &mut usize, amount: usize, limit: usize) -> TableCatalogStoreResult<()> {
    *total = total
        .checked_add(amount)
        .filter(|value| *value <= limit)
        .ok_or_else(budget_error)?;
    Ok(())
}

#[cfg(test)]
const THRIFT_COMPACT_STOP: u8 = 0;
#[cfg(test)]
const THRIFT_COMPACT_BOOL_TRUE: u8 = 1;
#[cfg(test)]
const THRIFT_COMPACT_I16: u8 = 4;
#[cfg(test)]
const THRIFT_COMPACT_I32: u8 = 5;
#[cfg(test)]
const THRIFT_COMPACT_I64: u8 = 6;
#[cfg(test)]
const THRIFT_COMPACT_BINARY: u8 = 8;
#[cfg(test)]
const THRIFT_COMPACT_LIST: u8 = 9;
#[cfg(test)]
const THRIFT_COMPACT_MAP: u8 = 11;
#[cfg(test)]
const THRIFT_COMPACT_STRUCT: u8 = 12;

fn parquet_admission_error(error: rustfs_s3select_api::parquet_budget::ParquetBudgetError) -> TableCatalogStoreError {
    match error {
        rustfs_s3select_api::parquet_budget::ParquetBudgetError::Exceeded => budget_error(),
        error => TableCatalogStoreError::Invalid(format!("compaction {error}")),
    }
}

fn validate_footer_metadata(data: &Bytes, limit: usize) -> TableCatalogStoreResult<()> {
    rustfs_s3select_api::parquet_budget::validate_file_footer(data, limit).map_err(parquet_admission_error)
}

#[cfg(test)]
fn validate_page_headers_in_range(chunk: &[u8], declared: usize, limit: usize) -> TableCatalogStoreResult<usize> {
    rustfs_s3select_api::parquet_budget::validate_page_headers(chunk, declared, limit).map_err(parquet_admission_error)
}

fn validate_column_chunk_page_headers(
    data: &Bytes,
    column: &ColumnChunkMetaData,
    declared: usize,
    limit: usize,
    location: &str,
) -> TableCatalogStoreResult<usize> {
    rustfs_s3select_api::parquet_budget::validate_column_chunk_page_headers(data, column, declared, limit).map_err(|error| {
        match parquet_admission_error(error) {
            TableCatalogStoreError::Invalid(message) => TableCatalogStoreError::Invalid(format!("{location}: {message}")),
            error => error,
        }
    })
}

fn view_field(field: &Field, depth: usize, fields: &mut usize) -> TableCatalogStoreResult<Arc<Field>> {
    add_budget(fields, 1, COMPACTION_SCHEMA_FIELDS)?;
    Ok(Arc::new(field.clone().with_data_type(view_type(field.data_type(), depth, fields)?)))
}

fn view_type(data_type: &DataType, depth: usize, fields: &mut usize) -> TableCatalogStoreResult<DataType> {
    if depth > COMPACTION_SCHEMA_DEPTH {
        return Err(budget_error());
    }
    Ok(match data_type {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
        DataType::List(field) => DataType::List(view_field(field, depth + 1, fields)?),
        DataType::LargeList(field) => DataType::LargeList(view_field(field, depth + 1, fields)?),
        DataType::ListView(field) => DataType::ListView(view_field(field, depth + 1, fields)?),
        DataType::LargeListView(field) => DataType::LargeListView(view_field(field, depth + 1, fields)?),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(view_field(field, depth + 1, fields)?, *size),
        DataType::Map(field, sorted) => DataType::Map(view_field(field, depth + 1, fields)?, *sorted),
        DataType::Struct(children) => DataType::Struct(
            children
                .iter()
                .map(|field| view_field(field, depth + 1, fields))
                .collect::<TableCatalogStoreResult<Vec<_>>>()?
                .into(),
        ),
        DataType::Dictionary(_, value) => {
            // The pinned reader does not support Dictionary<ByteView>. Keep
            // its already shared values, while still checking nested schema limits.
            let _ = view_type(value, depth + 1, fields)?;
            data_type.clone()
        }
        other => other.clone(),
    })
}

fn view_schema(schema: &Schema) -> TableCatalogStoreResult<SchemaRef> {
    let mut fields = 0;
    let mapped = schema
        .fields()
        .iter()
        .map(|field| view_field(field, 0, &mut fields))
        .collect::<TableCatalogStoreResult<Vec<_>>>()?;
    Ok(Arc::new(Schema::new_with_metadata(mapped, schema.metadata().clone())))
}

/// Charge the values the writer may expand, not the small view/dictionary
/// buffers. Even a null or empty nested cell consumes structural capacity.
fn charge_value(array: &dyn Array, row: usize, depth: usize, total: &mut usize, limit: usize) -> TableCatalogStoreResult<()> {
    if depth > COMPACTION_SCHEMA_DEPTH {
        return Err(budget_error());
    }
    add_budget(total, 8, limit)?;
    if array.is_null(row) {
        return Ok(());
    }
    macro_rules! scalar_bytes {
        ($ty:ty) => {
            add_budget(
                total,
                array
                    .as_any()
                    .downcast_ref::<$ty>()
                    .ok_or_else(budget_error)?
                    .value(row)
                    .len(),
                limit,
            )
        };
    }
    macro_rules! nested_values {
        ($ty:ty) => {{
            let value = array.as_any().downcast_ref::<$ty>().ok_or_else(budget_error)?.value(row);
            for index in 0..value.len() {
                charge_value(value.as_ref(), index, depth + 1, total, limit)?;
            }
            Ok(())
        }};
    }
    match array.data_type() {
        DataType::Utf8 => scalar_bytes!(StringArray),
        DataType::LargeUtf8 => scalar_bytes!(LargeStringArray),
        DataType::Utf8View => scalar_bytes!(StringViewArray),
        DataType::Binary => scalar_bytes!(BinaryArray),
        DataType::LargeBinary => scalar_bytes!(LargeBinaryArray),
        DataType::BinaryView => scalar_bytes!(BinaryViewArray),
        DataType::Boolean | DataType::Null => Ok(()),
        DataType::FixedSizeBinary(size) => add_budget(total, usize::try_from(*size).map_err(|_| budget_error())?, limit),
        DataType::List(_) => nested_values!(ListArray),
        DataType::LargeList(_) => nested_values!(LargeListArray),
        DataType::ListView(_) => nested_values!(ListViewArray),
        DataType::LargeListView(_) => nested_values!(LargeListViewArray),
        DataType::FixedSizeList(_, _) => nested_values!(FixedSizeListArray),
        DataType::Map(_, _) => {
            let value = array.as_any().downcast_ref::<MapArray>().ok_or_else(budget_error)?.value(row);
            for index in 0..value.len() {
                charge_value(&value, index, depth + 1, total, limit)?;
            }
            Ok(())
        }
        DataType::Struct(_) => {
            for column in array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(budget_error)?
                .columns()
            {
                charge_value(column.as_ref(), row, depth + 1, total, limit)?;
            }
            Ok(())
        }
        DataType::Dictionary(_, _) => downcast_dictionary_array!(array => {
            if let Some(key) = array.key(row) { charge_value(array.values().as_ref(), key, depth + 1, total, limit)?; }
            Ok(())
        }, _ => Err(budget_error())),
        data_type => add_budget(total, data_type.primitive_width().ok_or_else(budget_error)?, limit),
    }
}

struct BoundedOutput {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let Some(required) = self.bytes.len().checked_add(bytes.len()).filter(|size| *size <= self.limit) else {
            return Err(std::io::Error::other("compaction output exceeds the server size limit"));
        };
        if required > self.bytes.capacity() {
            // Parquet writes successive pages and buffered footer fragments.
            // Amortize their copies without allocating past the output budget.
            let capacity = required.max(self.bytes.capacity().saturating_mul(2)).min(self.limit);
            self.bytes
                .try_reserve_exact(capacity - self.bytes.len())
                .map_err(std::io::Error::other)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
fn compact_parquet_with_limits(
    input_files: Vec<(String, Vec<u8>)>,
    limit: usize,
    write_limit: usize,
) -> TableCatalogStoreResult<CompactedParquetFile> {
    compact_parquet_with_budgets(input_files, limit, write_limit, COMPACTION_MAX_ROW_GROUPS, COMPACTION_ROW_GROUP_ROWS)
}

#[cfg(test)]
fn compact_parquet_with_budgets(
    input_files: Vec<(String, Vec<u8>)>,
    limit: usize,
    write_limit: usize,
    group_limit: usize,
    row_group_rows: usize,
) -> TableCatalogStoreResult<CompactedParquetFile> {
    compact_parquet(
        input_files.into_iter().map(CompactionDataInput::from).collect(),
        Vec::new(),
        None,
        limit,
        write_limit,
        group_limit,
        row_group_rows,
    )
}

struct CompactionDataInput {
    location: String,
    data: Vec<u8>,
    manifest_rows: Option<u64>,
}

impl From<(String, Vec<u8>)> for CompactionDataInput {
    fn from((location, data): (String, Vec<u8>)) -> Self {
        Self {
            location,
            data,
            manifest_rows: None,
        }
    }
}

struct InputBudget {
    limit: usize,
    stored: usize,
    declared: usize,
    decoded: usize,
}

impl InputBudget {
    fn inspect(
        &mut self,
        location: &str,
        data: &Bytes,
        identity: InputSchema<'_>,
    ) -> TableCatalogStoreResult<(SchemaRef, usize, u64)> {
        self.stored = self
            .stored
            .checked_add(data.len())
            .filter(|total| *total <= TABLE_COMPACTION_MAX_STORED_BYTES)
            .ok_or_else(compaction_stored_inputs_ceiling_error)?;
        validate_footer_metadata(data, self.limit).map_err(|err| match err {
            TableCatalogStoreError::Invalid(message) => TableCatalogStoreError::Invalid(format!("{location}: {message}")),
            other => other,
        })?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(data.clone())
            .map_err(|err| TableCatalogStoreError::Invalid(format!("failed to read compaction parquet {location}: {err}")))?;
        let metadata = builder.metadata().file_metadata();
        let schema = identity.validate(builder.schema(), metadata.schema_descr(), location)?;
        for group in builder.metadata().row_groups() {
            let mut columns = 0;
            for column in group.columns() {
                let chunk_declared = usize::try_from(column.uncompressed_size()).map_err(|_| budget_error())?;
                // Check the page headers and codec expansion before admitting the decoder.
                let resident = validate_column_chunk_page_headers(data, column, chunk_declared, self.limit, location)?;
                add_budget(&mut columns, chunk_declared.max(resident), self.limit)?;
            }
            let group_bytes = usize::try_from(group.total_byte_size()).map_err(|_| budget_error())?;
            add_budget(&mut self.declared, group_bytes.max(columns), self.limit)?;
        }
        let rows = u64::try_from(metadata.num_rows()).map_err(|_| budget_error())?;
        Ok((schema, metadata.schema_descr().num_columns(), rows))
    }
    fn charge(&mut self, bytes: usize) -> TableCatalogStoreResult<()> {
        add_budget(&mut self.decoded, bytes, self.limit)
    }
}

fn parquet_reader(
    data: Bytes,
    schema: SchemaRef,
    location: &str,
) -> TableCatalogStoreResult<datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    let options = ArrowReaderOptions::new().with_schema(schema);
    ParquetRecordBatchReaderBuilder::try_new_with_options(data, options)
        .and_then(|builder| builder.with_batch_size(COMPACTION_BATCH_ROWS).build())
        .map_err(|err| TableCatalogStoreError::Invalid(format!("failed to build compaction reader {location}: {err}")))
}

fn compact_parquet(
    input_files: Vec<CompactionDataInput>,
    delete_files: Vec<CompactionDeleteInput>,
    table_projection: Option<&TableProjection>,
    limit: usize,
    write_limit: usize,
    group_limit: usize,
    row_group_rows: usize,
) -> TableCatalogStoreResult<CompactedParquetFile> {
    let mut schema: Option<SchemaRef> = None;
    let mut budget = InputBudget {
        limit,
        stored: 0,
        declared: 0,
        decoded: 0,
    };
    let mut files = Vec::new();
    let mut leaf_columns = 0;
    let mut row_counts = BTreeMap::new();
    let data_schema = table_projection.map(compaction_data_schema).transpose()?;
    if data_schema.is_none() && !delete_files.is_empty() {
        return Err(TableCatalogStoreError::Invalid(
            "missing Iceberg schema for delete-aware compaction".to_owned(),
        ));
    }
    for CompactionDataInput {
        location,
        data,
        manifest_rows,
    } in input_files
    {
        let data = Bytes::from(data);
        let (file_schema, columns, rows) =
            budget.inspect(&location, &data, data_schema.as_ref().map_or(InputSchema::Ordinary, InputSchema::Data))?;
        leaf_columns = leaf_columns.max(columns);
        let (output_schema, projection) = match &data_schema {
            Some(data_schema) => {
                budget.charge(
                    data_schema
                        .output
                        .fields()
                        .len()
                        .saturating_mul(size_of::<deletes::ProjectedColumn<'_>>()),
                )?;
                let columns = data_schema.columns_for(&file_schema)?;
                leaf_columns = leaf_columns.max(columns.len());
                (data_schema.output.clone(), Some((view_schema(&file_schema)?, columns)))
            }
            None => (file_schema, None),
        };
        match &schema {
            Some(expected) if expected.as_ref() != output_schema.as_ref() => {
                return Err(TableCatalogStoreError::Invalid("compaction input parquet schemas must match".to_owned()));
            }
            None => schema = Some(output_schema),
            _ => {}
        }
        if data_schema.is_some() {
            if manifest_rows != Some(rows) {
                return Err(TableCatalogStoreError::Invalid(format!(
                    "data file {location} has a different record count in its manifest and Parquet footer"
                )));
            }
            budget.charge(128_usize.saturating_add(location.len()))?;
            row_counts.insert(location.clone(), rows);
        }
        files.push((location, data, projection));
    }
    let schema = schema
        .ok_or_else(|| TableCatalogStoreError::Invalid("compaction requires at least one parquet input file".to_owned()))?;
    let read_schema = view_schema(&schema)?;
    let deletes = DeleteIndex::read(delete_files, data_schema.as_ref(), &read_schema, &row_counts, &mut budget)?;
    let group_limit = group_limit.min(COMPACTION_MAX_COLUMN_CHUNKS / leaf_columns.max(1));
    // These bounds include metadata retained until the footer is serialized.
    // Page/offset indexes would add a separate, page-count-dependent inventory.
    let mut properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(row_group_rows))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_statistics_truncate_length(Some(64))
        .set_offset_index_disabled(true)
        .build();
    // The writer requires nested array types to match its input schema exactly.
    // Views share the same Parquet physical/logical types; retain the original
    // Arrow schema in the footer so readers recover its types and field metadata.
    // Do not cast sliced lists/maps: Arrow casts their entire child buffers.
    add_encoded_arrow_schema_to_metadata(&schema, &mut properties);
    let options = ArrowWriterOptions::new()
        .with_properties(properties)
        .with_skip_arrow_metadata(true);
    let mut writer = ArrowWriter::try_new_with_options(
        BoundedOutput {
            bytes: Vec::new(),
            limit,
        },
        read_schema.clone(),
        options,
    )
    .map_err(|err| TableCatalogStoreError::Invalid(format!("failed to build compaction writer: {err}")))?;
    let mut record_count = 0_u64;
    for (location, data, projection) in files {
        let input_schema = projection.as_ref().map_or(&read_schema, |(schema, _)| schema);
        let reader = parquet_reader(data, input_schema.clone(), &location)?;
        let file_deletes = deletes.for_file(&location);
        let mut row_position = 0_u64;
        for batch in reader {
            let batch = batch
                .map_err(|err| TableCatalogStoreError::Invalid(format!("failed to decode compaction batch {location}: {err}")))?;
            budget.charge(batch.get_array_memory_size())?;
            let batch = if let Some((_, columns)) = &projection {
                project_batch(&batch, read_schema.clone(), columns, &mut budget)?
            } else {
                batch
            };
            let deleted = file_deletes.mask(&batch, row_position, &mut budget)?;
            row_position = row_position.checked_add(batch.num_rows() as u64).ok_or_else(budget_error)?;
            let mut start = 0;
            while start < batch.num_rows() {
                if deleted.get(start) == Some(&true) {
                    start += 1;
                    continue;
                }
                let mut end = start;
                let mut expanded = 0_usize;
                let remaining_rows = row_group_rows.saturating_sub(writer.in_progress_rows());
                while end < batch.num_rows() && end - start < remaining_rows && deleted.get(end) != Some(&true) {
                    let mut row_bytes = 0;
                    for column in batch.columns() {
                        charge_value(column.as_ref(), end, 0, &mut row_bytes, write_limit)?;
                    }
                    if expanded.checked_add(row_bytes).is_none_or(|size| size > write_limit) {
                        break;
                    }
                    expanded += row_bytes;
                    end += 1;
                }
                if end == start {
                    return Err(budget_error());
                }
                if writer
                    .memory_size()
                    .checked_add(expanded)
                    .is_none_or(|size| size > write_limit)
                {
                    writer.flush().map_err(|err| {
                        TableCatalogStoreError::Invalid(format!("failed to flush bounded compaction output: {err}"))
                    })?;
                }
                if writer.flushed_row_groups().len() >= group_limit {
                    return Err(TableCatalogStoreError::Invalid(
                        "compaction output row-group metadata exceeds the server limit".to_owned(),
                    ));
                }
                writer.write(&batch.slice(start, end - start)).map_err(|err| {
                    TableCatalogStoreError::Invalid(format!("failed to write bounded compaction output: {err}"))
                })?;
                record_count = record_count.checked_add((end - start) as u64).ok_or_else(budget_error)?;
                start = end;
            }
        }
        if row_counts.get(&location).is_some_and(|declared| *declared != row_position) {
            return Err(TableCatalogStoreError::Invalid(format!(
                "compaction decoded row count differs from the Parquet footer in {location}"
            )));
        }
    }
    let output = writer
        .into_inner()
        .map_err(|err| TableCatalogStoreError::Invalid(format!("failed to finalize bounded compaction output: {err}")))?;
    Ok(CompactedParquetFile {
        data: output.bytes,
        record_count,
    })
}

pub fn run_compaction_worker(
    input_files: Vec<(String, Vec<u8>)>,
    admission: Arc<OwnedSemaphorePermit>,
) -> BoxFuture<'static, TableCatalogStoreResult<CompactedParquetFile>> {
    run_compaction_worker_with_deletes(
        input_files.into_iter().map(CompactionDataInput::from).collect(),
        Vec::new(),
        None,
        admission,
    )
}

fn run_compaction_worker_with_deletes(
    input_files: Vec<CompactionDataInput>,
    delete_files: Vec<CompactionDeleteInput>,
    table_projection: Option<TableProjection>,
    admission: Arc<OwnedSemaphorePermit>,
) -> BoxFuture<'static, TableCatalogStoreResult<CompactedParquetFile>> {
    Box::pin(async move {
        #[cfg(any(test, feature = "test-support"))]
        let barrier = COMPACTION_WORKER_BARRIER.try_with(Arc::clone).ok();
        tokio::task::spawn_blocking(move || {
            let _admission = admission;
            #[cfg(any(test, feature = "test-support"))]
            if let Some(barrier) = barrier {
                barrier.entered.notify_one();
                let mut released = barrier.released.lock().unwrap();
                while !*released {
                    released = barrier.release.wait(released).unwrap();
                }
            }
            compact_parquet(
                input_files,
                delete_files,
                table_projection.as_ref(),
                TABLE_COMPACTION_MAX_DECODED_BYTES,
                COMPACTION_WRITE_BYTES,
                COMPACTION_MAX_ROW_GROUPS,
                COMPACTION_ROW_GROUP_ROWS,
            )
        })
        .await
        .map_err(|_| TableCatalogStoreError::Internal("compaction decoder worker failed".to_owned()))?
    })
}

pub fn run_compaction_output<F>(
    operation: F,
    admission: Arc<OwnedSemaphorePermit>,
) -> BoxFuture<'static, TableCatalogStoreResult<()>>
where
    F: std::future::Future<Output = TableCatalogStoreResult<()>> + Send + 'static,
{
    Box::pin(async move {
        let credentials = rustfs_keystone::KEYSTONE_CREDENTIALS.try_with(Clone::clone).ok().flatten();
        let operation = rustfs_keystone::KEYSTONE_CREDENTIALS.scope(credentials, async move {
            let _admission = admission;
            operation.await
        });
        let operation = rustfs_io_metrics::s3_http_metrics::with_s3_http_operation_context(
            rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_context(),
            operation,
        );
        tokio::spawn(tracing::Instrument::instrument(operation, tracing::Span::current()))
            .await
            .map_err(|_| TableCatalogStoreError::Internal("compaction output worker failed".to_owned()))?
    })
}

#[cfg(any(test, feature = "test-support"))]
struct WorkerBarrier {
    entered: tokio::sync::Notify,
    released: std::sync::Mutex<bool>,
    release: std::sync::Condvar,
}
#[cfg(any(test, feature = "test-support"))]
tokio::task_local! { static COMPACTION_WORKER_BARRIER: Arc<WorkerBarrier>; }

pub(crate) struct CompactionManifestOutput {
    pub(crate) manifests: Vec<(String, Vec<u8>)>,
    pub(crate) manifest_list: Vec<u8>,
}

fn encode_data_compaction_manifest(
    path: String,
    retained: impl Iterator<Item = CompactedDataFile>,
    added: Vec<CompactedDataFile>,
    snapshot_id: i64,
    sequence_number: i64,
) -> TableCatalogStoreResult<CompactionManifestOutput> {
    let added_files_count = added.len();
    let added_rows_count = added.iter().fold(0u64, |rows, file| rows.saturating_add(file.record_count));
    let mut files = retained.collect::<Vec<_>>();
    let existing_files_count = files.len();
    let existing_rows_count = files.iter().fold(0u64, |rows, file| rows.saturating_add(file.record_count));
    files.extend(added);
    let manifest = compacted_manifest_avro_bytes(&files)?;
    let manifest_list = compacted_manifest_list_avro_bytes(CompactionManifestListSummary {
        manifest_path: &path,
        manifest_length: u64::try_from(manifest.len()).unwrap_or(u64::MAX),
        partition_spec_id: compaction_manifest_partition_spec_id(&files)?,
        snapshot_id,
        sequence_number,
        added_files_count,
        existing_files_count,
        added_rows_count,
        existing_rows_count,
    })?;
    Ok(CompactionManifestOutput {
        manifests: vec![(path, manifest)],
        manifest_list,
    })
}

#[derive(Clone)]
struct PlannedDelete<'a> {
    file: &'a CompactionDeleteFile,
    applies_to: BTreeSet<String>,
}

fn plan_group_deletes(inventory: &CompactionDeleteInventory, scopes: Vec<CompactionDeleteScope>) -> Vec<Vec<PlannedDelete<'_>>> {
    scopes
        .into_iter()
        .map(|scope| {
            scope
                .into_iter()
                .map(|(index, applies_to)| PlannedDelete {
                    file: &inventory.delete_files[index],
                    applies_to,
                })
                .collect()
        })
        .collect()
}

async fn read_compaction_input<B: TableCatalogObjectBackend>(
    backend: &B,
    bucket: &str,
    key: &str,
    remaining: &mut usize,
) -> TableCatalogStoreResult<Vec<u8>> {
    let object = backend
        .read_object_limited(bucket, key, *remaining)
        .await?
        .ok_or_else(|| TableCatalogStoreError::NotFound(format!("compaction input file {key}")))?;
    *remaining = remaining
        .checked_sub(object.data.len())
        .ok_or_else(compaction_stored_inputs_ceiling_error)?;
    Ok(object.data)
}

pub trait IcebergTableCompactionExt {
    #[cfg(test)]
    fn commit_table_compaction<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableCompactionPlanningConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>>;

    fn commit_table_compaction_with_publication<'a, P>(
        &'a self,
        object_backend: &'a P,
        publication: &'a (dyn TableCommitPublication + Sync),
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableCompactionPlanningConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>>
    where
        P: TableCatalogObjectBackend,
    {
        self.commit_table_compaction_with_publication_and_retention_gate(
            (object_backend, publication),
            table_bucket,
            namespace,
            table,
            config,
            table_catalog_metadata_log_retention_fleet_confirmed(),
        )
    }

    /// Commits compaction with an explicit fleet capability for retention writes and cleanup.
    fn commit_table_compaction_with_publication_and_retention_gate<'a, P>(
        &'a self,
        backend_and_publication: (&'a P, &'a (dyn TableCommitPublication + Sync)),
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableCompactionPlanningConfig,
        metadata_log_retention_fleet_confirmed: bool,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>>
    where
        P: TableCatalogObjectBackend;
}

impl<B: TableCatalogObjectBackend> IcebergTableCompactionExt for ObjectTableCatalogStore<B> {
    #[cfg(test)]
    fn commit_table_compaction<'a>(
        &'a self,
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableCompactionPlanningConfig,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>> {
        Box::pin(async move {
            let publication = crate::store::TableCommitLockPublication::new(&self.backend, &self.paths);
            self.commit_table_compaction_with_publication(&self.backend, &publication, table_bucket, namespace, table, config)
                .await
        })
    }
    fn commit_table_compaction_with_publication_and_retention_gate<'a, P>(
        &'a self,
        (object_backend, publication): (&'a P, &'a (dyn TableCommitPublication + Sync)),
        table_bucket: &'a str,
        namespace: &'a str,
        table: &'a str,
        config: TableCompactionPlanningConfig,
        metadata_log_retention_fleet_confirmed: bool,
    ) -> BoxFuture<'a, TableCatalogStoreResult<TableCompactionPlanningReport>>
    where
        P: TableCatalogObjectBackend,
    {
        Box::pin(async move {
            validate_table_compaction_planning_config(&config)?;
            // Never queue while holding publication locks. Workers share this
            // permit so dropping the request cannot admit another decoder early.
            let admission = try_admit_compaction()?;

            let namespace = parse_namespace_for_store(namespace)?;
            let table = parse_table_for_store(table)?;
            let Some((entry, _)) = self.read_table_with_etag(table_bucket, &namespace, &table).await? else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "table {}/{}/{}",
                    table_bucket,
                    namespace.public_name(),
                    table.as_str()
                )));
            };
            if !is_valid_table_metadata_location_for_entry(&entry, &entry.metadata_location) {
                return Err(TableCatalogStoreError::Invalid(
                    "current metadata location must be inside the table metadata directory".to_string(),
                ));
            }

            let Some(current_metadata) =
                read_table_metadata_value(object_backend, table_bucket, &entry.metadata_location).await?
            else {
                return Err(TableCatalogStoreError::NotFound(format!(
                    "current metadata object {}",
                    entry.metadata_location
                )));
            };
            let (mut report, delete_inventory, delete_scopes) =
                prepare_table_compaction(object_backend, table_bucket, &namespace, &table, &entry, &current_metadata, config)
                    .await?;
            if report.status != TableCompactionPlanningStatus::RewriteCandidates {
                return Err(TableCatalogStoreError::Invalid("compaction has no safe rewrite candidates".to_string()));
            }
            let ordinary_files;
            let current_data_files = match &delete_inventory {
                Some(inventory) => &inventory.data_files,
                None => {
                    ordinary_files = compaction_current_data_files(
                        object_backend,
                        table_bucket,
                        &namespace,
                        &table,
                        &entry,
                        &current_metadata,
                        &admission,
                    )
                    .await?;
                    &ordinary_files
                }
            };
            let current_data_files_by_key = current_data_files
                .iter()
                .map(|file| (file.object_key.as_str(), file))
                .collect::<BTreeMap<_, _>>();
            let rewritten_inputs = report
                .rewrite_groups
                .iter()
                .flat_map(|group| group.input_file_locations.iter().cloned())
                .collect::<BTreeSet<_>>();
            let now = OffsetDateTime::now_utc();
            let snapshot_id = compaction_snapshot_id(&current_metadata, &entry, now);
            let sequence_number = next_compaction_sequence_number(&current_metadata);
            let warehouse_object_prefix = table_warehouse_object_prefix(&entry)?;
            // REST clients load table metadata from the catalog, then read manifest
            // objects directly with credentials scoped to the table warehouse.
            let metadata_dir = if delete_inventory.is_some() {
                format!("{warehouse_object_prefix}{METADATA_DIR}")
            } else {
                table_metadata_dir_path_for_entry(&entry)?
            };
            let compaction_id = Uuid::new_v4().to_string();
            // The stored-input ceiling applies to one rewrite group: inputs are
            // released after each group, so a multi-group job must not fail late
            // with outputs already written. The planner packs groups under the
            // same ceiling; a plan from another node or an older release is
            // rejected here, before any group's output is written.
            let ceiling = u64::try_from(TABLE_COMPACTION_MAX_STORED_BYTES).unwrap_or(u64::MAX);
            if let Some(oversized) = report.rewrite_groups.iter().find(|group| group.input_bytes > ceiling) {
                return Err(compaction_stored_input_ceiling_error(&oversized.group_id));
            }
            let (delete_schema, delete_groups) = if let Some(inventory) = &delete_inventory {
                (Some(&inventory.schema), plan_group_deletes(inventory, delete_scopes))
            } else {
                (None, vec![Vec::new(); report.rewrite_groups.len()])
            };
            let mut compacted_files = Vec::with_capacity(report.rewrite_groups.len());
            for (rewrite_group, deletes) in report.rewrite_groups.iter_mut().zip(delete_groups) {
                let mut remaining = usize::try_from(report.config.max_rewrite_bytes_per_job)
                    .unwrap_or(usize::MAX)
                    .min(TABLE_COMPACTION_MAX_STORED_BYTES);
                let output_prefix = rewrite_group
                    .input_file_locations
                    .first()
                    .and_then(|input| {
                        compaction_data_file_rewrite_prefix_for_entry(&entry, Some(&warehouse_object_prefix), input)
                    })
                    .ok_or_else(|| TableCatalogStoreError::Invalid("compaction rewrite group has no input files".to_string()))?;
                let output_file = format!("{output_prefix}/compaction-{compaction_id}-{}.parquet", rewrite_group.group_id);
                let output_file_path = table_object_s3_location(table_bucket, &output_file);
                let (partition_spec_id, partition) =
                    compaction_rewrite_group_partition(&current_data_files_by_key, rewrite_group)?;
                let sort_order_id = compaction_rewrite_group_sort_order(&current_data_files_by_key, rewrite_group)?;
                let mut input_files = Vec::with_capacity(rewrite_group.input_file_locations.len());
                for input_file in &rewrite_group.input_file_locations {
                    let file = current_data_files_by_key.get(input_file.as_str()).ok_or_else(|| {
                        TableCatalogStoreError::Invalid("compaction input is absent from the base snapshot".to_owned())
                    })?;
                    let bytes = read_compaction_input(object_backend, table_bucket, input_file, &mut remaining).await?;
                    if delete_schema.is_some() && u64::try_from(bytes.len()) != Ok(file.file_size_bytes) {
                        return Err(TableCatalogStoreError::Invalid(
                            "compaction data file size differs from its manifest".to_owned(),
                        ));
                    }
                    input_files.push(CompactionDataInput {
                        location: file.file_path.clone(),
                        data: bytes,
                        manifest_rows: delete_schema.map(|_| file.record_count),
                    });
                }
                let compacted_file = if let Some(schema) = delete_schema {
                    let mut inputs = Vec::with_capacity(deletes.len());
                    for planned in deletes {
                        let file = planned.file;
                        let data = read_compaction_input(object_backend, table_bucket, &file.object_key, &mut remaining).await?;
                        if u64::try_from(data.len()) != Ok(file.file_size_bytes) {
                            return Err(TableCatalogStoreError::Invalid(
                                "compaction delete file size differs from its manifest".to_owned(),
                            ));
                        }
                        inputs.push(CompactionDeleteInput {
                            file_path: file.file_path.clone(),
                            record_count: file.record_count,
                            data,
                            applies_to: planned.applies_to,
                            equality_ids: (file.content == ManifestDataFileContent::EqualityDelete)
                                .then(|| file.equality_ids.clone()),
                        });
                    }
                    let projection = TableProjection {
                        table: schema.clone(),
                        identities: identity_partition_values(&current_metadata, partition_spec_id, &partition)?,
                    };
                    run_compaction_worker_with_deletes(input_files, inputs, Some(projection), Arc::clone(&admission)).await?
                } else {
                    run_compaction_worker_with_deletes(input_files, Vec::new(), None, Arc::clone(&admission)).await?
                };
                let output_bytes = u64::try_from(compacted_file.data.len()).unwrap_or(u64::MAX);
                // Keep output memory and admission with the actual write owner
                // even if the request is cancelled during storage I/O.
                let output_backend = object_backend.clone();
                let output_bucket = table_bucket.to_owned();
                let output_key = output_file.clone();
                let output_admission = Arc::clone(&admission);
                let record_count = compacted_file.record_count;
                run_compaction_output(
                    async move {
                        output_backend
                            .put_object(&output_bucket, &output_key, compacted_file.data, TableCatalogPutPrecondition::IfAbsent)
                            .await
                    },
                    output_admission,
                )
                .await?;
                rewrite_group.output_file_location = Some(output_file_path.clone());
                rewrite_group.output_bytes = Some(output_bytes);
                compacted_files.push(CompactedDataFile {
                    object_key: output_file,
                    file_path: output_file_path,
                    file_size_bytes: output_bytes,
                    record_count,
                    partition_spec_id,
                    partition,
                    sort_order_id,
                    status: 1,
                    snapshot_id,
                    // A replacement contains data from the base snapshot. Later equality
                    // deletes must still apply when committed against that snapshot.
                    sequence_number: delete_inventory
                        .as_ref()
                        .map_or(sequence_number, |inventory| inventory.snapshot_sequence),
                    file_sequence_number: sequence_number,
                });
            }
            let new_manifest_list = format!("{metadata_dir}/snap-{snapshot_id}-compaction-{compaction_id}.avro");
            let new_metadata = table_metadata_file_path_for_entry(&entry, &format!("compaction-{compaction_id}.metadata.json"))?;
            let mut manifest_list_location = new_manifest_list.clone();
            let mut previous_metadata_location = entry.metadata_location.clone();
            let encoded = if let Some(inventory) = delete_inventory {
                manifest_list_location = table_object_s3_location(table_bucket, &new_manifest_list);
                let previous_key = table_catalog_object_key_from_location(table_bucket, &entry.metadata_location)
                    .ok_or_else(|| TableCatalogStoreError::Invalid("invalid previous metadata location".to_owned()))?;
                previous_metadata_location = table_object_s3_location(table_bucket, &previous_key);
                let bucket = table_bucket.to_owned();
                let manifest_id = compaction_id.clone();
                let permit = Arc::clone(&admission);
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    inventory.rewrite_manifests(
                        &bucket,
                        &metadata_dir,
                        &manifest_id,
                        CompactionManifestSnapshot {
                            snapshot_id,
                            sequence_number,
                        },
                        &rewritten_inputs,
                        &compacted_files,
                    )
                })
                .await
                .map_err(|err| TableCatalogStoreError::Internal(format!("compaction manifest worker failed: {err}")))??
            } else {
                let retained = current_data_files
                    .iter()
                    .filter(|file| !rewritten_inputs.contains(&file.object_key))
                    .cloned();
                encode_data_compaction_manifest(
                    format!("{metadata_dir}/manifest-compaction-{compaction_id}.avro"),
                    retained,
                    compacted_files,
                    snapshot_id,
                    sequence_number,
                )?
            };
            for (key, manifest) in encoded.manifests {
                object_backend
                    .put_object(table_bucket, &key, manifest, TableCatalogPutPrecondition::IfAbsent)
                    .await?;
            }
            object_backend
                .put_object(
                    table_bucket,
                    &new_manifest_list,
                    encoded.manifest_list,
                    TableCatalogPutPrecondition::IfAbsent,
                )
                .await?;
            let committed_metadata = compaction_metadata_value(
                &current_metadata,
                &entry,
                (snapshot_id, sequence_number),
                &manifest_list_location,
                &previous_metadata_location,
                now,
                metadata_log_retention_fleet_confirmed,
            )?;
            let new_metadata_data = encode_compaction_metadata(&committed_metadata)?;
            object_backend
                .put_object(table_bucket, &new_metadata, new_metadata_data, TableCatalogPutPrecondition::IfAbsent)
                .await?;

            let commit_result = self
                .commit_table_with_publication(
                    TableCommitRequest {
                        request_fingerprint: None,
                        table_bucket: table_bucket.to_string(),
                        namespace: namespace.public_name(),
                        table: table.as_str().to_string(),
                        commit_id: format!("compaction-{compaction_id}"),
                        idempotency_key: Some(format!("compaction-{compaction_id}")),
                        operation: "compaction".to_string(),
                        expected_version_token: entry.version_token,
                        expected_metadata_location: entry.metadata_location,
                        new_metadata_location: new_metadata.clone(),
                        requirements: Vec::new(),
                        writer: Some("rustfs-maintenance".to_string()),
                    }
                    .with_maintenance_fingerprint(metadata_log_retention_fleet_confirmed)?,
                    publication,
                )
                .await?;

            if metadata_log_retention_fleet_confirmed && commit_result.table.metadata_location == new_metadata {
                let dropped = metadata_files_dropped_after_commit(
                    &commit_result.table,
                    &current_metadata,
                    &previous_metadata_location,
                    &committed_metadata,
                    &new_metadata,
                );
                if self
                    .cleanup_dropped_metadata_after_commit(&commit_result.table, dropped, &PreauthorizedMetadataCleanupAuthorizer)
                    .await
                    .is_err()
                {
                    super::post_commit_cleanup::warn_metadata_cleanup(table_bucket, None, "batch_failed");
                }
            }

            report.status = TableCompactionPlanningStatus::Committed;
            report.committed_metadata_location = Some(commit_result.table.metadata_location);
            for snapshot in &mut report.snapshot_reports {
                if snapshot.status == TableCompactionPlanningStatus::RewriteCandidates {
                    snapshot.status = TableCompactionPlanningStatus::Committed;
                    if !snapshot.reasons.contains(&TableCompactionPlanningReason::CompactionCommitted) {
                        snapshot.reasons.push(TableCompactionPlanningReason::CompactionCommitted);
                    }
                }
            }
            Ok(report)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::parquet::basic::{Compression, ZstdLevel};
    use std::collections::HashMap;

    fn parquet_strings(value: &str, rows: usize, dictionary: bool) -> Vec<u8> {
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new("value", DataType::Utf8, false)],
            HashMap::from([("custom-key".to_owned(), "preserved".to_owned())]),
        ));
        let values = StringArray::from(vec![value; rows]);
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(dictionary)
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap()
    }

    fn varint(mut value: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let byte = (value & 0x7f) as u8;
            value >>= 7;
            if value == 0 {
                out.push(byte);
                return out;
            }
            out.push(byte | 0x80);
        }
    }

    fn compact_field(field_delta: u8, kind: u8, value: i64) -> Vec<u8> {
        let mut out = vec![(field_delta << 4) | kind];
        out.extend(varint(((value << 1) ^ (value >> 63)) as u64));
        out
    }

    fn compact_i32_field(field_delta: u8, value: i64) -> Vec<u8> {
        compact_field(field_delta, THRIFT_COMPACT_I32, value)
    }

    /// `PageHeader { type: 0, uncompressed_page_size, compressed_page_size: 4 }`
    /// with `extra` spliced in as further fields, then four bytes of page.
    fn page_chunk(uncompressed: Vec<u8>, extra: &[u8]) -> Vec<u8> {
        let mut chunk = compact_i32_field(1, 0);
        chunk.extend(uncompressed);
        chunk.extend(compact_i32_field(1, 4));
        chunk.extend_from_slice(extra);
        chunk.push(THRIFT_COMPACT_STOP);
        chunk.extend([0_u8; 4]);
        chunk
    }

    /// `"PAR1" + footer + len + "PAR1"`: a file whose `FileMetaData` declares
    /// one schema element and a `row_groups` list of `row_groups` elements
    /// followed by `padding` bytes before the list's elements would start.
    fn footer_file(row_groups: u64, padding: usize) -> Vec<u8> {
        let mut footer = compact_i32_field(1, 1);
        footer.extend([(1 << 4) | THRIFT_COMPACT_LIST, (1 << 4) | THRIFT_COMPACT_STRUCT]);
        footer.extend([(4 << 4) | THRIFT_COMPACT_BINARY, 4]);
        footer.extend(b"root");
        footer.extend(compact_i32_field(1, 0));
        footer.push(THRIFT_COMPACT_STOP);
        footer.extend(compact_field(1, THRIFT_COMPACT_I64, 0));
        footer.extend([(1 << 4) | THRIFT_COMPACT_LIST, 0xf0 | THRIFT_COMPACT_STRUCT]);
        footer.extend(varint(row_groups));
        footer.extend(std::iter::repeat_n(THRIFT_COMPACT_STOP, padding));
        footer.push(THRIFT_COMPACT_STOP);
        let mut file = b"PAR1".to_vec();
        file.extend(&footer);
        file.extend(u32::try_from(footer.len()).unwrap().to_le_bytes());
        file.extend(b"PAR1");
        file
    }

    #[test]
    fn compaction_page_header_walker_matches_the_footer_of_an_honest_file() {
        let file = Bytes::from(parquet_strings("value", 1024, true));
        let builder = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
        for group in builder.metadata().row_groups() {
            for column in group.columns() {
                let declared = usize::try_from(column.uncompressed_size()).unwrap();
                validate_column_chunk_page_headers(&file, column, declared, usize::MAX, "honest.parquet")
                    .expect("an honest file's page headers fit its footer");
                let start = usize::try_from(column.dictionary_page_offset().unwrap_or(column.data_page_offset())).unwrap();
                let end = start + usize::try_from(column.compressed_size()).unwrap();
                let total = validate_page_headers_in_range(&file[start..end], declared, usize::MAX).unwrap();
                // The footer's uncompressed size also counts the page headers themselves.
                assert!(total > 0 && total <= declared, "page payload sizes ({total}) fit the footer's {declared}");
            }
        }
    }

    #[test]
    fn compaction_page_header_walker_rejects_a_page_that_lies_about_its_size() {
        // data_page_header struct (field 5, delta 2): one BOOL field, then STOP.
        let data_page_header = [
            (2 << 4) | THRIFT_COMPACT_STRUCT,
            (1 << 4) | THRIFT_COMPACT_BOOL_TRUE,
            THRIFT_COMPACT_STOP,
        ];
        let chunk = page_chunk(compact_i32_field(1, i64::from(i32::MAX)), &data_page_header);
        let error = validate_page_headers_in_range(&chunk, 4096, 64 * 1024 * 1024)
            .expect_err("a page header above the budget must be rejected before any allocation");
        assert!(matches!(error, TableCatalogStoreError::Invalid(_)), "{error:?}");
        // The same header within budget but far above the footer's chunk size is also a lie.
        let mut chunk = compact_i32_field(1, 0);
        chunk.extend(compact_i32_field(1, 1024 * 1024));
        chunk.extend(compact_i32_field(1, 4));
        chunk.push(THRIFT_COMPACT_STOP);
        chunk.extend([0_u8; 4]);
        let error = validate_page_headers_in_range(&chunk, 4096, 64 * 1024 * 1024)
            .expect_err("page headers far above the footer's chunk size are rejected");
        assert!(matches!(error, TableCatalogStoreError::Invalid(message) if message.contains("footer")));
        // Truncated header: the cursor must fail closed, never read past the chunk.
        assert!(validate_page_headers_in_range(&compact_i32_field(1, 0), 4096, 4096).is_err());
    }

    #[test]
    fn compaction_page_header_walker_reads_size_fields_by_id_like_parquet() {
        let limit = 64 * 1024 * 1024;
        // parquet reads field 2 as a zigzag varint whatever the wire kind says,
        // so an I64 or I16 kind must still charge the budget, never read as 0.
        for kind in [THRIFT_COMPACT_I64, THRIFT_COMPACT_I16] {
            let chunk = page_chunk(compact_field(1, kind, i64::from(i32::MAX)), &[]);
            let error = validate_page_headers_in_range(&chunk, 4096, limit)
                .expect_err("a size field with an integer kind other than I32 must still be charged");
            assert!(
                matches!(&error, TableCatalogStoreError::Invalid(message) if message.contains("memory or expanded-value budget")),
                "{error:?}"
            );
        }
        // The same kinds within budget are honest encodings and still walk.
        let chunk = page_chunk(compact_field(1, THRIFT_COMPACT_I64, 16), &[]);
        assert_eq!(validate_page_headers_in_range(&chunk, 4096, limit).unwrap(), 16);
        // A kind parquet would still read a varint for, but that is not an
        // integer, desynchronizes the two parsers: fail closed.
        for kind in [THRIFT_COMPACT_BOOL_TRUE, THRIFT_COMPACT_BINARY, THRIFT_COMPACT_STRUCT] {
            let mut chunk = compact_i32_field(1, 0);
            chunk.push((1 << 4) | kind);
            chunk.extend(compact_i32_field(1, 4));
            chunk.push(THRIFT_COMPACT_STOP);
            chunk.extend([0_u8; 4]);
            let error = validate_page_headers_in_range(&chunk, 4096, limit).expect_err("non-integer size kinds are malformed");
            assert!(
                matches!(&error, TableCatalogStoreError::Invalid(message) if message.contains("malformed")),
                "{error:?}"
            );
        }
    }

    #[test]
    fn compaction_page_header_walker_bounds_collection_counts_by_remaining_bytes() {
        let limit = 64 * 1024 * 1024;
        // Unknown field 10: LIST<BOOL> with long-form count 2^63. Parquet's skip
        // would spin; the walker must reject it before iterating.
        let mut list = vec![(7 << 4) | THRIFT_COMPACT_LIST, 0xf0 | THRIFT_COMPACT_BOOL_TRUE];
        list.extend(varint(1 << 63));
        let started = std::time::Instant::now();
        let error = validate_page_headers_in_range(&page_chunk(compact_i32_field(1, 8), &list), 4096, limit)
            .expect_err("a collection count beyond the chunk is malformed");
        assert!(
            matches!(&error, TableCatalogStoreError::Invalid(message) if message.contains("malformed")),
            "{error:?}"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        // A bool collection of any size is rejected: parquet consumes no bytes
        // per element, so either width would desynchronize the two parsers.
        let list = [(7 << 4) | THRIFT_COMPACT_LIST, (2 << 4) | THRIFT_COMPACT_BOOL_TRUE, 1, 1];
        assert!(validate_page_headers_in_range(&page_chunk(compact_i32_field(1, 8), &list), 4096, limit).is_err());
        // MAP<BOOL, BOOL> with a huge count is rejected the same way.
        let mut map = vec![(7 << 4) | THRIFT_COMPACT_MAP];
        map.extend(varint(1 << 62));
        map.push((THRIFT_COMPACT_BOOL_TRUE << 4) | THRIFT_COMPACT_BOOL_TRUE);
        assert!(validate_page_headers_in_range(&page_chunk(compact_i32_field(1, 8), &map), 4096, limit).is_err());
        // Collections whose elements carry bytes still skip when the count fits.
        let mut list = vec![(7 << 4) | THRIFT_COMPACT_LIST, (2 << 4) | THRIFT_COMPACT_I32];
        list.extend(compact_i32_field(0, 7)[1..].iter());
        list.extend(compact_i32_field(0, -7)[1..].iter());
        assert_eq!(
            validate_page_headers_in_range(&page_chunk(compact_i32_field(1, 8), &list), 4096, limit).unwrap(),
            8
        );
        // A LIST<I32> whose count exceeds the chunk is malformed, not truncated.
        let list = [(7 << 4) | THRIFT_COMPACT_LIST, 0xf0 | THRIFT_COMPACT_I32, 0x7f];
        assert!(validate_page_headers_in_range(&page_chunk(compact_i32_field(1, 8), &list), 4096, limit).is_err());
    }

    #[test]
    fn compaction_page_header_walker_starts_at_the_dictionary_offset_like_parquet() {
        // An honest file followed by a lying page header. The footer points the
        // data pages at the honest chain but the dictionary page at the lie;
        // parquet's byte_range decodes from the dictionary offset, so the
        // walker must validate exactly those bytes.
        let honest = parquet_strings("value", 1024, true);
        let lie = page_chunk(compact_i32_field(1, i64::from(i32::MAX)), &[]);
        let mut file = honest.clone();
        let lie_offset = i64::try_from(file.len()).unwrap();
        file.extend(&lie);
        let file = Bytes::from(file);
        let honest_builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(honest)).unwrap();
        let column = honest_builder.metadata().row_group(0).column(0);
        let descr = honest_builder.metadata().file_metadata().schema_descr().column(0);
        let declared = usize::try_from(column.uncompressed_size()).unwrap();
        let limit = 64 * 1024 * 1024;
        let crafted = ColumnChunkMetaData::builder(descr)
            .set_data_page_offset(column.data_page_offset())
            .set_dictionary_page_offset(Some(lie_offset))
            .set_total_compressed_size(i64::try_from(lie.len()).unwrap())
            .set_total_uncompressed_size(column.uncompressed_size())
            .build()
            .unwrap();
        validate_column_chunk_page_headers(&file, column, declared, limit, "honest.parquet")
            .expect("the honest footer still validates its own chunk");
        let error = validate_column_chunk_page_headers(&file, &crafted, declared, limit, "crafted.parquet")
            .expect_err("the lying dictionary page is the chunk parquet decodes first");
        assert!(
            matches!(&error, TableCatalogStoreError::Invalid(message) if message.contains("crafted.parquet") && message.contains("budget")),
            "{error:?}"
        );
    }

    #[test]
    fn compaction_footer_prewalk_rejects_row_group_counts_before_parquet_allocates() {
        let limit = 64 * 1024 * 1024;
        // Honest footers, including their trailing created_by/key-value fields, walk.
        validate_footer_metadata(&Bytes::from(parquet_strings("value", 64, true)), limit).expect("honest footer");
        validate_footer_metadata(&Bytes::from(parquet_strings("value", 64, false)), limit).expect("honest footer");
        // A ~40-byte footer declaring 2^31 - 1 row groups: parquet 59 would
        // reserve the whole Vec before reading one element.
        let bomb = footer_file(u64::from(u32::MAX >> 1), 0);
        assert!(bomb.len() < 64, "fixture must be a tiny file");
        let error = validate_footer_metadata(&Bytes::from(bomb.clone()), limit).expect_err("row-group count beyond the footer");
        assert!(
            matches!(&error, TableCatalogStoreError::Invalid(message) if message.contains("malformed")),
            "{error:?}"
        );
        let error = compact_parquet_with_limits(vec![("bomb.parquet".to_owned(), bomb)], limit, 64 * 1024)
            .expect_err("the footer must be rejected before parquet decodes it");
        assert!(
            matches!(&error, TableCatalogStoreError::Invalid(message) if message.starts_with("bomb.parquet: ") && message.contains("malformed")),
            "{error:?}"
        );
        // A count that fits the footer bytes is still charged as parquet's
        // reservation: 50 empty structs fit in 64 padding bytes, but
        // 50 row-group reservations do not fit a 1 KiB budget.
        let reserved = footer_file(50, 64);
        validate_footer_metadata(&Bytes::from(reserved.clone()), limit).expect("a fitting count walks");
        let error = validate_footer_metadata(&Bytes::from(reserved), 1024).expect_err("reservation over budget");
        assert!(
            matches!(&error, TableCatalogStoreError::Invalid(message) if message.contains("budget")),
            "{error:?}"
        );
        // Trailers that are not Parquet are malformed, not panics.
        for broken in [Vec::new(), b"PAR1".to_vec(), b"PAR1\xff\xff\xff\x7fPAR1".to_vec()] {
            assert!(validate_footer_metadata(&Bytes::from(broken), limit).is_err());
        }
    }

    #[test]
    fn compaction_aggregates_column_decode_working_sets() {
        let columns =
            (0..4).map(|index| (format!("value_{index}"), Arc::new(StringArray::from(vec!["v"; 1000])) as Arc<dyn Array>));
        let batch = RecordBatch::try_from_iter(columns).expect("multi-column batch");
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).expect("Parquet writer");
        writer.write(&batch).expect("multi-column data");
        let data = Bytes::from(writer.into_inner().expect("Parquet footer"));
        let limit = 100 * 1024;
        let reader = ParquetRecordBatchReaderBuilder::try_new(data.clone()).expect("valid fixture metadata");
        let mut working_set = 0;
        for column in reader.metadata().row_group(0).columns() {
            let declared = usize::try_from(column.uncompressed_size()).expect("positive size");
            working_set += validate_column_chunk_page_headers(&data, column, declared, limit, "columns.parquet")
                .expect("each column fits individually");
        }
        assert!(working_set > limit, "the aggregate exceeds the decode budget");
        let error = compact_parquet_with_limits(vec![("columns.parquet".to_owned(), data.to_vec())], limit, limit)
            .expect_err("aggregate column allocations must be admitted before decoding");
        assert!(
            matches!(&error, TableCatalogStoreError::Invalid(message) if message.contains("budget")),
            "{error:?}"
        );
    }

    #[test]
    fn compaction_rejects_compressed_expansion_before_decoding_pages() {
        let file = parquet_strings(&"x".repeat(64 * 1024), 32, false);
        assert!(file.len() < 16 * 1024, "fixture must really be highly compressed");
        let error = compact_parquet_with_limits(vec![("bomb.parquet".to_owned(), file)], 128 * 1024, 64 * 1024)
            .expect_err("footer must reject decoded expansion before allocation");
        assert!(matches!(error, TableCatalogStoreError::Invalid(_)));
    }

    #[test]
    fn compaction_dictionary_views_bound_each_writer_input_and_preserve_schema() {
        let value = "x".repeat(16 * 1024);
        let file = parquet_strings(&value, 32, true);
        let original_schema = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file.clone()))
            .unwrap()
            .schema()
            .clone();
        let output =
            compact_parquet_with_limits(vec![("dictionary.parquet".to_owned(), file)], 2 * 1024 * 1024, 32 * 1024).unwrap();
        assert_eq!(output.record_count, 32);
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(output.data)).unwrap();
        assert_eq!(builder.schema(), &original_schema);
        assert!(builder.metadata().num_row_groups() <= 32);
        for batch in builder.build().unwrap() {
            let batch = batch.unwrap();
            let values = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            assert!(values.iter().all(|item| item == Some(value.as_str())));
        }
    }

    #[test]
    fn compaction_rejects_a_single_expanded_value_before_writer_allocation() {
        let file = parquet_strings(&"x".repeat(4096), 16, true);
        let error = compact_parquet_with_limits(vec![("single-row.parquet".to_owned(), file)], 1024 * 1024, 1024)
            .expect_err("one expanded row cannot exceed the writer input budget");
        assert!(matches!(error, TableCatalogStoreError::Invalid(_)));
    }

    #[test]
    fn compaction_nested_views_keep_field_and_schema_metadata() {
        use datafusion::arrow::array::{ListBuilder, StringBuilder};
        let child = Arc::new(
            Field::new("text", DataType::Utf8, false)
                .with_metadata(HashMap::from([("PARQUET:field_id".to_owned(), "2".to_owned())])),
        );
        let array = StructArray::from(vec![(child.clone(), Arc::new(StringArray::from(vec!["nested"; 4])) as Arc<dyn Array>)]);
        let value = "nested".repeat(32);
        let mut lists = ListBuilder::new(StringBuilder::new());
        for _ in 0..4 {
            lists.values().append_value(&value);
            lists.append(true);
        }
        let lists = lists.finish();
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("outer", DataType::Struct(vec![child].into()), false),
                Field::new("list", lists.data_type().clone(), false),
            ],
            HashMap::from([("source".to_owned(), "nested-compaction".to_owned())]),
        ));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array), Arc::new(lists)]).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        let file = writer.into_inner().unwrap();
        let rejected = compact_parquet_with_limits(vec![("nested.parquet".to_owned(), file.clone())], 1024 * 1024, 200)
            .expect_err("a nested row must fit before reaching the writer");
        assert!(matches!(rejected, TableCatalogStoreError::Invalid(message) if message.contains("expanded-value budget")));
        // Force slices within the decoded nested batch. They must not require
        // expanding all values in the retained child buffer before writing.
        let output = compact_parquet_with_limits(vec![("nested.parquet".to_owned(), file)], 1024 * 1024, 300).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(output.data)).unwrap();
        assert_eq!(builder.schema(), &schema);
        let batches = builder.build().unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), 4);
        for batch in batches {
            let outer = batch.column(0).as_any().downcast_ref::<StructArray>().unwrap();
            let texts = outer.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            assert!(texts.iter().all(|text| text == Some("nested")));
            let lists = batch.column(1).as_any().downcast_ref::<ListArray>().unwrap();
            for row in 0..batch.num_rows() {
                let values = lists.value(row);
                let values = values.as_any().downcast_ref::<StringArray>().unwrap();
                assert_eq!(values.len(), 1);
                assert_eq!(values.value(0), value);
            }
        }
    }

    #[test]
    fn compaction_arrow_dictionary_schema_round_trips_through_view_reader() {
        use datafusion::arrow::array::{DictionaryArray, Int8Array};
        use datafusion::arrow::datatypes::Int8Type;
        let values = Arc::new(StringArray::from(vec!["dictionary-value".repeat(1024)]));
        let array = DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0; 16]), values).unwrap();
        let field = Arc::new(Field::new("dictionary", array.data_type().clone(), false));
        let array = Arc::new(array);
        let nested = StructArray::from(vec![(field.clone(), array.clone() as Arc<dyn Array>)]);
        let schema = Arc::new(Schema::new(vec![
            field.as_ref().clone(),
            Field::new("nested", nested.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![array, Arc::new(nested)]).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        let file = writer.into_inner().unwrap();
        let expected = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file.clone()))
            .unwrap()
            .schema()
            .clone();
        let output =
            compact_parquet_with_limits(vec![("arrow-dictionary.parquet".to_owned(), file)], 1024 * 1024, 40 * 1024).unwrap();
        assert_eq!(output.record_count, 16);
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(output.data)).unwrap();
        assert_eq!(reader.schema(), &expected);
        let batches = reader.build().unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 16);
        for batch in batches {
            let nested = batch.column(1).as_any().downcast_ref::<StructArray>().unwrap();
            for column in [batch.column(0), nested.column(0)] {
                let dictionary = column.as_any().downcast_ref::<DictionaryArray<Int8Type>>().unwrap();
                let values = dictionary.values().as_any().downcast_ref::<StringArray>().unwrap();
                for row in 0..dictionary.len() {
                    assert_eq!(values.value(dictionary.key(row).unwrap()), "dictionary-value".repeat(1024));
                }
            }
        }
    }

    #[test]
    fn compaction_retained_row_group_metadata_is_bounded_before_another_group() {
        let file = parquet_strings("", 1024, true);
        let output =
            compact_parquet_with_budgets(vec![("rle.parquet".to_owned(), file)], 1024 * 1024, 64 * 1024, 2, 512).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(output.data)).unwrap();
        assert_eq!(
            reader.metadata().num_row_groups(),
            2,
            "256-row input batches must not force separate row groups"
        );
        assert_eq!(output.record_count, 1024);
        let file = parquet_strings("", 1025, true);
        let error = compact_parquet_with_budgets(vec![("rle.parquet".to_owned(), file)], 1024 * 1024, 64 * 1024, 2, 512)
            .expect_err("a third row group must not allocate retained metadata");
        assert!(matches!(error, TableCatalogStoreError::Invalid(message) if message.contains("row-group metadata")));
    }

    #[test]
    fn compaction_output_sink_rejects_before_growing() {
        let mut output = BoundedOutput {
            bytes: Vec::new(),
            limit: 4,
        };
        output.write_all(b"1234").unwrap();
        let capacity = output.bytes.capacity();
        assert!(output.write_all(b"5").is_err());
        assert_eq!(&output.bytes, b"1234");
        assert_eq!(output.bytes.capacity(), capacity, "rejected writes must not allocate");
    }

    #[test]
    fn compaction_output_sink_amortizes_small_writes_within_the_capacity_limit() {
        // Include a non-power-of-two cap so the last growth must stop at the
        // limit instead of using Vec's unconstrained doubling policy.
        for chunk_size in [1, 7, 64] {
            let mut output = BoundedOutput {
                bytes: Vec::new(),
                limit: 4099,
            };
            let mut growths = 0;
            let mut capacity = 0;
            while output.bytes.len() < output.limit {
                let count = chunk_size.min(output.limit - output.bytes.len());
                output.write_all(&[42; 64][..count]).expect("bounded fragment");
                if output.bytes.capacity() != capacity {
                    growths += 1;
                    capacity = output.bytes.capacity();
                }
                assert!(capacity >= output.bytes.len() && capacity <= output.limit);
            }
            assert!(growths <= 14, "small writes must require logarithmic capacity growth, got {growths}");
            assert_eq!(output.bytes, vec![42; output.limit]);
            assert!(output.write_all(b"x").is_err());
            assert_eq!(output.bytes.capacity(), capacity);
            assert_eq!(output.bytes.len(), output.limit);
        }
    }

    #[tokio::test]
    #[serial_test::serial(table_compaction)]
    async fn compaction_output_worker_preserves_keystone_authorization_context() {
        let credentials = rustfs_credentials::Credentials {
            access_key: "keystone:compaction".to_owned(),
            ..Default::default()
        };
        let admission = try_admit_compaction().unwrap();
        rustfs_keystone::KEYSTONE_CREDENTIALS
            .scope(Some(credentials), async {
                run_compaction_output(
                    async {
                        assert_eq!(
                            rustfs_keystone::KEYSTONE_CREDENTIALS
                                .with(|credentials| credentials.as_ref().map(|value| value.access_key.clone())),
                            Some("keystone:compaction".to_owned())
                        );
                        Ok(())
                    },
                    admission,
                )
                .await
                .unwrap();
            })
            .await;
        assert!(rustfs_keystone::KEYSTONE_CREDENTIALS.try_with(Clone::clone).is_err());
    }

    #[tokio::test]
    #[serial_test::serial(table_compaction)]
    async fn compaction_cancelled_caller_keeps_actual_decoder_worker_admitted() {
        let barrier = Arc::new(WorkerBarrier {
            entered: tokio::sync::Notify::new(),
            released: std::sync::Mutex::new(false),
            release: std::sync::Condvar::new(),
        });
        let admission = try_admit_compaction().unwrap();
        let file = parquet_strings("valid", 4, true);
        let scope_barrier = barrier.clone();
        let caller = tokio::spawn(COMPACTION_WORKER_BARRIER.scope(scope_barrier, async move {
            run_compaction_worker(vec![("valid.parquet".to_owned(), file)], admission).await
        }));
        barrier.entered.notified().await;
        caller.abort();
        let _ = caller.await;
        assert!(matches!(try_admit_compaction(), Err(TableCatalogStoreError::Unavailable(_))));
        *barrier.released.lock().unwrap() = true;
        barrier.release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                if try_admit_compaction().is_ok() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("worker completion must return the permit");
    }
}
