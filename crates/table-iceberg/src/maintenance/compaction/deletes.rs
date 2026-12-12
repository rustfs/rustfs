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

use super::*;
use apache_avro::types::Value as AvroValue;
use datafusion::arrow::array::{BooleanArray, Int32Array, Int64Array, RecordBatch};
use datafusion::common::ScalarValue;
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::parquet::basic::{ConvertedType, LogicalType};
use datafusion::parquet::schema::types::{BasicTypeInfo, SchemaDescriptor};
use std::collections::HashSet;

const FILE_PATH_ID: i32 = 2_147_483_546;
const POSITION_ID: i32 = 2_147_483_545;

/// A delete file and the data-file URIs in this group to which it applies
/// under the Iceberg partition and data sequence number rules.
pub(super) struct CompactionDeleteInput {
    pub(super) file_path: String,
    pub(super) data: Vec<u8>,
    pub(super) record_count: u64,
    pub(super) applies_to: BTreeSet<String>,
    pub(super) equality_ids: Option<Vec<i32>>,
}

fn invalid(message: impl Into<String>) -> TableCatalogStoreError {
    TableCatalogStoreError::Invalid(message.into())
}

fn field_id(field: &Field) -> Option<i32> {
    field.metadata().get(PARQUET_FIELD_ID_META_KEY)?.parse().ok()
}

pub(super) struct TableProjection {
    pub(super) table: serde_json::Value,
    pub(super) identities: BTreeMap<i32, AvroValue>,
}

pub(super) struct DataSchema {
    pub(super) output: SchemaRef,
    fields: BTreeMap<i32, DataField>,
}

struct DataField {
    kind: &'static str,
    required: bool,
    missing_value: Option<ScalarValue>,
}

fn primitive_kind(ty: &DataType) -> Option<&'static str> {
    Some(match ty {
        DataType::Boolean => "boolean",
        DataType::Int32 => "int",
        DataType::Int64 => "long",
        DataType::Float32 => "float",
        DataType::Float64 => "double",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "binary",
        _ => return None,
    })
}

// Several distinct Parquet logical types decode to the same Arrow string or
// binary array. Rewriting them as ordinary UTF8/BINARY would change their type.
fn iceberg_primitive_annotation(info: &BasicTypeInfo, kind: Option<&str>) -> bool {
    let logical = info.logical_type_ref();
    let converted = info.converted_type();
    match kind {
        Some("string") => matches!(logical, Some(LogicalType::String)) || (logical.is_none() && converted == ConvertedType::UTF8),
        Some("int" | "long") => {
            matches!(logical, Some(LogicalType::Integer(_)))
                || (logical.is_none() && matches!(converted, ConvertedType::NONE | ConvertedType::INT_32 | ConvertedType::INT_64))
        }
        Some(_) => logical.is_none() && converted == ConvertedType::NONE,
        None => true,
    }
}

fn identity_value(value: &AvroValue, ty: &DataType) -> TableCatalogStoreResult<ScalarValue> {
    Ok(match (avro_non_union_value(value), ty) {
        (AvroValue::Boolean(v), DataType::Boolean) => ScalarValue::Boolean(Some(*v)),
        (AvroValue::Int(v), DataType::Int32) => ScalarValue::Int32(Some(*v)),
        (AvroValue::Long(v), DataType::Int64) => ScalarValue::Int64(Some(*v)),
        (AvroValue::Int(v), DataType::Int64) => ScalarValue::Int64(Some(i64::from(*v))),
        (AvroValue::Float(v), DataType::Float32) => ScalarValue::Float32(Some(*v)),
        (AvroValue::Double(v), DataType::Float64) => ScalarValue::Float64(Some(*v)),
        (AvroValue::Float(v), DataType::Float64) => ScalarValue::Float64(Some(f64::from(*v))),
        (AvroValue::String(v), DataType::Utf8View) => ScalarValue::Utf8View(Some(v.clone())),
        (AvroValue::Bytes(v), DataType::BinaryView) => ScalarValue::BinaryView(Some(v.clone())),
        (AvroValue::Null, _) => ScalarValue::try_from(ty).map_err(|err| invalid(err.to_string()))?,
        _ => return Err(invalid("identity partition value differs from its Iceberg source field type")),
    })
}

pub(super) fn compaction_data_schema(projection: &TableProjection) -> TableCatalogStoreResult<DataSchema> {
    let fields = projection.table["fields"]
        .as_array()
        .ok_or_else(|| invalid("missing Iceberg compaction schema fields"))?;
    if fields.len() > COMPACTION_SCHEMA_FIELDS {
        return Err(budget_error());
    }
    let mut result = BTreeMap::new();
    let mut output = Vec::with_capacity(fields.len());
    for field in fields {
        let id = field["id"]
            .as_i64()
            .and_then(|id| i32::try_from(id).ok())
            .filter(|id| *id > 0)
            .ok_or_else(|| invalid("invalid Iceberg compaction schema field ID"))?;
        let ty = match field["type"].as_str() {
            Some("boolean") => DataType::Boolean,
            Some("int") => DataType::Int32,
            Some("long") => DataType::Int64,
            Some("float") => DataType::Float32,
            Some("double") => DataType::Float64,
            Some("string") => DataType::Utf8,
            Some("binary") => DataType::Binary,
            _ => return Err(invalid(format!("unsupported data type for Iceberg compaction field ID {id}"))),
        };
        let name = field["name"].as_str().ok_or_else(|| invalid("missing Iceberg field name"))?;
        let required = field["required"]
            .as_bool()
            .ok_or_else(|| invalid("missing Iceberg field required flag"))?;
        let read_type = match ty {
            DataType::Utf8 => DataType::Utf8View,
            DataType::Binary => DataType::BinaryView,
            _ => ty.clone(),
        };
        let missing_value = match projection.identities.get(&id) {
            Some(value) => {
                let value = identity_value(value, &read_type)?;
                if required && value.is_null() {
                    return Err(invalid(format!("null identity partition value for required Iceberg field ID {id}")));
                }
                Some(value)
            }
            None if !required && field["initial-default"].is_null() => {
                Some(ScalarValue::try_from(&read_type).map_err(|err| invalid(err.to_string()))?)
            }
            None => None,
        };
        let kind = primitive_kind(&ty).ok_or_else(|| invalid("unsupported Iceberg data type"))?;
        output.push(
            Field::new(name, ty, !required)
                .with_metadata(std::collections::HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string())])),
        );
        if result
            .insert(
                id,
                DataField {
                    kind,
                    required,
                    missing_value,
                },
            )
            .is_some()
        {
            return Err(invalid("duplicate Iceberg compaction schema field ID"));
        }
    }
    Ok(DataSchema {
        output: Arc::new(Schema::new(output)),
        fields: result,
    })
}

pub(super) enum ProjectedColumn<'a> {
    Physical(usize),
    Constant(&'a ScalarValue),
}

impl DataSchema {
    pub(super) fn columns_for(&self, physical: &Schema) -> TableCatalogStoreResult<Vec<ProjectedColumn<'_>>> {
        let indexes: BTreeMap<_, _> = physical
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(i, field)| Some((field_id(field)?, i)))
            .collect();
        self.output
            .fields()
            .iter()
            .map(|field| {
                let id = field_id(field).ok_or_else(|| invalid("missing projected field ID"))?;
                if let Some(index) = indexes.get(&id) {
                    Ok(ProjectedColumn::Physical(*index))
                } else {
                    self.fields
                        .get(&id)
                        .and_then(|field| field.missing_value.as_ref())
                        .map(ProjectedColumn::Constant)
                        .ok_or_else(|| invalid(format!("cannot project missing Parquet field ID {id}")))
                }
            })
            .collect()
    }
}

pub(super) fn project_batch(
    batch: &RecordBatch,
    output: SchemaRef,
    columns: &[ProjectedColumn<'_>],
    budget: &mut InputBudget,
) -> TableCatalogStoreResult<RecordBatch> {
    let rows = batch.num_rows();
    for column in columns {
        if let ProjectedColumn::Constant(value) = column {
            // Arrow stores one copy of a byte-view constant, but encoding or
            // hashing its logical value can read the payload once per row.
            let bytes = match value {
                ScalarValue::Utf8View(Some(text)) => text.len(),
                ScalarValue::BinaryView(Some(data)) => data.len(),
                _ => 0,
            };
            let repeated_bytes = rows.saturating_sub(1).saturating_mul(bytes);
            budget.charge(
                rows.saturating_mul(16)
                    .saturating_add(value.size())
                    .saturating_add(repeated_bytes)
                    .saturating_add(128),
            )?;
        }
    }
    let arrays = columns
        .iter()
        .map(|column| match column {
            ProjectedColumn::Physical(index) => Ok(batch.column(*index).clone()),
            ProjectedColumn::Constant(value) => value
                .to_array_of_size(rows)
                .map_err(|err| invalid(format!("failed to project partition or null value: {err}"))),
        })
        .collect::<TableCatalogStoreResult<Vec<_>>>()?;
    RecordBatch::try_new(output, arrays).map_err(|err| invalid(format!("failed to project compaction batch: {err}")))
}

pub(super) enum InputSchema<'a> {
    Ordinary,
    Data(&'a DataSchema),
    Delete,
}

impl InputSchema<'_> {
    /// Embedded Arrow metadata can override names, types, and IDs. Check the
    /// physical Parquet schema used by independent Iceberg readers as well.
    pub(super) fn validate(
        &self,
        schema: &SchemaRef,
        descriptor: &SchemaDescriptor,
        location: &str,
    ) -> TableCatalogStoreResult<SchemaRef> {
        if matches!(self, Self::Ordinary) {
            return Ok(schema.clone());
        }
        if !descriptor.root_schema().is_group() || schema.fields().len() > COMPACTION_SCHEMA_FIELDS {
            return Err(invalid(format!("unsupported compaction Parquet schema in {location}")));
        }
        let physical = descriptor.root_schema().get_fields();
        if physical.len() != schema.fields().len() {
            return Err(invalid(format!("inconsistent top-level Parquet field count in {location}")));
        }
        let raw = datafusion::parquet::arrow::parquet_to_arrow_schema(descriptor, None)
            .map_err(|err| invalid(format!("invalid compaction Parquet schema in {location}: {err}")))?;
        let mut seen = BTreeSet::new();
        for ((parquet, field), raw_field) in physical.iter().zip(schema.fields()).zip(raw.fields()) {
            let info = parquet.get_basic_info();
            // An embedded Arrow dictionary is a memory representation of the physical values.
            let embedded_type = match field.data_type() {
                DataType::Dictionary(_, value) => value.as_ref(),
                value => value,
            };
            if !info.has_id()
                || info.id() <= 0
                || !seen.insert(info.id())
                || Some(info.id()) != field_id(field)
                || parquet.name() != field.name()
                || !iceberg_primitive_annotation(info, primitive_kind(raw_field.data_type()))
                || primitive_kind(embedded_type) != primitive_kind(raw_field.data_type())
                || field.is_nullable() != raw_field.is_nullable()
            {
                return Err(invalid(format!(
                    "compaction requires matching Parquet field IDs, types, and nullability in {location}"
                )));
            }
            if let Self::Data(expected) = self {
                let id = info.id();
                let data = expected
                    .fields
                    .get(&id)
                    .ok_or_else(|| invalid(format!("data Parquet field ID {id} absent from the current Iceberg schema")))?;
                if !parquet.is_primitive()
                    || primitive_kind(raw_field.data_type()) != Some(data.kind)
                    || data.required && field.is_nullable()
                {
                    return Err(invalid(format!(
                        "unsupported data Parquet type or nullability for Iceberg field ID {id} in {location}"
                    )));
                }
            }
        }
        Ok(Arc::new(raw))
    }
}

fn column_for_id(schema: &Schema, id: i32) -> Option<usize> {
    schema.fields().iter().position(|f| field_id(f) == Some(id))
}

#[derive(Default)]
pub(super) struct DeleteIndex {
    positions: BTreeMap<String, BTreeSet<u64>>,
    equalities: Vec<(BTreeSet<String>, EqualityIndex)>,
}

struct EqualityIndex {
    data_columns: Vec<Option<usize>>,
    keys: HashSet<Vec<u8>>,
}

impl DeleteIndex {
    pub(super) fn read(
        input: Vec<CompactionDeleteInput>,
        table_fields: Option<&DataSchema>,
        data_schema: &Schema,
        row_counts: &BTreeMap<String, u64>,
        budget: &mut InputBudget,
    ) -> TableCatalogStoreResult<Self> {
        let mut index = Self::default();
        for delete in input {
            for uri in &delete.applies_to {
                budget.charge(128_usize.saturating_add(uri.len()))?;
                if !row_counts.contains_key(uri) {
                    return Err(invalid(format!("compaction delete scope includes an unknown data file {uri}")));
                }
            }
            let data = Bytes::from(delete.data);
            let (schema, _, expected_rows) = budget.inspect(&delete.file_path, &data, InputSchema::Delete)?;
            if expected_rows != delete.record_count {
                return Err(invalid(format!(
                    "delete file {} has a different record count in its manifest and Parquet footer",
                    delete.file_path
                )));
            }
            let schema = view_schema(&schema)?;
            let reader = parquet_reader(data, schema.clone(), &delete.file_path)?;
            let mut rows = 0_u64;
            let mut reader = reader.map(|result| -> TableCatalogStoreResult<_> {
                let batch = result
                    .map_err(|err| invalid(format!("failed to decode compaction delete file {}: {err}", delete.file_path)))?;
                rows = rows.checked_add(batch.num_rows() as u64).ok_or_else(budget_error)?;
                Ok(batch)
            });
            if let Some(ids) = delete.equality_ids {
                let fields = table_fields.ok_or_else(|| invalid("missing compaction schema for equality deletes"))?;
                let (source_columns, data_columns) = equality_columns(&ids, &fields.fields, &schema, data_schema)?;
                let mut keys = HashSet::new();
                for batch in reader {
                    let batch = batch?;
                    budget.charge(batch.get_array_memory_size())?;
                    for row in 0..batch.num_rows() {
                        // Include the hash table's load factor, value headers, and allocation overhead.
                        budget.charge(96)?;
                        keys.insert(encode_key(&batch, row, &source_columns, budget)?);
                    }
                }
                index
                    .equalities
                    .push((delete.applies_to, EqualityIndex { data_columns, keys }));
            } else {
                let path_col = column_for_id(&schema, FILE_PATH_ID)
                    .ok_or_else(|| invalid("position delete file_path field ID is missing"))?;
                let pos_col =
                    column_for_id(&schema, POSITION_ID).ok_or_else(|| invalid("position delete pos field ID is missing"))?;
                if schema.field(path_col).data_type() != &DataType::Utf8View
                    || schema.field(pos_col).data_type() != &DataType::Int64
                {
                    return Err(invalid("position delete file_path must be a string and pos must be a long"));
                }
                for batch in &mut reader {
                    let batch = batch?;
                    budget.charge(batch.get_array_memory_size())?;
                    let paths = typed_array::<StringViewArray>(&batch, path_col)?;
                    let positions = typed_array::<Int64Array>(&batch, pos_col)?;
                    for row in 0..batch.num_rows() {
                        if paths.is_null(row) || positions.is_null(row) || positions.value(row) < 0 {
                            return Err(invalid("position delete requires a file path and a nonnegative row position"));
                        }
                        let path = paths.value(row);
                        budget.charge(path.len())?;
                        let pos = u64::try_from(positions.value(row)).map_err(|_| invalid("invalid delete position"))?;
                        if delete.applies_to.contains(path) {
                            if row_counts.get(path).is_none_or(|rows| pos >= *rows) {
                                return Err(invalid(format!("position delete exceeds the row count in {path}")));
                            }
                            budget.charge(64)?;
                            if let Some(positions) = index.positions.get_mut(path) {
                                positions.insert(pos);
                            } else {
                                budget.charge(128_usize.saturating_add(path.len()))?;
                                index.positions.insert(path.to_string(), BTreeSet::from([pos]));
                            }
                        }
                    }
                }
            }
            if rows != expected_rows {
                return Err(invalid(format!(
                    "decoded delete record count differs from the Parquet footer in {}",
                    delete.file_path
                )));
            }
        }
        Ok(index)
    }

    pub(super) fn for_file(&self, uri: &str) -> FileDeletes<'_> {
        FileDeletes {
            positions: self.positions.get(uri),
            equalities: self
                .equalities
                .iter()
                .filter_map(|(files, index)| files.contains(uri).then_some(index))
                .collect(),
        }
    }
}

type KeyColumns = Vec<Option<usize>>;

fn equality_columns(
    ids: &[i32],
    fields: &BTreeMap<i32, DataField>,
    delete: &Schema,
    data: &Schema,
) -> TableCatalogStoreResult<(KeyColumns, KeyColumns)> {
    let mut seen = BTreeSet::new();
    if ids.is_empty() || !ids.iter().all(|id| *id > 0 && seen.insert(id)) {
        return Err(invalid("equality_ids must contain unique positive field IDs"));
    }
    let mut source = Vec::new();
    let mut target = Vec::new();
    for id in ids {
        let field = fields
            .get(id)
            .ok_or_else(|| invalid(format!("equality field ID {id} absent from the current Iceberg schema")))?;
        if !matches!(field.kind, "boolean" | "int" | "long" | "string") {
            return Err(invalid(format!("unsupported Iceberg equality type for field ID {id}")));
        }
        let key =
            column_for_id(delete, *id).ok_or_else(|| invalid(format!("missing equality field ID {id} in delete Parquet")))?;
        if primitive_kind(delete.field(key).data_type()) != Some(field.kind) {
            return Err(invalid(format!(
                "compaction requires matching current and Parquet types for equality field ID {id}"
            )));
        }
        // Data batches are projected to the current table schema before matching.
        let data_key = Some(column_for_id(data, *id).ok_or_else(|| invalid("missing projected equality field"))?);
        source.push(Some(key));
        target.push(data_key);
    }
    Ok((source, target))
}

fn typed_array<A: Array + 'static>(batch: &RecordBatch, column: usize) -> TableCatalogStoreResult<&A> {
    batch
        .column(column)
        .as_any()
        .downcast_ref()
        .ok_or_else(|| invalid("unexpected Arrow array type for Iceberg delete field"))
}

/// Composite keys use one null marker per field and a length for every string.
/// Each probe is charged before copying a possibly dictionary-expanded string.
fn encode_key(
    batch: &RecordBatch,
    row: usize,
    columns: &[Option<usize>],
    budget: &mut InputBudget,
) -> TableCatalogStoreResult<Vec<u8>> {
    let mut key = Vec::new();
    for column in columns {
        budget.charge(16)?;
        let Some(col) = column.filter(|col| !batch.column(*col).is_null(row)) else {
            key.push(0);
            continue;
        };
        key.push(1);
        match batch.column(col).data_type() {
            DataType::Boolean => key.push(u8::from(typed_array::<BooleanArray>(batch, col)?.value(row))),
            DataType::Int32 => key.extend(typed_array::<Int32Array>(batch, col)?.value(row).to_le_bytes()),
            DataType::Int64 => key.extend(typed_array::<Int64Array>(batch, col)?.value(row).to_le_bytes()),
            DataType::Utf8View => {
                let bytes = typed_array::<StringViewArray>(batch, col)?.value(row).as_bytes();
                budget.charge(bytes.len().saturating_mul(2))?;
                key.extend(bytes.len().to_le_bytes());
                key.extend_from_slice(bytes);
            }
            _ => return Err(invalid("unsupported Parquet equality field type")),
        }
    }
    Ok(key)
}

pub(super) struct FileDeletes<'a> {
    positions: Option<&'a BTreeSet<u64>>,
    equalities: Vec<&'a EqualityIndex>,
}

impl FileDeletes<'_> {
    pub(super) fn mask(&self, batch: &RecordBatch, first: u64, budget: &mut InputBudget) -> TableCatalogStoreResult<Vec<bool>> {
        if self.positions.is_none() && self.equalities.is_empty() {
            return Ok(Vec::new());
        }
        budget.charge(batch.num_rows())?;
        let mut deleted = vec![false; batch.num_rows()];
        for (row, removed) in deleted.iter_mut().enumerate() {
            let pos = first.checked_add(row as u64).ok_or_else(budget_error)?;
            if self.positions.is_some_and(|positions| positions.contains(&pos)) {
                *removed = true;
                continue;
            }
            for equality in &self.equalities {
                if equality
                    .keys
                    .contains(&encode_key(batch, row, &equality.data_columns, budget)?)
                {
                    *removed = true;
                    break;
                }
            }
        }
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::ArrayRef;
    use serde_json::json;
    use std::collections::HashMap;

    const A: &str = "s3://bucket/a/data.parquet";
    const B: &str = "s3://bucket/b/data.parquet";

    fn parquet(fields: Vec<(&str, i32, ArrayRef)>) -> Vec<u8> {
        let schema = Arc::new(Schema::new(
            fields
                .iter()
                .map(|(name, id, a)| {
                    Field::new(*name, a.data_type().clone(), true)
                        .with_metadata(HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string())]))
                })
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(schema.clone(), fields.into_iter().map(|(_, _, a)| a).collect()).expect("test batch");
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).expect("test Parquet writer");
        writer.write(&batch).expect("write test batch");
        writer.into_inner().expect("finish test Parquet")
    }

    fn projection(table: serde_json::Value) -> TableProjection {
        TableProjection {
            table,
            identities: BTreeMap::new(),
        }
    }

    fn data_input(location: &str, data: Vec<u8>, rows: u64) -> CompactionDataInput {
        CompactionDataInput {
            location: location.to_owned(),
            data,
            manifest_rows: Some(rows),
        }
    }

    fn rewrite(
        data: Vec<(&str, Vec<u8>)>,
        deletes: Vec<CompactionDeleteInput>,
        extra_fields: serde_json::Value,
    ) -> TableCatalogStoreResult<CompactedParquetFile> {
        let mut fields = vec![json!({"id":1,"name":"id","type":"long","required":false})];
        fields.extend(extra_fields.as_array().expect("test fields").iter().cloned());
        compact_parquet(
            data.into_iter()
                .map(|(path, data)| {
                    let rows = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&data))
                        .expect("test file footer")
                        .metadata()
                        .file_metadata()
                        .num_rows();
                    data_input(path, data, u64::try_from(rows).expect("test row count"))
                })
                .collect(),
            deletes,
            Some(&projection(json!({"fields":fields}))),
            16 * 1024 * 1024,
            256 * 1024,
            64,
            512,
        )
    }

    fn output_ids(file: CompactedParquetFile) -> Vec<i64> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file.data))
            .expect("open output")
            .build()
            .expect("read output");
        let mut ids = Vec::new();
        for batch in reader {
            let batch = batch.expect("output batch");
            ids.extend(
                typed_array::<Int64Array>(&batch, 0)
                    .expect("output ids")
                    .values()
                    .iter()
                    .copied(),
            );
        }
        assert_eq!(file.record_count, ids.len() as u64);
        ids
    }

    fn data_ids(values: Vec<i64>) -> Vec<u8> {
        parquet(vec![("id", 1, Arc::new(Int64Array::from(values)))])
    }

    fn position_delete(paths: Vec<&str>, positions: Vec<i64>) -> CompactionDeleteInput {
        CompactionDeleteInput {
            file_path: "s3://bucket/deletes/positions.parquet".to_owned(),
            record_count: positions.len() as u64,
            applies_to: BTreeSet::from([A.to_owned(), B.to_owned()]),
            equality_ids: None,
            data: parquet(vec![
                ("file_path", FILE_PATH_ID, Arc::new(StringArray::from(paths))),
                ("pos", POSITION_ID, Arc::new(Int64Array::from(positions))),
            ]),
        }
    }

    #[test]
    fn position_deletes_use_full_uri_and_file_relative_offsets_across_batches() {
        let input = vec![(A, data_ids((0..300).collect())), (B, data_ids(vec![300, 301, 302]))];
        let deletes = position_delete(vec![A, A, B, "s3://other/b/data.parquet"], vec![0, 257, 1, 0]);
        let result = rewrite(input, vec![deletes], json!([])).expect("position compaction");
        assert_eq!(output_ids(result), (0..303).filter(|v| ![0, 257, 301].contains(v)).collect::<Vec<_>>());
    }

    #[test]
    fn position_deletes_reject_negative_and_out_of_bounds_positions() {
        for pos in [-1, 1] {
            let mut delete = position_delete(vec![A], vec![pos]);
            delete.applies_to.remove(B);
            let error = rewrite(vec![(A, data_ids(vec![1]))], vec![delete], json!([])).expect_err("invalid position");
            assert!(matches!(error, TableCatalogStoreError::Invalid(_)));
        }
    }

    #[test]
    fn equality_deletes_match_composite_ids_after_rename_and_reorder_and_keep_other_files() {
        let input = parquet(vec![
            ("row", 1, Arc::new(Int64Array::from(vec![10, 11, 12, 13]))),
            ("old_name", 2, Arc::new(StringArray::from(vec![None, Some("x"), Some("x"), None]))),
            ("flag", 3, Arc::new(BooleanArray::from(vec![true, true, false, false]))),
        ]);
        let delete = CompactionDeleteInput {
            file_path: "delete.parquet".to_owned(),
            record_count: 2,
            applies_to: BTreeSet::from([A.to_owned()]),
            equality_ids: Some(vec![2, 3]),
            data: parquet(vec![
                ("flag", 3, Arc::new(BooleanArray::from(vec![true, false]))),
                ("new_name", 2, Arc::new(StringArray::from(vec![None, Some("x")]))),
            ]),
        };
        let fields = json!([{"id":2, "name":"new_name","type":"string","required":false},{"id":3,"name":"flag","type":"boolean","required":false}]);
        let result = rewrite(vec![(A, input.clone()), (B, input)], vec![delete], fields).expect("composite equality compaction");
        assert_eq!(output_ids(result), [11, 13, 10, 11, 12, 13]);
    }

    #[test]
    fn equality_deletes_project_absent_optional_v2_fields_as_null_and_reject_unknown_projection() {
        let delete = || CompactionDeleteInput {
            file_path: "delete.parquet".to_owned(),
            record_count: 1,
            applies_to: BTreeSet::from([A.to_owned()]),
            equality_ids: Some(vec![2]),
            data: parquet(vec![("added", 2, Arc::new(Int32Array::from(vec![None::<i32>])))]),
        };
        let fields = json!([{"id":2, "name":"added","type":"int","required":false}]);
        let result = rewrite(vec![(A, data_ids(vec![1, 2]))], vec![delete()], fields).expect("project optional field");
        assert!(output_ids(result).is_empty());
        for fields in [
            json!([{"id":2,"name":"added","type":"long","required":false}]),
            json!([{"id":2,"name":"added","type":"int","required":true}]),
            json!([{"id":2,"name":"added","type":"int","required":false,"initial-default":7}]),
            json!([]),
        ] {
            assert!(rewrite(vec![(A, data_ids(vec![1, 2]))], vec![delete()], fields).is_err());
        }
    }

    #[test]
    fn projects_identity_constants_and_optional_nulls_before_matching_equality_deletes() {
        let source = TableProjection {
            table: json!({"fields": [
                {"id":1,"name":"renamed_id","type":"long","required":false},
                {"id":2,"name":"region","type":"string","required":false},
                {"id":3,"name":"shard","type":"long","required":true},
                {"id":4,"name":"added","type":"int","required":false}
            ]}),
            identities: BTreeMap::from([
                (2, AvroValue::Union(1, Box::new(AvroValue::String("west".into())))),
                (3, AvroValue::Int(7)),
            ]),
        };
        let reordered = parquet(vec![
            ("region", 2, Arc::new(StringArray::from(vec!["west", "west"]))),
            ("old_id", 1, Arc::new(Int64Array::from(vec![12, 13]))),
        ]);
        let files = vec![data_input(A, data_ids(vec![10, 11]), 2), data_input(B, reordered, 2)];
        let delete = CompactionDeleteInput {
            file_path: "deletes".into(),
            data: parquet(vec![
                ("id", 1, Arc::new(Int64Array::from(vec![11, 12]))),
                ("region", 2, Arc::new(StringArray::from(vec!["west", "west"]))),
            ]),
            record_count: 2,
            applies_to: BTreeSet::from([A.into(), B.into()]),
            equality_ids: Some(vec![2, 1]),
        };
        let result =
            compact_parquet(files, vec![delete], Some(&source), 1024 * 1024, 64 * 1024, 16, 512).expect("rewrite partitions");
        assert_eq!(result.record_count, 2);
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(result.data)).expect("output metadata");
        let fields = reader.schema().fields();
        assert_eq!(
            fields.iter().map(|f| (f.name().as_str(), field_id(f))).collect::<Vec<_>>(),
            [
                ("renamed_id", Some(1)),
                ("region", Some(2)),
                ("shard", Some(3)),
                ("added", Some(4))
            ]
        );
        assert!(!fields[2].is_nullable());
        let batches = reader
            .build()
            .expect("output reader")
            .collect::<Result<Vec<_>, _>>()
            .expect("read projected data");
        let mut ids = Vec::new();
        for batch in batches {
            ids.extend_from_slice(typed_array::<Int64Array>(&batch, 0).expect("ids").values());
            assert!(
                typed_array::<StringArray>(&batch, 1)
                    .expect("region")
                    .iter()
                    .all(|v| v == Some("west"))
            );
            assert!(
                typed_array::<Int64Array>(&batch, 2)
                    .expect("shard")
                    .iter()
                    .all(|v| v == Some(7))
            );
            assert_eq!(batch.column(3).null_count(), batch.num_rows());
        }
        assert_eq!(ids, [10, 13]);
    }

    #[test]
    fn repeated_partition_bytes_share_arrow_buffers_and_charge_work_across_batches() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![0; 64]))],
        )
        .expect("data batch");
        let output = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8View, false),
            Field::new("key", DataType::BinaryView, false),
        ]));
        let region = ScalarValue::Utf8View(Some("a".repeat(64)));
        let key = ScalarValue::BinaryView(Some(vec![0; 64]));
        let columns = [ProjectedColumn::Constant(&region), ProjectedColumn::Constant(&key)];
        let mut budget = InputBudget {
            limit: 16 * 1024,
            stored: 0,
            declared: 0,
            decoded: 0,
        };
        let projected = project_batch(&batch, output.clone(), &columns, &mut budget).expect("first batch fits");
        assert_eq!(projected.num_rows(), 64);
        let strings = typed_array::<StringViewArray>(&projected, 0).expect("string views");
        let binary = typed_array::<BinaryViewArray>(&projected, 1).expect("binary views");
        for buffers in [strings.data_buffers(), binary.data_buffers()] {
            assert_eq!(buffers.iter().map(|b| b.len()).sum::<usize>(), 64);
        }
        assert!(budget.decoded >= 2 * 64 * 64);
        let err = project_batch(&batch, output, &columns, &mut budget).expect_err("second batch exceeds cumulative work budget");
        assert!(matches!(err, TableCatalogStoreError::Invalid(message) if message.contains("expanded-value budget")));
    }

    #[test]
    fn normalizes_dictionary_and_wide_arrow_columns_to_iceberg_string_and_binary() {
        use datafusion::arrow::array::{DictionaryArray, Int8Array};
        use datafusion::arrow::datatypes::Int8Type;

        let string_dictionary = || {
            Arc::new(
                DictionaryArray::<Int8Type>::try_new(
                    Int8Array::from(vec![0, 1]),
                    Arc::new(StringArray::from(vec!["remove", "keep"])),
                )
                .expect("dictionary strings"),
            ) as ArrayRef
        };
        let binary_dictionary = Arc::new(
            DictionaryArray::<Int8Type>::try_new(
                Int8Array::from(vec![1, 0]),
                Arc::new(BinaryArray::from(vec![b"b".as_slice(), b"a".as_slice()])),
            )
            .expect("dictionary binary"),
        ) as ArrayRef;
        let first = parquet(vec![
            ("id", 1, Arc::new(Int64Array::from(vec![1, 2]))),
            ("key", 2, string_dictionary()),
            ("value", 3, binary_dictionary),
        ]);
        let second = parquet(vec![
            ("id", 1, Arc::new(Int64Array::from(vec![3, 4]))),
            ("key", 2, Arc::new(LargeStringArray::from(vec!["remove", "keep"]))),
            ("value", 3, Arc::new(LargeBinaryArray::from(vec![b"x".as_slice(), b"y".as_slice()]))),
        ]);
        let delete = CompactionDeleteInput {
            file_path: "deletes".into(),
            data: parquet(vec![("key", 2, string_dictionary().slice(0, 1))]),
            record_count: 1,
            applies_to: BTreeSet::from([A.into(), B.into()]),
            equality_ids: Some(vec![2]),
        };
        let result = rewrite(
            vec![(A, first), (B, second)],
            vec![delete],
            json!([
                {"id":2,"name":"key","type":"string","required":false},
                {"id":3,"name":"value","type":"binary","required":false}
            ]),
        )
        .expect("rewrite dictionary data");
        assert_eq!(result.record_count, 2);
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(result.data)).expect("output metadata");
        assert_eq!(reader.schema().field(1).data_type(), &DataType::Utf8);
        assert_eq!(reader.schema().field(2).data_type(), &DataType::Binary);
        let mut rows = Vec::new();
        for batch in reader.build().expect("output reader") {
            let batch = batch.expect("read dictionary output");
            let ids = typed_array::<Int64Array>(&batch, 0).expect("ids");
            let keys = typed_array::<StringArray>(&batch, 1).expect("keys");
            let values = typed_array::<BinaryArray>(&batch, 2).expect("binary values");
            for row in 0..batch.num_rows() {
                assert_eq!(keys.value(row), "keep");
                rows.push((ids.value(row), values.value(row).to_vec()));
            }
        }
        assert_eq!(rows, [(2, b"b".to_vec()), (4, b"y".to_vec())]);
    }

    #[test]
    fn rejects_embedded_arrow_field_id_that_disagrees_with_the_physical_column() {
        let schema = |id: i32| {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false)
                    .with_metadata(HashMap::from([(PARQUET_FIELD_ID_META_KEY.into(), id.to_string())])),
            ]))
        };
        let physical = schema(1);
        let mut properties = WriterProperties::builder().build();
        add_encoded_arrow_schema_to_metadata(&schema(7), &mut properties);
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_skip_arrow_metadata(true);
        let mut writer = ArrowWriter::try_new_with_options(Vec::new(), physical.clone(), options).expect("test writer");
        let batch = RecordBatch::try_new(physical, vec![Arc::new(Int64Array::from(vec![10]))]).expect("test batch");
        writer.write(&batch).expect("write input");
        let data = writer.into_inner().expect("finish input");
        let err = rewrite(vec![(A, data)], vec![], json!([])).expect_err("reject inconsistent field ID");
        assert!(matches!(err, TableCatalogStoreError::Invalid(message) if message.contains("matching Parquet field IDs")));
    }

    #[test]
    fn delete_aware_groups_validate_data_schema_even_without_applicable_deletes() {
        // JSON and BSON can surface as ordinary Arrow string/binary columns.
        for (logical, kind) in [(LogicalType::Json, "string"), (LogicalType::Bson, "binary")] {
            let physical = datafusion::parquet::schema::types::Type::primitive_type_builder(
                "field",
                datafusion::parquet::basic::Type::BYTE_ARRAY,
            )
            .with_logical_type(Some(logical))
            .build()
            .expect("Parquet byte annotation");
            assert!(!iceberg_primitive_annotation(physical.get_basic_info(), Some(kind)));
        }
        let schema = json!({"fields":[{"id":1,"name":"id","type":"int","required":false}]});
        let err = compact_parquet(
            vec![data_input(A, data_ids(vec![7]), 1)],
            vec![],
            Some(&projection(schema)),
            1024 * 1024,
            64 * 1024,
            16,
            512,
        )
        .expect_err("nonmatching logical and physical data types");
        assert!(matches!(err, TableCatalogStoreError::Invalid(message) if message.contains("unsupported data Parquet type")));

        let nested = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("child", DataType::Int64, false)),
            Arc::new(Int64Array::from(vec![7])) as ArrayRef,
        )]));
        let data = parquet(vec![("id", 1, nested)]);
        let schema = json!({"fields":[{"id":1,"name":"id","type":{"type":"struct","fields":[]},"required":false}]});
        let err = compact_parquet(
            vec![data_input(A, data, 1)],
            vec![],
            Some(&projection(schema)),
            1024 * 1024,
            64 * 1024,
            16,
            512,
        )
        .expect_err("nested data must fail before publishing");
        assert!(matches!(err, TableCatalogStoreError::Invalid(message) if message.contains("unsupported data type")));
    }

    #[test]
    fn optional_table_fields_accept_required_and_optional_parquet_inputs() {
        let file = |nullable, value| {
            let field = Field::new("id", DataType::Int64, nullable)
                .with_metadata(HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_owned(), "1".to_owned())]));
            let schema = Arc::new(Schema::new_with_metadata(
                vec![field],
                HashMap::from([("iceberg.schema".to_owned(), format!("nullable={nullable}"))]),
            ));
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![value]))]).expect("input batch");
            let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).expect("input writer");
            writer.write(&batch).expect("write input");
            writer.into_inner().expect("finish input")
        };
        let result =
            rewrite(vec![(A, file(false, 1_i64)), (B, file(true, 2_i64))], vec![], json!([])).expect("compatible nullability");
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&result.data)).expect("open output");
        let field = builder.schema().field(0);
        assert!(field.is_nullable());
        assert_eq!(field_id(field), Some(1));
        assert!(!builder.schema().metadata().contains_key("iceberg.schema"));
        assert_eq!(output_ids(result), [1, 2]);
    }

    #[test]
    fn every_selected_data_file_must_match_its_manifest_record_count() {
        let files = vec![data_input(A, data_ids(vec![1, 2]), 2), data_input(B, data_ids(vec![3]), 4)];
        let schema = json!({"fields":[{"id":1,"name":"id","type":"long","required":false}]});
        let mut delete = position_delete(vec![A], vec![1]);
        delete.applies_to.remove(B);
        let err = compact_parquet(files, vec![delete], Some(&projection(schema)), 1024 * 1024, 64 * 1024, 16, 512)
            .expect_err("a data file without applicable deletes must still match its manifest");
        assert!(
            matches!(err, TableCatalogStoreError::Invalid(message) if message.contains(B) && message.contains("different record count"))
        );
    }

    #[test]
    fn delete_record_count_must_match_the_manifest() {
        let mut delete = position_delete(vec![A], vec![0]);
        delete.applies_to.remove(B);
        delete.record_count = 0;
        let err = rewrite(vec![(A, data_ids(vec![3]))], vec![delete], json!([])).expect_err("manifest count mismatch");
        assert!(matches!(err, TableCatalogStoreError::Invalid(message) if message.contains("different record count")));
    }

    #[test]
    fn position_deletes_require_reserved_parquet_field_ids() {
        let mut delete = position_delete(vec![A], vec![0]);
        delete.applies_to.remove(B);
        delete.data = parquet(vec![
            ("file_path", 100, Arc::new(StringArray::from(vec![A]))),
            ("pos", 101, Arc::new(Int64Array::from(vec![0]))),
        ]);
        let err = rewrite(vec![(A, data_ids(vec![1]))], vec![delete], json!([])).expect_err("names alone must not match");
        assert!(matches!(err, TableCatalogStoreError::Invalid(message) if message.contains("field ID is missing")));
    }

    #[test]
    fn equality_delete_index_and_expanded_keys_share_data_decode_budget() {
        let file = data_ids(vec![7; 1024]);
        let delete = CompactionDeleteInput {
            file_path: "delete.parquet".to_owned(),
            record_count: 1024,
            applies_to: BTreeSet::from([A.to_owned()]),
            equality_ids: Some(vec![1]),
            data: data_ids(vec![7; 1024]),
        };
        let err = compact_parquet(
            vec![data_input(A, file, 1024)],
            vec![delete],
            Some(&projection(json!({"fields":[{"id":1,"name":"id","type":"long","required":false}]}))),
            32 * 1024,
            32 * 1024,
            16,
            512,
        )
        .expect_err("index must share decode budget");
        assert!(matches!(err,TableCatalogStoreError::Invalid(message) if message.contains("memory or expanded-value budget")));
    }
}
