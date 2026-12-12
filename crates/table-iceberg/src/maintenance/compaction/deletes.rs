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
use datafusion::arrow::array::{BooleanArray, Int32Array, Int64Array, RecordBatch};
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

pub(super) struct DataField {
    kind: &'static str,
    required: bool,
    projects_null: bool,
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

pub(super) fn compaction_data_schema(schema: &serde_json::Value) -> TableCatalogStoreResult<BTreeMap<i32, DataField>> {
    let fields = schema["fields"]
        .as_array()
        .ok_or_else(|| invalid("missing Iceberg compaction schema fields"))?;
    if fields.len() > COMPACTION_SCHEMA_FIELDS {
        return Err(budget_error());
    }
    let mut result = BTreeMap::new();
    for field in fields {
        let id = field["id"]
            .as_i64()
            .and_then(|id| i32::try_from(id).ok())
            .filter(|id| *id > 0)
            .ok_or_else(|| invalid("invalid Iceberg compaction schema field ID"))?;
        let kind = match field["type"].as_str() {
            Some("boolean") => "boolean",
            Some("int") => "int",
            Some("long") => "long",
            Some("float") => "float",
            Some("double") => "double",
            Some("string") => "string",
            Some("binary") => "binary",
            _ => return Err(invalid(format!("unsupported data type for Iceberg compaction field ID {id}"))),
        };
        let required = field["required"]
            .as_bool()
            .ok_or_else(|| invalid("missing Iceberg field required flag"))?;
        let projects_null = !required && field["initial-default"].is_null();
        if result
            .insert(
                id,
                DataField {
                    kind,
                    required,
                    projects_null,
                },
            )
            .is_some()
        {
            return Err(invalid("duplicate Iceberg compaction schema field ID"));
        }
    }
    Ok(result)
}

/// Keep Iceberg field identity and the physical Arrow type of each column,
/// with nullability from the table. File-specific metadata (including the
/// writer's iceberg.schema) describes an input file and cannot be reused.
pub(super) fn output_schema_for_data(schema: &Schema, fields: &BTreeMap<i32, DataField>) -> TableCatalogStoreResult<SchemaRef> {
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let id = field_id(field).ok_or_else(|| invalid("missing data Parquet field ID"))?;
            let table_field = fields
                .get(&id)
                .ok_or_else(|| invalid(format!("missing Iceberg field ID {id}")))?;
            Ok(Field::new(field.name(), field.data_type().clone(), !table_field.required)
                .with_metadata(std::collections::HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string())])))
        })
        .collect::<TableCatalogStoreResult<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

pub(super) enum InputSchema<'a> {
    Ordinary,
    Data(&'a BTreeMap<i32, DataField>),
    Delete,
}

impl InputSchema<'_> {
    /// Embedded Arrow metadata can override names, types, and IDs. Check the
    /// physical Parquet schema used by independent Iceberg readers as well.
    pub(super) fn validate(&self, schema: &Schema, descriptor: &SchemaDescriptor, location: &str) -> TableCatalogStoreResult<()> {
        if matches!(self, Self::Ordinary) {
            return Ok(());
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
            if !info.has_id()
                || info.id() <= 0
                || !seen.insert(info.id())
                || Some(info.id()) != field_id(field)
                || parquet.name() != field.name()
                || !iceberg_primitive_annotation(info, primitive_kind(raw_field.data_type()))
                || primitive_kind(field.data_type()) != primitive_kind(raw_field.data_type())
                || field.is_nullable() != raw_field.is_nullable()
            {
                return Err(invalid(format!(
                    "compaction requires matching Parquet field IDs, types, and nullability in {location}"
                )));
            }
            if let Self::Data(expected) = self {
                let id = info.id();
                let data = expected
                    .get(&id)
                    .ok_or_else(|| invalid(format!("data Parquet field ID {id} absent from the current Iceberg schema")))?;
                if !parquet.is_primitive()
                    || primitive_kind(field.data_type()) != Some(data.kind)
                    || data.required && field.is_nullable()
                {
                    return Err(invalid(format!(
                        "unsupported data Parquet type or nullability for Iceberg field ID {id} in {location}"
                    )));
                }
            }
        }
        if let Self::Data(expected) = self
            && expected.iter().any(|(id, field)| !seen.contains(id) && !field.projects_null)
        {
            return Err(invalid(format!("cannot project missing data Parquet field from {location}")));
        }
        Ok(())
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
        table_fields: Option<&BTreeMap<i32, DataField>>,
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
                let (source_columns, data_columns) = equality_columns(&ids, fields, &schema, data_schema)?;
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
        // InputSchema already checked that a missing data field projects null
        // under the table's current schema and that present fields match by ID.
        let data_key = column_for_id(data, *id);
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
            &json!({"fields":fields}),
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
            json!([{"id":2,"type":"long","required":false}]),
            json!([{"id":2,"type":"int","required":true}]),
            json!([{"id":2,"type":"int","required":false,"initial-default":7}]),
            json!([]),
        ] {
            assert!(rewrite(vec![(A, data_ids(vec![1, 2]))], vec![delete()], fields).is_err());
        }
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
            &schema,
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
        let err = compact_parquet(vec![data_input(A, data, 1)], vec![], &schema, 1024 * 1024, 64 * 1024, 16, 512)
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
        let err = compact_parquet(files, vec![delete], &schema, 1024 * 1024, 64 * 1024, 16, 512)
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
            &json!({"fields":[{"id":1,"type":"long","required":false}]}),
            32 * 1024,
            32 * 1024,
            16,
            512,
        )
        .expect_err("index must share decode budget");
        assert!(matches!(err,TableCatalogStoreError::Invalid(message) if message.contains("memory or expanded-value budget")));
    }
}
