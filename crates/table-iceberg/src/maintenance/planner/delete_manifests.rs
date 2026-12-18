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

use super::*;
use apache_avro::{Reader, Schema, Writer, types::Value};

#[cfg(test)]
mod tests;
mod write;

fn invalid(message: impl Into<String>) -> TableCatalogStoreError {
    TableCatalogStoreError::Invalid(message.into())
}

#[derive(Debug)]
pub(crate) struct CompactionDeleteFile {
    pub(crate) object_key: String,
    pub(crate) file_path: String,
    pub(crate) content: ManifestDataFileContent,
    pub(crate) equality_ids: Vec<i32>,
    pub(crate) file_size_bytes: u64,
    pub(crate) record_count: u64,
    pub(super) sequence_number: i64,
    pub(super) file_sequence_number: i64,
    partition_spec_id: i32,
    partition: Vec<(String, Value)>,
    global_equality: bool,
    referenced_data_file: Option<String>,
}

impl CompactionDeleteFile {
    pub(crate) fn applies_to(&self, file: &CompactedDataFile) -> bool {
        let eligible = match self.content {
            ManifestDataFileContent::PositionDelete => {
                file.sequence_number <= self.sequence_number
                    && self
                        .referenced_data_file
                        .as_ref()
                        .is_none_or(|target| target == &file.file_path)
            }
            ManifestDataFileContent::EqualityDelete => file.sequence_number < self.sequence_number,
            ManifestDataFileContent::Data => false,
        };
        eligible
            && (self.global_equality
                || (self.partition_spec_id == file.partition_spec_id && partition_matches(&self.partition, &file.partition)))
    }
}

pub(super) fn partition_matches(left: &[(String, Value)], right: &[(String, Value)]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|((a, x), (b, y))| {
            a == b
                && match (x, y) {
                    (Value::Int(left), Value::Date(right)) | (Value::Date(left), Value::Int(right)) => left == right,
                    _ => crate::manifest::manifest_metadata_value_eq(x, y),
                }
        })
}

fn partition_spec_fields(metadata: &serde_json::Value, spec_id: i32) -> TableCatalogStoreResult<&[serde_json::Value]> {
    metadata["partition-specs"]
        .as_array()
        .and_then(|specs| specs.iter().find(|spec| spec["spec-id"].as_i64() == Some(i64::from(spec_id))))
        .and_then(|spec| spec["fields"].as_array())
        .map(Vec::as_slice)
        .ok_or_else(|| invalid("unknown manifest partition spec"))
}

/// Imported data files may omit an identity source column. Its value comes
/// from the file's partition spec, which can differ from the table default.
pub(crate) fn identity_partition_values(
    metadata: &serde_json::Value,
    spec_id: i32,
    partition: &[(String, Value)],
) -> TableCatalogStoreResult<BTreeMap<i32, Value>> {
    let fields = partition_spec_fields(metadata, spec_id)?;
    if fields.len() != partition.len() {
        return Err(invalid("inconsistent compaction partition tuple"));
    }
    let mut values = BTreeMap::new();
    for (field, (name, value)) in fields.iter().zip(partition) {
        if field["name"].as_str() != Some(name.as_str()) {
            return Err(invalid("partition tuple does not match the data file's partition spec"));
        }
        if field["transform"].as_str() == Some("identity") {
            let id = field["source-id"]
                .as_i64()
                .and_then(|id| i32::try_from(id).ok())
                .filter(|id| *id > 0)
                .ok_or_else(|| invalid("invalid identity partition source ID"))?;
            if values.insert(id, value.clone()).is_some() {
                return Err(invalid("duplicate identity partition source ID"));
            }
        }
    }
    Ok(values)
}

pub(crate) struct CompactionManifestSnapshot {
    pub(crate) snapshot_id: i64,
    pub(crate) sequence_number: i64,
}

struct DataManifest {
    spec_id: i32,
    files: std::ops::Range<usize>,
    // Source Avro schema, header metadata and file entries must survive a partial rewrite.
    bytes: Vec<u8>,
}

pub(crate) struct CompactionDeleteInventory {
    pub(crate) data_files: Vec<CompactedDataFile>,
    pub(crate) delete_files: Vec<CompactionDeleteFile>,
    manifest_list: Vec<u8>,
    data_manifests: BTreeMap<String, DataManifest>,
    pub(crate) schema: serde_json::Value,
    pub(crate) snapshot_sequence: i64,
    parent_id: i64,
}

fn resolve_entry(file: &ManifestDataFileReference, manifest: &ManifestListReference) -> TableCatalogStoreResult<(i64, i64, i64)> {
    let added = file.entry_status == Some(1);
    let sequence = manifest
        .sequence_number
        .ok_or_else(|| invalid("v2 manifest list entry is missing sequence_number"))?;
    let data_seq = file.sequence_number.or(if added { Some(sequence) } else { None });
    let file_seq = file.file_sequence_number.or(if added { Some(sequence) } else { None });
    let snap = file.snapshot_id.or(if added { manifest.added_snapshot_id } else { None });
    match (snap, data_seq, file_seq) {
        (Some(snapshot), Some(data), Some(file)) if data >= 0 && data <= file && file <= sequence => Ok((snapshot, data, file)),
        _ => Err(invalid("invalid or missing Iceberg manifest entry snapshot or sequence number")),
    }
}

fn equality_ids(file: &ManifestDataFileReference) -> TableCatalogStoreResult<Vec<i32>> {
    match (file.content, file.data_file_metadata.get("equality_ids")) {
        (ManifestDataFileContent::EqualityDelete, Some(Value::Array(values))) if !values.is_empty() => {
            let mut ids = BTreeSet::new();
            values
                .iter()
                .map(|value| match value {
                    Value::Int(id) if *id > 0 && ids.insert(*id) => Ok(*id),
                    _ => Err(invalid("equality_ids must contain unique positive Iceberg field IDs")),
                })
                .collect()
        }
        (ManifestDataFileContent::PositionDelete | ManifestDataFileContent::Data, None) => Ok(Vec::new()),
        _ => Err(invalid("equality_ids are required only for equality delete files")),
    }
}

fn check_entry_path(
    entry: &TableEntry,
    warehouse: &str,
    uri: &str,
    content: ManifestDataFileContent,
) -> TableCatalogStoreResult<String> {
    if !uri.starts_with("s3://") {
        return Err(invalid("delete-aware compaction requires full S3 file URIs"));
    }
    let key = table_catalog_object_key_from_location(&entry.table_bucket, uri)
        .ok_or_else(|| invalid("file lies outside the table bucket"))?;
    let kind = table_maintenance_object_kind_for_entry(entry, Some(warehouse), &key);
    if kind == Some(TableMetadataMaintenanceObjectKind::DataFile)
        || (content != ManifestDataFileContent::Data && kind == Some(TableMetadataMaintenanceObjectKind::DeleteFile))
    {
        return Ok(key);
    }
    Err(invalid("file lies outside the table data or delete directory"))
}

async fn read_manifest_object<B: TableCatalogObjectBackend>(
    backend: &B,
    entry: &TableEntry,
    warehouse: &str,
    path: &str,
    kind: TableMetadataMaintenanceObjectKind,
    remaining: usize,
) -> TableCatalogStoreResult<Vec<u8>> {
    let key = table_catalog_object_key_from_location(&entry.table_bucket, path)
        .ok_or_else(|| invalid("manifest lies outside the table bucket"))?;
    if table_maintenance_object_kind_for_entry(entry, Some(warehouse), &key) != Some(kind) {
        return Err(invalid("manifest lies outside the table metadata directory"));
    }
    Ok(backend
        .read_object_limited(&entry.table_bucket, &key, remaining.min(TABLE_MANIFEST_AVRO_MAX_SIZE))
        .await?
        .ok_or_else(|| TableCatalogStoreError::NotFound(format!("compaction metadata object {key}")))?
        .data)
}

fn optional_iceberg_field<'a>(schema: &'a Schema, name: &str, id: i64) -> TableCatalogStoreResult<Option<&'a Schema>> {
    let Schema::Record(record) = schema else {
        return Err(invalid("expected Iceberg Avro record schema"));
    };
    let mut result = None;
    for field in &record.fields {
        let field_id = field.custom_attributes.get("field-id").and_then(serde_json::Value::as_i64);
        if field.name == name || field_id == Some(id) {
            if field.name != name || field_id != Some(id) || result.is_some() {
                return Err(invalid(format!("Iceberg Avro field {name} conflicts with field ID {id}")));
            }
            result = Some(&field.schema);
        }
    }
    Ok(result)
}

fn iceberg_field<'a>(schema: &'a Schema, name: &str, id: i64) -> TableCatalogStoreResult<&'a Schema> {
    optional_iceberg_field(schema, name, id)?.ok_or_else(|| invalid(format!("missing Iceberg Avro field {name} with ID {id}")))
}

fn validate_partition_type(
    field: &serde_json::Value,
    table_schema: &serde_json::Value,
    avro: &Schema,
) -> TableCatalogStoreResult<()> {
    let source = field["source-id"]
        .as_i64()
        .ok_or_else(|| invalid("missing partition source ID"))?;
    let mut structs = vec![table_schema];
    let mut source_type = None;
    while let Some(schema) = structs.pop() {
        for column in schema["fields"]
            .as_array()
            .ok_or_else(|| invalid("invalid Iceberg struct definition"))?
        {
            if column["id"].as_i64() == Some(source) {
                source_type = column["type"].as_str();
            }
            if column["type"]["type"].as_str() == Some("struct") {
                structs.push(&column["type"]);
            }
        }
    }
    let source = source_type.ok_or_else(|| invalid("missing primitive Iceberg partition source"))?;
    let avro = match avro {
        Schema::Union(union) => match union.variants() {
            [Schema::Null, physical] => physical,
            _ => return Err(invalid("unsupported partition field union")),
        },
        physical => physical,
    };
    let transform = field["transform"]
        .as_str()
        .ok_or_else(|| invalid("missing Iceberg partition transform"))?;
    let has_width = |name: &str| {
        transform
            .strip_prefix(name)
            .and_then(|s| s.strip_suffix(']'))
            .and_then(|n| n.parse::<i32>().ok())
            .is_some_and(|n| n > 0)
    };
    let result = match transform {
        "identity" => source,
        "year" | "month" if matches!(source, "date" | "timestamp" | "timestamptz") => "int",
        "hour" if matches!(source, "timestamp" | "timestamptz") => "int",
        "day" if matches!(source, "date" | "timestamp" | "timestamptz") => {
            if matches!(avro, Schema::Int) {
                "int"
            } else {
                "date"
            }
        }
        _ if has_width("bucket[")
            && matches!(
                source,
                "int" | "long" | "date" | "timestamp" | "timestamptz" | "string" | "binary" | "uuid" | "time"
            ) =>
        {
            "int"
        }
        _ if has_width("truncate[") && matches!(source, "int" | "long" | "string" | "binary") => source,
        _ => return Err(invalid("unsupported Iceberg partition transform or source type")),
    };
    if !matches!(
        (result, avro),
        ("boolean", Schema::Boolean)
            | ("int", Schema::Int)
            | ("long", Schema::Long)
            | ("string", Schema::String)
            | ("binary", Schema::Bytes)
            | ("float", Schema::Float)
            | ("double", Schema::Double)
            | ("date", Schema::Date)
            | ("time", Schema::TimeMicros)
            | ("timestamp", Schema::LocalTimestampMicros | Schema::TimestampMicros)
            | ("timestamptz", Schema::TimestampMicros)
            | ("uuid", Schema::Uuid(_))
    ) {
        return Err(invalid("unsupported or inconsistent Iceberg partition type"));
    }
    Ok(())
}

pub(super) fn validate_v2_layout(bytes: &[u8], spec: Option<(&[serde_json::Value], i32)>) -> TableCatalogStoreResult<()> {
    // The bounded decoder validates the container and schema before this inspection.
    let reader = Reader::new(bytes).map_err(|e| invalid(format!("invalid Avro header: {e}")))?;
    let header = reader.user_metadata();
    if header.get("format-version").map(Vec::as_slice) != Some(b"2") {
        return Err(invalid("delete-aware compaction requires an Iceberg v2 Avro header"));
    }
    let schema = reader.writer_schema();
    if let Some((spec, content)) = spec {
        let kind = if content == 0 {
            b"data".as_slice()
        } else {
            b"deletes".as_slice()
        };
        if header.get("content").map(Vec::as_slice) != Some(kind)
            || !header.contains_key("schema")
            || header
                .get("partition-spec")
                .and_then(|value| serde_json::from_slice::<Vec<serde_json::Value>>(value).ok())
                .as_deref()
                != Some(spec)
        {
            return Err(invalid("manifest header content or partition spec disagrees with table metadata"));
        }
        for (name, id) in [
            ("status", 0),
            ("snapshot_id", 1),
            ("sequence_number", 3),
            ("file_sequence_number", 4),
        ] {
            iceberg_field(schema, name, id)?;
        }
        let file = iceberg_field(schema, "data_file", 2)?;
        for (name, id) in [
            ("content", 134),
            ("file_path", 100),
            ("file_format", 101),
            ("record_count", 103),
            ("file_size_in_bytes", 104),
        ] {
            iceberg_field(file, name, id)?;
        }
        for (name, id) in [
            ("key_metadata", 131),
            ("split_offsets", 132),
            ("equality_ids", 135),
            ("sort_order_id", 140),
            ("referenced_data_file", 143),
            ("column_sizes", 108),
            ("value_counts", 109),
            ("null_value_counts", 110),
            ("nan_value_counts", 137),
            ("lower_bounds", 125),
            ("upper_bounds", 128),
        ] {
            optional_iceberg_field(file, name, id)?;
        }
        let table_schema: serde_json::Value = header
            .get("schema")
            .and_then(|bytes| serde_json::from_slice(bytes).ok())
            .ok_or_else(|| invalid("invalid table schema in manifest header"))?;
        let partition = iceberg_field(file, "partition", 102)?;
        for field in spec {
            let (Some(name), Some(id)) = (field["name"].as_str(), field["field-id"].as_i64()) else {
                return Err(invalid("invalid Iceberg partition field"));
            };
            validate_partition_type(field, &table_schema, iceberg_field(partition, name, id)?)?;
        }
    } else {
        for (name, id) in [("partitions", 507), ("key_metadata", 519)] {
            optional_iceberg_field(schema, name, id)?;
        }
        for (name, id) in [
            ("manifest_path", 500),
            ("manifest_length", 501),
            ("partition_spec_id", 502),
            ("content", 517),
            ("sequence_number", 515),
            ("min_sequence_number", 516),
            ("added_snapshot_id", 503),
            ("added_files_count", 504),
            ("existing_files_count", 505),
            ("deleted_files_count", 506),
            ("added_rows_count", 512),
            ("existing_rows_count", 513),
            ("deleted_rows_count", 514),
        ] {
            iceberg_field(schema, name, id)?;
        }
    }
    Ok(())
}

pub(super) async fn compaction_delete_inventory<B: TableCatalogObjectBackend>(
    backend: &B,
    entry: &TableEntry,
    metadata: &serde_json::Value,
    list: Vec<u8>,
    decoded: &DecodedManifestList,
) -> TableCatalogStoreResult<CompactionDeleteInventory> {
    if metadata["format-version"].as_i64() != Some(2) {
        return Err(invalid("delete-aware compaction requires an Iceberg v2 table"));
    }
    let parent_id = metadata["current-snapshot-id"]
        .as_i64()
        .ok_or_else(|| invalid("missing current snapshot ID"))?;
    let snapshot = metadata["snapshots"]
        .as_array()
        .and_then(|snapshots| snapshots.iter().find(|s| s["snapshot-id"].as_i64() == Some(parent_id)))
        .ok_or_else(|| invalid("missing current snapshot"))?;
    let snapshot_sequence = snapshot["sequence-number"]
        .as_i64()
        .ok_or_else(|| invalid("missing snapshot sequence"))?;
    if !metadata["last-sequence-number"]
        .as_i64()
        .is_some_and(|last| snapshot_sequence >= 0 && snapshot_sequence <= last && last < i64::MAX)
    {
        return Err(invalid("invalid snapshot or table sequence number for replacement"));
    }
    let current_schema_id = metadata["current-schema-id"]
        .as_i64()
        .ok_or_else(|| invalid("missing current schema ID"))?;
    let schema = metadata["schemas"]
        .as_array()
        .and_then(|schemas| schemas.iter().find(|s| s["schema-id"].as_i64() == Some(current_schema_id)))
        .ok_or_else(|| invalid("missing current Iceberg schema"))?;
    let warehouse = table_warehouse_object_prefix(entry)?;
    if decoded.references.len() > TABLE_COMMIT_MAX_MANIFESTS {
        return Err(invalid("compaction manifest count exceeds the server limit"));
    }
    let mut remaining_stored = TABLE_MANIFEST_AVRO_MAX_SIZE.saturating_sub(list.len());
    let mut remaining_decoded = TABLE_MANIFEST_AVRO_MAX_DECODED_SIZE.saturating_sub(decoded.decoded_size);
    let mut remaining_entries = TABLE_COMMIT_MAX_FILE_REFERENCES;
    let mut inventory = CompactionDeleteInventory {
        data_files: Vec::new(),
        delete_files: Vec::new(),
        manifest_list: list,
        data_manifests: BTreeMap::new(),
        schema: schema.clone(),
        snapshot_sequence,
        parent_id,
    };
    let mut paths = BTreeSet::new();
    let mut manifests = BTreeSet::new();
    for manifest in &decoded.references {
        let Some((spec_id, content)) = manifest.partition_spec_id.zip(manifest.content) else {
            return Err(invalid("missing v2 manifest spec or content"));
        };
        if manifest.format_version != 2
            || !matches!(content, 0 | 1)
            || !manifest.sequence_number.is_some_and(|s| s >= 0 && s <= snapshot_sequence)
            || !manifests.insert(manifest.manifest_path.clone())
        {
            return Err(invalid("invalid or duplicate v2 manifest list entry"));
        }
        let spec = partition_spec_fields(metadata, spec_id)?;
        let bytes = read_manifest_object(
            backend,
            entry,
            &warehouse,
            &manifest.manifest_path,
            TableMetadataMaintenanceObjectKind::ManifestFile,
            remaining_stored,
        )
        .await?;
        if manifest.manifest_length != u64::try_from(bytes.len()).ok() {
            return Err(invalid("manifest length does not match manifest list"));
        }
        remaining_stored = remaining_stored
            .checked_sub(bytes.len())
            .ok_or_else(|| invalid("compaction metadata exceeds the input limit"))?;
        let avro_partition = spec.to_vec();
        let (bytes, parsed) = tokio::task::spawn_blocking(move || {
            let parsed = decode_manifest_avro(&bytes)?;
            validate_v2_layout(&bytes, Some((&avro_partition, content)))?;
            Ok::<_, TableCatalogStoreError>((bytes, parsed))
        })
        .await
        .map_err(|e| invalid(format!("manifest reader: {e}")))??;
        if parsed.partition_spec_id != Some(spec_id) {
            return Err(invalid("manifest partition-spec-id differs from manifest list"));
        }
        remaining_decoded = remaining_decoded
            .checked_sub(parsed.decoded_size)
            .ok_or_else(|| invalid("decoded compaction metadata exceeds the input limit"))?;
        remaining_entries = remaining_entries
            .checked_sub(parsed.references.len())
            .ok_or_else(|| invalid("compaction manifest entry count exceeds the input limit"))?;
        let first_data_file = inventory.data_files.len();
        for file in parsed.references {
            if file.format_version != 2 || (content == 0) != (file.content == ManifestDataFileContent::Data) {
                return Err(invalid("manifest content does not match manifest list"));
            }
            match file.entry_status {
                Some(2) => continue,
                Some(0 | 1) => {}
                _ => return Err(invalid("invalid manifest entry status")),
            }
            if !matches!(file.data_file_metadata.get("file_format"),Some(Value::String(format)) if format=="PARQUET")
                || file.data_file_metadata.get("key_metadata").is_some()
            {
                return Err(invalid("delete-aware compaction requires unencrypted Parquet files"));
            }
            // A void-only spec from partition evolution is not interchangeable with the empty spec.
            if spec.len() != file.partition.len()
                || spec
                    .iter()
                    .zip(&file.partition)
                    .any(|(f, (name, _))| f["name"].as_str() != Some(name) || f["transform"].as_str() == Some("void"))
            {
                return Err(invalid("unsupported or inconsistent Iceberg partition tuple"));
            }
            let (snapshot_id, sequence_number, file_sequence_number) = resolve_entry(&file, manifest)?;
            let object_key = check_entry_path(entry, &warehouse, &file.location, file.content)?;
            if !paths.insert(object_key.clone()) {
                return Err(invalid("duplicate live file in snapshot"));
            }
            let file_size_bytes = file.file_size_bytes.ok_or_else(|| invalid("missing Parquet file size"))?;
            let record_count = file.record_count.ok_or_else(|| invalid("missing Parquet row count"))?;
            let referenced_data_file = match (file.content, file.data_file_metadata.get("referenced_data_file")) {
                (_, None) => None,
                (ManifestDataFileContent::PositionDelete, Some(Value::String(path))) => {
                    check_entry_path(entry, &warehouse, path, ManifestDataFileContent::Data)?;
                    Some(path.clone())
                }
                _ => return Err(invalid("invalid referenced_data_file in Iceberg v2 manifest")),
            };
            let equality_ids = equality_ids(&file)?;
            let actual = backend
                .object_metadata(&entry.table_bucket, &object_key)
                .await?
                .ok_or_else(|| TableCatalogStoreError::NotFound(format!("compaction input {object_key}")))?;
            if actual.size != file_size_bytes {
                return Err(invalid("Parquet object size differs from manifest"));
            }
            match file.content {
                ManifestDataFileContent::Data => inventory.data_files.push(CompactedDataFile {
                    object_key,
                    file_path: file.location,
                    file_size_bytes,
                    record_count,
                    partition_spec_id: spec_id,
                    partition: file.partition,
                    sort_order_id: file.sort_order_id,
                    status: 0,
                    snapshot_id,
                    sequence_number,
                    file_sequence_number,
                }),
                _ => inventory.delete_files.push(CompactionDeleteFile {
                    object_key,
                    file_path: file.location,
                    content: file.content,
                    equality_ids,
                    file_size_bytes,
                    record_count,
                    sequence_number,
                    file_sequence_number,
                    partition_spec_id: spec_id,
                    partition: file.partition,
                    referenced_data_file,
                    global_equality: spec.is_empty() && file.content == ManifestDataFileContent::EqualityDelete,
                }),
            }
        }
        if content == 0 {
            inventory.data_manifests.insert(
                manifest.manifest_path.clone(),
                DataManifest {
                    spec_id,
                    bytes,
                    files: first_data_file..inventory.data_files.len(),
                },
            );
        }
    }
    Ok(inventory)
}
