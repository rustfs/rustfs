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
use std::collections::HashMap;

fn avro_error(error: apache_avro::Error) -> TableCatalogStoreError {
    invalid(format!("compaction manifest Avro: {error}"))
}

fn writer<'a>(schema: &'a Schema, metadata: &HashMap<String, Vec<u8>>) -> TableCatalogStoreResult<Writer<'a, Vec<u8>>> {
    let mut writer = Writer::new(schema, Vec::new()).map_err(avro_error)?;
    for (key, value) in metadata {
        writer.add_user_metadata(key.clone(), value).map_err(avro_error)?;
    }
    Ok(writer)
}

fn fields(record: &mut Value) -> TableCatalogStoreResult<&mut Vec<(String, Value)>> {
    match record {
        Value::Record(fields) => Ok(fields),
        _ => Err(invalid("expected an Avro record in compaction manifest")),
    }
}

fn set(record: &mut Value, name: &str, value: Value) -> TableCatalogStoreResult<()> {
    let target = fields(record)?
        .iter_mut()
        .find(|(key, _)| key == name)
        .ok_or_else(|| invalid(format!("missing manifest field {name}")))?;
    replace_value(&mut target.1, value);
    Ok(())
}

// The nullable fields in Iceberg v2 have Avro schema ["null", T].
fn replace_value(target: &mut Value, value: Value) {
    *target = if matches!(target, Value::Union(..)) {
        Value::Union(u32::from(value != Value::Null), Box::new(value))
    } else {
        value
    };
}

fn string_field<'a>(entry: &'a Value, name: &str) -> TableCatalogStoreResult<&'a str> {
    match crate::manifest::avro_record_field(entry, name) {
        Some(Value::String(s)) => Ok(s),
        _ => Err(invalid(format!("missing string field {name}"))),
    }
}

fn long(number: u64) -> TableCatalogStoreResult<Value> {
    i64::try_from(number)
        .map(Value::Long)
        .map_err(|_| invalid("Iceberg manifest count exceeds signed 64-bit range"))
}

fn new_entry(template: &Value, file: &CompactedDataFile) -> TableCatalogStoreResult<Value> {
    let mut row = template.clone();
    set(&mut row, "status", Value::Int(1))?;
    set(&mut row, "snapshot_id", Value::Long(file.snapshot_id))?;
    set(&mut row, "sequence_number", Value::Long(file.sequence_number))?;
    set(&mut row, "file_sequence_number", Value::Long(file.file_sequence_number))?;
    let (_, data_file) = fields(&mut row)?
        .iter_mut()
        .find(|(name, _)| name == "data_file")
        .ok_or_else(|| invalid("missing data_file"))?;
    for (name, value) in fields(data_file)? {
        let new_value = match name.as_str() {
            "file_path" => Value::String(file.file_path.clone()),
            "file_size_in_bytes" => long(file.file_size_bytes)?,
            "record_count" => long(file.record_count)?,
            // Reuse the source tuple (including nullable union branches) chosen for this output.
            "content" | "file_format" | "partition" => continue,
            "sort_order_id" => file.sort_order_id.map(Value::Int).unwrap_or(Value::Null),
            // Byte offsets, bounds, and per-column metrics describe the old immutable Parquet file.
            _ if matches!(value, Value::Null | Value::Union(..)) => Value::Null,
            _ => return Err(invalid(format!("cannot supply required data_file field {name} for rewritten Parquet"))),
        };
        replace_value(value, new_value);
    }
    Ok(row)
}

#[derive(Default)]
struct ManifestCounts {
    files: [i32; 3],
    rows: [u64; 3],
    min_sequence: Option<i64>,
}

impl ManifestCounts {
    fn add(&mut self, status: usize, file: &CompactedDataFile) -> TableCatalogStoreResult<()> {
        self.files[status] = self.files[status]
            .checked_add(1)
            .ok_or_else(|| invalid("too many entries in output manifest"))?;
        self.rows[status] = self.rows[status]
            .checked_add(file.record_count)
            .ok_or_else(|| invalid("too many rows in output manifest"))?;
        if status != 2 {
            self.min_sequence = Some(
                self.min_sequence
                    .map(|n| n.min(file.sequence_number))
                    .unwrap_or(file.sequence_number),
            );
        }
        Ok(())
    }

    fn update(
        &self,
        descriptor: &mut Value,
        path: String,
        size: usize,
        snapshot: i64,
        sequence: i64,
    ) -> TableCatalogStoreResult<()> {
        set(descriptor, "manifest_path", Value::String(path))?;
        set(
            descriptor,
            "manifest_length",
            Value::Long(i64::try_from(size).map_err(|_| invalid("manifest too large"))?),
        )?;
        set(descriptor, "added_snapshot_id", Value::Long(snapshot))?;
        set(descriptor, "sequence_number", Value::Long(sequence))?;
        set(descriptor, "min_sequence_number", Value::Long(self.min_sequence.unwrap_or(sequence)))?;
        for (index, prefix) in ["existing", "added", "deleted"].iter().enumerate() {
            set(descriptor, &format!("{prefix}_files_count"), Value::Int(self.files[index]))?;
            set(descriptor, &format!("{prefix}_rows_count"), long(self.rows[index])?)?;
        }
        for (key, val) in fields(descriptor)? {
            if matches!(key.as_str(), "partitions" | "key_metadata") {
                replace_value(val, Value::Null);
            }
        }
        Ok(())
    }
}

struct RewriteEntries<'a> {
    inputs: &'a BTreeSet<String>,
    by_path: BTreeMap<&'a str, &'a CompactedDataFile>,
    // Different source manifests can contain files from the same partition.
    // Each replacement is added once, using an input record with the same tuple.
    outputs: BTreeMap<(i32, String), Vec<&'a CompactedDataFile>>,
    snapshot: i64,
    sequence: i64,
}

impl RewriteEntries<'_> {
    fn rewrite(&mut self, source: &DataManifest) -> TableCatalogStoreResult<Option<(Vec<u8>, ManifestCounts)>> {
        let reader = Reader::new(source.bytes.as_slice()).map_err(avro_error)?;
        let schema = reader.writer_schema().clone();
        // The source table schema binds the partition spec's source IDs, including columns
        // dropped from the current schema. Preserve that binding when rewriting this manifest.
        let mut writer = writer(&schema, reader.user_metadata())?;
        let mut counts = ManifestCounts::default();
        let mut changed = false;
        for row in reader {
            let mut row = row.map_err(avro_error)?;
            if crate::manifest::avro_record_field(&row, "status") == Some(&Value::Int(2)) {
                continue;
            }
            let data_file = crate::manifest::avro_record_field(&row, "data_file").ok_or_else(|| invalid("missing data_file"))?;
            let path = string_field(data_file, "file_path")?;
            let file = self
                .by_path
                .get(path)
                .copied()
                .ok_or_else(|| invalid("unknown live data file during manifest rewrite"))?;
            let removed = self.inputs.contains(&file.object_key);
            if removed {
                changed = true;
                if let Some(outputs) = self.outputs.remove(&(source.spec_id, format!("{:?}", file.partition))) {
                    for output in outputs {
                        if !partition_matches(&file.partition, &output.partition) {
                            return Err(invalid("output partition differs from input template"));
                        }
                        writer.append_value(new_entry(&row, output)?).map_err(avro_error)?;
                        counts.add(1, output)?;
                    }
                }
            }
            let status = if removed { 2 } else { 0 };
            set(&mut row, "status", Value::Int(status))?;
            set(
                &mut row,
                "snapshot_id",
                Value::Long(if removed { self.snapshot } else { file.snapshot_id }),
            )?;
            set(&mut row, "sequence_number", Value::Long(file.sequence_number))?;
            set(&mut row, "file_sequence_number", Value::Long(file.file_sequence_number))?;
            writer.append_value(row).map_err(avro_error)?;
            counts.add(if removed { 2 } else { 0 }, file)?;
        }
        if !changed {
            return Ok(None);
        }
        Ok(Some((writer.into_inner().map_err(avro_error)?, counts)))
    }
}

impl CompactionDeleteInventory {
    pub(crate) fn rewrite_manifests(
        &self,
        table_bucket: &str,
        metadata_dir: &str,
        compaction_id: &str,
        snapshot: CompactionManifestSnapshot,
        rewritten_inputs: &BTreeSet<String>,
        compacted_files: &[CompactedDataFile],
    ) -> TableCatalogStoreResult<CompactionManifestOutput> {
        let CompactionManifestSnapshot {
            snapshot_id,
            sequence_number,
        } = snapshot;
        let mut rewrite = RewriteEntries {
            inputs: rewritten_inputs,
            by_path: self.data_files.iter().map(|f| (f.file_path.as_str(), f)).collect(),
            outputs: BTreeMap::new(),
            snapshot: snapshot_id,
            sequence: sequence_number,
        };
        for output in compacted_files {
            rewrite
                .outputs
                .entry((output.partition_spec_id, format!("{:?}", output.partition)))
                .or_default()
                .push(output);
        }
        let reader = Reader::new(self.manifest_list.as_slice()).map_err(avro_error)?;
        let schema = reader.writer_schema().clone();
        let mut header = reader.user_metadata().clone();
        header.insert("snapshot-id".into(), snapshot_id.to_string().into_bytes());
        header.insert("parent-snapshot-id".into(), self.parent_id.to_string().into_bytes());
        header.insert("sequence-number".into(), sequence_number.to_string().into_bytes());
        let mut writer = writer(&schema, &header)?;
        let mut manifests = Vec::new();
        let mut written = 0usize;
        for descriptor in reader {
            let mut descriptor = descriptor.map_err(avro_error)?;
            let path = string_field(&descriptor, "manifest_path")?;
            // Carry all delete manifests and untouched data manifests forward verbatim.
            if let Some(source) = self.data_manifests.get(path)
                && self.data_files[source.files.clone()]
                    .iter()
                    .any(|file| rewritten_inputs.contains(&file.object_key))
                && let Some((bytes, counts)) = rewrite.rewrite(source)?
            {
                written = written
                    .checked_add(bytes.len())
                    .filter(|n| *n <= TABLE_MANIFEST_AVRO_MAX_DECODED_SIZE)
                    .ok_or_else(|| invalid("rewritten manifests exceed the compaction metadata limit"))?;
                let key = format!("{metadata_dir}/manifest-compaction-{compaction_id}-{}.avro", manifests.len());
                counts.update(
                    &mut descriptor,
                    table_object_s3_location(table_bucket, &key),
                    bytes.len(),
                    snapshot_id,
                    rewrite.sequence,
                )?;
                manifests.push((key, bytes));
            }
            writer.append_value(descriptor).map_err(avro_error)?;
        }
        if !rewrite.outputs.is_empty() || manifests.is_empty() {
            return Err(invalid("compaction outputs have no matching input manifests"));
        }
        Ok(CompactionManifestOutput {
            manifests,
            manifest_list: writer.into_inner().map_err(avro_error)?,
        })
    }
}
