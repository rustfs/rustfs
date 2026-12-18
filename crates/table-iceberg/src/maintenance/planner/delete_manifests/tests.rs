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

fn data(spec_id: i32, date: i32, seq: i64) -> CompactedDataFile {
    CompactedDataFile {
        object_key: "data/x".into(),
        file_path: "s3://bucket/data/x".into(),
        file_size_bytes: 10,
        record_count: 7,
        partition_spec_id: spec_id,
        partition: vec![("day".into(), Value::Int(date))],
        sort_order_id: None,
        status: 0,
        snapshot_id: 1,
        sequence_number: seq,
        file_sequence_number: seq,
    }
}

#[test]
fn v2_deletes_respect_sequences_partition_and_global_scope() {
    let mut delete = CompactionDeleteFile {
        object_key: "data/delete".into(),
        file_path: "s3://bucket/data/delete".into(),
        content: ManifestDataFileContent::PositionDelete,
        equality_ids: vec![],
        file_size_bytes: 10,
        record_count: 1,
        sequence_number: 3,
        file_sequence_number: 3,
        partition_spec_id: 2,
        partition: vec![("day".into(), Value::Int(15))],
        global_equality: false,
        referenced_data_file: None,
    };
    assert!(delete.applies_to(&data(2, 15, 3)));
    assert!(!delete.applies_to(&data(2, 16, 3)));
    assert!(!delete.applies_to(&data(1, 15, 3)));
    delete.referenced_data_file = Some("s3://bucket/other".into());
    assert!(!delete.applies_to(&data(2, 15, 2)));
    delete.referenced_data_file = None;
    delete.content = ManifestDataFileContent::EqualityDelete;
    assert!(!delete.applies_to(&data(2, 15, 3)));
    assert!(delete.applies_to(&data(2, 15, 2)));
    delete.global_equality = true;
    assert!(delete.applies_to(&data(1, 10, 2)));
    assert!(!delete.applies_to(&data(1, 10, 4)));
}

#[test]
fn identity_values_use_the_data_files_spec_and_source_field_ids() {
    let metadata = serde_json::json!({
        "default-spec-id": 1,
        "partition-specs": [
            {"spec-id": 0, "fields": [
                {"field-id": 1001, "source-id": 2, "name": "market", "transform": "identity"},
                {"field-id": 1002, "source-id": 3, "name": "shard", "transform": "bucket[8]"}
            ]},
            {"spec-id": 1, "fields": []}
        ]
    });
    let region = Value::String("us".into());
    for value in [region, Value::Null] {
        let tuple = [("market".into(), value.clone()), ("shard".into(), Value::Int(3))];
        let projected = identity_partition_values(&metadata, 0, &tuple).expect("original file spec");
        assert_eq!(projected, BTreeMap::from([(2, value)]));
        assert!(identity_partition_values(&metadata, 1, &tuple).is_err());
    }
}

#[test]
fn floating_partition_values_use_iceberg_bit_order() {
    let p = |v| vec![("x".into(), Value::Float(v))];
    assert!(partition_matches(&p(f32::NAN), &p(f32::from_bits(0x7f80_0001))));
    assert!(!partition_matches(&p(0.0), &p(-0.0)));
}

#[test]
fn replaced_data_manifest_preserves_tombstones_existing_data_and_delete_manifests() {
    use crate::catalog_test_support::{manifest_avro_bytes_with_partition_spec, manifest_list_avro_entries_with_content};
    let data_manifest = "s3://b/metadata/old.avro";
    let deletes = "s3://b/metadata/delete-manifest.avro";
    let old_files = [
        "s3://b/data/replaced.parquet",
        "s3://b/data/retained.parquet",
        "s3://b/data/already-removed.parquet",
    ];
    let bytes = manifest_avro_bytes_with_partition_spec(
        &[
            (old_files[0], 0, 1, 12, 3),
            (old_files[1], 0, 1, 12, 3),
            (old_files[2], 0, 2, 12, 3),
        ],
        Some(0),
    );
    let manifest_list =
        manifest_list_avro_entries_with_content(&[(data_manifest, bytes.len(), 0, 0, 3, 12), (deletes, 999, 0, 1, 3, 12)]);
    let make_file = |path: &str, status: i32, snapshot: i64, data_seq: i64, file_seq: i64| CompactedDataFile {
        file_path: path.into(),
        object_key: path.trim_start_matches("s3://b/").into(),
        file_size_bytes: 4,
        record_count: 1,
        partition_spec_id: 0,
        partition: Vec::new(),
        sort_order_id: None,
        status,
        snapshot_id: snapshot,
        sequence_number: data_seq,
        file_sequence_number: file_seq,
    };
    let data_files = old_files[..2].iter().map(|path| make_file(path, 0, 12, 3, 3)).collect();
    let schema = serde_json::json!({"type":"struct","schema-id":0,"fields":[]});
    let inventory = CompactionDeleteInventory {
        data_files,
        delete_files: Vec::new(),
        manifest_list,
        data_manifests: BTreeMap::from([(
            data_manifest.into(),
            DataManifest {
                spec_id: 0,
                bytes,
                files: 0..2,
            },
        )]),
        schema,
        parent_id: 12,
        snapshot_sequence: 3,
    };
    let output = make_file("s3://b/data/replacement.parquet", 1, 19, 3, 4);
    let results = inventory
        .rewrite_manifests(
            "b",
            "metadata",
            "test",
            CompactionManifestSnapshot {
                snapshot_id: 19,
                sequence_number: 4,
            },
            &BTreeSet::from(["data/replaced.parquet".into()]),
            &[output],
        )
        .expect("should rewrite source manifest");
    assert_eq!(results.manifests.len(), 1);
    let descriptor = decode_manifest_list_avro(&results.manifest_list).expect("output manifest list should be readable");
    assert_eq!(descriptor.references.len(), 2);
    assert_eq!(descriptor.references[0].manifest_path, "s3://b/metadata/manifest-compaction-test-0.avro");
    assert_eq!(descriptor.references[0].min_sequence_number, Some(3));
    assert_eq!(descriptor.references[1].manifest_path, deletes);
    assert_eq!(descriptor.references[1].sequence_number, Some(3));
    let records = decode_manifest_avro(&results.manifests[0].1).expect("output data manifest should be readable");
    let states = records
        .references
        .iter()
        .map(|r| {
            (
                r.location.as_str(),
                (r.entry_status, r.snapshot_id, r.sequence_number, r.file_sequence_number),
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(states.len(), 3);
    assert_eq!(states.get(old_files[0]), Some(&(Some(2), Some(19), Some(3), Some(3))));
    assert_eq!(states.get(old_files[1]), Some(&(Some(0), Some(12), Some(3), Some(3))));
    assert_eq!(
        states.get("s3://b/data/replacement.parquet"),
        Some(&(Some(1), Some(19), Some(3), Some(4)))
    );
}

#[test]
fn avro_fields_used_for_deletes_require_their_iceberg_ids() {
    let schema = |fields: serde_json::Value| {
        Schema::parse_str(&serde_json::json!({"type":"record","name":"data_file","fields":fields}).to_string())
            .expect("test schema should parse")
    };
    let good = schema(serde_json::json!([{"name":"equality_ids","type":"int","field-id":135}]));
    assert!(
        optional_iceberg_field(&good, "equality_ids", 135)
            .expect("ID should match")
            .is_some()
    );
    for fields in [
        serde_json::json!([{"name":"equality_ids","type":"int","field-id":999}]),
        serde_json::json!([{"name":"unrelated","type":"int","field-id":135}]),
        serde_json::json!([{"name":"equality_ids","type":"int","field-id":135},{"name":"shadow","type":"long","field-id":135}]),
    ] {
        assert!(optional_iceberg_field(&schema(fields), "equality_ids", 135).is_err());
    }
}

#[test]
fn only_added_entries_inherit_data_and_file_sequences() {
    use crate::catalog_test_support::{manifest_avro_bytes_with_partition_spec, manifest_list_avro_entries_with_content};
    let data = manifest_avro_bytes_with_partition_spec(&[("s3://b/data/a", 0, 1, 4, 1)], Some(0));
    let list = manifest_list_avro_entries_with_content(&[("s3://b/metadata/m", data.len(), 0, 0, 6, 10)]);
    let manifest = decode_manifest_list_avro(&list)
        .expect("list should decode")
        .references
        .remove(0);
    let mut file = decode_manifest_avro(&data)
        .expect("manifest should decode")
        .references
        .remove(0);
    file.sequence_number = None;
    file.file_sequence_number = None;
    file.snapshot_id = None;
    assert_eq!(resolve_entry(&file, &manifest).expect("new entries can inherit"), (10, 6, 6));
    file.entry_status = Some(0);
    assert!(resolve_entry(&file, &manifest).is_err());
    file.snapshot_id = Some(4);
    file.sequence_number = Some(1);
    file.file_sequence_number = Some(3);
    assert_eq!(
        resolve_entry(&file, &manifest).expect("existing file should keep original sequence values"),
        (4, 1, 3)
    );
}

const LIST_FIELDS: [(&str, i64, &str); 13] = [
    ("manifest_path", 500, "string"),
    ("manifest_length", 501, "long"),
    ("partition_spec_id", 502, "int"),
    ("content", 517, "int"),
    ("sequence_number", 515, "long"),
    ("min_sequence_number", 516, "long"),
    ("added_snapshot_id", 503, "long"),
    ("added_files_count", 504, "int"),
    ("existing_files_count", 505, "int"),
    ("deleted_files_count", 506, "int"),
    ("added_rows_count", 512, "long"),
    ("existing_rows_count", 513, "long"),
    ("deleted_rows_count", 514, "long"),
];

fn manifest_list_with_fields(fields: &[serde_json::Value]) -> Vec<u8> {
    let schema_json = serde_json::json!({
        "type": "record",
        "name": "manifest_file",
        "fields": fields
    });
    let schema = Schema::parse_str(&schema_json.to_string()).expect("generated manifest list schema");
    let record = fields
        .iter()
        .map(|field| {
            let name = field["name"].as_str().expect("generated field name");
            let value = match field["type"].as_str() {
                Some("string") => Value::String("s3://b/metadata/a.avro".into()),
                Some("long") => Value::Long(1),
                Some("int") => Value::Int(0),
                _ => panic!("unexpected type in generated test schema"),
            };
            (name.to_string(), value)
        })
        .collect();

    let mut writer = Writer::new(&schema, Vec::new()).expect("manifest list writer");
    writer.add_user_metadata("format-version".into(), b"2").expect("v2 header");
    writer.append_value(Value::Record(record)).expect("manifest list record");
    writer.into_inner().expect("flush manifest list")
}

proptest::proptest! {
    #[test]
    fn v2_manifest_layout_rejects_corrupted_field_ids(
        index in 0..LIST_FIELDS.len(),
        replacement in 600_i64..100_000,
        mutation in 0..4,
    ) {
        let mut fields = LIST_FIELDS.iter()
            .map(|(name, id, ty)| serde_json::json!({"name": name, "field-id": id, "type": ty}))
            .collect::<Vec<_>>();
        proptest::prop_assert!(validate_v2_layout(&manifest_list_with_fields(&fields), None).is_ok());

        let (name, id, _) = LIST_FIELDS[index];
        match mutation {
            0 => {
                fields[index].as_object_mut().expect("generated field").remove("field-id");
            }
            1 => fields[index]["field-id"] = serde_json::json!(replacement),
            2 => fields[index]["name"] = serde_json::json!("renamed_reserved_field"),
            _ => fields.push(serde_json::json!({"name": "extension", "field-id": id, "type": "long"})),
        }

        let error = validate_v2_layout(&manifest_list_with_fields(&fields), None)
            .expect_err("a conflicting or missing field ID must be rejected");
        proptest::prop_assert!(error.to_string().contains(name));
    }
}

#[test]
fn historical_partition_source_types_bind_to_the_declared_transform() {
    let schema = serde_json::json!({"type":"struct","schema-id":1,"fields":[{"id":4,"name":"created","type":"timestamp"}]});
    let mut field = serde_json::json!({"field-id":1001,"source-id":4,"name":"day","transform":"day"});
    assert!(validate_partition_type(&field, &schema, &Schema::Date).is_ok());
    assert!(validate_partition_type(&field, &schema, &Schema::Int).is_ok());
    assert!(validate_partition_type(&field, &schema, &Schema::String).is_err());
    assert!(partition_matches(&[("day".into(), Value::Date(2))], &[("day".into(), Value::Int(2))]));
    field["transform"] = serde_json::json!("undocumented");
    assert!(validate_partition_type(&field, &schema, &Schema::Date).is_err());
}

#[test]
fn compaction_groups_charge_each_applicable_delete_once_and_skip_oversized_inputs() {
    let data_files = (0..5)
        .map(|index| CompactedDataFile {
            object_key: format!("data/{index}"),
            file_path: format!("s3://bucket/data/{index}"),
            file_size_bytes: 20,
            ..data(2, 15, 2)
        })
        .collect::<Vec<_>>();
    let candidates = data_files
        .iter()
        .map(|file| TableCompactionDataFileCandidate {
            location: file.object_key.clone(),
            rewrite_prefix: "data".into(),
            sort_order_id: None,
            size_bytes: file.file_size_bytes,
        })
        .collect::<Vec<_>>();
    let delete = |target, size| CompactionDeleteFile {
        object_key: format!("data/delete-{size}"),
        file_path: format!("s3://bucket/data/delete-{size}"),
        content: ManifestDataFileContent::PositionDelete,
        equality_ids: vec![],
        file_size_bytes: size,
        record_count: 1,
        sequence_number: 3,
        file_sequence_number: 3,
        partition_spec_id: 2,
        partition: vec![("day".into(), Value::Int(15))],
        global_equality: false,
        referenced_data_file: target,
    };
    let inventory = CompactionDeleteInventory {
        delete_files: vec![delete(None, 60), delete(Some(data_files[1].file_path.clone()), 45)],
        data_files,
        data_manifests: BTreeMap::new(),
        manifest_list: vec![],
        schema: serde_json::Value::Null,
        snapshot_sequence: 3,
        parent_id: 1,
    };
    let mut config = TableCompactionPlanningConfig {
        target_file_size_bytes: 40,
        small_file_threshold_bytes: 20,
        min_input_files: 2,
        max_rewrite_bytes_per_job: 100,
    };
    let (groups, scopes) = compaction_rewrite_groups(&candidates, &config, Some(&inventory)).expect("feasible groups");
    assert_eq!(groups.len(), 2);
    assert_eq!(scopes.len(), groups.len());
    for ((group, scope), indexes) in groups.iter().zip(scopes).zip([[0, 2], [3, 4]]) {
        assert_eq!(group.input_bytes, 100);
        assert_eq!(group.input_file_locations, indexes.map(|index| format!("data/{index}")));
        assert_eq!(
            scope,
            BTreeMap::from([(0, indexes.map(|index| format!("s3://bucket/data/{index}")).into())])
        );
    }

    config.max_rewrite_bytes_per_job = 99;
    let (groups, scopes) = compaction_rewrite_groups(&candidates, &config, Some(&inventory)).expect("no feasible pair");
    assert!(groups.is_empty() && scopes.is_empty());
}

#[test]
fn compaction_rejects_a_v2_content_field_that_masks_the_reserved_id() {
    let mut fields = LIST_FIELDS
        .iter()
        .map(|(name, id, ty)| serde_json::json!({"name":name, "field-id":id, "type":ty}))
        .collect::<Vec<_>>();
    fields.iter_mut().find(|f| f["name"] == "content").unwrap()["field-id"] = serde_json::json!(900);
    fields.push(serde_json::json!({"name": "renamed_content", "field-id": 517, "type": "int"}));
    let list = manifest_list_with_fields(&fields);
    assert_eq!(decode_manifest_list_avro(&list).unwrap().references[0].content, Some(0));
    let Err(err) = decode_compaction_manifest_list(&list) else {
        panic!("v2 field identity must be checked before data-only planning")
    };
    assert!(err.to_string().contains("content conflicts with field ID 517"));
}
