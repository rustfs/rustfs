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
use datafusion::arrow::util::display::array_value_to_string;
use std::{fs, path::Path};

const BUCKET: &str = "iceberg2895";

async fn object_bytes(backend: &TestCatalogObjectBackend, bucket: &str, location: &str) -> Vec<u8> {
    let key = table_catalog_object_key_from_location(bucket, location).expect("fixture location must be in the table bucket");
    backend
        .read_object(bucket, &key)
        .await
        .expect("reading test object")
        .expect("test object exists")
        .data
}

async fn apply_delete_fixture(
    kind: &str,
    bucket: &str,
    data_directory: &str,
    expected_rows: &[(i64, Option<&str>)],
    retained_data_manifests: usize,
) {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/tests/fixtures/delete-compaction")
        .join(kind);
    let metadata_bytes = fs::read(folder.join("metadata.json")).expect("fixture metadata");
    let mut metadata: serde_json::Value = serde_json::from_slice(&metadata_bytes).expect("Iceberg table metadata");
    let initial_id = metadata["current-snapshot-id"].as_i64().expect("initial snapshot ID");
    metadata["refs"]["before_compaction"] = serde_json::json!({"type": "tag", "snapshot-id": initial_id});
    let namespace = Namespace::parse("smoke").expect("namespace");
    let table = IdentifierSegment::parse("events").expect("table");
    let backend = TestCatalogObjectBackend::default();
    let store = ObjectTableCatalogStore::new(backend.clone());
    let current = default_table_metadata_file_path(&namespace, &table, "00001.metadata.json");
    let mut entry = test_table_entry(bucket, &namespace, &table, current.clone());
    entry.table_uuid = metadata["table-uuid"].as_str().expect("fixture UUID").to_string();
    entry.warehouse_location = metadata["location"].as_str().expect("fixture location").to_string();
    let prefix = table_warehouse_object_prefix(&entry).expect("warehouse prefix");
    entry.table_id = prefix
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .expect("table UUID prefix")
        .to_string();
    store
        .put_table_bucket(test_bucket_entry(bucket))
        .await
        .expect("create table bucket");
    store
        .create_namespace(test_namespace_entry(bucket, &namespace))
        .await
        .expect("create namespace");
    store.create_table(entry).await.expect("create test table");
    for item in fs::read_dir(folder).expect("fixture directory") {
        let item = item.expect("fixture file");
        let path = item.path();
        let directory = match path.extension().and_then(|s| s.to_str()) {
            Some("avro") => "metadata",
            Some("parquet") => data_directory,
            Some("json") => continue,
            extension => panic!("unexpected fixture file: {extension:?}"),
        };
        let name = item.file_name();
        let key = format!("{prefix}{directory}/{}", name.to_str().expect("UTF-8 fixture filename"));
        backend.seed_object(bucket, &key, fs::read(path).expect("fixture data")).await;
    }
    backend
        .seed_object(bucket, &current, serde_json::to_vec(&metadata).expect("metadata with initial tag"))
        .await;
    let original_snapshots = metadata["snapshots"].as_array().expect("original snapshots");
    let initial = original_snapshots
        .iter()
        .find(|snapshot| snapshot["snapshot-id"] == initial_id)
        .expect("current snapshot");
    let initial_list = initial["manifest-list"].as_str().expect("initial manifest list");
    let initial =
        decode_manifest_list_avro(&object_bytes(&backend, bucket, initial_list).await).expect("initial manifest list entries");
    let shared = initial
        .references
        .iter()
        .find(|r| r.content == Some(1))
        .expect("shared delete manifest");

    let mut config = TableCompactionPlanningConfig {
        target_file_size_bytes: 1024,
        small_file_threshold_bytes: 712,
        min_input_files: 2,
        max_rewrite_bytes_per_job: 64 * 1024,
    };
    let plan = store
        .plan_table_compaction(bucket, "smoke", "events", config.clone())
        .await
        .expect("native compaction plan");
    assert_eq!(plan.status, TableCompactionPlanningStatus::RewriteCandidates);
    assert_eq!(plan.rewrite_groups.len(), 1);
    let group = &plan.rewrite_groups[0];
    assert_eq!(group.input_file_locations.len(), 2);
    let delete_manifest =
        decode_manifest_avro(&object_bytes(&backend, bucket, &shared.manifest_path).await).expect("fixture delete manifest");
    assert_eq!(delete_manifest.references.len(), 1);
    let mut stored_bytes = object_bytes(&backend, bucket, &delete_manifest.references[0].location)
        .await
        .len();
    for location in &group.input_file_locations {
        stored_bytes += object_bytes(&backend, bucket, location).await.len();
    }
    assert_eq!(group.input_bytes, u64::try_from(stored_bytes).unwrap());

    config.max_rewrite_bytes_per_job = group.input_bytes - 1;
    let too_small = store
        .plan_table_compaction(bucket, "smoke", "events", config.clone())
        .await
        .expect("plan one byte below the combined input size");
    assert_eq!(too_small.status, TableCompactionPlanningStatus::NoCandidates);
    assert!(too_small.rewrite_groups.is_empty());

    config.max_rewrite_bytes_per_job = group.input_bytes;
    let report = store
        .commit_table_compaction(bucket, "smoke", "events", config)
        .await
        .expect("native compaction fits the data files and one shared delete");
    assert_eq!(report.status, TableCompactionPlanningStatus::Committed);
    assert_eq!(report.rewrite_groups.len(), 1);
    assert_eq!(report.rewrite_groups[0].input_file_locations, group.input_file_locations);
    assert_eq!(report.rewrite_groups[0].input_bytes, group.input_bytes);
    let output = report.rewrite_groups[0]
        .output_file_location
        .as_deref()
        .expect("new data file");
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(object_bytes(&backend, bucket, output).await))
        .expect("compacted Parquet header");
    let schema = reader.schema();
    assert_eq!(schema.fields().len(), 2, "each current field is present, even for an empty replacement");
    let expected_name = metadata["schemas"][0]["fields"][1]["name"].as_str().expect("string field");
    assert_eq!(schema.field(1).name(), expected_name);
    let rows = reader.build().expect("compacted Parquet reader");
    let mut values = Vec::new();
    for batch in rows {
        let batch = batch.expect("compacted Parquet row group");
        let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().expect("BIGINT id");
        let tags = batch.column(1);
        for i in 0..batch.num_rows() {
            values.push((
                ids.value(i),
                (!tags.is_null(i)).then(|| array_value_to_string(tags.as_ref(), i).expect("STRING tag")),
            ));
        }
    }
    values.sort();
    assert_eq!(
        values,
        expected_rows
            .iter()
            .map(|(id, value)| (*id, value.map(str::to_owned)))
            .collect::<Vec<_>>()
    );

    let committed = report.committed_metadata_location.as_deref().expect("compaction metadata");
    let after: serde_json::Value =
        serde_json::from_slice(&object_bytes(&backend, bucket, committed).await).expect("new metadata");
    let warehouse_metadata = format!("{}/metadata/", metadata["location"].as_str().expect("warehouse URI"));
    let snapshots = after["snapshots"].as_array().expect("snapshots");
    assert_eq!(&snapshots[..original_snapshots.len()], original_snapshots);
    assert_eq!(snapshots.len(), original_snapshots.len() + 1);
    for snapshot in original_snapshots {
        let location = snapshot["manifest-list"].as_str().expect("historical manifest list");
        let list =
            decode_manifest_list_avro(&object_bytes(&backend, bucket, location).await).expect("read historical manifest list");
        assert!(!list.references.is_empty());
    }
    let new_snapshot = snapshots.last().expect("new snapshot");
    let list = new_snapshot["manifest-list"].as_str().expect("new manifest list");
    assert!(
        list.starts_with(&warehouse_metadata),
        "Spark reads the list through S3 using warehouse access"
    );
    assert_eq!(new_snapshot["parent-snapshot-id"], initial_id);
    let tag_id = after["refs"]["before_compaction"]["snapshot-id"]
        .as_i64()
        .expect("preserved tag");
    assert_eq!(tag_id, initial_id);
    let tagged = snapshots
        .iter()
        .find(|s| s["snapshot-id"].as_i64() == Some(tag_id))
        .expect("tagged parent snapshot");
    let tagged_list = tagged["manifest-list"].as_str().expect("tagged manifest list");
    let old_graph = decode_manifest_list_avro(&object_bytes(&backend, bucket, tagged_list).await)
        .expect("read tagged snapshot after rewrite");
    assert_eq!(initial.references, old_graph.references);
    for manifest in old_graph.references {
        let entries = decode_manifest_avro(&object_bytes(&backend, bucket, &manifest.manifest_path).await)
            .expect("preserved historical manifest");
        for file in entries.references {
            assert!(
                !object_bytes(&backend, bucket, &file.location).await.is_empty(),
                "old data and delete files must remain readable"
            );
        }
    }
    let after = decode_manifest_list_avro(&object_bytes(&backend, bucket, list).await).expect("new manifest list entries");
    assert!(
        after
            .references
            .iter()
            .all(|manifest| manifest.manifest_path.starts_with(&warehouse_metadata)),
        "Spark needs warehouse access to every referenced manifest"
    );
    assert!(after.references.contains(shared), "the original delete manifest is preserved");
    assert_eq!(
        initial
            .references
            .iter()
            .filter(|r| r.content == Some(0) && after.references.contains(r))
            .count(),
        retained_data_manifests,
        "data manifests containing only untouched files stay in the new snapshot"
    );
}

#[tokio::test]
#[serial_test::serial(table_compaction)]
async fn table_compaction_applies_delete_files() {
    let expected = [(1, Some("duplicate")), (1, Some("duplicate")), (3, None), (4, Some("small"))];
    for kind in ["position", "equality"] {
        apply_delete_fixture(kind, BUCKET, "data", &expected, 1).await;
    }
}

#[tokio::test]
#[serial_test::serial(table_compaction)]
async fn table_compaction_applies_equality_delete_from_identity_partition() {
    apply_delete_fixture("identity", "icebergidentity2895", "data/region=us", &[], 0).await;
}

#[tokio::test]
#[serial_test::serial(table_compaction)]
async fn compaction_rejects_delete_manifest_descriptor_with_only_data_entries() {
    let backend = TestCatalogObjectBackend::default();
    let store = ObjectTableCatalogStore::new(backend.clone());
    let SmallFileCompaction { current, config, .. } = seed_small_file_compaction(&store, BUCKET).await;
    let before = store
        .plan_table_compaction(BUCKET, "sales", "orders", config.clone())
        .await
        .expect("original data-only plan");
    assert_eq!(before.status, TableCompactionPlanningStatus::RewriteCandidates);

    let directory = current.rsplit_once('/').expect("metadata directory").0;
    let manifest = format!("{directory}/manifest-20.avro");
    let length = object_bytes(&backend, BUCKET, &manifest).await.len();
    let mislabeled = manifest_list_avro_bytes_with_spec_and_content(&[(&manifest, length)], 0, 1);
    backend
        .seed_object(BUCKET, &format!("{directory}/snap-20.avro"), mislabeled)
        .await;

    let plan_error = store
        .plan_table_compaction(BUCKET, "sales", "orders", config.clone())
        .await
        .expect_err("missing v2 Avro header");
    assert!(plan_error.to_string().contains("requires an Iceberg v2 Avro header"));

    // A valid v2 list with a bad manifest length must report the original
    // inventory error and read the manifest only once per request.
    let fixture = include_bytes!(
        "fixtures/delete-compaction/position/snap-2610063124667944872-1-22e4decc-5f47-47f8-80f4-4bcadb30c0f1.avro"
    );
    let mut reader = apache_avro::Reader::new(fixture.as_slice()).expect("Spark manifest list");
    let schema = reader.writer_schema().clone();
    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).expect("writer");
    writer.add_user_metadata("format-version".into(), b"2").expect("v2 header");
    let mut descriptor = reader.next().expect("descriptor").expect("decoded descriptor");
    let apache_avro::types::Value::Record(fields) = &mut descriptor else {
        panic!("expected Avro record")
    };
    for (name, value) in fields {
        use apache_avro::types::Value;
        match name.as_str() {
            "manifest_path" => *value = Value::String(table_object_s3_location(BUCKET, &manifest)),
            "manifest_length" => *value = Value::Long(i64::try_from(length + 1).unwrap()),
            "content" => *value = Value::Int(1),
            _ => {}
        }
    }
    writer.append_value(descriptor).expect("append descriptor");
    backend
        .seed_object(BUCKET, &format!("{directory}/snap-20.avro"), writer.into_inner().unwrap())
        .await;
    let object = (BUCKET.to_owned(), manifest);
    let reads_before = backend.state.lock().await.read_attempts[&object];
    let plan_error = store
        .plan_table_compaction(BUCKET, "sales", "orders", config.clone())
        .await
        .expect_err("bad manifest length");
    assert!(
        plan_error
            .to_string()
            .contains("manifest length does not match manifest list"),
        "{plan_error}"
    );
    assert_eq!(backend.state.lock().await.read_attempts[&object], reads_before + 1);
    let commit_error = store
        .commit_table_compaction(BUCKET, "sales", "orders", config)
        .await
        .expect_err("bad manifest length");
    assert!(
        commit_error
            .to_string()
            .contains("manifest length does not match manifest list"),
        "{commit_error}"
    );
    assert_eq!(backend.state.lock().await.read_attempts[&object], reads_before + 2);
    let entry = store
        .load_table(BUCKET, "sales", "orders")
        .await
        .expect("read catalog pointer")
        .expect("table exists");
    assert_eq!(entry.metadata_location, current);
}
