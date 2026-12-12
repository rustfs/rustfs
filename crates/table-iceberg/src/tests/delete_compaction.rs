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

async fn object_bytes(backend: &TestCatalogObjectBackend, location: &str) -> Vec<u8> {
    let key = table_catalog_object_key_from_location(BUCKET, location).expect("fixture location must be in the table bucket");
    backend
        .read_object(BUCKET, &key)
        .await
        .expect("reading test object")
        .expect("test object exists")
        .data
}

async fn apply_delete_fixture(kind: &str) {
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
    let mut entry = test_table_entry(BUCKET, &namespace, &table, current.clone());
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
        .put_table_bucket(test_bucket_entry(BUCKET))
        .await
        .expect("create table bucket");
    store
        .create_namespace(test_namespace_entry(BUCKET, &namespace))
        .await
        .expect("create namespace");
    store.create_table(entry).await.expect("create test table");
    for item in fs::read_dir(folder).expect("fixture directory") {
        let item = item.expect("fixture file");
        let path = item.path();
        let directory = match path.extension().and_then(|s| s.to_str()) {
            Some("avro") => "metadata",
            Some("parquet") => "data",
            Some("json") => continue,
            extension => panic!("unexpected fixture file: {extension:?}"),
        };
        let name = item.file_name();
        let key = format!("{prefix}{directory}/{}", name.to_str().expect("UTF-8 fixture filename"));
        backend.seed_object(BUCKET, &key, fs::read(path).expect("fixture data")).await;
    }
    backend
        .seed_object(BUCKET, &current, serde_json::to_vec(&metadata).expect("metadata with initial tag"))
        .await;
    let initial_list = metadata["snapshots"][0]["manifest-list"]
        .as_str()
        .expect("initial manifest list");
    let initial = decode_manifest_list_avro(&object_bytes(&backend, initial_list).await).expect("initial manifest list entries");
    let shared = initial
        .references
        .iter()
        .find(|r| r.content == Some(1))
        .expect("shared delete manifest");

    let report = store
        .commit_table_compaction(
            BUCKET,
            "smoke",
            "events",
            TableCompactionPlanningConfig {
                target_file_size_bytes: 2136,
                small_file_threshold_bytes: 712,
                min_input_files: 2,
                max_rewrite_bytes_per_job: 64 * 1024,
            },
        )
        .await
        .expect("native compaction should apply the shared delete");
    assert_eq!(report.status, TableCompactionPlanningStatus::Committed);
    assert_eq!(report.rewrite_groups.len(), 1);
    assert_eq!(report.rewrite_groups[0].input_file_locations.len(), 2);
    let output = report.rewrite_groups[0]
        .output_file_location
        .as_deref()
        .expect("new data file");
    let rows = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(object_bytes(&backend, output).await))
        .expect("compacted Parquet header")
        .build()
        .expect("compacted Parquet reader");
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
        vec![
            (1, Some("duplicate".to_string())),
            (1, Some("duplicate".to_string())),
            (3, None),
            (4, Some("small".to_string()))
        ]
    );

    let committed = report.committed_metadata_location.as_deref().expect("compaction metadata");
    let after: serde_json::Value = serde_json::from_slice(&object_bytes(&backend, committed).await).expect("new metadata");
    let warehouse_metadata = format!("{}/metadata/", metadata["location"].as_str().expect("warehouse URI"));
    let snapshots = after["snapshots"].as_array().expect("snapshots");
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
    let old_graph =
        decode_manifest_list_avro(&object_bytes(&backend, tagged_list).await).expect("read tagged snapshot after rewrite");
    assert_eq!(initial.references, old_graph.references);
    for manifest in old_graph.references {
        let entries =
            decode_manifest_avro(&object_bytes(&backend, &manifest.manifest_path).await).expect("preserved historical manifest");
        for file in entries.references {
            assert!(
                !object_bytes(&backend, &file.location).await.is_empty(),
                "old data and delete files must remain readable"
            );
        }
    }
    let after = decode_manifest_list_avro(&object_bytes(&backend, list).await).expect("new manifest list entries");
    assert!(
        after
            .references
            .iter()
            .all(|manifest| manifest.manifest_path.starts_with(&warehouse_metadata)),
        "Spark needs warehouse access to every referenced manifest"
    );
    assert!(after.references.contains(shared), "the large data file still uses this delete manifest");
    assert_eq!(
        initial
            .references
            .iter()
            .filter(|r| r.content == Some(0) && after.references.contains(r))
            .count(),
        1,
        "one original data manifest must remain"
    );
}

#[tokio::test]
async fn table_compaction_applies_delete_files() {
    apply_delete_fixture("position").await;
    apply_delete_fixture("equality").await;
}

#[tokio::test]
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
    let length = object_bytes(&backend, &manifest).await.len();
    let mislabeled = manifest_list_avro_bytes_with_spec_and_content(&[(&manifest, length)], 0, 1);
    backend
        .seed_object(BUCKET, &format!("{directory}/snap-20.avro"), mislabeled)
        .await;

    let plan = store
        .plan_table_compaction(BUCKET, "sales", "orders", config.clone())
        .await
        .expect("inspection of conflicting descriptor");
    assert_eq!(plan.status, TableCompactionPlanningStatus::ManualReviewRequired);
    assert_eq!(plan.rewrite_group_count, 0);
    assert!(
        store
            .commit_table_compaction(BUCKET, "sales", "orders", config)
            .await
            .is_err()
    );
    let entry = store
        .load_table(BUCKET, "sales", "orders")
        .await
        .expect("read catalog pointer")
        .expect("table exists");
    assert_eq!(entry.metadata_location, current);
}
