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
use crate::table_catalog::test_support::{
    manifest_avro_bytes_with_entry_sequences, manifest_list_avro_entries_with_min_sequences,
};
use serde_json::{Value, json};

struct Table {
    store: TestTableCatalogStore,
    backend: TestTableCatalogObjectBackend,
    namespace: crate::table_catalog::Namespace,
    location: String,
    uuid: String,
}

impl Table {
    async fn empty() -> Self {
        let store = TestTableCatalogStore::default();
        let backend = TestTableCatalogObjectBackend::content_addressed();
        let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
        let created = create_standard_events_table(&store, &backend, &namespace).await;
        Self {
            location: created.metadata["location"].as_str().unwrap().to_owned(),
            uuid: created.metadata["table-uuid"].as_str().unwrap().to_owned(),
            store,
            backend,
            namespace,
        }
    }

    async fn populated() -> Self {
        let table = Self::empty().await;
        for name in ["a", "b"] {
            seed_test_manifest(&table.backend, "warehouse", &table.manifest(name), &[(&table.data(name), 0, 1, 10, 1)]).await;
        }
        let list = table
            .list("initial", &[(&table.manifest("a"), 1, 10), (&table.manifest("b"), 1, 10)])
            .await;
        table
            .commit(json!({"updates": [snapshot("append", 10, 1, None, &list), branch("main", 10), branch("audit", 10)]}))
            .await
            .unwrap();
        table
    }

    fn data(&self, name: &str) -> String {
        format!("{}/data/{name}.parquet", self.location)
    }

    fn manifest(&self, name: &str) -> String {
        format!("{}/metadata/manifest-{name}.avro", self.location)
    }

    async fn list(&self, name: &str, entries: &[(&str, i64, i64)]) -> String {
        let location = format!("{}/metadata/snap-{name}.avro", self.location);
        seed_test_manifest_list_entries(&self.backend, "warehouse", &location, entries).await;
        location
    }

    async fn rewritten_list(&self, name: &str, bytes: Vec<u8>) -> String {
        let manifest = self.manifest(name);
        let list = format!("{}/metadata/snap-{name}.avro", self.location);
        let list_bytes = manifest_list_avro_entries_with_min_sequences(&[(&manifest, bytes.len(), 0, 0, 2, 1, 11)]);
        self.backend
            .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &manifest), bytes)
            .await;
        self.backend
            .put_bytes("warehouse", &test_snapshot_object_key("warehouse", &list), list_bytes)
            .await;
        list
    }

    async fn commit(&self, request: Value) -> S3Result<RestCommitTableResponse> {
        commit_table_response(
            &self.store,
            &trusted_table_commit_backend(&self.backend),
            "warehouse",
            &self.namespace,
            "events",
            serde_json::from_value(request).unwrap(),
        )
        .await
    }

    async fn entry(&self) -> crate::table_catalog::TableEntry {
        self.store
            .load_table("warehouse", "analytics", "events")
            .await
            .unwrap()
            .unwrap()
    }

    async fn reject(&self, updates: Value, message: &str) {
        let before = self.entry().await;
        let error = self
            .commit(json!({"updates": updates}))
            .await
            .expect_err("commit should fail");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(error.message(), Some(message));
        let after = self.entry().await;
        assert_eq!(after.metadata_location, before.metadata_location);
        assert_eq!(after.version_token, before.version_token);
        assert_eq!(after.generation, before.generation);
    }
}

fn snapshot(operation: &str, id: i64, sequence: i64, parent: Option<i64>, list: &str) -> Value {
    let mut snapshot = json!({
        "snapshot-id": id,
        "sequence-number": sequence,
        "timestamp-ms": 1000 * sequence,
        "manifest-list": list,
        "summary": {"operation": operation}
    });
    if let Some(parent) = parent {
        snapshot["parent-snapshot-id"] = parent.into();
    }
    json!({"action": "add-snapshot", "snapshot": snapshot})
}

fn branch(name: &str, id: i64) -> Value {
    json!({"action": "set-snapshot-ref", "ref-name": name, "type": "branch", "snapshot-id": id})
}

fn tag(name: &str, id: i64) -> Value {
    json!({"action": "set-snapshot-ref", "ref-name": name, "type": "tag", "snapshot-id": id})
}

#[tokio::test]
async fn append_and_noop_snapshots_preserve_all_parent_files() {
    let table = Table::populated().await;
    let empty = table.list("empty", &[]).await;
    let a = table.manifest("a");
    let partial = table.list("partial", &[(&a, 1, 10)]).await;
    for (op, message) in [
        ("overwrite", "no-op snapshot must preserve the parent snapshot's live files"),
        ("delete", "no-op snapshot must preserve the parent snapshot's live files"),
        ("append", "append snapshot must preserve the parent snapshot's live files"),
    ] {
        for list in [&empty, &partial] {
            table.reject(json!([snapshot(op, 11, 2, Some(10), list)]), message).await;
        }
    }

    let added = table.manifest("added");
    seed_test_manifest(&table.backend, "warehouse", &added, &[(&table.data("new"), 0, 1, 11, 2)]).await;
    let list = table.list("partial-append", &[(&a, 1, 10), (&added, 2, 11)]).await;
    table
        .reject(
            json!([snapshot("append", 11, 2, Some(10), &list)]),
            "append snapshot must preserve the parent snapshot's live files",
        )
        .await;
}

#[tokio::test]
async fn rewritten_existing_files_match_the_parent_identity() {
    let table = Table::populated().await;
    let (file_a, file_b) = (table.data("a"), table.data("b"));
    let bad_sequence = table
        .rewritten_list(
            "sequence",
            manifest_avro_bytes_with_entry_sequences(&[
                (&file_a, 0, 0, 10, Some(2), Some(1)),
                (&file_b, 0, 0, 10, Some(1), Some(1)),
            ]),
        )
        .await;
    for operation in ["overwrite", "delete", "append"] {
        let message = if operation == "append" {
            "append snapshot must preserve the parent snapshot's live files"
        } else {
            "no-op snapshot must preserve the parent snapshot's live files"
        };
        table
            .reject(json!([snapshot(operation, 11, 2, Some(10), &bad_sequence)]), message)
            .await;
    }

    let (absent, added) = (table.data("absent"), table.data("added"));
    seed_test_manifest_data_files(&table.backend, "warehouse", &[(&absent, 0, 1, 11, 2), (&added, 0, 1, 11, 2)]).await;
    let bad_existing = table
        .rewritten_list(
            "unknown",
            manifest_avro_bytes_with_entry_sequences(&[
                (&absent, 0, 0, 10, Some(1), Some(1)),
                (&file_b, 0, 2, 11, Some(1), Some(1)),
                (&added, 0, 1, 11, Some(2), Some(2)),
            ]),
        )
        .await;
    for operation in ["overwrite", "delete", "replace"] {
        table
            .reject(
                json!([snapshot(operation, 11, 2, Some(10), &bad_existing)]),
                "snapshot existing entries must match the parent snapshot's live files",
            )
            .await;
    }
}

#[tokio::test]
async fn delete_and_replace_reject_data_additions_without_deletions() {
    let table = Table::populated().await;
    let added = table.manifest("added");
    seed_test_manifest(&table.backend, "warehouse", &added, &[(&table.data("new"), 0, 1, 11, 2)]).await;
    let list = table
        .list("added", &[(&table.manifest("a"), 1, 10), (&table.manifest("b"), 1, 10), (&added, 2, 11)])
        .await;
    for operation in ["delete", "replace"] {
        table
            .reject(
                json!([snapshot(operation, 11, 2, Some(10), &list)]),
                "row-level snapshot operation requires deleted data files or added delete files",
            )
            .await;
    }
}

#[tokio::test]
async fn root_snapshots_preserve_existing_branch_history() {
    let message = "row-level snapshot operation requires a parent snapshot";
    let table = Table::empty().await;
    let first = table.list("first", &[]).await;
    table
        .reject(json!([snapshot("replace", 10, 1, None, &first), branch("main", 10)]), message)
        .await;
    let table = Table::populated().await;
    let list = table.list("empty", &[]).await;
    let root = snapshot("overwrite", 11, 2, None, &list);
    let child = snapshot("append", 12, 3, Some(11), &list);
    for updates in [
        json!([root, branch("main", 11)]),
        json!([snapshot("delete", 11, 2, None, &list), branch("main", 11)]),
        json!([snapshot("replace", 11, 2, None, &list), branch("main", 11)]),
        json!([root, branch("audit", 11)]),
        json!([root, tag("tag", 11)]),
        json!([root]),
        json!([{"action": "remove-snapshot-ref", "ref-name": "audit"}, root, branch("audit", 11)]),
        json!([{"action": "remove-snapshots", "snapshot-ids": [10]}, root, branch("main", 11)]),
        json!([root, branch("new", 11), tag("audit", 11)]),
        json!([root, branch("new", 11), branch("main", 11)]),
        json!([root, branch("new", 11), child, branch("main", 12)]),
    ] {
        table.reject(updates, message).await;
    }
}

#[tokio::test]
async fn temporary_branch_cannot_publish_a_root_on_a_populated_table() {
    let message = "row-level snapshot operation requires a parent snapshot";
    let table = Table::populated().await;
    let list = table.list("empty", &[]).await;
    let root = snapshot("overwrite", 11, 2, None, &list);
    for updates in [
        json!([root, branch("temporary", 11), {"action": "remove-snapshot-ref", "ref-name": "temporary"}]),
        json!([root, branch("temporary", 11), branch("temporary", 10)]),
    ] {
        table.reject(updates, message).await;
    }
}

#[tokio::test]
async fn tags_can_reference_a_root_and_its_descendant_in_the_branch_commit() {
    let table = Table::populated().await;
    let list = table.list("empty", &[]).await;
    let committed = table
        .commit(json!({"updates": [
            snapshot("overwrite", 11, 2, None, &list),
            tag("initial", 11),
            snapshot("append", 12, 3, Some(11), &list),
            branch("feature", 12),
            tag("release", 12),
            tag("previous", 10),
        ]}))
        .await
        .unwrap();
    let refs = &committed.metadata["refs"];
    for (name, kind, id) in [
        ("initial", "tag", 11),
        ("release", "tag", 12),
        ("feature", "branch", 12),
        ("previous", "tag", 10),
        ("main", "branch", 10),
        ("audit", "branch", 10),
    ] {
        assert_eq!(refs[name]["type"], kind);
        assert_eq!(refs[name]["snapshot-id"], id);
    }
    assert_eq!(committed.metadata["current-snapshot-id"], 10);
}

#[tokio::test]
async fn a_tagged_root_requires_a_branch_for_its_own_history() {
    let table = Table::empty().await;
    let list = table.list("empty", &[]).await;
    let root = snapshot("delete", 10, 1, None, &list);
    let message = "row-level snapshot operation requires a parent snapshot";
    for updates in [
        json!([root, tag("release", 10)]),
        json!([
            root,
            branch("temporary", 10),
            tag("release", 10),
            {"action": "remove-snapshot-ref", "ref-name": "temporary"}
        ]),
        json!([
            root,
            tag("release", 10),
            snapshot("overwrite", 11, 2, None, &list),
            branch("main", 11)
        ]),
    ] {
        table.reject(updates, message).await;
    }
    let committed = table
        .commit(json!({"updates": [root, branch("main", 10), tag("release", 10)]}))
        .await
        .unwrap();
    assert_eq!(committed.metadata["current-snapshot-id"], 10);
    assert_eq!(committed.metadata["refs"]["release"]["snapshot-id"], 10);
}

#[tokio::test]
async fn table_replacement_can_publish_a_root_overwrite() {
    let table = Table::populated().await;
    let added = table.manifest("replacement");
    let file = table.data("replacement");
    seed_test_manifest(&table.backend, "warehouse", &added, &[(&file, 0, 1, 11, 2)]).await;
    let list = table.list("replacement", &[(&added, 2, 11)]).await;
    let updates = json!([
        {"action": "remove-snapshot-ref", "ref-name": "main"},
        snapshot("overwrite", 11, 2, None, &list),
        branch("main", 11),
    ]);
    let before = table.entry().await;
    let stale = table
        .commit(json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 9}],
            "updates": updates
        }))
        .await
        .unwrap_err();
    assert_eq!(stale.status_code(), Some(StatusCode::CONFLICT));
    assert_eq!(table.entry().await.metadata_location, before.metadata_location);

    // Iceberg replacement transactions assert the table UUID and may omit a ref requirement.
    let response = table
        .commit(json!({
            "requirements": [{"type": "assert-table-uuid", "uuid": table.uuid}],
            "updates": updates
        }))
        .await
        .unwrap();
    assert_eq!(response.metadata["current-snapshot-id"], 11);
    assert_eq!(response.metadata["refs"]["audit"]["snapshot-id"], 10);
    let live = load_snapshot_live_files(&table.backend, "warehouse", &table.entry().await, &response.metadata, Some(11))
        .await
        .unwrap();
    assert_eq!(live.data_files.len(), 1);
    assert!(live.data_files.contains_key(&file));

    let empty_list = table.list("empty-replacement", &[]).await;
    let empty = table
        .commit(json!({
            "requirements": [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 11}],
            "updates": [
                {"action": "remove-snapshot-ref", "ref-name": "main"},
                snapshot("overwrite", 12, 3, None, &empty_list),
                branch("main", 12),
            ]
        }))
        .await
        .unwrap();
    assert_eq!(empty.metadata["current-snapshot-id"], 12);
    assert_eq!(empty.metadata["refs"]["audit"]["snapshot-id"], 10);
}

#[tokio::test]
async fn empty_inline_manifests_are_valid_only_on_v1_tables() {
    let table = Table::empty().await;
    create_table_response(
        &table.store,
        &trusted_table_commit_backend(&table.backend),
        "warehouse",
        &table.namespace,
        serde_json::from_value(json!({
            "name": "legacy",
            "properties": {"format-version": "1"},
            "schema": {"type": "struct", "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}
        }))
        .unwrap(),
        true,
    )
    .await
    .unwrap();

    let mut update = json!({
        "action": "add-snapshot",
        "snapshot": {"snapshot-id": 10, "timestamp-ms": 1000, "manifests": [], "summary": {"operation": "overwrite"}}
    });
    let committed = commit_table_response(
        &table.store,
        &trusted_table_commit_backend(&table.backend),
        "warehouse",
        &table.namespace,
        "legacy",
        serde_json::from_value(json!({"updates": [update, branch("main", 10)]})).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(committed.metadata["current-snapshot-id"], 10);
    assert_eq!(committed.metadata["snapshots"][0]["manifests"], json!([]));
    update["snapshot"]["sequence-number"] = 1.into();
    table
        .reject(json!([update, branch("main", 10)]), "Iceberg v2 snapshots require manifest-list")
        .await;
}
