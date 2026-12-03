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
use serde_json::{Value, json};

const DETACHED_HISTORY: &str = "cannot publish a snapshot history without a surviving branch";
const EXISTING_BRANCH: &str = "cannot publish a new snapshot history over an existing branch";

struct Table {
    store: TestTableCatalogStore,
    backend: TestTableCatalogObjectBackend,
    namespace: crate::table_catalog::Namespace,
    location: String,
}

impl Table {
    async fn empty() -> Self {
        let store = TestTableCatalogStore::default();
        let backend = TestTableCatalogObjectBackend::content_addressed();
        let namespace = crate::table_catalog::Namespace::parse("analytics").unwrap();
        let created = create_standard_events_table(&store, &backend, &namespace).await;
        Self {
            location: created.metadata["location"].as_str().unwrap().to_owned(),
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
        let metadata = read_persisted_table_metadata_for_entry(&self.backend, &after, &after.metadata_location, true)
            .await
            .unwrap();
        assert_eq!(metadata["current-snapshot-id"], 10);
        assert_eq!(metadata["refs"]["main"]["snapshot-id"], 10);
        assert_eq!(metadata["refs"]["audit"]["snapshot-id"], 10);
        assert!(metadata["refs"].get("temporary").is_none());
        let live = load_snapshot_live_files(&self.backend, "warehouse", &after, &metadata, Some(10))
            .await
            .unwrap();
        assert!(live.data_files.contains_key(&self.data("a")));
        assert!(live.data_files.contains_key(&self.data("b")));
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

fn remove_ref(name: &str) -> Value {
    json!({"action": "remove-snapshot-ref", "ref-name": name})
}

#[tokio::test]
async fn temporary_branch_cannot_publish_a_root_on_a_populated_table() {
    let table = Table::populated().await;
    let list = table.list("empty", &[]).await;
    let root = snapshot("overwrite", 11, 2, None, &list);
    let child = snapshot("append", 12, 3, Some(11), &list);
    table
        .reject(json!([root, branch("temporary", 11), remove_ref("temporary")]), DETACHED_HISTORY)
        .await;
    table
        .reject(json!([root, branch("temporary", 11), branch("temporary", 10)]), EXISTING_BRANCH)
        .await;
    table
        .reject(json!([root, child, branch("temporary", 12), remove_ref("temporary")]), DETACHED_HISTORY)
        .await;

    // The same root may be staged with no ref, or published on a branch that survives.
    let staged = table.commit(json!({"updates": [root]})).await.unwrap();
    assert_eq!(staged.metadata["current-snapshot-id"], 10);
    assert!(staged.metadata["refs"].get("temporary").is_none());
    assert_eq!(staged.metadata["refs"]["main"]["snapshot-id"], 10);
    let published = table
        .commit(json!({"updates": [
            snapshot("overwrite", 13, 3, None, &list),
            tag("initial", 13),
            snapshot("append", 14, 4, Some(13), &list),
            branch("feature", 14),
            tag("release", 14),
            branch("temporary", 13),
            remove_ref("temporary"),
        ]}))
        .await
        .unwrap();
    assert_eq!(published.metadata["current-snapshot-id"], 10);
    assert_eq!(published.metadata["refs"]["feature"]["snapshot-id"], 14);
    assert_eq!(published.metadata["refs"]["initial"]["snapshot-id"], 13);
    assert_eq!(published.metadata["refs"]["release"]["snapshot-id"], 14);
    assert_eq!(published.metadata["refs"]["main"]["snapshot-id"], 10);
    assert_eq!(published.metadata["refs"]["audit"]["snapshot-id"], 10);
}

#[tokio::test]
async fn a_tagged_root_requires_a_branch_for_its_own_history() {
    let table = Table::empty().await;
    let list = table.list("empty", &[]).await;
    let root = snapshot("delete", 10, 1, None, &list);
    for updates in [
        json!([root, tag("release", 10)]),
        json!([root, branch("temporary", 10), tag("release", 10), remove_ref("temporary")]),
        json!([
            root,
            tag("release", 10),
            snapshot("overwrite", 11, 2, None, &list),
            branch("main", 11)
        ]),
    ] {
        let before = table.entry().await;
        let error = table
            .commit(json!({"updates": updates}))
            .await
            .expect_err("commit should fail");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(error.message(), Some(DETACHED_HISTORY));
        let after = table.entry().await;
        assert_eq!(after.metadata_location, before.metadata_location);
        assert_eq!(after.version_token, before.version_token);
        assert_eq!(after.generation, before.generation);
    }
    let committed = table
        .commit(json!({"updates": [root, branch("main", 10), tag("release", 10)]}))
        .await
        .unwrap();
    assert_eq!(committed.metadata["current-snapshot-id"], 10);
    assert_eq!(committed.metadata["refs"]["release"]["snapshot-id"], 10);
    assert_eq!(committed.metadata["refs"]["main"]["snapshot-id"], 10);
}

#[tokio::test]
async fn empty_inline_manifests_are_rejected_on_v2_tables() {
    let table = Table::empty().await;
    let before = table.entry().await;
    let error = table
        .commit(json!({"updates": [
            {
                "action": "add-snapshot",
                "snapshot": {
                    "snapshot-id": 10,
                    "sequence-number": 1,
                    "timestamp-ms": 1000,
                    "manifests": [],
                    "summary": {"operation": "overwrite"}
                }
            },
            branch("main", 10)
        ]}))
        .await
        .expect_err("v2 empty inline manifests should fail");
    assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
    assert_eq!(error.message(), Some("Iceberg v2 snapshots require manifest-list"));
    let after = table.entry().await;
    assert_eq!(after.metadata_location, before.metadata_location);
    assert_eq!(after.generation, before.generation);
}
