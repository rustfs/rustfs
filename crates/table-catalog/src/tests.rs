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

use super::identifier::validate_object_mutation;
use super::test_support::TestCatalogObjectBackend;
pub(crate) use super::test_support::{test_bucket_entry, test_namespace_entry, test_table_entry};
use super::*;
use std::assert_matches;
use std::sync::Arc;

#[path = "tests/prepared_commit.rs"]
pub(crate) mod prepared_commit;
#[path = "tests/vector_index_list_prefix.rs"]
mod vector_index_list_prefix;

#[test]
fn table_data_plane_index_miss_scan_rejects_catalogs_above_its_object_limit() {
    let objects = vec![
        "catalog/table-1/table-entry.json".to_string(),
        "catalog/namespace.json".to_string(),
        "catalog/table-2/table-entry.json".to_string(),
    ];

    // Only table entries count toward the limit; the namespace object is free.
    assert_eq!(
        bounded_table_entry_objects_for_data_plane_scan(objects.clone(), false, 2).unwrap(),
        vec![
            "catalog/table-1/table-entry.json".to_string(),
            "catalog/table-2/table-entry.json".to_string(),
        ]
    );
    assert_matches!(
        bounded_table_entry_objects_for_data_plane_scan(objects, false, 1),
        Err(TableCatalogStoreError::Unavailable(message)) if message.contains("1-catalog-object safety limit")
    );
    assert_matches!(
        bounded_table_entry_objects_for_data_plane_scan(vec!["catalog/table-entry.json".to_string()], true, 1),
        Err(TableCatalogStoreError::Unavailable(message)) if message.contains("1-catalog-object safety limit")
    );
}

#[test]
fn catalog_lock_authority_failures_are_typed_as_unavailable() {
    for error in [
        rustfs_lock::LockError::timeout("table-publication", StdDuration::from_secs(5)),
        rustfs_lock::LockError::Network {
            message: "peer unavailable".to_string(),
            source: Box::new(std::io::Error::other("peer unavailable")),
        },
        rustfs_lock::LockError::AlreadyLocked {
            resource: "table-publication".to_string(),
            owner: "another-node".to_string(),
        },
        rustfs_lock::LockError::InsufficientNodes {
            required: 3,
            available: 1,
        },
        rustfs_lock::LockError::QuorumNotReached {
            required: 3,
            achieved: 1,
        },
        rustfs_lock::LockError::QueueFull {
            message: "lock queue is full".to_string(),
        },
    ] {
        assert_matches!(
            super::store::catalog_lock_acquisition_error("acquire catalog table lock", error),
            TableCatalogStoreError::LockUnavailable { .. }
        );
    }

    assert_matches!(
        super::store::catalog_lock_acquisition_error(
            "acquire catalog table lock",
            rustfs_lock::LockError::configuration("invalid lock configuration"),
        ),
        TableCatalogStoreError::Internal(_)
    );
}

#[test]
fn catalog_storage_quorum_failures_are_typed_as_unavailable() {
    for error in [
        StorageError::ErasureReadQuorum,
        StorageError::ErasureWriteQuorum,
        StorageError::InsufficientReadQuorum(".rustfs.sys".to_string(), "snapshot.json".to_string()),
        StorageError::InsufficientWriteQuorum(".rustfs.sys".to_string(), "snapshot.json".to_string()),
        StorageError::NamespaceLockQuorumUnavailable {
            mode: "read",
            bucket: ".rustfs.sys".to_string(),
            object: "s3tables/catalog/catalog-state/snapshot.json".to_string(),
            required: 2,
            achieved: 0,
        },
    ] {
        assert_matches!(
            storage_error_to_catalog("stat catalog object", error),
            TableCatalogStoreError::Unavailable(_)
        );
    }

    assert_matches!(
        storage_error_to_catalog("stat catalog object", StorageError::FileCorrupt),
        TableCatalogStoreError::Internal(_)
    );
}

#[test]
fn catalog_storage_retryable_lock_failures_are_typed_as_unavailable() {
    for error in [
        rustfs_lock::LockError::timeout("catalog", StdDuration::from_secs(5)),
        rustfs_lock::LockError::network("peer unavailable", std::io::Error::other("peer unavailable")),
        rustfs_lock::LockError::already_locked("catalog", "another-node"),
        rustfs_lock::LockError::InsufficientNodes {
            required: 3,
            available: 1,
        },
        rustfs_lock::LockError::QuorumNotReached {
            required: 3,
            achieved: 1,
        },
        rustfs_lock::LockError::QueueFull {
            message: "lock queue is full".to_string(),
        },
    ] {
        assert_matches!(
            storage_error_to_catalog("stat catalog object", StorageError::Lock(error)),
            TableCatalogStoreError::LockUnavailable { .. }
        );
    }

    for error in [
        rustfs_lock::LockError::internal("lock backend failure"),
        rustfs_lock::LockError::configuration("invalid lock configuration"),
        rustfs_lock::LockError::resource_not_found("catalog"),
    ] {
        assert_matches!(
            storage_error_to_catalog("stat catalog object", StorageError::Lock(error)),
            TableCatalogStoreError::Internal(_)
        );
    }
}

#[test]
fn reserved_table_object_key_matches_exact_prefix_and_children_only() {
    assert!(is_reserved_table_object_key(".rustfs-table"));
    assert!(is_reserved_table_object_key(".rustfs-table/"));
    assert!(is_reserved_table_object_key(".rustfs-table/metadata/current.json"));
    assert!(is_reserved_table_object_key("/.rustfs-table"));
    assert!(is_reserved_table_object_key("//.rustfs-table/"));
    assert!(is_reserved_table_object_key("/.rustfs-table/metadata/current.json"));

    assert!(!is_reserved_table_object_key(""));
    assert!(!is_reserved_table_object_key("/"));
    assert!(!is_reserved_table_object_key(".rustfs-table-other"));
    assert!(!is_reserved_table_object_key("/.rustfs-table-other"));
    assert!(!is_reserved_table_object_key("prefix/.rustfs-table/object"));
    assert!(!is_reserved_table_object_key("/prefix/.rustfs-table/object"));
    assert!(!is_reserved_table_object_key("user/.rustfs-table"));
}

#[test]
fn object_mutation_guard_only_blocks_reserved_prefix_for_table_buckets() {
    assert!(validate_object_mutation(false, ".rustfs-table/current.json").is_ok());
    assert_eq!(
        validate_object_mutation(true, ".rustfs-table/current.json").unwrap_err(),
        TableObjectMutationError::ReservedCatalogObject
    );
    assert!(validate_object_mutation(true, ".rustfs-table-other/current.json").is_ok());
}

#[test]
fn object_mutation_guard_blocks_bucket_publication_lock_key_in_every_bucket() {
    let publication_lock = default_table_bucket_publication_lock_path();

    for table_bucket_enabled in [false, true] {
        assert_eq!(
            validate_object_mutation(table_bucket_enabled, &publication_lock)
                .expect_err("publication lock key must be rejected on every bucket"),
            TableObjectMutationError::ReservedCatalogObject
        );
        assert_eq!(
            validate_object_mutation(table_bucket_enabled, &format!("/{publication_lock}"))
                .expect_err("leading-slash publication lock key alias must be rejected on every bucket"),
            TableObjectMutationError::ReservedCatalogObject
        );
    }

    assert_eq!(
        validate_object_mutation(true, "/.rustfs-table/current.json")
            .expect_err("leading-slash reserved table prefix alias must be rejected on table buckets"),
        TableObjectMutationError::ReservedCatalogObject
    );

    // Neighboring keys and ordinary keys remain writable on non-table buckets.
    assert!(validate_object_mutation(false, &format!("{publication_lock}.bak")).is_ok());
    assert!(validate_object_mutation(false, &format!("prefix/{publication_lock}")).is_ok());
    assert!(validate_object_mutation(false, "ordinary/object.txt").is_ok());
}

#[tokio::test]
#[serial_test::serial]
async fn bucket_object_mutation_guard_rejects_publication_lock_key_on_non_table_bucket() {
    let env = prepared_commit::shared_native_vector_ecstore_env().await;
    env.make_bucket("ordinary-bucket", false).await;

    // Confirm bucket metadata resolves with table_bucket_enabled == false (not fail-closed).
    assert!(
        validate_bucket_object_mutation("ordinary-bucket", ".rustfs-table/current.json")
            .await
            .is_ok(),
        "ordinary non-table bucket must still allow unrelated .rustfs-table keys"
    );

    let publication_lock = default_table_bucket_publication_lock_path();
    assert_eq!(
        validate_bucket_object_mutation("ordinary-bucket", &publication_lock)
            .await
            .expect_err("publication lock key must be rejected for PUT/DELETE on ordinary buckets"),
        TableObjectMutationError::ReservedCatalogObject
    );
    assert!(
        validate_bucket_object_mutation("ordinary-bucket", "ordinary/object.txt")
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn bucket_object_mutation_guard_fails_closed_for_reserved_prefix_when_bucket_metadata_is_unavailable() {
    assert_eq!(
        validate_bucket_object_mutation("missing-bucket", ".rustfs-table/current.json")
            .await
            .unwrap_err(),
        TableObjectMutationError::ReservedCatalogObject
    );
    assert!(
        validate_bucket_object_mutation("missing-bucket", "ordinary/current.json")
            .await
            .is_ok()
    );
}

#[test]
fn table_bucket_marker_json_uses_stable_catalog_defaults() {
    let marker = serde_json::to_value(TableBucketMarker::default()).unwrap();

    assert_eq!(marker["version"], TABLE_BUCKET_CONFIG_VERSION);
    assert_eq!(marker["catalog_type"], TABLE_BUCKET_CATALOG_TYPE);
    assert_eq!(marker["reserved_prefix"], TABLE_RESERVED_PREFIX);
    assert!(!table_bucket_marker_json().unwrap().is_empty());
}

#[test]
fn catalog_object_listing_rejects_missing_or_stalled_continuation_tokens() {
    let mut seen = BTreeSet::new();
    assert_eq!(
        super::store::catalog_list_next_continuation(&mut seen, false, None).expect("complete listings need no token"),
        None
    );
    assert_eq!(
        super::store::catalog_list_next_continuation(&mut seen, true, Some("next".to_string()))
            .expect("truncated listing should advance"),
        Some("next".to_string())
    );
    assert_matches!(
        super::store::catalog_list_next_continuation(&mut seen, true, None),
        Err(TableCatalogStoreError::Internal(message)) if message.contains("no continuation token")
    );
    assert_matches!(
        super::store::catalog_list_next_continuation(&mut seen, true, Some(String::new())),
        Err(TableCatalogStoreError::Internal(message)) if message.contains("no continuation token")
    );
    assert_matches!(
        super::store::catalog_list_next_continuation(&mut seen, true, Some("next".to_string())),
        Err(TableCatalogStoreError::Internal(message)) if message.contains("did not advance")
    );
}

#[test]
fn catalog_object_entry_paths_use_internal_root_and_hashed_untrusted_ids() {
    let paths = TableCatalogObjectPaths::default();
    let bucket = "analytics";
    let namespace = Namespace::parse("analytics.daily_events").unwrap();
    let table = IdentifierSegment::parse("events").unwrap();
    let bucket_root = format!("s3tables/catalog/table-buckets/{}/", table_catalog_path_hash(bucket));

    assert_eq!(paths.table_bucket_entry_path(bucket), format!("{bucket_root}table-bucket.json"));
    assert_eq!(
        paths.namespace_entry_path(bucket, &namespace),
        format!("{bucket_root}namespaces/analytics/daily_events/namespace-entry.json")
    );
    assert_eq!(
        paths.table_entry_path(bucket, &namespace, &table),
        format!("{bucket_root}namespaces/analytics/daily_events/tables/events/table-entry.json")
    );
    assert_eq!(
        paths.view_entry_path(bucket, &namespace, &table),
        format!("{bucket_root}namespaces/analytics/daily_events/views/events/view-entry.json")
    );

    let commit_path = paths.commit_log_entry_path("table/../bucket", "table/../id", "commit/%2f\nid");
    let idempotency_path = paths.commit_idempotency_entry_path("table/../bucket", "table/../id", "client/%2f\nrequest");
    let warehouse_index_path = paths.warehouse_index_entry_path("table/../bucket", "tables/table/../id/data\nprefix/");
    let warehouse_index_state_path = paths.warehouse_index_state_path("table/../bucket");
    let maintenance_config_path = paths.table_maintenance_config_path("table/../bucket", &namespace, &table, "table/../id");
    let maintenance_job_path =
        paths.table_maintenance_job_path("table/../bucket", &namespace, &table, "table/../id", "job/%2f\nid");

    for path in [
        commit_path,
        idempotency_path,
        warehouse_index_path,
        warehouse_index_state_path,
        maintenance_config_path,
        maintenance_job_path,
    ] {
        assert!(path.starts_with("s3tables/catalog/table-buckets/"));
        assert!(path.ends_with(".json"));
        assert!(!path.contains(".."));
        assert!(!path.contains('%'));
        assert!(!path.contains('\n'));
        assert!(!path.contains("table/../bucket"));
        assert!(!path.contains("table/../id"));
        assert!(!path.contains("client/%2f"));
    }
}
