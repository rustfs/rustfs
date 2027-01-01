// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage_api::table::managed::{
    AccountNamespaceId, BucketIncarnation, BucketPublicName, ManagedTableId, StorageBucketId,
};
use std::num::NonZeroUsize;

fn test_vector_bucket(storage_id: &str, incarnation: u128) -> BucketHandle {
    BucketHandle::try_from_parts(
        BucketKind::Vector,
        AccountNamespaceId::try_new(String::new()).unwrap(),
        "us-east-1".to_string(),
        BucketPublicName::try_new("vectors".to_string()).unwrap(),
        StorageBucketId::try_new(storage_id.to_string()).unwrap(),
        BucketIncarnation::try_new(Uuid::from_u128(incarnation)).unwrap(),
    )
    .unwrap()
}

async fn make_vector_table_entry(
    backend: &TestCatalogObjectBackend,
    bucket: &BucketHandle,
    name: &str,
    table_uuid: Uuid,
    state: TableCatalogEntryState,
) -> TableEntry {
    let bucket_id = bucket.storage_bucket_id().as_str();
    let resource = CatalogResourceIdentity::try_new(
        bucket.clone(),
        ManagedTableId::try_new(table_uuid.to_string()).unwrap(),
        CatalogFormat::Lance,
    )
    .unwrap();
    let manifest_key = format!("{}_versions/{}/1.manifest", resource.dataset_prefix(), Uuid::new_v4());
    backend
        .seed_object(bucket_id, &manifest_key, b"manifest-bytes".to_vec())
        .await;
    let object = backend.read_object(bucket_id, &manifest_key).await.unwrap().unwrap();
    let metadata_ref = CatalogMetadataRef::from_read(CatalogObjectKey::try_new(manifest_key.clone()).unwrap(), &object).unwrap();
    let descriptor = CatalogFormatDescriptor::try_new(1, CatalogFormat::Lance, 1, metadata_ref.clone(), vec![1]).unwrap();
    TableEntry {
        version: 3,
        table_bucket: bucket_id.to_string(),
        namespace: "indexes".to_string(),
        table: name.to_string(),
        table_id: resource.table_id().as_str().to_string(),
        table_uuid: resource.table_id().as_str().to_string(),
        format: "lance".to_string(),
        format_version: 1,
        warehouse_location: format!("s3://{bucket_id}/{}", resource.dataset_prefix().trim_end_matches('/')),
        metadata_location: manifest_key,
        version_token: "v1".to_string(),
        generation: 1,
        state,
        properties: BTreeMap::new(),
        created_at: Some("2026-01-01T00:00:00Z".to_string()),
        updated_at: Some("2026-01-01T00:00:00Z".to_string()),
        vector_maintenance_binding: None,
        vector_index_definition: Some(VectorIndexDefinitionV1 {
            version: 1,
            effective_encryption: VectorEffectiveEncryptionV1::Unencrypted,
            tags: BTreeMap::new(),
        }),
        purge: None,
        vector_head_binding: Some(VectorHeadBindingV1::try_new(&resource, &metadata_ref, &descriptor).unwrap()),
    }
}

#[test]
fn vector_index_list_prefix_classifies_matchable_unmatchable_and_out_of_bounds_inputs() {
    for valid in ["a", "0", "idx-", "idx.", &"a".repeat(63), &format!("a{}9", "-.".repeat(30))] {
        assert_matches!(
            VectorIndexListPrefix::from_requested(valid),
            Ok(VectorIndexListPrefix::Match(prefix)) if prefix.as_str() == valid
        );
    }

    for unmatchable in [
        ".",
        "..",
        "../escape",
        "idx/table-entry.json",
        "UPPER",
        "-dash",
        ".dot",
        "idx_underscore",
        &format!("{}-", "a".repeat(62)),
        &format!("{}.", "a".repeat(62)),
    ] {
        assert_eq!(
            VectorIndexListPrefix::from_requested(unmatchable).unwrap(),
            VectorIndexListPrefix::Unmatchable,
            "expected {unmatchable:?} to be unmatchable"
        );
    }

    assert_matches!(VectorIndexListPrefix::from_requested(""), Err(TableCatalogStoreError::Invalid(_)));
    assert_matches!(
        VectorIndexListPrefix::from_requested(&"a".repeat(64)),
        Err(TableCatalogStoreError::Invalid(_))
    );
}

#[tokio::test]
async fn list_vector_indexes_page_seeks_to_prefix_filters_non_active_and_stops_at_upper_bound() {
    let backend = TestCatalogObjectBackend::default();
    let bucket = test_vector_bucket("vector-prefix-unit", 0x1111);
    let bucket_id = bucket.storage_bucket_id().as_str();
    backend
        .state
        .lock()
        .await
        .bucket_handles
        .insert(bucket_id.to_string(), bucket.clone());
    let store = ObjectTableCatalogStore::for_vector_scope(backend.clone(), bucket.clone())
        .await
        .unwrap();

    let mut bucket_entry = test_bucket_entry(bucket_id);
    bucket_entry.version = 2;
    bucket_entry.catalog_type = "s3vectors".to_string();
    bucket_entry.vector_bucket_binding = Some(VectorBucketBindingV1::from_handle(&bucket).unwrap());
    store.put_table_bucket(bucket_entry).await.unwrap();
    let namespace = Namespace::parse("indexes").unwrap();
    store
        .create_namespace(test_namespace_entry(bucket_id, &namespace))
        .await
        .unwrap();

    let paths = crate::test_support::vector_catalog_paths();
    for i in 0..120 {
        for name in [format!("aaa-{i:03}"), format!("zzz-{i:03}")] {
            let entry = make_vector_table_entry(&backend, &bucket, &name, Uuid::new_v4(), TableCatalogEntryState::Active).await;
            let path = paths.table_entry_path(bucket_id, &namespace, &CatalogName::parse(&name).unwrap());
            backend
                .seed_object(CATALOG_META_BUCKET, &path, serde_json::to_vec(&entry).unwrap())
                .await;
        }
    }

    for (name, state) in [
        ("mid.000", TableCatalogEntryState::Active),
        ("mid", TableCatalogEntryState::Active),
        ("mid-001", TableCatalogEntryState::Active),
        ("mid-002", TableCatalogEntryState::Active),
        ("mid-003", TableCatalogEntryState::Deleting),
        ("mid-004", TableCatalogEntryState::Deleted),
        ("mid-006", TableCatalogEntryState::Active),
    ] {
        let entry = make_vector_table_entry(&backend, &bucket, name, Uuid::new_v4(), state).await;
        let path = paths.table_entry_path(bucket_id, &namespace, &CatalogName::parse(name).unwrap());
        backend
            .seed_object(CATALOG_META_BUCKET, &path, serde_json::to_vec(&entry).unwrap())
            .await;
    }

    // Add uncommitted `create-intent.json` and maintenance sibling files inside `mid-*`.
    let uncommitted_intent = format!("{}mid-005/create-intent.json", paths.table_entries_prefix(bucket_id, &namespace));
    backend
        .seed_object(CATALOG_META_BUCKET, &uncommitted_intent, b"{}".to_vec())
        .await;
    let maintenance_sibling = format!(
        "{}mid-006/maintenance/{}/latest.json",
        paths.table_entries_prefix(bucket_id, &namespace),
        "a".repeat(64)
    );
    backend
        .seed_object(CATALOG_META_BUCKET, &maintenance_sibling, b"{}".to_vec())
        .await;

    {
        let mut state = backend.state.lock().await;
        state.list_calls = 0;
        state.list_page_raw_objects = 0;
        state.list_page_limits.clear();
        state.read_attempts.clear();
    }

    let prefix = VectorIndexListPrefix::from_requested("mid-").unwrap();
    let limit = NonZeroUsize::new(2).unwrap();
    let first_page = store
        .list_vector_indexes_page(&bucket, &namespace, Some(&prefix), None, limit)
        .await
        .unwrap();
    assert_eq!(
        first_page
            .entries
            .iter()
            .map(|entry| entry.table.as_str())
            .collect::<Vec<_>>(),
        vec!["mid-001", "mid-002"]
    );
    assert!(first_page.next_cursor.is_some());
    // `mid-` contains 7 raw objects: `mid-001`, `mid-002`, `mid-003` (Deleting), `mid-004` (Deleted),
    // `mid-005/create-intent.json`, `mid-006/maintenance/.../latest.json`, `mid-006/table-entry.json`.
    assert_eq!(first_page.backend_list_calls, 1);
    assert_eq!(first_page.raw_objects_listed, 7);
    assert_eq!(
        first_page.skipped_objects, 0,
        "dense leading active entries stop at limit=2 with 0 skipped objects"
    );

    {
        let state = backend.state.lock().await;
        assert_eq!(state.list_calls, 1, "first prefixed page must take 1 list_objects_page call");
        assert_eq!(state.list_page_raw_objects, 7);
        assert_eq!(state.list_page_limits, vec![64]);
        let table_reads: Vec<_> = state
            .read_attempts
            .keys()
            .map(|(_, key)| key.clone())
            .filter(|key| key.ends_with("/table-entry.json"))
            .collect();
        assert!(
            table_reads.iter().all(|key| key.contains("/tables/mid-")),
            "prefixed scan must never read unrelated table entries: {table_reads:?}"
        );
        assert_eq!(table_reads.len(), 2, "limit=2 stops reading before the 3rd active entry");
    }

    let second_page = store
        .list_vector_indexes_page(&bucket, &namespace, Some(&prefix), first_page.next_cursor.as_deref(), limit)
        .await
        .unwrap();
    assert_eq!(
        second_page
            .entries
            .iter()
            .map(|entry| entry.table.as_str())
            .collect::<Vec<_>>(),
        vec!["mid-006"]
    );
    assert!(second_page.next_cursor.is_none());
    assert_eq!(second_page.backend_list_calls, 1);
    assert_eq!(second_page.raw_objects_listed, 5);
    assert_eq!(
        second_page.skipped_objects, 4,
        "Deleting, Deleted, create-intent.json, and maintenance sibling must be counted as skipped objects"
    );

    // Even if a backend returns out-of-range trailing objects with `is_truncated = true`,
    // `list_vector_indexes_page` terminates immediately at the prefix upper bound (`mid.`).
    let scan_prefix = format!("{}mid-", paths.table_entries_prefix(bucket_id, &namespace));
    {
        let mut state = backend.state.lock().await;
        state.read_attempts.clear();
        state.list_page_overrides.insert(
            (CATALOG_META_BUCKET.to_string(), scan_prefix.clone()),
            vec![TableCatalogObjectListPage {
                objects: vec![
                    paths.table_entry_path(bucket_id, &namespace, &CatalogName::parse("mid-001").unwrap()),
                    paths.table_entry_path(bucket_id, &namespace, &CatalogName::parse("mid.000").unwrap()),
                    paths.table_entry_path(bucket_id, &namespace, &CatalogName::parse("mid").unwrap()),
                    paths.table_entry_path(bucket_id, &namespace, &CatalogName::parse("zzz-000").unwrap()),
                ],
                is_truncated: true,
            }]
            .into(),
        );
    }
    let bounded = store
        .list_vector_indexes_page(&bucket, &namespace, Some(&prefix), None, NonZeroUsize::new(10).unwrap())
        .await
        .unwrap();
    assert_eq!(
        bounded.entries.iter().map(|entry| entry.table.as_str()).collect::<Vec<_>>(),
        vec!["mid-001"]
    );
    assert!(
        bounded.next_cursor.is_none(),
        "leaving prefix range must immediately clear next_cursor even when backend page was truncated"
    );
    {
        let state = backend.state.lock().await;
        let table_reads: Vec<_> = state
            .read_attempts
            .keys()
            .map(|(_, key)| key.clone())
            .filter(|key| key.ends_with("/table-entry.json"))
            .collect();
        assert_eq!(
            table_reads,
            vec![paths.table_entry_path(bucket_id, &namespace, &CatalogName::parse("mid-001").unwrap())],
            "objects past the prefix upper bound must never be read"
        );
    }

    // Unmatchable prefixes perform zero object-list calls and reject any cursor.
    {
        let mut state = backend.state.lock().await;
        state.list_calls = 0;
        state.read_attempts.clear();
    }
    for raw in ["../escape", "UPPER", ".", ".."] {
        let unmatchable = VectorIndexListPrefix::from_requested(raw).unwrap();
        let empty = store
            .list_vector_indexes_page(&bucket, &namespace, Some(&unmatchable), None, limit)
            .await
            .unwrap();
        assert!(empty.entries.is_empty());
        assert!(empty.next_cursor.is_none());
        assert_eq!(empty.raw_objects_listed, 0);
        assert_eq!(empty.skipped_objects, 0);
        assert_eq!(empty.backend_list_calls, 0);
        assert_matches!(
            store
                .list_vector_indexes_page(&bucket, &namespace, Some(&unmatchable), first_page.next_cursor.as_deref(), limit,)
                .await,
            Err(TableCatalogStoreError::Invalid(_))
        );
    }
    assert_eq!(backend.state.lock().await.list_calls, 0);

    // Out-of-prefix cursor is rejected.
    let wrong_cursor = store
        .vector_index_list_cursor_after(&bucket, &namespace, &CatalogName::parse("aaa-001").unwrap())
        .unwrap();
    assert_matches!(
        store
            .list_vector_indexes_page(&bucket, &namespace, Some(&prefix), Some(&wrong_cursor), limit)
            .await,
        Err(TableCatalogStoreError::Invalid(_))
    );
}
