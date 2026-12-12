// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

pub(super) mod directory_index {
    #[cfg(test)]
    mod tests {
        use std::collections::BTreeMap;

        use crate::storage_api::table::RUSTFS_META_BUCKET;
        use crate::storage_api::table::test_support::{BucketOperations as _, MakeBucketOptions};
        use crate::table_catalog::{
            EcStoreTableCatalogObjectBackend, ObjectTableCatalogStore, TABLE_BUCKET_CATALOG_TYPE, TABLE_CATALOG_ENTRY_VERSION,
            TableBucketEntry, TableCatalogEntryState, TableCatalogObjectBackend as _, TableCatalogPutPrecondition,
            TableCatalogStore as _, TableDirectoryPhase,
        };

        const DIRECTORY_PAGE_SIZE: usize = 128;

        fn test_bucket_entry(bucket: &str) -> TableBucketEntry {
            TableBucketEntry {
                vector_bucket_binding: None,
                version: TABLE_CATALOG_ENTRY_VERSION,
                table_bucket: bucket.to_string(),
                catalog_type: TABLE_BUCKET_CATALOG_TYPE.to_string(),
                warehouse_root: format!("s3://{bucket}/"),
                state: TableCatalogEntryState::Active,
                properties: BTreeMap::new(),
                active_rename_id: None,
                created_at: None,
                updated_at: None,
            }
        }

        #[tokio::test]
        async fn directory_index_real_backend_requires_authoritative_eof_before_ready() {
            let (_temp, paths, storage) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            storage.make_bucket("warehouse", &MakeBucketOptions::default()).await.unwrap();
            let backend = EcStoreTableCatalogObjectBackend::new(storage);
            let catalog = ObjectTableCatalogStore::new(backend.clone());
            catalog.put_table_bucket(test_bucket_entry("warehouse")).await.unwrap();
            let prefix = catalog.paths().namespace_entries_prefix("warehouse");
            for index in 0..130 {
                backend
                    .put_object(
                        RUSTFS_META_BUCKET,
                        &format!("{prefix}sales/tables/orders/maintenance/jobs/{index:04}.json"),
                        b"{}".to_vec(),
                        TableCatalogPutPrecondition::IfAbsent,
                    )
                    .await
                    .unwrap();
            }
            catalog
                .advance_table_directory_with_confirmation("warehouse", true, true)
                .await
                .unwrap();
            let first = catalog
                .advance_table_directory_with_confirmation("warehouse", false, false)
                .await
                .unwrap();
            assert_eq!(first.scanned_objects, DIRECTORY_PAGE_SIZE);
            assert_eq!(
                first.phase,
                Some(TableDirectoryPhase::Building),
                "a successful bounded cut does not establish EOF"
            );
            let last = catalog
                .advance_table_directory_with_confirmation("warehouse", false, false)
                .await
                .unwrap();
            assert_eq!(last.scanned_objects, 2);
            assert_eq!(last.phase, Some(TableDirectoryPhase::Ready));
            catalog.disable_table_directory("warehouse").await.unwrap();
            let bad_key = format!("{prefix}000bad.json");
            backend
                .put_object(RUSTFS_META_BUCKET, &bad_key, b"{}".to_vec(), TableCatalogPutPrecondition::IfAbsent)
                .await
                .unwrap();
            // Poison metadata on both pools so another healthy producer cannot
            // turn an unresolved early key into a successful partial inventory.
            for disk in paths.iter().flatten() {
                let object = disk.join(RUSTFS_META_BUCKET).join(&bad_key);
                tokio::fs::create_dir_all(&object).await.unwrap();
                tokio::fs::write(object.join("xl.meta"), b"invalid xl.meta").await.unwrap();
            }
            catalog
                .advance_table_directory_with_confirmation("warehouse", true, true)
                .await
                .unwrap();
            assert!(
                catalog
                    .advance_table_directory_with_confirmation("warehouse", false, false)
                    .await
                    .is_err()
            );
            assert_eq!(
                catalog.read_table_directory_state("warehouse").await.unwrap().unwrap().phase,
                TableDirectoryPhase::Building
            );
        }
    }
}
