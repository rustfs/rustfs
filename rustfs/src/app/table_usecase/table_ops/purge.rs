// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{S3Action, S3Result, TableCommitObjectBackend, catalog_store_error};
use crate::table_catalog::TablePurgeObject;
use crate::table_catalog::{
    ConfiguredTableCatalogStore, IcebergTableMaintenanceExt, Namespace, ObjectTableCatalogStore, TableCatalogObjectBackend,
    TableCatalogStoreError, TableCatalogStoreResult, TableEntry, TableMetadataMaintenanceObjectState, TablePurgePlanner,
    is_valid_table_metadata_location_for_entry, maintenance_cleanup_roots,
    metadata_maintenance_referenced_object_reports_for_entry, read_table_metadata_value, table_catalog_object_key_from_location,
    table_maintenance_object_kind_for_entry, table_metadata_uuid, table_warehouse_object_prefix,
};
use std::collections::{BTreeMap, BTreeSet};

struct IcebergPurge<'a, B: TableCatalogObjectBackend> {
    store: &'a ObjectTableCatalogStore<B>,
    caller: &'a TableCommitObjectBackend<B>,
    target: Option<&'a str>,
}

fn conflict(message: &'static str) -> TableCatalogStoreError {
    TableCatalogStoreError::Conflict(message.to_string())
}

impl<B: TableCatalogObjectBackend> IcebergPurge<'_, B> {
    async fn inventory(&self, entry: &TableEntry) -> TableCatalogStoreResult<BTreeMap<String, TablePurgeObject>> {
        let mut inventory = BTreeMap::new();
        let roots = maintenance_cleanup_roots(entry)?.into_iter().collect::<BTreeSet<_>>();
        for prefix in roots {
            for object in self
                .store
                .backend
                .list_objects_for_cleanup(&entry.table_bucket, &prefix)
                .await?
            {
                if !object.key.starts_with(&prefix) {
                    return Err(conflict("cleanup listing escaped the table root"));
                }
                object.ensure_unversioned_catalog_record()?;
                let etag = object
                    .etag
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| conflict("missing object identity"))?;
                let identity = self
                    .store
                    .backend
                    .object_metadata(&entry.table_bucket, &object.key)
                    .await?
                    .filter(|metadata| metadata.etag.as_ref() == Some(&etag))
                    .ok_or_else(|| conflict("object changed during inventory"))?;
                let body_revision = identity
                    .body_revision
                    .filter(|id| !id.is_nil())
                    .ok_or_else(|| conflict("missing body revision for table purge"))?;
                let identity = TablePurgeObject { etag, body_revision };
                if let Some(previous) = inventory.insert(object.key, identity.clone())
                    && previous != identity
                {
                    return Err(conflict("ambiguous object identity"));
                }
            }
        }
        Ok(inventory)
    }

    async fn owned_objects(
        &self,
        entry: &TableEntry,
        inventory: &BTreeMap<String, TablePurgeObject>,
        warehouse: &str,
    ) -> TableCatalogStoreResult<BTreeSet<String>> {
        let bucket = &entry.table_bucket;
        let head = table_catalog_object_key_from_location(bucket, &entry.metadata_location)
            .ok_or_else(|| conflict("missing table metadata location"))?;
        let mut owned = self.store.committed_metadata_keys(entry).await?;
        if !inventory.contains_key(&head) {
            return Err(conflict("missing current table metadata"));
        }
        // Old metadata can have been reclaimed before DROP. Validate each surviving
        // generation and its Avro graph before allowing the first object deletion.
        owned.retain(|key| inventory.contains_key(key));
        let mut dependencies = BTreeSet::new();
        for key in &owned {
            let metadata = read_table_metadata_value(self.caller, bucket, key)
                .await?
                .ok_or_else(|| conflict("metadata disappeared during purge planning"))?;
            if table_metadata_uuid(&metadata)? != entry.table_uuid {
                return Err(conflict("metadata belongs to another table"));
            }
            let reports =
                metadata_maintenance_referenced_object_reports_for_entry(self.caller, entry, Some(warehouse), &metadata, &[])
                    .await?;
            for report in reports {
                if report.state != TableMetadataMaintenanceObjectState::Retained {
                    return Err(conflict("purge requires a complete table object graph"));
                }
                let object = table_catalog_object_key_from_location(bucket, &report.object_location)
                    .ok_or_else(|| conflict("referenced object is outside the table bucket"))?;
                dependencies.insert(object);
            }
        }
        owned.extend(dependencies);
        Ok(owned)
    }
}

#[async_trait::async_trait]
impl<B: TableCatalogObjectBackend> TablePurgePlanner for IcebergPurge<'_, B> {
    async fn prepare(&self, entry: &TableEntry) -> TableCatalogStoreResult<BTreeMap<String, TablePurgeObject>> {
        if self.target.is_some_and(|target| target != entry.table_id) {
            return Err(conflict("table identity changed since the purge request"));
        }
        self.store.ensure_exclusive_metadata_cleanup_scope(entry, true).await?;
        let warehouse = table_warehouse_object_prefix(entry)?;
        let inventory = self.inventory(entry).await?;
        let keys = if let Some(pending) = &entry.purge {
            pending.objects.keys().cloned().collect()
        } else {
            self.owned_objects(entry, &inventory, &warehouse).await?
        };
        let mut remaining = BTreeMap::new();
        for key in keys {
            if !is_valid_table_metadata_location_for_entry(entry, &key)
                && table_maintenance_object_kind_for_entry(entry, Some(&warehouse), &key).is_none()
            {
                return Err(conflict("object is outside the managed table roots"));
            }
            if let Some(identity) = inventory.get(&key) {
                self.caller
                    .authorize(&entry.table_bucket, &key, S3Action::DeleteObjectAction)
                    .await?;
                remaining.insert(key, identity.clone());
            }
        }
        // Recheck identities after graph reads and authorization. Object deletes
        // also require the same ETag and bucket incarnation at the storage layer.
        if entry.purge.is_none() && inventory != self.inventory(entry).await? {
            return Err(conflict("table objects changed during purge planning"));
        }
        Ok(remaining)
    }
}

pub(crate) async fn purge_table_in_store<B: TableCatalogObjectBackend>(
    store: &ConfiguredTableCatalogStore<B>,
    caller: &TableCommitObjectBackend<B>,
    bucket: &str,
    namespace: &Namespace,
    table: &str,
    target: Option<&str>,
) -> S3Result<()> {
    if !caller.publication_fence_fleet_confirmed {
        return Err(catalog_store_error(TableCatalogStoreError::Unsupported(
            "purgeRequested=true is not supported without fleet-wide publication fencing".into(),
        )));
    }
    let ConfiguredTableCatalogStore::ObjectBacked(store) = store;
    let purge = IcebergPurge { store, caller, target };
    Box::pin(store.drop_table_with_purge(bucket, &namespace.public_name(), table, Some(&purge)))
        .await
        .map_err(catalog_store_error)
}
