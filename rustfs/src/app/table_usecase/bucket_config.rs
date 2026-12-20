// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Catalog discovery configuration and table-bucket lifecycle (enable, disable, cleanup, retirement).

use super::*;
use rustfs_s3_types::s3_error;

pub(crate) fn catalog_config_response(warehouse: Option<&str>) -> S3Result<CatalogConfigResponse> {
    let usecase = crate::app::admin_usecase::DefaultAdminUsecase::from_global();
    let backing_mode = crate::table_catalog::TableCatalogBackingMode::from_env().map_err(catalog_store_error)?;
    let overrides =
        BTreeMap::from([(NAMESPACE_SEPARATOR_PROPERTY.to_string(), REST_NAMESPACE_SEPARATOR_URL_ENCODED.to_string())]);
    let mut defaults = BTreeMap::from([
        (WAREHOUSE_PROPERTY.to_string(), DEFAULT_WAREHOUSE_ID.to_string()),
        (CATALOG_ENDPOINT_PREFIX_CONFIG_KEY.to_string(), TABLE_CATALOG_PREFIX.to_string()),
        (
            CATALOG_COMPAT_ENDPOINT_PREFIX_CONFIG_KEY.to_string(),
            TABLE_CATALOG_COMPAT_PREFIX.to_string(),
        ),
        (CATALOG_BACKING_CONFIG_KEY.to_string(), backing_mode.as_str().to_string()),
    ]);
    if let Some(warehouse) = warehouse {
        defaults.insert(PREFIX_PROPERTY.to_string(), warehouse.to_string());
    }
    let endpoints = TABLE_CATALOG_ENDPOINTS.to_vec();
    Ok(CatalogConfigResponse {
        defaults,
        overrides,
        endpoints,
        idempotency_key_lifetime: crate::table_catalog::ICEBERG_REST_IDEMPOTENCY_KEY_LIFETIME_ISO8601,
        admin_discovery: CatalogAdminDiscovery {
            runtime_capabilities: usecase.runtime_capabilities_route(),
            cluster_snapshot: usecase.cluster_snapshot_route(),
            extensions_catalog: usecase.extensions_catalog_route(),
        },
    })
}

pub(crate) fn table_bucket_entry_from_metadata_marker(bucket: &str) -> crate::table_catalog::TableBucketEntry {
    crate::table_catalog::TableBucketEntry {
        vector_bucket_binding: None,
        version: crate::table_catalog::TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        catalog_type: crate::table_catalog::TABLE_BUCKET_CATALOG_TYPE.to_string(),
        warehouse_root: format!("s3://{bucket}/"),
        state: crate::table_catalog::TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        active_rename_id: None,
        created_at: None,
        updated_at: None,
    }
}

pub(crate) fn enable_table_bucket_marker<'a>(store: &'a ECStore, bucket: &'a str) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let marker = crate::table_catalog::table_bucket_marker_json()
            .map_err(|err| s3_error!(InternalError, "failed to serialize table bucket marker: {}", err))?;
        store
            .update_bucket_metadata_config(bucket, crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG, marker)
            .await
            .map(|_| ())
            .map_err(|err| s3_error!(InvalidRequest, "failed to enable table bucket {bucket}: {}", err))
    })
}

pub(crate) fn ensure_table_bucket_entry<'a, S>(
    store: &'a S,
    bucket: &'a str,
    table_bucket_enabled: bool,
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        if !table_bucket_enabled {
            return Err(s3_error!(InvalidRequest, "bucket {bucket} is not table-enabled"));
        }
        match store.get_table_bucket(bucket).await.map_err(catalog_store_error)? {
            Some(entry) if entry.state == crate::table_catalog::TableCatalogEntryState::Active => return Ok(()),
            Some(entry) if entry.state == crate::table_catalog::TableCatalogEntryState::Enabling => {}
            Some(_) => {
                return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                    "table bucket {bucket}"
                ))));
            }
            // A marker without an entry was published without an `Enabling` entry in front of
            // it, so it gets the same drain before its catalog becomes usable.
            None => match store.ensure_table_bucket(enabling_table_bucket_entry(bucket)).await {
                // `NotFound` means a concurrent request stored the entry first.
                Ok(()) | Err(crate::table_catalog::TableCatalogStoreError::NotFound(_)) => {}
                Err(err) => return Err(catalog_store_error(err)),
            },
        }
        match complete_table_bucket_enablement(store, bucket).await? {
            TableBucketEnablement::Active => Ok(()),
            TableBucketEnablement::Pending(reason) => Err(s3_error!(
                ServiceUnavailable,
                "table bucket {} is still being enabled: {}",
                bucket,
                reason
            )),
            TableBucketEnablement::Inactive => Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::NotFound(
                format!("table bucket {bucket}"),
            ))),
        }
    })
}

fn enabling_table_bucket_entry(bucket: &str) -> crate::table_catalog::TableBucketEntry {
    crate::table_catalog::TableBucketEntry {
        state: crate::table_catalog::TableCatalogEntryState::Enabling,
        ..table_bucket_entry_from_metadata_marker(bucket)
    }
}

/// Where table-bucket enablement stands after [`complete_table_bucket_enablement`].
pub(crate) enum TableBucketEnablement {
    /// The catalog is usable.
    Active,
    /// Writes admitted as ordinary-bucket writes before the marker are still in flight on some
    /// node, or a node did not confirm that it finished them.
    Pending(String),
    /// The entry is missing or retired, for example by a disablement that cancelled enablement.
    Inactive,
}

/// Completes the enablement of a bucket whose entry is `Enabling`: waits until every node has
/// finished the writes it admitted as ordinary-bucket writes before the marker, then activates
/// the entry. Call it only where this node's cached metadata already shows the marker; the
/// peers reload theirs here.
///
/// Every node that shows the marker admits new writes as table-bucket writes, so the wait is
/// bounded by writes already in flight, and a later call makes progress even while new writes
/// keep arriving.
pub(crate) async fn complete_table_bucket_enablement<S>(store: &S, bucket: &str) -> S3Result<TableBucketEnablement>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    match store
        .get_table_bucket(bucket)
        .await
        .map_err(catalog_store_error)?
        .map(|entry| entry.state)
    {
        Some(crate::table_catalog::TableCatalogEntryState::Active) => return Ok(TableBucketEnablement::Active),
        Some(crate::table_catalog::TableCatalogEntryState::Enabling) => {}
        _ => return Ok(TableBucketEnablement::Inactive),
    }
    let drained = async {
        crate::storage::authorization::drain_ordinary_bucket_writers(bucket).await?;
        crate::app::bucket_usecase::reload_enabled_table_bucket_on_peers(bucket).await
    }
    .await;
    if let Err(err) = drained {
        return Ok(TableBucketEnablement::Pending(
            err.message().unwrap_or("ordinary-bucket writes are in flight").to_string(),
        ));
    }
    Ok(
        if store
            .activate_enabling_table_bucket(bucket)
            .await
            .map_err(catalog_store_error)?
        {
            TableBucketEnablement::Active
        } else {
            TableBucketEnablement::Inactive
        },
    )
}

/// A create's initial metadata file sits under a root no table owns until its
/// entry is published, and its name embeds this request's fresh table id, so
/// nothing else can reference it. When registration fails before any catalog
/// write may have begun, remove it; the publication fence is already released,
/// and a failure here (or a crash before this point) leaves a small orphan.
pub(crate) fn remove_unpublished_initial_metadata<'a>(
    metadata_backend: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
    metadata_location: &'a str,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        if crate::table_catalog::TableCommitPublication::preparation_budget(metadata_backend).mutation_started() {
            return;
        }
        let _ = metadata_backend.delete_object(bucket, metadata_location).await;
    })
}

/// Recheck the bucket registered before the publication lock. A missing entry
/// here can indicate retirement while queued; do not recreate it under the fence.
pub(crate) fn require_table_bucket_for_publication<'a, S>(
    store: &'a S,
    bucket: &'a str,
    publication: &'a (dyn crate::table_catalog::TableCommitPublication + Sync),
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let entry = publication
            .preparation_budget()
            .read(publication, store.get_table_bucket(bucket))
            .await
            .map_err(catalog_store_error)?;
        if entry.is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Active) {
            return Ok(());
        }
        Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
            "table bucket {bucket}"
        ))))
    })
}

pub(crate) fn table_bucket_response<'a, S>(
    store: &'a S,
    bucket: &'a str,
    enabled: bool,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        let entry = store.get_table_bucket(bucket).await.map_err(catalog_store_error)?;
        let enablement_pending = enabled
            && entry
                .as_ref()
                .is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Enabling);
        let (catalog_type, warehouse_location, properties, catalog_entry_present) = match entry {
            Some(entry) => (entry.catalog_type, entry.warehouse_root, entry.properties, true),
            None => (
                crate::table_catalog::TABLE_BUCKET_CATALOG_TYPE.to_string(),
                format!("s3://{bucket}/"),
                BTreeMap::new(),
                false,
            ),
        };

        Ok(TableBucketResponse {
            disable_supported: true,
            table_bucket: bucket.to_string(),
            enabled,
            catalog_type,
            warehouse: bucket.to_string(),
            warehouse_location: warehouse_location.clone(),
            catalog_uri: format!("{TABLE_CATALOG_PREFIX}/{bucket}"),
            compat_catalog_uri: format!("{TABLE_CATALOG_COMPAT_PREFIX}/{bucket}"),
            credential_vending: CREDENTIAL_VENDING_UNSUPPORTED,
            credential_scope: CREDENTIAL_SCOPE_WAREHOUSE_PREFIX,
            credential_scope_prefix: warehouse_location,
            catalog_entry_present,
            enablement_pending,
            properties,
        })
    })
}

const TABLE_BUCKET_ENABLEMENT_RETRY_INITIAL_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
const TABLE_BUCKET_ENABLEMENT_RETRY_MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(30);

/// Buckets with a running enablement completer on this node.
static TABLE_BUCKET_ENABLEMENT_COMPLETERS: std::sync::LazyLock<parking_lot::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

struct TableBucketEnablementCompleterRegistration(String);

impl Drop for TableBucketEnablementCompleterRegistration {
    fn drop(&mut self) {
        TABLE_BUCKET_ENABLEMENT_COMPLETERS.lock().remove(&self.0);
    }
}

#[cfg(test)]
pub(crate) fn table_bucket_enablement_completer_running(bucket: &str) -> bool {
    TABLE_BUCKET_ENABLEMENT_COMPLETERS.lock().contains(bucket)
}

async fn table_bucket_still_enabling<S>(store: &S, bucket: &str) -> bool
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    // Keep trying through a catalog read failure; completion re-reads the entry anyway.
    store.get_table_bucket(bucket).await.map_or(true, |entry| {
        entry.is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Enabling)
    })
}

/// Finishes a pending enablement of `bucket` in the background, so it does not wait for another
/// request. Returns `false` when a completer for `bucket` already runs on this node.
///
/// It first waits until the writes this node admitted as ordinary-bucket writes before the
/// marker have finished or failed: each wait returns as soon as they do, and a wait that times
/// out lets queued admissions through before the next one. It then asks every peer to drain,
/// retrying with backoff while a peer is busy or unreachable, and stops once the entry is active
/// or no longer enabling, for example after a disablement cancelled it. Call it only where this
/// node's cached metadata shows the marker.
pub(crate) fn spawn_table_bucket_enablement_completer<S>(store: std::sync::Arc<S>, bucket: String) -> bool
where
    S: crate::table_catalog::TableCatalogStore + ?Sized + 'static,
{
    if !TABLE_BUCKET_ENABLEMENT_COMPLETERS.lock().insert(bucket.clone()) {
        return false;
    }
    let registration = TableBucketEnablementCompleterRegistration(bucket.clone());
    tokio::spawn(async move {
        let _registration = registration;
        let mut delay = TABLE_BUCKET_ENABLEMENT_RETRY_INITIAL_DELAY;
        loop {
            while crate::storage::authorization::drain_ordinary_bucket_writers(&bucket)
                .await
                .is_err()
            {
                if !table_bucket_still_enabling(store.as_ref(), &bucket).await {
                    return;
                }
            }
            match complete_table_bucket_enablement(store.as_ref(), &bucket).await {
                Ok(TableBucketEnablement::Active) => {
                    tracing::info!(
                        event = "table_bucket_enablement",
                        component = "table_catalog",
                        result = "completed",
                        bucket = %bucket,
                        "table bucket enablement completed in the background"
                    );
                    return;
                }
                Ok(TableBucketEnablement::Inactive) => return,
                Ok(TableBucketEnablement::Pending(reason)) => {
                    tracing::debug!(
                        event = "table_bucket_enablement",
                        component = "table_catalog",
                        result = "pending",
                        bucket = %bucket,
                        reason = %reason,
                        "table bucket enablement still pending"
                    );
                }
                Err(err) => {
                    tracing::debug!(
                        event = "table_bucket_enablement",
                        component = "table_catalog",
                        result = "error",
                        bucket = %bucket,
                        error = %err,
                        "table bucket enablement attempt failed"
                    );
                }
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(TABLE_BUCKET_ENABLEMENT_RETRY_MAX_DELAY);
        }
    });
    true
}

const TABLE_BUCKET_ENABLEMENT_RESUME_ATTEMPTS: u32 = 10;
const TABLE_BUCKET_ENABLEMENT_RESUME_MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(60);

/// Restarts a completer for every table bucket whose enablement was still pending when this
/// node last stopped.
///
/// It walks the table-bucket catalog entries rather than every bucket, so its cost follows the
/// number of table buckets. The walk moves past an entry before decoding it, so one unreadable
/// entry is skipped; a listing failure, for example before the catalog is readable during
/// startup, is retried with backoff.
pub(crate) fn spawn_pending_table_bucket_enablement_resume(object_store: std::sync::Arc<ECStore>) {
    tokio::spawn(async move {
        let store = std::sync::Arc::new(crate::table_catalog::ObjectTableCatalogStore::new(
            crate::table_catalog::EcStoreTableCatalogObjectBackend::new(std::sync::Arc::clone(&object_store)),
        ));
        let mut cursor = None;
        let mut failures = 0;
        let mut delay = TABLE_BUCKET_ENABLEMENT_RETRY_INITIAL_DELAY;
        loop {
            let before = cursor.clone();
            match store.next_table_bucket_for_rename_recovery(&mut cursor).await {
                Ok(Some(entry)) => {
                    if entry.state == crate::table_catalog::TableCatalogEntryState::Enabling
                        && object_store.table_bucket_enabled(&entry.table_bucket).await.unwrap_or(false)
                    {
                        spawn_table_bucket_enablement_completer(std::sync::Arc::clone(&store), entry.table_bucket);
                    }
                }
                Ok(None) => return,
                Err(_) if cursor != before => {}
                Err(err) => {
                    failures += 1;
                    if failures >= TABLE_BUCKET_ENABLEMENT_RESUME_ATTEMPTS {
                        tracing::warn!(
                            event = "table_bucket_enablement",
                            component = "table_catalog",
                            result = "failed",
                            error = %err,
                            "could not scan for pending table bucket enablements"
                        );
                        return;
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(TABLE_BUCKET_ENABLEMENT_RESUME_MAX_DELAY);
                }
            }
        }
    });
}

/// Enables `bucket` as a table bucket.
///
/// Under the publication fence it stores an `Enabling` entry and then publishes the marker, so
/// every write admitted after the marker is a table-bucket write. It then tries once to finish
/// enablement (see [`complete_table_bucket_enablement`]). When writes admitted before the
/// marker are still in flight, the response reports the enablement as pending: the bucket is
/// already protected, and [`spawn_table_bucket_enablement_completer`], a later enable request
/// or a catalog operation finishes it.
pub(crate) fn enable_table_bucket_response<'a, S>(
    store: &'a S,
    publication: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        begin_table_bucket_enablement(store, publication, object_store, bucket).await?;
        complete_table_bucket_enablement(store, bucket).await?;
        table_bucket_response(store, bucket, true).await
    })
}

/// Stores the `Enabling` entry and publishes the marker under the publication fence, which
/// orders them against disablement and table-bucket writes. The fence is released before the
/// drain, so writes admitted after the marker never wait for writes admitted before it.
async fn begin_table_bucket_enablement<S>(
    store: &S,
    publication: &impl crate::table_catalog::TableCatalogObjectBackend,
    object_store: &ECStore,
    bucket: &str,
) -> S3Result<()>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    crate::table_catalog::TableCommitPublication::begin_table_bucket(publication, bucket)
        .await
        .map_err(catalog_store_error)?;
    if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
        return Err(s3_error!(InternalError, "table bucket enablement requires a publication fence"));
    }
    let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
    match store.get_table_bucket(bucket).await.map_err(catalog_store_error)? {
        Some(entry) if entry.state == crate::table_catalog::TableCatalogEntryState::Enabling => {}
        Some(entry)
            if entry.state == crate::table_catalog::TableCatalogEntryState::Active
                && object_store
                    .table_bucket_enabled(bucket)
                    .await
                    .map_err(|err| s3_error!(InternalError, "failed to read the table marker of {}: {}", bucket, err))? =>
        {
            return Ok(());
        }
        Some(mut entry)
            if matches!(
                entry.state,
                crate::table_catalog::TableCatalogEntryState::Active | crate::table_catalog::TableCatalogEntryState::Deleted
            ) =>
        {
            entry.state = crate::table_catalog::TableCatalogEntryState::Enabling;
            store.put_table_bucket(entry).await.map_err(catalog_store_error)?;
        }
        Some(_) => {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                "table bucket {bucket} has an operation in progress"
            ))));
        }
        None => store
            .ensure_table_bucket(enabling_table_bucket_entry(bucket))
            .await
            .map_err(catalog_store_error)?,
    }
    enable_table_bucket_marker(object_store, bucket).await
}

/// Reactivates the catalog entry of a table bucket whose delete failed after retiring it.
///
/// The delete held the publication fence from its enabled check onwards and kept the marker,
/// and it only retires an `Active` entry, so every write admitted meanwhile was a table-bucket
/// write and there is nothing to drain.
pub(crate) fn restore_table_bucket_after_failed_delete<'a, S>(
    store: &'a S,
    publication: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    Box::pin(async move {
        crate::table_catalog::TableCommitPublication::begin_table_bucket(publication, bucket)
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
            return Err(s3_error!(InternalError, "table bucket enablement requires a publication fence"));
        }
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
        enable_table_bucket_marker(object_store, bucket).await?;
        if let Some(mut entry) = store.get_table_bucket(bucket).await.map_err(catalog_store_error)?
            && entry.state == crate::table_catalog::TableCatalogEntryState::Deleted
        {
            entry.state = crate::table_catalog::TableCatalogEntryState::Active;
            store.put_table_bucket(entry).await.map_err(catalog_store_error)?;
        }
        table_bucket_response(store, bucket, true).await
    })
}

pub(crate) fn cleanup_empty_table_bucket_response<'a, B>(
    store: &'a crate::table_catalog::ConfiguredTableCatalogStore<B>,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        if !publication.publication_fence_fleet_confirmed {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(
                "empty table bucket cleanup requires publication fences on every cluster node".to_string(),
            )));
        }
        crate::table_catalog::TableCommitPublication::begin_table_bucket(publication, bucket)
            .await
            .map_err(catalog_store_error)?;
        let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
        let incarnation = object_store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .map_err(|err| ApiError::other(format!("failed to read table bucket identity: {err}")))?;
        let prepared = store
            .prepare_empty_table_bucket_cleanup(table_bucket_entry_from_metadata_marker(bucket), publication)
            .await
            .map_err(catalog_store_error);
        let mut cleanup = publication.finish(prepared).await?;
        for object in cleanup.metadata_objects() {
            if let Err(err) = publication.authorize(bucket, object, S3Action::DeleteObjectAction).await {
                return publication.finish(Err(catalog_store_error(err))).await;
            }
        }
        store
            .execute_empty_table_bucket_cleanup(&mut cleanup, incarnation)
            .await
            .map_err(catalog_store_error)?;
        let fence = cleanup.mutation_fence();
        object_store
            .update_bucket_metadata_config_for_incarnation_validated(
                bucket,
                crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG,
                Vec::new(),
                incarnation,
                || {
                    fence
                        .ensure_held()
                        .map_err(|err| crate::app::storage_api::table_usecase::StorageError::other(err.to_string()))
                },
            )
            .await
            .map_err(|err| ApiError::other(format!("failed to disable table bucket: {err}")))?;
        drop(cleanup);
        table_bucket_response(store, bucket, false).await
    })
}

pub(crate) fn disable_table_bucket_response<'a, S, B>(
    store: &'a S,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    disable_table_bucket_entry(store, publication, object_store, bucket, true)
}

/// Keeps the table-bucket publication fence alive after the catalog entry is
/// retired, so a delete cannot race an enable or a new publication between
/// retirement and the physical bucket removal.
pub(crate) struct TableBucketDeleteFence<'a> {
    _completion: crate::table_catalog::TableCommitPublicationCompletion<'a>,
}

/// Begin the publication fence a table-bucket delete holds until the bucket is
/// physically gone.
pub(crate) async fn begin_table_bucket_delete_fence<'a, B>(
    publication: &'a TableCommitObjectBackend<B>,
    bucket: &str,
) -> S3Result<TableBucketDeleteFence<'a>>
where
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    crate::table_catalog::TableCommitPublication::begin_table_bucket(publication, bucket)
        .await
        .map_err(catalog_store_error)?;
    let completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
    if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
        return Err(ApiError::other("table bucket disablement requires a publication fence").into());
    }
    Ok(TableBucketDeleteFence { _completion: completion })
}

/// Retire the catalog entry for a table-bucket delete without clearing the
/// marker: the marker keeps table data-plane authorization active until the
/// physical delete removes it together with the bucket. The caller must hold
/// the fence from [`begin_table_bucket_delete_fence`] across the delete.
pub(crate) fn retire_table_bucket_entry_for_delete<'a, S, B>(
    store: &'a S,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        // Restoring a failed delete reactivates the entry without a drain, so only a finished
        // enablement may be deleted.
        if store
            .get_table_bucket(bucket)
            .await
            .map_err(catalog_store_error)?
            .is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Enabling)
        {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                "table bucket {bucket} is still being enabled; finish enabling it or disable it first"
            ))));
        }
        retire_table_bucket_entry_locked(store, publication, object_store, bucket, false).await
    })
}

pub(crate) fn disable_table_bucket_entry<'a, S, B>(
    store: &'a S,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
    clear_marker: bool,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let _delete_fence = begin_table_bucket_delete_fence(publication, bucket).await?;
        retire_table_bucket_entry_locked(store, publication, object_store, bucket, clear_marker).await?;
        table_bucket_response(store, bucket, false).await
    })
}

/// Retire the catalog entry while the caller holds the publication fence.
pub(crate) fn retire_table_bucket_entry_locked<'a, S, B>(
    store: &'a S,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
    clear_marker: bool,
) -> BoxFuture<'a, S3Result<()>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
            return Err(ApiError::other("table bucket disablement requires a publication fence").into());
        }
        // Staged metadata can exist without a registered table. Keep its protection
        // until it has been explicitly cleaned up by the catalog operator.
        let reserved = publication
            .backend
            .list_objects_page(
                bucket,
                &format!("{}/", crate::table_catalog::TABLE_RESERVED_PREFIX),
                None,
                NonZeroUsize::MIN,
            )
            .await
            .map_err(catalog_store_error)?;
        if !reserved.objects.is_empty() || reserved.is_truncated {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(
                "table bucket contains reserved metadata; catalog disablement requires an empty catalog".to_string(),
            )));
        }
        store
            .retire_empty_table_bucket(table_bucket_entry_from_metadata_marker(bucket))
            .await
            .map_err(catalog_store_error)?;
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
            return Err(ApiError {
                message: "table bucket publication fence was lost".to_string(),
                ..ApiError::service_unavailable()
            }
            .into());
        }
        // Persist the inactive entry before clearing the marker. A failed metadata
        // update leaves S3 protections enabled and can be retried without deleting data.
        // A delete keeps the marker until the bucket is physically gone.
        if clear_marker {
            object_store
                .update_bucket_metadata_config_validated(
                    bucket,
                    crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG,
                    Vec::new(),
                    || {
                        if crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
                            Ok(())
                        } else {
                            Err(crate::app::storage_api::table_usecase::StorageError::other(
                                "table bucket publication fence was lost",
                            ))
                        }
                    },
                )
                .await
                .map_err(|err| ApiError::other(format!("failed to disable table bucket: {err}")))?;
        }
        Ok(())
    })
}
